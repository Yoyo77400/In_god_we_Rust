//! Flush périodique : vide la mémoire des enchères vers les fichiers de vague.
//!
//! Toutes les `period` (100 ms en production), la mémoire est drainée et écrite
//! **en parallèle par produit**. Une entrée n'est écrite que si son montant bat
//! le vainqueur de la vague précédente (filtrage à l'écriture). Les entrées
//! effectivement écrites donnent lieu à une confirmation SSE `Flushed`.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::time::MissedTickBehavior;

use crate::models::{BidEvent, EntreeEnchere};
use crate::state::AppState;

/// Boucle du pipeline : flush périodique **et** clôture de vague, sur une seule
/// timeline (à `flush_period`, on flushe ; toutes les `wave_period`, on clôture).
///
/// Piloter les deux dans la même boucle évite toute course à la frontière de
/// vague : le flush de la vague qui se ferme est terminé avant qu'on lise ses
/// fichiers, et la rotation (`advance_wave`) précède le flush suivant.
///
/// `MissedTickBehavior::Skip` : si un tick déborde, le tick manqué est abandonné
/// (pas de rafale de rattrapage) — cohérent avec la sémantique de surcharge.
pub async fn run_pipeline_loop(
    state: AppState,
    data_dir: PathBuf,
    flush_period: Duration,
    wave_period: Duration,
    started_at: DateTime<Utc>,
) {
    if let Err(err) = tokio::fs::create_dir_all(&data_dir).await {
        tracing::error!(%err, ?data_dir, "création du dossier de données impossible");
        return;
    }

    let mut ticker = tokio::time::interval(flush_period);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    // Échéances de clôture alignées sur la minute pile : `started_at + k·wave_period`.
    let wave_step = chrono::Duration::from_std(wave_period)
        .expect("wave_period convertible en chrono::Duration");
    let mut next_closure = started_at + wave_step;

    loop {
        ticker.tick().await;
        flush_once(&state, &data_dir, flush_period).await;
        if Utc::now() >= next_closure {
            crate::cloture::close_wave(&state, &data_dir, wave_period).await;
            next_closure += wave_step;
        }
    }
}

/// Exécute un flush : draine la mémoire, écrit en parallèle par produit, puis
/// confirme en SSE les entrées écrites une fois toute l'itération terminée.
async fn flush_once(state: &AppState, data_dir: &Path, budget: Duration) {
    let drained = state.drain_bids();
    if drained.is_empty() {
        return;
    }

    let started = Instant::now();
    let wave = state.current_wave();

    let mut tasks = Vec::with_capacity(drained.len());
    for (produit, bids) in drained {
        let threshold = state.previous_winner_amount(produit);
        let dir = data_dir.to_path_buf();
        tasks.push(tokio::spawn(flush_product(
            dir, wave, produit, threshold, bids,
        )));
    }

    // Confirmations émises seulement après que toute l'itération est flushée.
    let mut confirmations = Vec::new();
    for task in tasks {
        match task.await {
            Ok(mut product_confirmations) => confirmations.append(&mut product_confirmations),
            Err(err) => tracing::error!(%err, "task de flush produit paniquée"),
        }
    }
    for (wallet, event) in confirmations {
        state.notify(&wallet, event);
    }

    let elapsed = started.elapsed();
    if elapsed > budget {
        tracing::warn!(
            elapsed_ms = elapsed.as_millis() as u64,
            budget_ms = budget.as_millis() as u64,
            "flush au-delà du budget temps (surcharge)"
        );
    }
}

/// Écrit les enchères d'un produit (filtrées par seuil) dans son fichier de vague.
///
/// Renvoie les confirmations SSE `(wallet, évènement)` des entrées écrites.
async fn flush_product(
    data_dir: PathBuf,
    wave: u64,
    produit: u64,
    threshold: u64,
    bids: Vec<EntreeEnchere>,
) -> Vec<(String, BidEvent)> {
    // Filtrage à l'écriture : seules les entrées battant le vainqueur précédent.
    let written: Vec<&EntreeEnchere> = bids.iter().filter(|b| b.montant > threshold).collect();
    if written.is_empty() {
        return Vec::new();
    }

    let mut buffer = String::new();
    for &bid in &written {
        match serde_json::to_string(bid) {
            Ok(line) => {
                buffer.push_str(&line);
                buffer.push('\n');
            }
            Err(err) => tracing::error!(%err, produit, "sérialisation d'une enchère échouée"),
        }
    }

    let path = data_dir.join(format!("produit_{produit}_vague_{wave}.jsonl"));
    if let Err(err) = append_bytes(&path, buffer.as_bytes()).await {
        tracing::error!(%err, ?path, "écriture du fichier de vague échouée");
        return Vec::new();
    }

    written
        .iter()
        .map(|&bid| {
            (
                bid.wallet.clone(),
                BidEvent::Flushed {
                    produit,
                    montant: bid.montant,
                    seq: bid.seq,
                    wave,
                },
            )
        })
        .collect()
}

/// Ajoute des octets en fin de fichier, en le créant au besoin.
pub(crate) async fn append_bytes(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    file.write_all(bytes).await?;
    file.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::BidRequest;
    use chrono::Utc;
    use std::sync::atomic::{AtomicU64, Ordering};

    const BUDGET: Duration = Duration::from_millis(100);

    /// Dossier temporaire auto-nettoyé à la destruction (évite une dépendance dev).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = format!(
                "igwr_test_{}_{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            );
            let path = std::env::temp_dir().join(unique);
            std::fs::create_dir_all(&path).expect("création du dossier temporaire");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn state_with_bids(bids: &[(u64, u64, &str)]) -> AppState {
        let state = AppState::new(Utc::now());
        for &(produit, montant, wallet) in bids {
            let seq = state.next_seq();
            let entry = EntreeEnchere::from_request(
                BidRequest {
                    wallet: wallet.into(),
                    produit,
                    montant,
                },
                Utc::now(),
                seq,
            );
            state.insert_bid(entry);
        }
        state
    }

    async fn read_entries(path: &Path) -> Vec<EntreeEnchere> {
        let content = tokio::fs::read_to_string(path)
            .await
            .expect("lecture fichier");
        content
            .lines()
            .map(|line| serde_json::from_str(line).expect("ligne JSON valide"))
            .collect()
    }

    #[tokio::test]
    async fn ecrit_les_encheres_dans_le_fichier_de_vague() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 10, "w1"), (1, 20, "w2")]);

        flush_once(&state, dir.path(), BUDGET).await;

        let entries = read_entries(&dir.path().join("produit_1_vague_0.jsonl")).await;
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].montant, 10);
        assert_eq!(entries[1].montant, 20);
    }

    #[tokio::test]
    async fn ecrit_chaque_produit_dans_son_fichier() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 10, "w1"), (2, 5, "w2")]);

        flush_once(&state, dir.path(), BUDGET).await;

        assert_eq!(
            read_entries(&dir.path().join("produit_1_vague_0.jsonl"))
                .await
                .len(),
            1
        );
        assert_eq!(
            read_entries(&dir.path().join("produit_2_vague_0.jsonl"))
                .await
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn vide_la_memoire_apres_flush() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 10, "w1")]);

        flush_once(&state, dir.path(), BUDGET).await;

        assert!(state.bids_for(1).is_empty());
    }

    #[tokio::test]
    async fn filtre_les_montants_sous_le_seuil() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 30, "w1"), (1, 60, "w2"), (1, 70, "w3")]);
        state.set_previous_winner_amount(1, 50);

        flush_once(&state, dir.path(), BUDGET).await;

        let entries = read_entries(&dir.path().join("produit_1_vague_0.jsonl")).await;
        assert_eq!(entries.len(), 2);
        assert!(entries.iter().all(|e| e.montant > 50));
    }

    #[tokio::test]
    async fn ecrit_dans_la_vague_courante() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 10, "w1")]);
        state.advance_wave(); // vague 1

        flush_once(&state, dir.path(), BUDGET).await;

        assert!(dir.path().join("produit_1_vague_1.jsonl").exists());
        assert!(!dir.path().join("produit_1_vague_0.jsonl").exists());
    }

    #[tokio::test]
    async fn confirme_en_sse_les_entrees_ecrites() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 10, "w1")]);
        let mut rx = state.register_sse("w1".into());

        flush_once(&state, dir.path(), BUDGET).await;

        let event = rx.recv().await.expect("confirmation reçue");
        match event {
            BidEvent::Flushed {
                produit,
                montant,
                wave,
                ..
            } => {
                assert_eq!(produit, 1);
                assert_eq!(montant, 10);
                assert_eq!(wave, 0);
            }
            other => panic!("attendu Flushed, reçu {other:?}"),
        }
    }

    #[tokio::test]
    async fn pas_de_confirmation_pour_une_entree_filtree() {
        let dir = TempDir::new();
        let state = state_with_bids(&[(1, 30, "w1")]);
        state.set_previous_winner_amount(1, 50);
        let mut rx = state.register_sse("w1".into());

        flush_once(&state, dir.path(), BUDGET).await;

        assert!(rx.try_recv().is_err());
        assert!(!dir.path().join("produit_1_vague_0.jsonl").exists());
    }

    #[tokio::test]
    async fn sans_enchere_ne_cree_aucun_fichier() {
        let dir = TempDir::new();
        let state = AppState::new(Utc::now());

        flush_once(&state, dir.path(), BUDGET).await;

        let mut entries = tokio::fs::read_dir(dir.path()).await.unwrap();
        assert!(entries.next_entry().await.unwrap().is_none());
    }
}
