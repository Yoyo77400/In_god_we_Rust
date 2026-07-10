//! Clôture de vague (cron 10 s) : hash, vainqueur, ancrage blockchain, rotation.
//!
//! Toutes les `wave_period` (10 s en production), pour chaque produit ayant un
//! fichier dans la vague courante :
//!
//! 1. **Hash** du fichier de vague (SHA-256 — intégrité / preuve).
//! 2. **Vainqueur** : montant le plus élevé ; à égalité, **tirage au sort**
//!    (PRNG seedé par le hash du fichier → équitable et imprévisible avant la
//!    clôture, cf. [`determine_winner`]).
//! 3. **Objet résultat** appliqué à l'état : `record_winner` (diffusion HTTP
//!    `GET /gagnants`) + `set_previous_winner_amount` (seuil de filtrage de la
//!    vague suivante).
//! 4. **Ancrage blockchain simulé** : un [`Block`] chaîné au précédent par
//!    `prev_hash` est ajouté à `data/chain.jsonl` (tamper-evidence).
//! 5. **Rotation** : `advance_wave` → les flushs suivants écrivent dans la vague
//!    suivante (`produit_{p}_vague_{w+1}.jsonl`).
//!
//! La clôture est pilotée par **la même boucle** que le flush
//! ([`crate::flush::run_pipeline_loop`]) : une seule timeline, donc pas de course
//! à la frontière de vague (le flush de la vague qui se ferme est terminé avant
//! qu'on lise ses fichiers, et `advance_wave` précède le flush suivant).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::flush::append_bytes;
use crate::models::{EntreeEnchere, Winner};
use crate::rng::Rng;
use crate::state::AppState;

/// Fichier de la chaîne d'ancrage (un [`Block`] JSON par ligne).
pub const CHAIN_FILE: &str = "chain.jsonl";
/// `prev_hash` du bloc de genèse (aucun bloc antérieur).
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Vainqueur d'un produit pour une vague, tel qu'ancré dans un [`Block`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BlockWinner {
    pub produit: u64,
    pub wallet: String,
    pub montant: u64,
    /// `seq` de l'enchère gagnante (traçabilité du tie-break).
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    /// SHA-256 du fichier de vague du produit (preuve d'intégrité).
    pub file_hash: String,
}

/// Bloc d'ancrage d'une vague clôturée, maillon de la chaîne `data/chain.jsonl`.
///
/// `hash` couvre `(wave, closed_at, winners, prev_hash)` ; le bloc suivant y
/// référence sa valeur via son propre `prev_hash`, formant une chaîne
/// tamper-evident : altérer un bloc invalide tous les suivants.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Block {
    pub wave: u64,
    pub closed_at: DateTime<Utc>,
    pub winners: Vec<BlockWinner>,
    pub prev_hash: String,
    pub hash: String,
}

/// Contenu hashé d'un bloc (tout sauf `hash` lui-même). Sérialisé de façon
/// stable (ordre des champs fixe) pour un hash reproductible.
#[derive(Serialize)]
struct BlockContent<'a> {
    wave: u64,
    closed_at: DateTime<Utc>,
    winners: &'a [BlockWinner],
    prev_hash: &'a str,
}

impl Block {
    /// Scelle un bloc : calcule son `hash` à partir de son contenu.
    pub fn seal(
        wave: u64,
        closed_at: DateTime<Utc>,
        winners: Vec<BlockWinner>,
        prev_hash: String,
    ) -> Self {
        let hash = {
            let content = BlockContent {
                wave,
                closed_at,
                winners: &winners,
                prev_hash: &prev_hash,
            };
            content_hash(&content)
        };
        Self {
            wave,
            closed_at,
            winners,
            prev_hash,
            hash,
        }
    }

    /// Recalcule le hash de contenu et le compare au champ `hash`.
    /// `false` = bloc altéré (ou chaînon rompu si `prev_hash` a changé).
    pub fn verify(&self) -> bool {
        let content = BlockContent {
            wave: self.wave,
            closed_at: self.closed_at,
            winners: &self.winners,
            prev_hash: &self.prev_hash,
        };
        content_hash(&content) == self.hash
    }
}

/// Clôture la vague courante : hash + vainqueurs + bloc chaîné + rotation.
///
/// `budget` sert au seul log de surcharge (un dépassement est tracé en `warn`).
/// La rebascule à la minute pile (spec §Surcharge) est un milestone distinct.
pub async fn close_wave(state: &AppState, data_dir: &Path, budget: Duration) {
    let started = Instant::now();
    let closing = state.current_wave();

    // 1-2. Hash + vainqueur de chaque produit ayant écrit dans cette vague.
    let mut winners = Vec::new();
    for (produit, path) in wave_product_files(data_dir, closing).await {
        let (file_hash, entries) = read_wave_file(&path).await;
        let seed = seed_from_hash(&file_hash);
        if let Some(win) = determine_winner(&entries, seed) {
            winners.push(BlockWinner {
                produit,
                wallet: win.wallet.clone(),
                montant: win.montant,
                seq: win.seq,
                timestamp: win.timestamp,
                file_hash,
            });
        }
    }

    // 3. Application à l'état : diffusion HTTP + seuil de la vague suivante.
    for win in &winners {
        state.record_winner(Winner {
            produit: win.produit,
            wallet: win.wallet.clone(),
            montant: win.montant,
            timestamp: win.timestamp,
        });
        state.set_previous_winner_amount(win.produit, win.montant);
    }

    // 4. Ancrage : bloc chaîné au dernier bloc valide (bloc écrit même à vide →
    //    chaîne contiguë par vague).
    let (prev_hash, ends_clean) = chain_tail(data_dir).await;
    let block = Block::seal(closing, Utc::now(), winners, prev_hash);
    match serde_json::to_string(&block) {
        Ok(json) => {
            // Si la chaîne ne se terminait pas par un saut de ligne (écriture
            // précédente interrompue), on isole la ligne tronquée sur sa propre
            // ligne avant d'ajouter le nouveau bloc.
            let mut line = String::new();
            if !ends_clean {
                line.push('\n');
            }
            line.push_str(&json);
            line.push('\n');
            let path = data_dir.join(CHAIN_FILE);
            if let Err(err) = append_bytes(&path, line.as_bytes()).await {
                tracing::error!(%err, ?path, "écriture du bloc de clôture échouée");
            }
        }
        Err(err) => tracing::error!(%err, "sérialisation du bloc de clôture échouée"),
    }

    // 5. Rotation : les flushs suivants écrivent dans la vague suivante.
    let winners_count = block.winners.len();
    state.advance_wave();
    tracing::info!(
        wave = closing,
        winners = winners_count,
        "vague clôturée (hash + vainqueurs + ancrage + rotation)"
    );

    let elapsed = started.elapsed();
    if elapsed > budget {
        tracing::warn!(
            elapsed_ms = elapsed.as_millis() as u64,
            budget_ms = budget.as_millis() as u64,
            wave = closing,
            "clôture au-delà du budget temps (surcharge)"
        );
    }
}

/// Vainqueur d'une vague, selon la spec (README §3, CLAUDE.md §3) :
///
/// 1. le **montant le plus élevé** l'emporte ;
/// 2. à égalité de montant, la **plus ancienne** (timestamp minimal) l'emporte ;
/// 3. **tirage au sort uniquement** entre ex-æquo de *même montant ET même
///    timestamp* — c'est le seul cas où l'ordre d'arrivée ne peut départager.
///
/// `seed` provient du hash du fichier → le tirage (cas 3) est imprévisible avant
/// la clôture, donc non manipulable par un enchérisseur, et reproductible pour
/// l'audit.
pub fn determine_winner(entries: &[EntreeEnchere], seed: u64) -> Option<&EntreeEnchere> {
    // 1. Montant maximal.
    let max = entries.iter().map(|e| e.montant).max()?;
    // 2. Parmi les ex-æquo de montant, le timestamp le plus ancien.
    let earliest = entries
        .iter()
        .filter(|e| e.montant == max)
        .map(|e| e.timestamp)
        .min()?;
    // 3. Tirage au sort seulement si plusieurs partagent montant max ET timestamp.
    let tied: Vec<&EntreeEnchere> = entries
        .iter()
        .filter(|e| e.montant == max && e.timestamp == earliest)
        .collect();
    if tied.len() == 1 {
        return Some(tied[0]);
    }
    let mut rng = Rng::seeded(seed);
    let idx = rng.below(tied.len() as u64) as usize;
    Some(tied[idx])
}

/// Fichiers `produit_{P}_vague_{wave}.jsonl` présents, triés par produit.
async fn wave_product_files(data_dir: &Path, wave: u64) -> Vec<(u64, PathBuf)> {
    let prefix = "produit_";
    let suffix = format!("_vague_{wave}.jsonl");
    let mut dir = match tokio::fs::read_dir(data_dir).await {
        Ok(dir) => dir,
        Err(_) => return Vec::new(),
    };

    let mut out = Vec::new();
    while let Ok(Some(entry)) = dir.next_entry().await {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(middle) = name
            .strip_prefix(prefix)
            .and_then(|s| s.strip_suffix(&suffix))
        {
            if let Ok(produit) = middle.parse::<u64>() {
                out.push((produit, entry.path()));
            }
        }
    }
    out.sort_by_key(|(produit, _)| *produit);
    out
}

/// Lit un fichier de vague : renvoie `(hash SHA-256 du fichier, entrées)`.
/// Tolérant : lignes illisibles ignorées (le fichier reste hashé tel quel).
///
/// Une **erreur de lecture** (fichier listé mais illisible : verrou, panne)
/// est **tracée** — on n'avale pas l'erreur silencieusement, sinon le vainqueur
/// du produit disparaîtrait de l'ancrage sans le moindre diagnostic (les autres
/// I/O du module tracent aussi leurs échecs).
async fn read_wave_file(path: &Path) -> (String, Vec<EntreeEnchere>) {
    let bytes = match tokio::fs::read(path).await {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::error!(%err, ?path, "lecture du fichier de vague échouée à la clôture");
            Vec::new()
        }
    };
    let file_hash = sha256_hex(&bytes);
    let entries = bytes
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .filter_map(|line| serde_json::from_slice::<EntreeEnchere>(line).ok())
        .collect();
    (file_hash, entries)
}

/// État de la queue de chaîne : `(hash du dernier bloc valide, fin propre)`.
///
/// - Le hash est celui du dernier bloc **parseable** (et non seulement de la
///   dernière ligne) — une ligne de queue tronquée est ignorée au profit du
///   dernier bloc valide, pour ne pas reforker la chaîne depuis la genèse.
///   [`GENESIS_HASH`] si la chaîne est vide/illisible (démarrage, `data/` vidé).
/// - `fin propre` = le fichier se termine par un saut de ligne (ou est vide).
///   `false` signale une écriture précédente interrompue : l'appelant isolera la
///   ligne tronquée avant d'ajouter le bloc suivant.
async fn chain_tail(data_dir: &Path) -> (String, bool) {
    let path = data_dir.join(CHAIN_FILE);
    let Ok(bytes) = tokio::fs::read(&path).await else {
        return (GENESIS_HASH.to_string(), true);
    };
    let ends_clean = bytes.last().is_none_or(|&b| b == b'\n');
    let hash = bytes
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .rev()
        .find_map(|line| serde_json::from_slice::<Block>(line).ok())
        .map(|block| block.hash)
        .unwrap_or_else(|| GENESIS_HASH.to_string());
    (hash, ends_clean)
}

/// SHA-256 hexadécimal (minuscules) d'octets arbitraires.
fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Hash du contenu d'un bloc via sa forme JSON canonique (ordre de champs fixe).
fn content_hash(content: &BlockContent<'_>) -> String {
    // Un `BlockContent` est toujours sérialisable (types simples) → `expect`.
    let bytes = serde_json::to_vec(content).expect("contenu de bloc sérialisable");
    sha256_hex(&bytes)
}

/// Graine du tie-break dérivée des 64 premiers bits du hash de fichier.
fn seed_from_hash(hash: &str) -> u64 {
    u64::from_str_radix(hash.get(..16).unwrap_or("0"), 16).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::BidRequest;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Dossier temporaire auto-nettoyé (même approche que `flush::tests`).
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new() -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = format!(
                "igwr_cloture_{}_{}",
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

    fn entry(produit: u64, montant: u64, wallet: &str, seq: u64) -> EntreeEnchere {
        EntreeEnchere::from_request(
            BidRequest {
                wallet: wallet.into(),
                produit,
                montant,
            },
            Utc::now(),
            seq,
        )
    }

    /// Entrée à timestamp explicite (pour tester le départage par ancienneté et
    /// le tirage au sort à montant + timestamp égaux).
    fn entry_at(montant: u64, wallet: &str, seq: u64, ts: DateTime<Utc>) -> EntreeEnchere {
        EntreeEnchere::from_request(
            BidRequest {
                wallet: wallet.into(),
                produit: 1,
                montant,
            },
            ts,
            seq,
        )
    }

    /// Écrit un fichier de vague JSON Lines pour un produit.
    fn write_wave_file(dir: &Path, produit: u64, wave: u64, entries: &[EntreeEnchere]) {
        let mut body = String::new();
        for e in entries {
            body.push_str(&serde_json::to_string(e).unwrap());
            body.push('\n');
        }
        std::fs::write(
            dir.join(format!("produit_{produit}_vague_{wave}.jsonl")),
            body,
        )
        .unwrap();
    }

    async fn read_chain(dir: &Path) -> Vec<Block> {
        let bytes = tokio::fs::read(dir.join(CHAIN_FILE))
            .await
            .unwrap_or_default();
        // Tolérant aux lignes non-parseables (une queue tronquée peut coexister
        // avec des blocs valides).
        bytes
            .split(|&b| b == b'\n')
            .filter(|l| !l.is_empty())
            .filter_map(|l| serde_json::from_slice::<Block>(l).ok())
            .collect()
    }

    #[test]
    fn sha256_vecteur_connu() {
        // Vecteur de test standard : SHA-256("abc").
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn winner_prend_le_montant_max() {
        let entries = [
            entry(1, 10, "a", 0),
            entry(1, 50, "b", 1),
            entry(1, 30, "c", 2),
        ];
        let win = determine_winner(&entries, 0).unwrap();
        assert_eq!(win.montant, 50);
        assert_eq!(win.wallet, "b");
    }

    #[test]
    fn winner_vide_est_none() {
        assert!(determine_winner(&[], 0).is_none());
    }

    #[test]
    fn winner_egalite_montant_prend_le_plus_ancien() {
        // Même montant, timestamps distincts → la plus ancienne l'emporte, sans
        // tirage au sort (donc indépendamment de la seed).
        let t0 = Utc::now();
        let t1 = t0 + chrono::Duration::milliseconds(5);
        let entries = [entry_at(50, "tard", 1, t1), entry_at(50, "tot", 0, t0)];
        for seed in [0, 42, 999, 12345] {
            assert_eq!(determine_winner(&entries, seed).unwrap().wallet, "tot");
        }
    }

    #[test]
    fn winner_tie_break_choisit_un_ex_aequo_et_est_deterministe_par_seed() {
        // Tirage au sort UNIQUEMENT à montant ET timestamp égaux.
        let ts = Utc::now();
        let entries = [
            entry_at(50, "a", 0, ts),
            entry_at(50, "b", 1, ts),
            entry_at(50, "c", 2, ts),
        ];
        // À seed égale, choix reproductible.
        let w1 = determine_winner(&entries, 12345).unwrap().wallet.clone();
        let w2 = determine_winner(&entries, 12345).unwrap().wallet.clone();
        assert_eq!(w1, w2);
        // Toujours un des ex-æquo (montant max).
        assert!(determine_winner(&entries, 999)
            .map(|w| w.montant == 50)
            .unwrap_or(false));
    }

    #[test]
    fn winner_tie_break_couvre_tous_les_ex_aequo() {
        // Montant ET timestamp égaux : les deux doivent pouvoir gagner.
        let ts = Utc::now();
        let entries = [entry_at(50, "a", 0, ts), entry_at(50, "b", 1, ts)];
        let mut seen = std::collections::HashSet::new();
        for seed in 0..64 {
            seen.insert(determine_winner(&entries, seed).unwrap().wallet.clone());
        }
        // Les deux ex-æquo doivent chacun sortir au moins une fois.
        assert_eq!(seen.len(), 2);
    }

    #[test]
    fn block_verify_detecte_alteration() {
        let block = Block::seal(0, Utc::now(), Vec::new(), GENESIS_HASH.to_string());
        assert!(block.verify());
        let mut tampered = block.clone();
        tampered.wave = 99;
        assert!(!tampered.verify());
    }

    #[tokio::test]
    async fn close_wave_determine_ancre_et_tourne() {
        let dir = TempDir::new();
        let state = AppState::new(Utc::now());
        write_wave_file(
            dir.path(),
            7,
            0,
            &[entry(7, 10, "a", 0), entry(7, 99, "b", 1)],
        );

        close_wave(&state, dir.path(), Duration::from_secs(10)).await;

        // Vainqueur diffusé + seuil posé.
        let winners = state.winners();
        assert_eq!(winners.len(), 1);
        assert_eq!(winners[0].wallet, "b");
        assert_eq!(state.previous_winner_amount(7), 99);
        // Rotation.
        assert_eq!(state.current_wave(), 1);
        // Bloc ancré, chaîné à la genèse, intègre.
        let chain = read_chain(dir.path()).await;
        assert_eq!(chain.len(), 1);
        assert_eq!(chain[0].prev_hash, GENESIS_HASH);
        assert_eq!(chain[0].winners[0].wallet, "b");
        assert!(chain[0].verify());
    }

    #[tokio::test]
    async fn close_wave_chaine_les_blocs() {
        let dir = TempDir::new();
        let state = AppState::new(Utc::now());
        write_wave_file(dir.path(), 1, 0, &[entry(1, 42, "a", 0)]);

        // Clôture vague 0 (avec fichier).
        close_wave(&state, dir.path(), Duration::from_secs(10)).await;
        // Clôture vague 1 (sans fichier → bloc à vide, mais chaîne contiguë).
        close_wave(&state, dir.path(), Duration::from_secs(10)).await;

        let chain = read_chain(dir.path()).await;
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[1].prev_hash, chain[0].hash);
        assert!(chain[1].winners.is_empty());
        assert!(chain[0].verify() && chain[1].verify());
        assert_eq!(state.current_wave(), 2);
    }

    #[tokio::test]
    async fn close_wave_sans_fichier_ecrit_un_bloc_vide() {
        let dir = TempDir::new();
        let state = AppState::new(Utc::now());

        close_wave(&state, dir.path(), Duration::from_secs(10)).await;

        let chain = read_chain(dir.path()).await;
        assert_eq!(chain.len(), 1);
        assert!(chain[0].winners.is_empty());
        assert_eq!(chain[0].prev_hash, GENESIS_HASH);
        assert_eq!(state.current_wave(), 1);
    }

    #[tokio::test]
    async fn close_wave_tolere_une_ligne_de_chaine_corrompue() {
        let dir = TempDir::new();
        let state = AppState::new(Utc::now());
        // Chaîne existante : un bloc valide + une ligne de queue tronquée
        // (écriture interrompue).
        let block0 = Block::seal(0, Utc::now(), Vec::new(), GENESIS_HASH.to_string());
        let mut chain = serde_json::to_string(&block0).unwrap();
        chain.push('\n');
        chain.push_str("{\"wave\":1,\"closed_at\":\"tronqu"); // ligne partielle
        std::fs::write(dir.path().join(CHAIN_FILE), &chain).unwrap();
        state.advance_wave(); // vague courante = 1

        close_wave(&state, dir.path(), Duration::from_secs(10)).await;

        // Le nouveau bloc chaîne au dernier bloc VALIDE (block0), pas à la genèse.
        let blocks = read_chain(dir.path()).await;
        let last = blocks.last().expect("au moins un bloc valide");
        assert_eq!(last.prev_hash, block0.hash);
        assert_ne!(last.prev_hash, GENESIS_HASH);
    }
}
