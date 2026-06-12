use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use parking_lot::RwLock;
use tokio::sync::mpsc;

use crate::models::{BidEvent, EntreeEnchere, Winner};

/// Capacité du buffer de chaque canal SSE. Au-delà, les confirmations sont
/// abandonnées (best-effort) plutôt que de bloquer le chemin chaud.
pub const SSE_CHANNEL_CAPACITY: usize = 64;

/// Enchères en attente de flush, indexées par identifiant de produit.
///
/// `DashMap` shard le verrou par clé : deux produits différents s'insèrent en
/// parallèle sans contention, contrairement à un `RwLock<HashMap>` global.
type BidMap = DashMap<u64, Vec<EntreeEnchere>>;
/// Vainqueurs courants par produit, alimentés par le job de clôture.
type WinnerMap = HashMap<u64, Winner>;
/// Canaux SSE actifs, indexés par wallet.
type SseRegistry = HashMap<String, mpsc::Sender<BidEvent>>;

/// État partagé entre tous les handlers.
///
/// Clonable à coût constant : chaque champ est un [`Arc`], le clone ne duplique
/// pas les données sous-jacentes.
#[derive(Clone)]
pub struct AppState {
    bids: Arc<BidMap>,
    winners: Arc<RwLock<WinnerMap>>,
    sse: Arc<RwLock<SseRegistry>>,
    seq: Arc<AtomicU64>,
    /// Indice de la vague courante (incrémenté par la clôture 10 s).
    wave: Arc<AtomicU64>,
    /// Montant vainqueur de la vague précédente par produit (seuil de filtrage).
    thresholds: Arc<DashMap<u64, u64>>,
    /// Dossier des fichiers de vague, lu par la consultation `GET /encheres`.
    data_dir: Arc<PathBuf>,
    started_at: DateTime<Utc>,
}

impl AppState {
    /// Crée un état vide. `started_at` est l'instant d'alignement (minute pile)
    /// servant de référentiel temporel partagé avec le front.
    pub fn new(started_at: DateTime<Utc>) -> Self {
        Self {
            bids: Arc::new(DashMap::new()),
            winners: Arc::new(RwLock::new(HashMap::new())),
            sse: Arc::new(RwLock::new(HashMap::new())),
            seq: Arc::new(AtomicU64::new(0)),
            wave: Arc::new(AtomicU64::new(0)),
            thresholds: Arc::new(DashMap::new()),
            data_dir: Arc::new(PathBuf::from("data")),
            started_at,
        }
    }

    /// Instant de démarrage du serveur (minute pile).
    pub fn started_at(&self) -> DateTime<Utc> {
        self.started_at
    }

    /// Remplace le dossier des fichiers de vague (prod : `data/` ; tests : dossier isolé).
    pub fn with_data_dir(mut self, data_dir: impl Into<PathBuf>) -> Self {
        self.data_dir = Arc::new(data_dir.into());
        self
    }

    /// Dossier des fichiers de vague lus par `GET /encheres`.
    pub fn data_dir(&self) -> &Path {
        self.data_dir.as_path()
    }

    /// Attribue le prochain numéro de séquence monotone (unique et croissant).
    ///
    /// Garantit un ordre total des enchères indépendant de l'horloge murale.
    pub fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    /// Indice de la vague courante (celle dans laquelle le flush écrit).
    pub fn current_wave(&self) -> u64 {
        self.wave.load(Ordering::Relaxed)
    }

    /// Passe à la vague suivante et renvoie le nouvel indice. Appelé par la clôture.
    pub fn advance_wave(&self) -> u64 {
        self.wave.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Montant vainqueur de la vague précédente pour un produit (0 si aucun).
    /// Sert de seuil de filtrage à l'écriture lors du flush.
    pub fn previous_winner_amount(&self, produit: u64) -> u64 {
        self.thresholds
            .get(&produit)
            .map(|e| *e.value())
            .unwrap_or(0)
    }

    /// Fixe le montant vainqueur de la vague précédente d'un produit. Appelé par la clôture.
    pub fn set_previous_winner_amount(&self, produit: u64, montant: u64) {
        self.thresholds.insert(produit, montant);
    }

    /// Insère une enchère en mémoire. Chemin chaud : aucune I/O disque, verrou
    /// shardé par produit (pas de contention entre produits distincts).
    pub fn insert_bid(&self, entry: EntreeEnchere) {
        self.bids.entry(entry.produit).or_default().push(entry);
    }

    /// Renvoie un snapshot des enchères en mémoire pour un produit (vide si inconnu).
    pub fn bids_for(&self, produit: u64) -> Vec<EntreeEnchere> {
        self.bids
            .get(&produit)
            .map(|entry| entry.value().clone())
            .unwrap_or_default()
    }

    /// Vide la mémoire et renvoie, par produit, les enchères à flusher.
    ///
    /// Laisse des `Vec` vides en place (les clés produit sont conservées). Les
    /// enchères arrivant pendant le drain seront capturées au flush suivant.
    pub fn drain_bids(&self) -> Vec<(u64, Vec<EntreeEnchere>)> {
        self.bids
            .iter_mut()
            .filter_map(|mut entry| {
                let bids = std::mem::take(entry.value_mut());
                if bids.is_empty() {
                    None
                } else {
                    Some((*entry.key(), bids))
                }
            })
            .collect()
    }

    /// Renvoie un snapshot de tous les vainqueurs courants.
    pub fn winners(&self) -> Vec<Winner> {
        self.winners.read().values().cloned().collect()
    }

    /// Enregistre (ou écrase) le vainqueur d'un produit. Appelé par le job de clôture.
    pub fn record_winner(&self, winner: Winner) {
        self.winners.write().insert(winner.produit, winner);
    }

    /// Abonne une connexion SSE pour un wallet et renvoie le récepteur à streamer.
    ///
    /// Un nouvel abonnement écrase le précédent pour ce wallet (une connexion
    /// active par wallet).
    pub fn register_sse(&self, wallet: String) -> mpsc::Receiver<BidEvent> {
        let (tx, rx) = mpsc::channel(SSE_CHANNEL_CAPACITY);
        self.sse.write().insert(wallet, tx);
        rx
    }

    /// Désabonne une connexion SSE (appelé à la déconnexion du client).
    pub fn unregister_sse(&self, wallet: &str) {
        self.sse.write().remove(wallet);
    }

    /// Pousse un évènement au wallet s'il est connecté en SSE.
    ///
    /// Best-effort et non bloquant : si le canal est plein ou absent, l'évènement
    /// est silencieusement abandonné pour ne jamais ralentir le chemin chaud.
    pub fn notify(&self, wallet: &str, event: BidEvent) {
        if let Some(tx) = self.sse.read().get(wallet) {
            let _ = tx.try_send(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::BidRequest;

    fn entry(produit: u64, montant: u64, wallet: &str) -> EntreeEnchere {
        EntreeEnchere::from_request(
            BidRequest {
                wallet: wallet.into(),
                produit,
                montant,
            },
            Utc::now(),
            0,
        )
    }

    #[test]
    fn next_seq_est_monotone() {
        let state = AppState::new(Utc::now());
        assert_eq!(state.next_seq(), 0);
        assert_eq!(state.next_seq(), 1);
        assert_eq!(state.next_seq(), 2);
    }

    #[test]
    fn insere_et_relit_les_encheres_par_produit() {
        let state = AppState::new(Utc::now());
        state.insert_bid(entry(1, 10, "w1"));
        state.insert_bid(entry(1, 20, "w2"));
        state.insert_bid(entry(2, 5, "w3"));

        assert_eq!(state.bids_for(1).len(), 2);
        assert_eq!(state.bids_for(2).len(), 1);
        assert!(state.bids_for(99).is_empty());
    }

    #[test]
    fn enregistre_et_relit_un_vainqueur() {
        let state = AppState::new(Utc::now());
        state.record_winner(Winner {
            produit: 1,
            wallet: "w".into(),
            montant: 50,
            timestamp: Utc::now(),
        });

        let winners = state.winners();
        assert_eq!(winners.len(), 1);
        assert_eq!(winners[0].produit, 1);
    }

    #[tokio::test]
    async fn notify_delivre_au_souscripteur() {
        let state = AppState::new(Utc::now());
        let mut rx = state.register_sse("w".into());

        state.notify(
            "w",
            BidEvent::Received {
                produit: 1,
                montant: 10,
                timestamp: Utc::now(),
            },
        );

        match rx.recv().await.expect("évènement reçu") {
            BidEvent::Received { produit, .. } => assert_eq!(produit, 1),
            other => panic!("attendu Received, reçu {other:?}"),
        }
    }

    #[test]
    fn notify_wallet_inconnu_est_silencieux() {
        let state = AppState::new(Utc::now());
        state.notify(
            "ghost",
            BidEvent::Received {
                produit: 1,
                montant: 1,
                timestamp: Utc::now(),
            },
        );
        // Absence de panique = succès.
    }
}
