use std::convert::Infallible;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    Json,
};
use chrono::Utc;
use futures_core::Stream;
use serde::Deserialize;
use serde_json::json;

use crate::error::AppError;
use crate::models::{BidEvent, BidRequest, EntreeEnchere};
use crate::state::AppState;

/// `POST /encherir` — réception d'une enchère, insertion immédiate en mémoire.
///
/// Répond `202 Accepted` : l'enchère est en mémoire mais pas encore flushée sur
/// disque. Une confirmation [`BidEvent::Received`] est poussée sur le canal SSE
/// de l'enchérisseur s'il est connecté.
pub async fn encherir(
    State(state): State<AppState>,
    Json(req): Json<BidRequest>,
) -> Result<impl IntoResponse, AppError> {
    req.validate()?;

    let seq = state.next_seq();
    let timestamp = Utc::now();
    let wallet = req.wallet.clone();
    let entry = EntreeEnchere::from_request(req, timestamp, seq);
    let (produit, montant) = (entry.produit, entry.montant);

    state.insert_bid(entry);
    state.notify(
        &wallet,
        BidEvent::Received {
            produit,
            montant,
            timestamp,
        },
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "status": "received", "timestamp": timestamp })),
    ))
}

/// `GET /encheres/{produit}` — consultation des enchères d'un produit.
///
/// Fusionne les enchères déjà flushées (fichiers de vague
/// `data/produit_{produit}_vague_*.jsonl`) avec celles encore en mémoire (vague
/// courante non flushée), triées par `seq`. Lecture best-effort : un fichier ou
/// une ligne illisible est ignoré plutôt que de renvoyer une erreur 500.
pub async fn encheres(
    State(state): State<AppState>,
    Path(produit): Path<u64>,
) -> impl IntoResponse {
    let mut entries = read_wave_entries(state.data_dir(), produit).await;
    entries.extend(state.bids_for(produit));
    entries.sort_by_key(|entry| entry.seq);
    Json(entries)
}

/// Lit les enchères flushées d'un produit depuis ses fichiers de vague.
///
/// Parcourt `data_dir` et concatène les entrées des fichiers
/// `produit_{produit}_vague_*.jsonl`. Tolérant aux pannes de lecture : dossier
/// absent → liste vide ; ligne corrompue → ignorée (la consultation ne doit
/// jamais échouer à cause d'un fichier illisible).
async fn read_wave_entries(data_dir: &std::path::Path, produit: u64) -> Vec<EntreeEnchere> {
    let prefix = format!("produit_{produit}_vague_");
    let mut dir = match tokio::fs::read_dir(data_dir).await {
        Ok(dir) => dir,
        Err(_) => return Vec::new(),
    };

    let mut entries = Vec::new();
    while let Ok(Some(file)) = dir.next_entry().await {
        let file_name = file.file_name();
        let file_name = file_name.to_string_lossy();
        if !file_name.starts_with(&prefix) || !file_name.ends_with(".jsonl") {
            continue;
        }
        let Ok(content) = tokio::fs::read_to_string(file.path()).await else {
            continue;
        };
        for line in content.lines() {
            match serde_json::from_str::<EntreeEnchere>(line) {
                Ok(entry) => entries.push(entry),
                Err(err) => tracing::warn!(%err, "ligne de vague illisible, ignorée"),
            }
        }
    }
    entries
}

/// `GET /gagnants` — diffusion des vainqueurs de la dernière vague clôturée.
///
/// Renvoie un snapshot du cache de vainqueurs (vide tant que le job de clôture
/// n'est pas implémenté).
pub async fn gagnants(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.winners())
}

/// `GET /status` — référentiel temporel du serveur, pour la synchronisation front/back.
pub async fn status(State(state): State<AppState>) -> impl IntoResponse {
    let now = Utc::now();
    let started_at = state.started_at();
    Json(json!({
        "started_at": started_at,
        "now": now,
        "uptime_seconds": (now - started_at).num_seconds(),
    }))
}

/// Paramètres de query de l'endpoint SSE.
#[derive(Debug, Deserialize)]
pub struct SseParams {
    pub wallet: String,
}

/// Retire l'abonnement SSE du registre lorsque le stream est abandonné
/// (déconnexion du client).
struct SseGuard {
    state: AppState,
    wallet: String,
}

impl Drop for SseGuard {
    fn drop(&mut self) {
        self.state.unregister_sse(&self.wallet);
    }
}

/// `GET /sse?wallet=...` — canal de confirmations d'enregistrement d'enchères.
pub async fn sse(
    State(state): State<AppState>,
    Query(params): Query<SseParams>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let wallet = params.wallet;
    let mut rx = state.register_sse(wallet.clone());
    let guard = SseGuard {
        state: state.clone(),
        wallet,
    };

    let stream = async_stream::stream! {
        // Le guard est déplacé dans le stream : sa destruction (fin de stream /
        // déconnexion) désabonne le wallet du registre.
        let _guard = guard;
        while let Some(event) = rx.recv().await {
            if let Ok(sse_event) = Event::default().json_data(event) {
                yield Ok::<Event, Infallible>(sse_event);
            }
        }
    };

    Sse::new(stream).keep_alive(KeepAlive::new())
}
