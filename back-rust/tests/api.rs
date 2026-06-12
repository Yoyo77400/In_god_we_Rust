//! Tests d'intégration des endpoints HTTP via `tower::ServiceExt::oneshot`,
//! sans ouvrir de socket réseau.

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    response::Response,
};
use chrono::Utc;
use in_god_we_rust::{app, state::AppState};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use tower::util::ServiceExt;

/// Dossier temporaire isolé par test (évite de lire le vrai `data/` de prod).
/// Auto-nettoyé à la destruction.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = format!(
            "igwr_api_test_{}_{}",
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

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("corps lisible");
    serde_json::from_slice(&bytes).expect("corps JSON valide")
}

fn post_encherir(payload: Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/encherir")
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .expect("requête construite")
}

fn get(uri: &str) -> Request<Body> {
    Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("requête construite")
}

#[tokio::test]
async fn post_encherir_valide_retourne_202() {
    let state = AppState::new(Utc::now());
    let resp = app(state)
        .oneshot(post_encherir(
            json!({ "wallet": "tz1abc", "produit": 1, "montant": 100 }),
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::ACCEPTED);
}

#[tokio::test]
async fn post_encherir_montant_nul_retourne_400() {
    let state = AppState::new(Utc::now());
    let resp = app(state)
        .oneshot(post_encherir(
            json!({ "wallet": "tz1abc", "produit": 1, "montant": 0 }),
        ))
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn enchere_postee_est_visible_sur_encheres() {
    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());

    let resp = app(state.clone())
        .oneshot(post_encherir(
            json!({ "wallet": "tz1abc", "produit": 7, "montant": 100 }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let resp = app(state.clone())
        .oneshot(get("/encheres/7"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = body_json(resp).await;
    let bids = body.as_array().expect("tableau d'enchères");
    assert_eq!(bids.len(), 1);
    assert_eq!(bids[0]["wallet"], "tz1abc");
    assert_eq!(bids[0]["montant"], 100);
}

#[tokio::test]
async fn encheres_produit_inconnu_retourne_tableau_vide() {
    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());
    let resp = app(state).oneshot(get("/encheres/999")).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert!(body_json(resp).await.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn gagnants_vide_au_demarrage() {
    let state = AppState::new(Utc::now());
    let resp = app(state).oneshot(get("/gagnants")).await.unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert!(body_json(resp).await.as_array().unwrap().is_empty());
}

#[tokio::test]
async fn encheres_fusionne_fichiers_de_vague_et_memoire() {
    let dir = TempDir::new();
    // Deux enchères déjà flushées pour le produit 3 (seq 5 et 6).
    std::fs::write(
        dir.path().join("produit_3_vague_0.jsonl"),
        "{\"seq\":5,\"timestamp\":\"2026-06-12T10:00:00Z\",\"wallet\":\"tz1file\",\"produit\":3,\"montant\":50}\n\
         {\"seq\":6,\"timestamp\":\"2026-06-12T10:00:01Z\",\"wallet\":\"tz1file\",\"produit\":3,\"montant\":80}\n",
    )
    .expect("écriture du fichier de vague");
    // Le produit 30 ne doit pas polluer le produit 3 (collision de préfixe).
    std::fs::write(
        dir.path().join("produit_30_vague_0.jsonl"),
        "{\"seq\":9,\"timestamp\":\"2026-06-12T10:00:02Z\",\"wallet\":\"tz1autre\",\"produit\":30,\"montant\":999}\n",
    )
    .expect("écriture du fichier produit 30");

    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());

    // Une enchère encore en mémoire (vague courante, seq 0).
    let resp = app(state.clone())
        .oneshot(post_encherir(
            json!({ "wallet": "tz1mem", "produit": 3, "montant": 70 }),
        ))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::ACCEPTED);

    let resp = app(state.clone())
        .oneshot(get("/encheres/3"))
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let body = body_json(resp).await;
    let bids = body.as_array().expect("tableau d'enchères");
    // 2 entrées fichier + 1 mémoire, le produit 30 est exclu.
    assert_eq!(bids.len(), 3);
    // Tri par seq : mémoire (seq 0) en tête, puis 5 et 6.
    assert_eq!(bids[0]["seq"], 0);
    assert_eq!(bids[0]["wallet"], "tz1mem");
    assert_eq!(bids[1]["seq"], 5);
    assert_eq!(bids[2]["seq"], 6);
}
