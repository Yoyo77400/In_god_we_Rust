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
use tower::util::ServiceExt;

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
    let state = AppState::new(Utc::now());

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
    let state = AppState::new(Utc::now());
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
