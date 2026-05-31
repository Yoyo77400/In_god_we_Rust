//! Serveur d'enchères haute performance — partie backend.
//!
//! Ce milestone couvre la **réception des enchères en mémoire** et les **endpoints
//! HTTP/SSE**. Le pipeline de flush (100 ms), de clôture de vague (10 s) et
//! l'ancrage blockchain décrits dans le README sont hors périmètre ici.

pub mod error;
pub mod handlers;
pub mod models;
pub mod state;

use axum::{
    routing::{get, post},
    Router,
};

use state::AppState;

/// Construit le routeur de l'application avec l'état partagé injecté.
///
/// Exposé pour permettre aux tests d'intégration de piloter le serveur sans
/// ouvrir de socket réseau.
pub fn app(state: AppState) -> Router {
    Router::new()
        .route("/encherir", post(handlers::encherir))
        .route("/encheres/{produit}", get(handlers::encheres))
        .route("/gagnants", get(handlers::gagnants))
        .route("/sse", get(handlers::sse))
        .route("/status", get(handlers::status))
        .with_state(state)
}
