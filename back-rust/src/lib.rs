//! Serveur d'enchères haute performance — partie backend.
//!
//! Couvre la **réception des enchères en mémoire**, les **endpoints HTTP/SSE**
//! et le **flush périodique** (100 ms) vers les fichiers de vague. La clôture de
//! vague (10 s) et l'ancrage blockchain (simulé fichier) sont à venir.

pub mod cloture;
pub mod error;
pub mod flush;
pub mod handlers;
pub mod models;
pub mod rng;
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
