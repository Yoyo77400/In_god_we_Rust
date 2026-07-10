use std::path::PathBuf;
use std::time::Duration;

use chrono::{Timelike, Utc};
use in_god_we_rust::{app, flush::run_pipeline_loop, state::AppState};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

/// Variable d'environnement qui désactive l'alignement sur la minute pile.
/// Pratique en développement et en test pour éviter d'attendre jusqu'à 60 s.
const ENV_SKIP_ALIGN: &str = "SKIP_MINUTE_ALIGN";
/// Adresse d'écoute du serveur HTTP.
const BIND_ADDR: &str = "0.0.0.0:3000";
/// Nombre de nanosecondes dans une minute.
const NANOS_PER_MINUTE: u64 = 60 * 1_000_000_000;
/// Dossier des fichiers de vague.
const DATA_DIR: &str = "data";
/// Période du flush mémoire → fichiers de vague.
const FLUSH_PERIOD: Duration = Duration::from_millis(100);
/// Période de clôture de vague (hash + vainqueur + ancrage + rotation).
const WAVE_PERIOD: Duration = Duration::from_secs(10);

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    if std::env::var(ENV_SKIP_ALIGN).is_err() {
        wait_until_next_minute().await;
    }

    let started_at = Utc::now();
    let data_dir = PathBuf::from(DATA_DIR);
    let state = AppState::new(started_at).with_data_dir(data_dir.clone());

    tokio::spawn(run_pipeline_loop(
        state.clone(),
        data_dir,
        FLUSH_PERIOD,
        WAVE_PERIOD,
        started_at,
    ));

    let listener = TcpListener::bind(BIND_ADDR)
        .await
        .expect("bind du listener TCP");

    tracing::info!(%started_at, addr = BIND_ADDR, "serveur d'enchères démarré");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown_signal())
        .await
        .expect("boucle de service axum");
}

/// Attend un signal d'arrêt (Ctrl-C) pour déclencher l'arrêt gracieux.
///
/// Laisse les requêtes en vol se terminer. Indispensable une fois le flush en
/// place pour ne pas perdre les enchères encore en mémoire.
async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("installation du handler Ctrl-C");
    tracing::info!("arrêt gracieux demandé");
}

/// Bloque jusqu'à la prochaine minute pile (ex. `16:51:00.000`).
///
/// Ce point de départ connu permet au front-end de se caler sur le même
/// référentiel temporel et de déduire la phase courante du pipeline.
async fn wait_until_next_minute() {
    let now = Utc::now();
    let nanos_into_minute = now.second() as u64 * 1_000_000_000 + now.nanosecond() as u64;
    let wait = NANOS_PER_MINUTE.saturating_sub(nanos_into_minute);
    tracing::info!(
        wait_ms = wait / 1_000_000,
        "attente de la prochaine minute pile"
    );
    tokio::time::sleep(Duration::from_nanos(wait)).await;
}
