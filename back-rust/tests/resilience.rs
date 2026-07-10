//! Tests de **résilience** et de **tenue en charge** du pipeline, in-process.
//!
//! Complémentaires du générateur de charge réseau (`src/bin/loadtest.rs`) : ils
//! pilotent le serveur en mémoire (sans socket) pour asserter des **invariants**
//! qu'une mesure de débit externe ne peut pas prouver :
//!
//! - **non-perte** : toute enchère acceptée finit flushée (mémoire → fichier) ;
//! - **intégrité de `seq`** : sous forte concurrence, les numéros de séquence
//!   restent uniques et contigus ;
//! - **réactivité** : les lectures aboutissent pendant un flood d'écritures ;
//! - **SSE best-effort** : un fan-out saturé ne bloque ni ne panique le hot path ;
//! - **surcharge & endurance** (tests `#[ignore]`, lourds) : le flush déborde son
//!   budget sans crasher et finit par tout drainer ; le backlog reste borné.
//!
//! Lancer les tests rapides :   `cargo test --test resilience`
//! Lancer aussi les lourds :     `cargo test --test resilience -- --ignored`

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use chrono::Utc;
use in_god_we_rust::{app, flush::run_pipeline_loop, models::EntreeEnchere, state::AppState};
use serde_json::json;
use tower::util::ServiceExt;

// ─────────────────────────────── utilitaires ──────────────────────────────

/// Période de vague « désactivée » : bien plus longue que n'importe quel test.
/// Ces tests exercent le **flush seul** ; laisser la clôture se déclencher
/// poserait un seuil de filtrage et fausserait les invariants de non-perte.
const NO_CLOSURE: Duration = Duration::from_secs(86_400);

/// Spawn la boucle pipeline en mode flush-only (clôture désactivée via [`NO_CLOSURE`]).
fn spawn_flush(
    state: AppState,
    dir: PathBuf,
    flush_period: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_pipeline_loop(
        state,
        dir,
        flush_period,
        NO_CLOSURE,
        Utc::now(),
    ))
}

/// Dossier temporaire isolé par test, auto-nettoyé à la destruction.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = format!(
            "igwr_resilience_{}_{}",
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

fn post_bid(produit: u64, montant: u64, wallet: &str) -> Request<Body> {
    let payload = json!({ "wallet": wallet, "produit": produit, "montant": montant });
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

/// Relit toutes les enchères flushées sur disque (tous produits, toutes vagues).
fn read_flushed(dir: &Path) -> Vec<EntreeEnchere> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for file in entries.flatten() {
        let name = file.file_name().to_string_lossy().into_owned();
        if !name.starts_with("produit_") || !name.ends_with(".jsonl") {
            continue;
        }
        if let Ok(content) = std::fs::read_to_string(file.path()) {
            for line in content.lines() {
                if let Ok(entry) = serde_json::from_str::<EntreeEnchere>(line) {
                    out.push(entry);
                }
            }
        }
    }
    out
}

/// Enchères encore en mémoire pour `0..products`.
fn read_memory(state: &AppState, products: u64) -> Vec<EntreeEnchere> {
    (0..products).flat_map(|p| state.bids_for(p)).collect()
}

// ───────────────────────── non-perte & intégrité seq ──────────────────────

/// Sous un flood concurrent, **aucune enchère acceptée n'est perdue** et les
/// `seq` restent uniques et contigus (`0..N`).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn flood_ne_perd_aucune_enchere_et_seq_reste_integre() {
    const N: u64 = 5_000;
    const PRODUCTS: u64 = 16;

    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());
    let flush = spawn_flush(
        state.clone(),
        dir.path().to_path_buf(),
        Duration::from_millis(20),
    );

    let router = app(state.clone());
    let mut handles = Vec::with_capacity(N as usize);
    for i in 0..N {
        let router = router.clone();
        let req = post_bid(i % PRODUCTS, 1 + i % 1_000, &format!("w{i}"));
        handles.push(tokio::spawn(async move {
            router.oneshot(req).await.map(|r| r.status())
        }));
    }

    let mut accepted = 0u64;
    for handle in handles {
        if handle.await.expect("task").expect("réponse") == StatusCode::ACCEPTED {
            accepted += 1;
        }
    }
    assert_eq!(
        accepted, N,
        "toutes les enchères valides doivent être acceptées"
    );

    // Laisse le flush écrire les derniers lots, PUIS compte, PUIS fige le
    // pipeline : le `drain` vide la mémoire avant que l'écriture disque ne soit
    // terminée, donc abandonner le flush avant de compter perdrait un lot en vol.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut all = read_flushed(dir.path());
    all.extend(read_memory(&state, PRODUCTS));
    flush.abort();

    assert_eq!(
        all.len() as u64,
        N,
        "flushé ({}) + mémoire doit égaler les {N} enchères acceptées (aucune perte)",
        all.len()
    );

    let mut seqs: Vec<u64> = all.iter().map(|e| e.seq).collect();
    seqs.sort_unstable();
    seqs.dedup();
    assert_eq!(seqs.len() as u64, N, "les seq doivent être uniques");
    assert_eq!(seqs.first(), Some(&0), "seq commence à 0");
    assert_eq!(seqs.last(), Some(&(N - 1)), "seq contigu jusqu'à N-1");
}

// ─────────────────────────── réactivité sous charge ───────────────────────

/// Pendant un flood d'écritures, les lectures (`GET /status`, `/encheres`)
/// continuent d'aboutir : pas de famine ni d'inter-blocage du hot path.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn serveur_reste_reactif_pendant_un_flood() {
    const N: u64 = 4_000;

    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());
    let flush = spawn_flush(
        state.clone(),
        dir.path().to_path_buf(),
        Duration::from_millis(50),
    );
    let router = app(state.clone());

    // Flood d'écritures en tâche de fond.
    let mut writers = Vec::new();
    for i in 0..N {
        let router = router.clone();
        writers.push(tokio::spawn(async move {
            let _ = router.oneshot(post_bid(i % 32, 1 + i % 500, "flood")).await;
        }));
    }

    // En parallèle, des lectures qui doivent toutes réussir.
    let mut ok_reads = 0u64;
    for i in 0..200u64 {
        let uri = if i % 2 == 0 {
            "/status".to_string()
        } else {
            format!("/encheres/{}", i % 32)
        };
        let resp = router.clone().oneshot(get(&uri)).await.expect("réponse");
        if resp.status() == StatusCode::OK {
            ok_reads += 1;
        }
        tokio::task::yield_now().await;
    }

    for w in writers {
        let _ = w.await;
    }
    flush.abort();

    assert_eq!(
        ok_reads, 200,
        "toutes les lectures doivent aboutir sous charge"
    );
}

// ───────────────────────────── SSE best-effort ────────────────────────────

/// Un fan-out SSE massif avec canaux saturés (jamais consommés) ne bloque pas
/// et ne panique pas : `notify` reste non bloquant (drop silencieux au-delà du
/// buffer). C'est la garantie que la diffusion ne ralentit jamais le hot path.
#[tokio::test]
async fn sse_fanout_sature_ne_bloque_ni_ne_panique() {
    let state = AppState::new(Utc::now());

    // 500 abonnés dont on ne lit jamais le flux → canaux qui se remplissent.
    let mut receivers = Vec::new();
    for i in 0..500 {
        receivers.push(state.register_sse(format!("w{i}")));
    }

    // Bien plus de notifications que la capacité de chaque canal (64).
    for i in 0..500u64 {
        for _ in 0..1_000 {
            state.notify(
                &format!("w{i}"),
                in_god_we_rust::models::BidEvent::Received {
                    produit: 1,
                    montant: 10,
                    timestamp: Utc::now(),
                },
            );
        }
    }

    // Aucune panique, aucun blocage : les canaux ont simplement droppé le surplus.
    drop(receivers);
}

// ─────────────────────────── surcharge (lourd) ────────────────────────────

/// **Surcharge** : un burst massif fait déborder le budget de flush (100 ms),
/// mais `MissedTickBehavior::Skip` maintient le serveur stable et le flush finit
/// par **tout drainer** — sans perte ni panique.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "lourd (I/O intensif) — lancer avec --ignored"]
async fn surcharge_flush_reste_stable_et_finit_par_drainer() {
    const N: u64 = 100_000;
    const PRODUCTS: u64 = 256;

    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());
    let flush = spawn_flush(
        state.clone(),
        dir.path().to_path_buf(),
        Duration::from_millis(100),
    );

    // Burst d'insertions directes, plus rapide que le flush ne peut écrire.
    let per_thread = N / 8;
    std::thread::scope(|scope| {
        for t in 0..8u64 {
            let state = state.clone();
            scope.spawn(move || {
                for i in 0..per_thread {
                    let seq = state.next_seq();
                    let global = t * per_thread + i;
                    let entry = EntreeEnchere::from_request(
                        in_god_we_rust::models::BidRequest {
                            wallet: format!("w{global}"),
                            produit: global % PRODUCTS,
                            montant: 1 + global % 1_000,
                        },
                        Utc::now(),
                        seq,
                    );
                    state.insert_bid(entry);
                }
            });
        }
    });

    // Attend que la mémoire se vide (le `drain` précède l'écriture disque).
    let mut drained = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if read_memory(&state, PRODUCTS).is_empty() {
            drained = true;
            break;
        }
    }
    assert!(
        drained,
        "le flush doit finir par vider la mémoire après surcharge"
    );

    // La mémoire se vide au `drain`, mais l'écriture disque du dernier (gros) lot
    // peut encore être en vol — un flush surchargé dépasse la seconde, et un
    // disque lent/CI plus encore. On **attend que le compte disque atteigne la
    // cible** (jusqu'à ~10 s) au lieu d'un `sleep` fixe fragile, PUIS on abandonne
    // le pipeline : abandonner avant perdrait le lot en vol (fenêtre « pas de
    // flush final au shutdown », cf. Docs §10).
    let target = per_thread * 8;
    let mut flushed = read_flushed(dir.path());
    for _ in 0..100 {
        if flushed.len() as u64 >= target {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        flushed = read_flushed(dir.path());
    }
    flush.abort();

    assert_eq!(
        flushed.len() as u64,
        target,
        "toutes les enchères du burst doivent être flushées (aucune perte en régime établi)"
    );
}

/// **Endurance** : sous production soutenue, le backlog en mémoire reste borné
/// (le flush suit la charge) et la mémoire se vide à l'arrêt de la production.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "durée ~3 s — lancer avec --ignored"]
async fn soak_backlog_reste_borne() {
    const PRODUCTS: u64 = 64;
    const BATCH: u64 = 500;

    let dir = TempDir::new();
    let state = AppState::new(Utc::now()).with_data_dir(dir.path().to_path_buf());
    let flush = spawn_flush(
        state.clone(),
        dir.path().to_path_buf(),
        Duration::from_millis(50),
    );

    // Producteur : insère par lots avec une micro-pause pour laisser le flush suivre.
    let producer_state = state.clone();
    let producer = tokio::spawn(async move {
        let mut seq_base = 0u64;
        for _ in 0..600 {
            for i in 0..BATCH {
                let seq = producer_state.next_seq();
                let entry = EntreeEnchere::from_request(
                    in_god_we_rust::models::BidRequest {
                        wallet: "soak".into(),
                        produit: (seq_base + i) % PRODUCTS,
                        montant: 1 + (seq_base + i) % 1_000,
                    },
                    Utc::now(),
                    seq,
                );
                producer_state.insert_bid(entry);
            }
            seq_base += BATCH;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    // Échantillonne le backlog pendant la production.
    let mut max_backlog = 0u64;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let backlog = read_memory(&state, PRODUCTS).len() as u64;
        max_backlog = max_backlog.max(backlog);
    }
    producer.await.expect("producteur");

    // Le backlog ne doit pas exploser : quelques flushs de retard au plus. Le
    // pic établi est ~5–10× BATCH ; la borne est large (×80) pour tolérer un
    // à-coup disque transitoire (antivirus, GC) sans faux échec — l'invariant
    // dur reste le drainage complet à l'arrêt, vérifié juste après.
    assert!(
        max_backlog < BATCH * 80,
        "backlog max {max_backlog} anormalement élevé — le flush ne suit pas la charge"
    );

    // À l'arrêt de la production, la mémoire se vide.
    let mut drained = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if read_memory(&state, PRODUCTS).is_empty() {
            drained = true;
            break;
        }
    }
    flush.abort();
    assert!(
        drained,
        "la mémoire doit se vider une fois la production arrêtée"
    );
}
