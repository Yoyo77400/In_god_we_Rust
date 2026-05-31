# Docs — In God We Rust

Documentation technique du **backend**. Spec fonctionnelle souveraine : [README.md](README.md).

> **État** : Milestone 1 livré — **endpoints HTTP/SSE + mémoire partagée**. Le pipeline de flush (100 ms), de clôture de vague (10 s) et l'ancrage blockchain ne sont **pas encore implémentés** (cf. [§9 Prochains milestones](#9-prochains-milestones)).

---

## 1. Périmètre

- **Backend uniquement.** Le front est ailleurs ; le couplage est un contrat HTTP + SSE.
- **Tout est simulé (projet de cours).** Le `wallet` est un simple identifiant `String` : **pas d'authentification, pas de signature, pas de vraie crypto**. L'ancrage blockchain sera simulé en **mode fichier** (hash + objet résultat mock, aucune chaîne réelle).
- **Le vrai sujet est la tenue en charge** : concurrence, pipeline async, latence sub-100 ms sur `POST /encherir`.

---

## 2. Quick start

Prérequis : **Rust 1.84** (`rustc` / `cargo`).

```bash
# Compiler
cargo build

# Lancer (ATTENTION : attend la prochaine minute pile avant d'ouvrir le port)
cargo run

# Lancer en dev sans attendre la minute pile
SKIP_MINUTE_ALIGN=1 cargo run
```

Le serveur écoute sur `0.0.0.0:3000`. Niveau de log via `RUST_LOG` (défaut : `info`).

```bash
# Exemple : poser une enchère
curl -X POST http://127.0.0.1:3000/encherir \
  -H "content-type: application/json" \
  -d '{"wallet":"tz1abc","produit":42,"montant":500}'
# → 202 {"status":"received","timestamp":"2026-05-31T14:09:11.552Z"}
```

---

## 3. Architecture

### 3.1 Modules

| Fichier | Rôle |
|---|---|
| [`src/lib.rs`](src/lib.rs) | Construit le routeur (`app(state) -> Router`) et déclare les modules. Exposé pour les tests d'intégration. |
| [`src/main.rs`](src/main.rs) | Bootstrap : logs, alignement minute pile, bind TCP, **graceful shutdown** (Ctrl-C). |
| [`src/state.rs`](src/state.rs) | `AppState` — toute la **mémoire partagée** (bids, winners, registre SSE, compteur de séquence). |
| [`src/models.rs`](src/models.rs) | Types métier (`BidRequest`, `EntreeEnchere`, `BidEvent`, `Winner`) + **validation** aux frontières. |
| [`src/handlers.rs`](src/handlers.rs) | Les 5 handlers HTTP/SSE. |
| [`src/error.rs`](src/error.rs) | `AppError` → réponse HTTP (`IntoResponse`). |
| [`tests/api.rs`](tests/api.rs) | Tests d'intégration des endpoints. |

### 3.2 Flux d'une enchère (milestone actuel)

```
POST /encherir
   │ 1. validate()                  (frontière : wallet non vide ≤128, montant ≥ 1)
   │ 2. seq = next_seq()            (compteur atomique monotone)
   │ 3. timestamp = Utc::now()      (estampillage serveur)
   │ 4. insert_bid()                (DashMap shardé par produit — aucune I/O)
   │ 5. notify(wallet, Received)    (push SSE best-effort si connecté)
   ▼
202 Accepted
```

`GET /encheres/{produit}` renvoie un snapshot de la mémoire (les fichiers de vagues n'existent pas encore).

### 3.3 Dépendances

| Crate | Usage |
|---|---|
| `tokio` (full) | Runtime async, signal Ctrl-C. |
| `axum` 0.8 | Serveur HTTP + SSE. |
| `serde` / `serde_json` | (Dé)sérialisation des payloads. |
| `chrono` | Timestamps RFC 3339 + calcul de la minute pile. |
| `parking_lot` | `RwLock` sans poisoning (winners, registre SSE). |
| `dashmap` | Map concurrente shardée pour les bids (chemin chaud). |
| `async-stream` | Construction du flux SSE. |
| `futures-core` | Trait `Stream` (signature du handler SSE). |
| `tracing` / `tracing-subscriber` | Logs structurés. |
| `tower` *(dev)* | `oneshot` pour les tests d'intégration. |

---

## 4. Mémoire partagée (`AppState`)

`AppState` est **clonable à coût constant** (chaque champ est un `Arc`) et injecté dans tous les handlers.

| Champ | Type | Rôle | Concurrence |
|---|---|---|---|
| `bids` | `Arc<DashMap<u64, Vec<EntreeEnchere>>>` | Enchères en attente de flush, par produit. | **Shardé par clé** : deux produits s'insèrent en parallèle. |
| `winners` | `Arc<RwLock<HashMap<u64, Winner>>>` | Vainqueurs par produit. | `RwLock` (faible trafic, écrit par la clôture — à venir). |
| `sse` | `Arc<RwLock<HashMap<String, Sender<BidEvent>>>>` | Canaux SSE actifs, par wallet. | `RwLock` (lectures dominantes sur le hot path). |
| `seq` | `Arc<AtomicU64>` | Compteur de séquence monotone. | `fetch_add` (Relaxed). |
| `started_at` | `DateTime<Utc>` | Minute pile de démarrage (réf. temporelle front/back). | Immuable. |

**Pourquoi `seq` ?** Le `timestamp` est une horloge murale qui peut **reculer** (ajustement NTP). `seq` garantit un ordre total stable des enchères, indépendant de l'horloge. C'est `seq` — et non le timestamp — qui servira d'entrée au tie-break de la clôture (« même montant → tirage au sort »).

API publique de `AppState` : `new`, `started_at`, `next_seq`, `insert_bid`, `bids_for`, `winners`, `record_winner`, `register_sse`, `unregister_sse`, `notify`.

---

## 5. Contrat d'API

Base URL : `http://<host>:3000`. Tous les corps sont en JSON (sauf le flux SSE).

### `POST /encherir`

Réception d'une enchère, insertion immédiate en mémoire.

**Requête**
```json
{ "wallet": "tz1abc", "produit": 42, "montant": 500 }
```
Le `timestamp` et le `seq` ne sont **pas** fournis par le client : le serveur les attribue à la réception.

**Validation** (frontière) : `wallet` non vide et ≤ 128 caractères ; `montant ≥ 1`.

**Réponses**

| Code | Corps | Cas |
|---|---|---|
| `202 Accepted` | `{"status":"received","timestamp":"<RFC3339>"}` | Enchère en mémoire (pas encore flushée sur disque). |
| `400 Bad Request` | `{"error":"montant doit être >= 1"}` | Validation échouée. |

**Effet de bord** : si le `wallet` a une connexion SSE active, un évènement `received` lui est poussé.

### `GET /encheres/{produit}`

Consultation des enchères d'un produit (`produit` : `u64`).

> **Milestone actuel** : lit la **mémoire** (vague en cours). Lira l'historique des **fichiers de vagues** une fois le flush implémenté.

**Réponse `200 OK`** — tableau (vide si produit inconnu) :
```json
[
  {"seq":0,"timestamp":"2026-05-31T14:24:10.015Z","wallet":"tz1aaa","produit":3,"montant":10},
  {"seq":1,"timestamp":"2026-05-31T14:24:10.077Z","wallet":"tz1bbb","produit":3,"montant":20}
]
```

### `GET /gagnants`

Diffusion HTTP des vainqueurs de la dernière vague clôturée.

**Réponse `200 OK`** — tableau de `Winner` `{produit, wallet, montant, timestamp}`. **Vide** tant que le job de clôture n'existe pas.

### `GET /sse?wallet=...`

Canal **Server-Sent Events** de confirmation d'enregistrement pour un wallet.

- `Content-Type: text/event-stream`, keep-alive activé.
- Désabonnement automatique à la déconnexion du client (garde RAII `SseGuard`).
- Format d'évènement (milestone actuel) :
```
data: {"type":"received","produit":7,"montant":99,"timestamp":"2026-05-31T14:09:12.471Z"}
```

```bash
curl -N "http://127.0.0.1:3000/sse?wallet=tz1abc"
```

> L'évènement `flushed` (après flush 100 ms) sera ajouté avec le job de flush.

### `GET /status`

Référentiel temporel pour la synchronisation front/back.

**Réponse `200 OK`**
```json
{"started_at":"2026-05-31T14:08:59.069Z","now":"2026-05-31T14:09:11.739Z","uptime_seconds":12}
```

---

## 6. Décisions d'architecture

| Décision | Justification |
|---|---|
| **axum 0.8** | Stack tokio, SSE natif. ⚠️ En 0.8 les params de route s'écrivent `{produit}` (et non `:produit`). |
| **`parking_lot::RwLock`** | Pas de poisoning, plus rapide. Sûr car le verrou n'est **jamais tenu à travers un `await`**. |
| **`DashMap` pour les bids** | Le verrou global `RwLock<HashMap>` sérialisait toutes les enchères. DashMap shard par produit → pas de contention sur le chemin chaud. |
| **Edition 2021** | rustc 1.84 ne supporte pas l'édition 2024 (requiert 1.85+). |
| **Package `in_god_we_rust` (minuscules)** | Évite le warning `non_snake_case` sur le nom de crate. Le projet reste nommé « In God We Rust ». |
| **`seq` monotone fait foi pour l'ordre** | Le timestamp wall-clock peut reculer (NTP). `seq` = ordre total stable, entrée du tie-break. |
| **Registre SSE hors `EntreeEnchere`** | Un `Sender` ne se sérialise pas dans un fichier de vague → registre `wallet → Sender` séparé. |
| **`BidEvent::Received` émis dès le POST** | Modèle 2 phases (received → flushed). La spec ne prévoit que le post-flush ; `Flushed` viendra avec le job. |
| **`202 Accepted`** | L'enchère est en mémoire, **pas encore durable**. 202 traduit cette sémantique. |
| **Graceful shutdown (Ctrl-C)** | Laisse finir les requêtes en vol — critique dès que le flush persistera des données. |
| **`montant: u64`** | Suffisant pour la simulation. |

---

## 7. Tests

```bash
cargo test                                  # unitaires + intégration + doctest
cargo clippy --all-targets -- -D warnings   # lint zéro warning
cargo fmt --check                           # format
```

**15 tests** au total : 9 unitaires + 5 d'intégration + 1 doctest.

### Unitaires — [`src/models.rs`](src/models.rs) (validation)

| Test | Vérifie |
|---|---|
| `accepte_une_enchere_valide` | Un payload correct passe la validation. |
| `rejette_un_montant_nul` | `montant = 0` → erreur. |
| `rejette_un_wallet_vide` | Wallet blanc → erreur. |
| `rejette_un_wallet_trop_long` | Wallet > 128 caractères → erreur. |

### Unitaires — [`src/state.rs`](src/state.rs) (mémoire partagée)

| Test | Vérifie |
|---|---|
| `next_seq_est_monotone` | `next_seq()` renvoie 0, 1, 2… |
| `insere_et_relit_les_encheres_par_produit` | `insert_bid` / `bids_for` ; produit inconnu → vide. |
| `enregistre_et_relit_un_vainqueur` | `record_winner` / `winners`. |
| `notify_delivre_au_souscripteur` | Un wallet abonné reçoit l'évènement poussé. |
| `notify_wallet_inconnu_est_silencieux` | `notify` sur wallet non abonné = no-op (pas de panique). |

### Intégration — [`tests/api.rs`](tests/api.rs) (via `tower::oneshot`, sans socket réseau)

| Test | Vérifie |
|---|---|
| `post_encherir_valide_retourne_202` | Enchère valide → `202`. |
| `post_encherir_montant_nul_retourne_400` | Validation échouée → `400`. |
| `enchere_postee_est_visible_sur_encheres` | POST puis `GET /encheres/{id}` renvoie l'enchère (état partagé entre requêtes). |
| `encheres_produit_inconnu_retourne_tableau_vide` | `GET` produit inconnu → `200` + `[]`. |
| `gagnants_vide_au_demarrage` | `GET /gagnants` → `200` + `[]`. |

### Doctest — [`src/models.rs`](src/models.rs)

`BidRequest::validate` : exemple exécutable montrant une enchère valide.

> **Non couvert automatiquement** : le streaming SSE de bout en bout et le graceful shutdown (Ctrl-C) ont été validés **manuellement** par smoke-test (le harness n'envoie pas proprement le signal). La logique `notify` sous-jacente est, elle, testée unitairement.

---

## 8. Limitations connues

Issues de la review critique — non bloquantes pour ce milestone, à traiter ensuite.

- **`GET /encheres` clone tout le `Vec`** sous le verrou de shard (placeholder : lira des fichiers à terme).
- **Allocation par requête** : `wallet.clone()` sur le chemin chaud (optimisable via `Arc<str>`).
- **SSE : une connexion par wallet.** Une reconnexion concurrente du même wallet peut, via la garde de désabonnement, retirer transitoirement le nouvel abonnement.
- **Timing minute pile non extrait** en fonction pure testable (déféré).
- **Pas de rate-limit ni de cap de connexions SSE** (optionnel pour un projet de cours ; distinct du mécanisme métier de surcharge).
- **Graceful shutdown** : écoute Ctrl-C uniquement (pas de handler SIGTERM ; suffisant sous Windows).

---

## 9. Prochains milestones

1. **Cron flush 100 ms** : parallélisé par produit, filtrage à l'écriture (`montant > vainqueur de la vague précédente`), évènement SSE `Flushed`.
2. **Cron clôture 10 s** : hash du fichier de vague, détermination du vainqueur + **tie-break aléatoire sur `seq`**, ancrage blockchain **simulé fichier**, rotation de fichier.
3. **Fichiers de vagues** : écriture + lecture (`GET /encheres` lira les fichiers).
4. **Gestion de surcharge** : erreur explicite + rebascule à la prochaine minute pile.
5. **Tests de charge** + préparation soutenance.
