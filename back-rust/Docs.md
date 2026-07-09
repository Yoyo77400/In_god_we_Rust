# Docs — In God We Rust

Documentation technique du **backend**. Spec fonctionnelle souveraine : [README.md](README.md).

> **État** : Réception en mémoire + endpoints HTTP/SSE + **flush périodique 100 ms** vers les fichiers de vague livrés. La **clôture de vague (10 s)** — hash, détermination du vainqueur, ancrage blockchain (simulé fichier), rotation — n'est **pas encore implémentée** (cf. [§10 Prochains milestones](#10-prochains-milestones)).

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

Le serveur écoute sur `0.0.0.0:3000`. Niveau de log via `RUST_LOG` (défaut : `info`). Les enchères flushées sont écrites dans `./data/` (fichiers de vague, cf. [§7](#7-fichiers-de-vague)).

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
| [`src/main.rs`](src/main.rs) | Bootstrap : logs, alignement minute pile, **spawn de la boucle de flush**, bind TCP, graceful shutdown (Ctrl-C). |
| [`src/state.rs`](src/state.rs) | `AppState` — toute la **mémoire partagée** (bids, winners, registre SSE, séquence, vague, seuils). |
| [`src/models.rs`](src/models.rs) | Types métier (`BidRequest`, `EntreeEnchere`, `BidEvent`, `Winner`) + **validation** aux frontières. |
| [`src/handlers.rs`](src/handlers.rs) | Les 5 handlers HTTP/SSE. |
| [`src/flush.rs`](src/flush.rs) | **Boucle de flush 100 ms** : drain mémoire → écriture parallèle par produit → confirmation SSE. |
| [`src/error.rs`](src/error.rs) | `AppError` → réponse HTTP (`IntoResponse`). |
| [`tests/api.rs`](tests/api.rs) | Tests d'intégration des endpoints. |

### 3.2 Pipeline (état actuel)

```
                         POST /encherir
                              │ validate · seq · timestamp
                              ▼
        ┌──────────────────────────────────────────────┐
        │  Arc<DashMap<produit, Vec<EntreeEnchere>>>     │  (mémoire, shardée par produit)
        └──────────────────────────────────────────────┘
                              │  ◄── SSE "received" (immédiat)
            Cron 100 ms       │
        (flush parallélisé)   ▼
        drain → filtre (montant > seuil vague précédente) → écriture append
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
   produit_1_vague_W   produit_2_vague_W   …            (fichiers JSON Lines)
                              │  ◄── SSE "flushed" (après le tick)
                              ▼
                     Cron 10 s (À VENIR)
              hash · vainqueur · blockchain · rotation
```

`GET /encheres/{produit}` lit la **mémoire** (fenêtre de la vague en cours, < 100 ms). Comme le flush draine la mémoire, l'historique complet vit dans les fichiers de vague — leur lecture par cet endpoint est le prochain incrément.

### 3.3 Dépendances

| Crate | Usage |
|---|---|
| `tokio` (full) | Runtime async, I/O fichiers, timers, signal Ctrl-C. |
| `axum` 0.8 | Serveur HTTP + SSE. |
| `serde` / `serde_json` | (Dé)sérialisation des payloads et des lignes de fichier de vague. |
| `chrono` | Timestamps RFC 3339 + calcul de la minute pile. |
| `parking_lot` | `RwLock` sans poisoning (winners, registre SSE). |
| `dashmap` | Maps concurrentes shardées (bids, seuils). |
| `async-stream` | Construction du flux SSE. |
| `futures-core` | Trait `Stream` (signature du handler SSE). |
| `tracing` / `tracing-subscriber` | Logs structurés. |
| `tower` *(dev)* | `oneshot` pour les tests d'intégration. |

---

## 4. Mémoire partagée (`AppState`)

`AppState` est **clonable à coût constant** (chaque champ est un `Arc`) et injecté dans tous les handlers et dans la boucle de flush.

| Champ | Type | Rôle | Concurrence |
|---|---|---|---|
| `bids` | `Arc<DashMap<u64, Vec<EntreeEnchere>>>` | Enchères en attente de flush, par produit. | **Shardé par clé** : deux produits s'insèrent en parallèle. |
| `winners` | `Arc<RwLock<HashMap<u64, Winner>>>` | Vainqueurs par produit. | `RwLock` (faible trafic, écrit par la clôture — à venir). |
| `sse` | `Arc<RwLock<HashMap<String, Sender<BidEvent>>>>` | Canaux SSE actifs, par wallet. | `RwLock` (lectures dominantes sur le hot path). |
| `seq` | `Arc<AtomicU64>` | Compteur de séquence monotone. | `fetch_add` (Relaxed). |
| `wave` | `Arc<AtomicU64>` | Indice de la vague courante (incrémenté par la clôture). | `load` / `fetch_add` (Relaxed). |
| `thresholds` | `Arc<DashMap<u64, u64>>` | Montant vainqueur de la vague précédente par produit (seuil de filtrage). | Shardé. |
| `started_at` | `DateTime<Utc>` | Minute pile de démarrage (réf. temporelle front/back). | Immuable. |

**Pourquoi `seq` ?** Le `timestamp` est une horloge murale qui peut **reculer** (ajustement NTP). `seq` garantit un ordre total stable des enchères, indépendant de l'horloge. C'est `seq` — et non le timestamp — qui servira d'entrée au tie-break de la clôture (« même montant → tirage au sort »).

**API publique** : `new`, `started_at`, `next_seq`, `current_wave`, `advance_wave`, `previous_winner_amount`, `set_previous_winner_amount`, `insert_bid`, `bids_for`, `drain_bids`, `winners`, `record_winner`, `register_sse`, `unregister_sse`, `notify`.

> `advance_wave`, `set_previous_winner_amount` et `record_winner` sont l'API que le **job de clôture** consommera. Aujourd'hui : `wave = 0` et seuils vides (→ toutes les enchères ≥ 1 passent le filtre).

---

## 5. Le flush (cron 100 ms)

Implémenté dans [`src/flush.rs`](src/flush.rs), démarré par `main` via `tokio::spawn(run_flush_loop(...))`.

À chaque tick de 100 ms :

1. **Drain** — `drain_bids()` vide la mémoire (via `mem::take`, laisse des `Vec` vides en place) et renvoie les enchères par produit.
2. **Parallélisation** — une `tokio::task` indépendante par produit (pas de traitement séquentiel).
3. **Filtrage à l'écriture** — seules les entrées dont `montant > previous_winner_amount(produit)` sont écrites. Seuil par défaut `0` (vague 0) → tout passe.
4. **Écriture append** — les entrées retenues sont ajoutées au fichier de la vague courante en JSON Lines.
5. **Confirmation SSE** — une fois **toute l'itération** flushée, un évènement `flushed` est poussé à chaque wallet dont l'entrée a été écrite.

**Surcharge** : `tokio::time::interval` avec `MissedTickBehavior::Skip` (pas de rafale de rattrapage si un flush déborde). Un dépassement du budget 100 ms est tracé en `warn`. La rebascule complète à la minute pile (spec §Surcharge) reste à implémenter.

---

## 6. Contrat d'API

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

> **État actuel** : lit la **mémoire** (fenêtre de la vague en cours, vidée tous les 100 ms par le flush). Renvoie donc seulement les enchères pas encore flushées. La lecture de l'**historique des fichiers de vague** est le prochain incrément.

**Réponse `200 OK`** — tableau (vide si produit inconnu ou déjà flushé) :
```json
[
  {"seq":0,"timestamp":"2026-05-31T14:24:10.015Z","wallet":"tz1aaa","produit":3,"montant":10}
]
```

### `GET /gagnants`

Diffusion HTTP des vainqueurs de la dernière vague clôturée.

**Réponse `200 OK`** — tableau de `Winner` `{produit, wallet, montant, timestamp}`. **Vide** tant que le job de clôture n'existe pas.

### `GET /sse?wallet=...`

Canal **Server-Sent Events** pour un wallet.

- `Content-Type: text/event-stream`, keep-alive activé.
- Désabonnement automatique à la déconnexion du client (garde RAII `SseGuard`).
- Deux évènements (modèle 2 phases) :

```
data: {"type":"received","produit":5,"montant":42,"timestamp":"2026-05-31T16:32:42.343Z"}
data: {"type":"flushed","produit":5,"montant":42,"seq":0,"wave":0}
```

`received` est émis à la réception en mémoire ; `flushed` après l'écriture dans le fichier de vague (au tick de flush suivant).

```bash
curl -N "http://127.0.0.1:3000/sse?wallet=tz1abc"
```

### `GET /status`

Référentiel temporel pour la synchronisation front/back.

**Réponse `200 OK`**
```json
{"started_at":"2026-05-31T14:08:59.069Z","now":"2026-05-31T14:09:11.739Z","uptime_seconds":12}
```

---

## 7. Fichiers de vague

- **Emplacement** : `./data/` (créé au démarrage de la boucle de flush ; gitignoré).
- **Nommage** : `produit_{produit}_vague_{wave}.jsonl` — encode le produit et l'indice de vague.
- **Format** : **JSON Lines** — un objet `EntreeEnchere` par ligne (`seq`, `timestamp`, `wallet`, `produit`, `montant`).
- **Une vague = un fichier** : les flushes successifs (≈ 100 par vague de 10 s) **ajoutent** au même fichier. La rotation (nouveau fichier, `wave += 1`) sera déclenchée par la clôture 10 s.

Exemple (`data/produit_5_vague_0.jsonl`) :
```json
{"seq":0,"timestamp":"2026-05-31T16:32:42.343Z","wallet":"tz1sse","produit":5,"montant":42}
{"seq":1,"timestamp":"2026-05-31T16:32:43.713Z","wallet":"tz1aaa","produit":5,"montant":10}
{"seq":2,"timestamp":"2026-05-31T16:32:43.785Z","wallet":"tz1bbb","produit":5,"montant":99}
```

---

## 8. Décisions d'architecture

| Décision | Justification |
|---|---|
| **axum 0.8** | Stack tokio, SSE natif. ⚠️ En 0.8 les params de route s'écrivent `{produit}` (et non `:produit`). |
| **`parking_lot::RwLock`** | Pas de poisoning, plus rapide. Sûr car le verrou n'est **jamais tenu à travers un `await`**. |
| **`DashMap` pour bids + seuils** | Le verrou global `RwLock<HashMap>` sérialisait toutes les enchères. DashMap shard par produit → pas de contention sur le chemin chaud. |
| **Edition 2021** | rustc 1.84 ne supporte pas l'édition 2024 (requiert 1.85+). Idem côté tests : pas de dev-dep tirant `getrandom ≥ 0.4.2`. |
| **`seq` monotone fait foi pour l'ordre** | Le timestamp wall-clock peut reculer (NTP). `seq` = ordre total stable, entrée du tie-break. |
| **Registre SSE hors `EntreeEnchere`** | Un `Sender` ne se sérialise pas dans un fichier de vague → registre `wallet → Sender` séparé. |
| **Confirmations SSE en 2 phases** | `received` (réception mémoire) puis `flushed` (écriture fichier) : reflète l'état réel de l'enchère. |
| **Fichiers en JSON Lines** | Append-friendly, lisible (transparence), relecture ligne à ligne triviale (`EntreeEnchere: Deserialize`). |
| **Flush parallélisé par `tokio::spawn`** | Un produit lent ne bloque pas les autres ; exploite le runtime multi-thread. |
| **`MissedTickBehavior::Skip`** | Pas de rafale de rattrapage si un flush déborde — cohérent avec la sémantique de surcharge. |
| **`drain_bids` via `mem::take`** | Vide chaque `Vec` en O(1) en conservant les clés produit (map reste « chaude »). |
| **Graceful shutdown (Ctrl-C)** | Laisse finir les requêtes HTTP en vol. |
| **`montant: u64`** | Suffisant pour la simulation. |

---

## 9. Tests

```bash
cargo test                                  # unitaires + intégration + doctest
cargo clippy --all-targets -- -D warnings   # lint zéro warning
cargo fmt --check                           # format
```

Cœur serveur : **24 tests** — 17 unitaires (4 validation + 5 état + 8 flush) + 6 d'intégration + 1 doctest. `cargo test` exécute **en plus** le banc de charge (12 unitaires du générateur `loadtest` + 5 de résilience, dont 2 lourds `#[ignore]`), soit **41 tests** au total (cf. [§Charge & résilience](#charge--résilience)).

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

### Unitaires — [`src/flush.rs`](src/flush.rs) (flush 100 ms)

| Test | Vérifie |
|---|---|
| `ecrit_les_encheres_dans_le_fichier_de_vague` | Les entrées sont écrites en JSON Lines dans `produit_1_vague_0.jsonl`. |
| `ecrit_chaque_produit_dans_son_fichier` | Un fichier distinct par produit. |
| `vide_la_memoire_apres_flush` | La mémoire est drainée après flush. |
| `filtre_les_montants_sous_le_seuil` | Seules les entrées `montant > seuil` sont écrites. |
| `ecrit_dans_la_vague_courante` | Après `advance_wave`, écrit dans `vague_1`, pas `vague_0`. |
| `confirme_en_sse_les_entrees_ecrites` | Évènement `Flushed` poussé aux entrées écrites. |
| `pas_de_confirmation_pour_une_entree_filtree` | Entrée sous le seuil : ni fichier, ni confirmation. |
| `sans_enchere_ne_cree_aucun_fichier` | Flush à vide → aucun fichier créé. |

### Intégration — [`tests/api.rs`](tests/api.rs) (via `tower::oneshot`, sans socket réseau)

| Test | Vérifie |
|---|---|
| `post_encherir_valide_retourne_202` | Enchère valide → `202`. |
| `post_encherir_montant_nul_retourne_400` | Validation échouée → `400`. |
| `enchere_postee_est_visible_sur_encheres` | POST puis `GET /encheres/{id}` renvoie l'enchère (état partagé entre requêtes). |
| `encheres_produit_inconnu_retourne_tableau_vide` | `GET` produit inconnu → `200` + `[]`. |
| `gagnants_vide_au_demarrage` | `GET /gagnants` → `200` + `[]`. |
| `encheres_fusionne_fichiers_de_vague_et_memoire` | `GET /encheres` fusionne fichiers de vague + mémoire, triés par `seq` (pas de collision de préfixe produit). |

### Doctest — [`src/models.rs`](src/models.rs)

`BidRequest::validate` : exemple exécutable montrant une enchère valide.

> **Validé manuellement par smoke-test** (le harness ne couvre pas le réseau réel) : pipeline complet réception → flush → fichier → SSE 2 phases, et drain mémoire visible sur `/encheres`. Le graceful shutdown (Ctrl-C) est aussi vérifié à la main.

### Charge & résilience

Banc de **tenue en charge** dédié — mode d'emploi complet dans [LOAD_TESTING.md](LOAD_TESTING.md) :

- **Générateur `loadtest`** ([`src/bin/loadtest.rs`](src/bin/loadtest.rs)) : charge réseau tout-Rust (client HTTP/1.1 maison, zéro dépendance), scénarios `throughput` / `ramp` / `spike` / `mixed` / `soak` / `integrity` / `micro`, latences p50→p99.9, rapport JSON.
- **Tests de résilience** ([`tests/resilience.rs`](tests/resilience.rs)) : invariants in-process (non-perte, `seq` unique/contigu, réactivité sous flood, SSE best-effort, surcharge, endurance). Lourds marqués `#[ignore]` (`cargo test --test resilience -- --ignored`).
- **Runner** [`scripts/loadtest.ps1`](scripts/loadtest.ps1) : serveur + scénario + arrêt, en une commande.

---

## 10. Limitations connues

- **`GET /encheres` lit la mémoire, pas les fichiers** : depuis le flush, ne renvoie que la fenêtre courante (< 100 ms). Lecture des fichiers de vague = prochain incrément.
- **Pas de flush final à l'arrêt** : les enchères reçues dans les < 100 ms précédant un Ctrl-C (encore en mémoire) sont perdues. Un flush de fin de shutdown est à prévoir.
- **Clés produit vides persistantes** : `drain_bids` laisse des `Vec` vides ; les clés s'accumulent (borné par le catalogue produits).
- **Allocation par requête** : `wallet.clone()` sur le chemin chaud (optimisable via `Arc<str>`).
- **SSE : une connexion par wallet.** Une reconnexion concurrente du même wallet peut, via la garde de désabonnement, retirer transitoirement le nouvel abonnement.
- **Ouverture/fermeture du fichier à chaque flush** : un cache de descripteurs par vague (fermé/rotaté par la clôture) réduirait les syscalls.
- **Timing minute pile non extrait** en fonction pure testable (déféré).
- **Pas de rate-limit ni de cap de connexions SSE** (optionnel pour un projet de cours ; distinct du mécanisme métier de surcharge).

---

## 11. Prochains milestones

1. **Cron clôture 10 s** : hash du fichier de vague, détermination du vainqueur + **tie-break aléatoire sur `seq`**, `record_winner` + `set_previous_winner_amount`, ancrage blockchain **simulé fichier**, `advance_wave` (rotation).
2. **Lecture des fichiers de vague** par `GET /encheres` (historique complet + transparence).
3. **Gestion de surcharge** : erreur explicite aux clients + rebascule à la prochaine minute pile.
4. **Flush final au shutdown** (anti-perte). *(Fenêtre de perte confirmée par le banc — cf. [LOAD_TESTING.md §6](LOAD_TESTING.md).)*
5. ~~**Tests de charge**~~ **livrés** — cf. [LOAD_TESTING.md](LOAD_TESTING.md). Reste : préparation soutenance (`tech-review-cards`).
