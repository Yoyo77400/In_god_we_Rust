# Tests de charge — résilience & scalabilité

Banc d'épreuve de la **tenue en charge** du serveur d'enchères : saturer le
système, mesurer débit/latence, trouver le point de rupture, et **prouver qu'aucune
enchère n'est perdue** sous charge massive.

Tout est en **Rust, sans dépendance externe** (ni k6, ni wrk à installer) : un client
HTTP/1.1 keep-alive maison sur `tokio` et un histogramme de latence compact. Le banc
compile sur la même toolchain que le serveur (rustc 1.84, edition 2021).

---

## 1. Les trois composants

| Composant | Rôle | Où |
|---|---|---|
| **Générateur `loadtest`** | Charge **réseau** externe : débit, latences, rampe, pic, mixte, endurance, non-perte. | [`src/bin/loadtest.rs`](src/bin/loadtest.rs) |
| **Tests de résilience** | **Invariants** in-process (non-perte, `seq`, réactivité, SSE, surcharge, endurance). | [`tests/resilience.rs`](tests/resilience.rs) |
| **Micro-bench** | Coût du **chemin chaud** isolé (`insert_bid`, `drain_bids`, `next_seq`, sérialisation). | scénario `micro` du binaire |

Le générateur mesure le système **de bout en bout** (socket, HTTP, flush disque) ; les
tests in-process asservissent des **invariants** qu'une mesure de débit externe ne peut
pas prouver (p. ex. « toute enchère acceptée finit sur disque »).

---

## 2. Démarrer

### Prérequis
Rust 1.84 (`cargo`). Rien d'autre.

### Construire
```bash
cargo build --release --bin in_god_we_rust --bin loadtest
```
> Toujours mesurer en **`--release`** : le profil `dev` fausse débit et latences.

### Lancer serveur + scénario en une commande (Windows)
```powershell
# depuis back-rust/
.\scripts\loadtest.ps1 throughput --connections 256 --duration 10
.\scripts\loadtest.ps1 -Fresh integrity --requests 100000 --products 64
```
Le script démarre le serveur (`SKIP_MINUTE_ALIGN=1`), attend `/status`, joue le
scénario, puis arrête le serveur — même en cas d'erreur. `-Fresh` vide `data/` d'abord.

### Ou manuellement
```bash
# Terminal 1 — serveur (sans attendre la minute pile)
SKIP_MINUTE_ALIGN=1 cargo run --release

# Terminal 2 — charge
cargo run --release --bin loadtest -- throughput --connections 256 --duration 10
```

> **Repartir propre entre gros runs.** Sans le job de clôture 10 s, tout s'accumule
> dans `data/produit_*_vague_0.jsonl`. `GET /encheres` relit ces fichiers : leur latence
> grandit avec le volume cumulé. Videz `data/` (ou `-Fresh`) avant une campagne, surtout
> avant `integrity` et `mixed`.

---

## 3. Scénarios

Options communes : `--url` `--connections` `--duration` `--warmup` `--products`
`--montant-max` `--report <fichier.json>`. Aide complète : `loadtest --help`.

### `throughput` — débit max & latences (scalabilité)
Sature `POST /encherir` à concurrence fixe et rapporte débit + percentiles.
```bash
loadtest throughput --connections 128 --duration 10
```
Lecture : le **débit** (req/s) est la capacité ; **p99 / p99.9** sont l'expérience du
pire cas. Un p99 qui reste plat quand `--connections` monte = marge ; un p99 qui décroche
= début de saturation.

### `ramp` — point de saturation (*knee*)
Rejoue `throughput` sur des paliers de connexions croissants.
```bash
loadtest ramp --stages 8,32,64,128,256,512,1024 --duration 5
```
Lecture : le **knee** est le palier où le **débit plafonne** pendant que **p99 explose**.
C'est la concurrence utile maximale avant dégradation.

### `spike` — pic brutal & récupération
Base → pic (×8 par défaut) → retour à la base, en trois phases.
```bash
loadtest spike --connections 64 --spike 512 --duration 5
```
Lecture : le **ratio de récupération p99** (phase 3 / phase 1). ~1.0 = le serveur
encaisse le pic et revient à la normale ; ≫ 1.0 = séquelles après le choc.

### `mixed` — POST + GET + SSE simultanés
70 % enchérisseurs, 20 % lecteurs (`/status`, `/encheres`, `/gagnants`), 10 % abonnés
SSE (abonnés sur les mêmes wallets que des enchérisseurs → ils reçoivent réellement les
confirmations).
```bash
loadtest mixed --connections 128 --duration 10
```
Lecture : les écritures ne doivent pas être affamées par les lectures, et le fan-out SSE
doit débiter des évènements sans faire s'effondrer le débit d'enchères.

### `soak` — endurance & stabilité
Charge soutenue découpée en fenêtres ; débit et latence par fenêtre.
```bash
loadtest soak --connections 128 --duration 120 --window 10 --report soak.json
```
Lecture : débit et p99 doivent rester **plats** dans le temps (faible **dérive**). Un
décrochage progressif trahirait une fuite ou une accumulation. *(La borne du backlog
mémoire est prouvée séparément par le test in-process `soak_backlog_reste_borne`.)*

### `integrity` — non-perte d'enchères ✅
Compte les enchères visibles **avant** le flood, floode N enchères, attend le flush, puis
recompte : le **delta doit égaler le nombre d'acceptées (202)**.
```bash
loadtest integrity --requests 100000 --connections 64 --products 64
```
Invariant prouvé : `(visible après) − (visible avant) == acceptées`. La mesure en **delta**
tolère un serveur non vide. Prérequis : vague 0 (pas de clôture) → seuil de filtrage 0,
donc toute enchère `montant ≥ 1` est écrite.

Verdict **bi-directionnel** (une perte ne peut pas être masquée par un sur-comptage) :
`Δ == acceptées` → ✅ perte nulle ; `Δ < acceptées` → ❌ **perte** ; `Δ > acceptées` →
⚠️ **sur-comptage** (enchère insérée côté serveur dont le `202` n'est pas revenu après un
reset, puis re-postée : livraison *at-least-once*, pas de perte). Si un produit reste
illisible malgré les reconnexions, le comptage est déclaré **indéterminé** plutôt que de
rendre un faux verdict.

### `micro` — chemin chaud in-process (sans réseau)
Isole le coût des structures partagées, sans bruit réseau.
```bash
loadtest micro --iters 3000000 --threads 22
```
Lecture : `insert_bid` doit **scaler avec les threads** (preuve que le `DashMap` shardé
supprime la contention), et le coût par enchère (insert + sérialisation) doit rester en
centaines de ns.

---

## 4. Invariants de résilience (tests in-process)

```bash
cargo test --test resilience              # rapides (< 1 s)
cargo test --test resilience -- --ignored # + lourds (surcharge, endurance ; ~15 s)
```

| Test | Invariant asservi |
|---|---|
| `flood_ne_perd_aucune_enchere_et_seq_reste_integre` | Sous 5 000 POST concurrents : 0 perte (fichiers + mémoire = accepté) et `seq` unique, contigu `0..N`. |
| `serveur_reste_reactif_pendant_un_flood` | Pendant un flood d'écritures, 100 % des lectures aboutissent (pas de famine). |
| `sse_fanout_sature_ne_bloque_ni_ne_panique` | 500 canaux SSE saturés → `notify` reste non bloquant (drop best-effort), aucun panic. |
| `surcharge_flush_reste_stable_et_finit_par_drainer` *(lourd)* | Un burst de 100 000 fait déborder le budget flush ; `MissedTickBehavior::Skip` tient, et tout finit flushé. |
| `soak_backlog_reste_borne` *(lourd)* | Sous production soutenue, le backlog mémoire reste borné et se vide à l'arrêt. |

---

## 5. Résultats de référence

Mesuré en **loopback** (client et serveur sur la même machine, 22 cœurs, `--release`).
Ordres de grandeur indicatifs — le réseau réel et une autre machine donneront d'autres
chiffres.

| Scénario | Observé |
|---|---|
| `throughput` 128 conns | ~65 000 req/s · p50 1.8 ms · p99 5.5 ms · p99.9 9.7 ms |
| `ramp` | débit plat ~60 k jusqu'à **256 conns**, puis chute à 35 k et p99 → 46 ms à 512 → **knee ≈ 256–512** |
| `spike` 64→512→64 | débit tenu au pic (~65 k), p99 25 ms au pic, récupération p99 ~1.6× |
| `mixed` 128 conns | POST ~54 k req/s · **61 000 évènements SSE** reçus |
| `soak` | dérive débit faible sur fenêtres chaudes ; p99 stable ~5 ms |
| `integrity` 50 000 | **perte nulle** (Δ visible == 50 000 acceptées) |
| `micro` | `insert_bid` 4.2 M/s (1 thread) → **12.8 M/s (22 threads)** ; `next_seq` 60 M/s |

---

## 6. Ce que la campagne a déjà mis au jour

- **Sharding validé** : `insert_bid` accélère avec les threads (le `DashMap` par produit
  supprime la contention d'un verrou global) — visible dans `micro`.
- **Non-perte confirmée** de bout en bout (`integrity`) et sous concurrence (`resilience`).
- **Coût de `/encheres` sans clôture** : la latence de lecture grandit avec le volume
  cumulé dans `vague_0` (tout s'accumule faute de rotation 10 s). Motive le milestone
  « clôture de vague ». D'ici là : repartir sur `data/` propre entre campagnes.
- **Fenêtre de perte au shutdown** : le flush *draine* la mémoire puis *écrit* sur disque.
  Abandonner le pipeline entre les deux (ou un Ctrl-C sans flush final) perd le lot en vol
  — c'est exactement la limitation « pas de flush final au shutdown » ([Docs §10](Docs.md)).
  En régime établi (aucun arrêt), il n'y a pas de perte.

---

## 7. Rapport JSON

`--report <fichier.json>` sérialise le résultat (débit, percentiles, deltas) pour archivage
ou comparaison entre runs (utile en soutenance / CI) :
```bash
loadtest ramp --stages 8,64,256,512 --report ramp.json
```
