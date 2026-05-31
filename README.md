# Système d'Enchères Haute Performance

Serveur d'enchères en temps réel développé en Rust, conçu pour absorber de très fortes charges grâce à un pipeline asynchrone découplé : réception instantanée, écriture par vagues, détermination des vainqueurs et ancrage blockchain.

---

## Architecture générale

```
Enchérisseurs ──► [Endpoint /encherir] ──► HashMap<produit, Vec<Entrée>>
                                                    │
                                          ┌─────────┘
                                          ▼
                                   Cron 100 ms
                              (flush parallélisé)
                                          │
                              ┌───────────┼───────────┐
                              ▼           ▼           ▼
                         fichier_P1   fichier_P2  fichier_PN
                              │           │           │
                              └───────────┼───────────┘
                                          ▼
                                   Cron 10 s
                             (hash + détermination
                              vainqueurs + blockchain)
                                          │
                                          ▼
                              Diffusion HTTP vainqueurs
                            + Endpoint consultation
```

---

## Pipeline détaillé

### 1. Réception des enchères — `POST /encherir`

L'endpoint reçoit une enchère et l'enregistre **immédiatement** dans une structure en mémoire sans aucune I/O disque, garantissant une latence minimale.

**Données reçues :**

| Champ       | Description                                       |
|-------------|---------------------------------------------------|
| `timestamp` | Instant précis de réception côté serveur          |
| `wallet`    | Adresse du portefeuille de l'enchérisseur         |
| `produit`   | Identifiant numérique du produit mis aux enchères |
| `montant`   | Montant de l'enchère                              |
| `sse`       | Connexion SSE de l'enchérisseur                   |

**Structure en mémoire :**

```rust
// Objet Rust partagé (Arc<Mutex<…>> ou équivalent lock-free)
HashMap<u64, Vec<EntreeEnchere>>
//  clé = id produit
//  valeur = liste des entrées en attente de flush
```

Chaque `EntreeEnchere` contient : `timestamp`, `wallet`, `produit`, `montant`, `sse_handle`.

---

### 2. Flush périodique — Cron toutes les 100 ms

Toutes les **1/10 de seconde**, un job interne vide la HashMap et écrit les entrées dans les fichiers d'enchères correspondants.

**Règles :**

- Une entrée n'est écrite que si son **montant est supérieur** à celui du vainqueur de la vague précédente pour ce produit (filtrage à l'écriture).
- L'écriture est **parallélisée** : chaque produit est traité dans un sous-processus (ou task async) indépendant. On ne traite pas les produits séquentiellement.
- **Une vague = un fichier.** À la fin de chaque vague (déclenchée par le cron 10 s), un nouveau fichier est créé pour le produit.

**Confirmation SSE :**

Une fois l'ensemble des entrées d'une itération flushé, le serveur envoie une confirmation SSE à **tous les enchérisseurs concernés** pour leur indiquer que leur entrée a bien été enregistrée.

---

### 3. Clôture de vague — Cron toutes les 10 s

Toutes les **10 secondes**, le système clôture la vague en cours pour chaque produit :

1. **Hash du fichier** — Le fichier d'enchères du produit est hashé (intégrité / preuve).
2. **Détermination du vainqueur** — Le montant le plus élevé l'emporte. En cas d'**égalité de montant au même timestamp**, un **tirage au sort** départage les ex-æquo.
3. **Construction de l'objet résultat** — Un objet Rust contenant l'adresse (`wallet`) du vainqueur et le montant gagnant est produit.
4. **Ancrage blockchain** — Le hash du fichier, le vainqueur, le timestamp et le montant sont envoyés sur la blockchain du projet.
5. **Nouveau fichier** — Un nouveau fichier d'enchères est ouvert pour la vague suivante.

---

### 4. Diffusion des vainqueurs — Fenêtre de 10 s (HTTP)

Pendant les **10 secondes** qui suivent la clôture, le serveur expose les résultats (vainqueur + montant par produit) via un **endpoint HTTP classique** (pas de SSE).

> Le front-end est programmé pour effectuer **un seul appel HTTP à un instant aléatoire** dans cette fenêtre de 10 s, ce qui **étale la charge** des requêtes de consultation et évite un pic synchrone.

---

### 5. Consultation des enchères — `GET /encheres/{produit}`

Un endpoint permet d'accéder au **contenu des fichiers d'enchères** (historique des vagues) pour un produit donné. Cela offre une transparence totale sur le déroulement des enchères.

---

## Résumé des cycles temporels

| Fréquence | Action                                                            |
|-----------|-------------------------------------------------------------------|
| En continu | Réception des enchères → insertion HashMap                       |
| 100 ms    | Flush HashMap → fichiers (parallélisé) + confirmation SSE         |
| 10 s      | Hash fichier, vainqueur, blockchain, nouveau fichier, diffusion   |

---

## Stack technique

- **Langage** : Rust
- **Concurrence** : `tokio` (async runtime) — HashMap protégée par `Arc<RwLock<…>>` ou structure lock-free
- **SSE** : Server-Sent Events pour les confirmations d'enregistrement des enchères uniquement
- **Stockage** : Fichiers d'enchères sur disque (un fichier par vague par produit)
- **Blockchain** : Ancrage des hashs et résultats pour garantir l'intégrité
- **Parallélisme flush** : Sous-tâches async (ou `rayon`) pour traiter tous les produits simultanément

---

## Synchronisation front / back

Le backend **ne démarre qu'à la minute pile** (ex. : `16:51:00.000`). Ce point de départ connu permet au front-end de se caler sur le même référentiel temporel : en connaissant le timestamp de lancement, le front peut déduire à tout instant dans quelle phase de l'algorithme se trouve le backend (réception, flush, clôture de vague, diffusion des vainqueurs) et adapter ses appels en conséquence.

**Gestion de la surcharge :** si le backend met plus de temps que prévu à terminer une tâche (flush ou clôture de vague), il renvoie une **erreur de surcharge** aux clients. Le système attend alors que le processus en cours se termine, puis **relance le pipeline à l'étape 1** (réception) en se recalant sur la **prochaine minute pile**. Cela garantit que le front et le back restent toujours synchronisés sur une base temporelle prévisible, même après un incident de charge.
