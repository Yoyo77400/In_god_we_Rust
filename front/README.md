# In God We Rust — Front d'enchères (test)

Front **Nuxt 4** minimal pour tester le serveur d'enchères Rust (`../back-rust`).
Reprend la **base graphique du front Actify** (thème dark, tokens, fonts Ethnocentric/Inter,
layout sidebar). Ne contient **que les pages liées aux enchères**.

## Pages

| Route | Endpoint testé | Rôle |
|---|---|---|
| `/encherir` | `POST /encherir` + `GET /sse` | Placer une enchère, confirmations SSE en direct |
| `/encheres` | `GET /encheres/{produit}` | Enchères de la vague en cours pour un produit (refresh auto) |
| `/gagnants` | `GET /gagnants` | Vainqueurs des vagues clôturées |
| `/monitoring` | `GET /status` | Horloge serveur + phase du pipeline (vagues 10 s / flush 100 ms) |

Le **wallet courant** se saisit dans la barre du haut ; il sert à la fois aux enchères et
à l'abonnement SSE.

## Lancer

Le front (`:3001`) appelle le back via un proxy Nitro `/api/*` → `http://localhost:3000`
(same-origin, donc pas de CORS, et aucune modif du back).

```powershell
# 1) Back Rust (terminal A) — SKIP_MINUTE_ALIGN évite d'attendre la minute pile
cd ..\back-rust
$env:SKIP_MINUTE_ALIGN = 1 ; cargo run

# 2) Front (terminal B)
npm install
npm run dev   # http://localhost:3001
```

## Configuration

- Port front : `nuxt.config.ts` → `devServer.port` (3001 par défaut).
- Base du back : `runtimeConfig.auctionApiBase` (défaut `http://localhost:3000`),
  surchargeable par la variable d'env `NUXT_AUCTION_API_BASE`.

## Stack

Nuxt 4 · Vue 3 · Tailwind CSS v4 (`@theme` tokens) · Pinia · @nuxt/icon (Phosphor) · @nuxt/fonts.
