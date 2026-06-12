// Contrats HTTP/SSE du back Rust (cf. back-rust/src/models.rs & handlers.rs).

/** Enchère estampillée renvoyée par `GET /encheres/{produit}`. */
export interface EntreeEnchere {
  seq: number
  timestamp: string
  wallet: string
  produit: number
  montant: number
}

/** Vainqueur d'une vague, renvoyé par `GET /gagnants`. */
export interface Winner {
  produit: number
  wallet: string
  montant: number
  timestamp: string
}

/** Réponse 202 de `POST /encherir`. */
export interface BidAccepted {
  status: string
  timestamp: string
}

/** Référentiel temporel renvoyé par `GET /status`. */
export interface ServerStatus {
  started_at: string
  now: string
  uptime_seconds: number
}

/** Corps attendu par `POST /encherir`. */
export interface BidPayload {
  wallet: string
  produit: number
  montant: number
}

/** Évènement poussé sur `GET /sse?wallet=...`. */
export type BidEvent =
  | { type: 'received'; produit: number; montant: number; timestamp: string }
  | { type: 'flushed'; produit: number; montant: number; seq: number; wave: number }
