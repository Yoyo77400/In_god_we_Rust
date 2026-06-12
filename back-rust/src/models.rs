use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::AppError;

/// Borne de longueur du champ `wallet` accepté à la frontière HTTP.
pub const MAX_WALLET_LEN: usize = 128;
/// Montant minimal strictement positif accepté pour une enchère.
pub const MIN_MONTANT: u64 = 1;

/// Payload reçu sur `POST /encherir`.
///
/// Le `timestamp` n'est volontairement pas fourni par le client : le serveur
/// estampille l'enchère à sa réception (cf. README, « instant précis côté serveur »).
#[derive(Debug, Clone, Deserialize)]
pub struct BidRequest {
    pub wallet: String,
    pub produit: u64,
    pub montant: u64,
}

impl BidRequest {
    /// Valide les invariants métier à la frontière du système.
    ///
    /// # Erreurs
    /// [`AppError::Validation`] si `wallet` est vide ou trop long, ou si
    /// `montant` est inférieur à [`MIN_MONTANT`].
    ///
    /// # Exemple
    /// ```
    /// use in_god_we_rust::models::BidRequest;
    /// let bid = BidRequest { wallet: "tz1abc".into(), produit: 1, montant: 100 };
    /// assert!(bid.validate().is_ok());
    /// ```
    pub fn validate(&self) -> Result<(), AppError> {
        let wallet = self.wallet.trim();
        if wallet.is_empty() {
            return Err(AppError::Validation("wallet vide".into()));
        }
        if wallet.len() > MAX_WALLET_LEN {
            return Err(AppError::Validation(format!(
                "wallet trop long (max {MAX_WALLET_LEN} caractères)"
            )));
        }
        if self.montant < MIN_MONTANT {
            return Err(AppError::Validation(format!(
                "montant doit être >= {MIN_MONTANT}"
            )));
        }
        Ok(())
    }
}

/// Enchère estampillée stockée en mémoire puis flushée dans un fichier de vague.
///
/// `Deserialize` permet de relire les entrées depuis les fichiers de vague
/// (consultation et détermination du vainqueur à venir).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntreeEnchere {
    /// Numéro de séquence monotone attribué à la réception. Fait foi pour
    /// l'ordre des enchères, contrairement au `timestamp` (horloge murale, qui
    /// peut reculer). Sert d'entrée au tie-break du job de clôture.
    pub seq: u64,
    pub timestamp: DateTime<Utc>,
    pub wallet: String,
    pub produit: u64,
    pub montant: u64,
}

impl EntreeEnchere {
    /// Construit une entrée à partir d'un payload validé, de l'instant de
    /// réception et du numéro de séquence monotone.
    pub fn from_request(req: BidRequest, timestamp: DateTime<Utc>, seq: u64) -> Self {
        Self {
            seq,
            timestamp,
            wallet: req.wallet,
            produit: req.produit,
            montant: req.montant,
        }
    }
}

/// Évènement poussé sur le canal SSE d'un enchérisseur.
///
/// `Received` est émis à la réception en mémoire, `Flushed` après l'écriture
/// dans le fichier de vague. La variante de clôture viendra avec le cron 10 s.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum BidEvent {
    /// L'enchère est enregistrée en mémoire, en attente du prochain flush.
    Received {
        produit: u64,
        montant: u64,
        timestamp: DateTime<Utc>,
    },
    /// L'enchère a été écrite dans le fichier de la vague courante (post-flush).
    Flushed {
        produit: u64,
        montant: u64,
        seq: u64,
        wave: u64,
    },
}

/// Vainqueur d'une vague pour un produit, exposé sur `GET /gagnants`.
///
/// Construit par le job de clôture (hors périmètre de ce milestone) via
/// [`crate::state::AppState::record_winner`].
#[derive(Debug, Clone, Serialize)]
pub struct Winner {
    pub produit: u64,
    pub wallet: String,
    pub montant: u64,
    pub timestamp: DateTime<Utc>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bid(wallet: &str, montant: u64) -> BidRequest {
        BidRequest {
            wallet: wallet.into(),
            produit: 1,
            montant,
        }
    }

    #[test]
    fn accepte_une_enchere_valide() {
        assert!(bid("tz1abc", 100).validate().is_ok());
    }

    #[test]
    fn rejette_un_montant_nul() {
        assert!(bid("tz1abc", 0).validate().is_err());
    }

    #[test]
    fn rejette_un_wallet_vide() {
        assert!(bid("   ", 100).validate().is_err());
    }

    #[test]
    fn rejette_un_wallet_trop_long() {
        let long = "a".repeat(MAX_WALLET_LEN + 1);
        assert!(bid(&long, 100).validate().is_err());
    }
}
