//! PRNG déterministe minimal, **sans dépendance externe**.
//!
//! `xorshift64*` : rapide, reproductible, et surtout il ne tire pas `getrandom`
//! (le projet est épinglé sur l'édition 2021 / rustc 1.84, cf. `Docs.md §8`).
//! Utilisé par le tie-break de la clôture (`crate::cloture`) et par le banc de
//! charge (`src/bin/loadtest.rs`).

/// Générateur `xorshift64*`. Déterministe à seed égale.
pub struct Rng(u64);

impl Rng {
    /// Crée un générateur à partir d'une graine. La graine nulle (état absorbant
    /// de xorshift) est évitée par un mélange puis un `| 1`.
    pub fn seeded(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    /// Prochain `u64` pseudo-aléatoire.
    ///
    /// Nommé `next_u64` (et non `next`) pour ne pas prêter à confusion avec
    /// `Iterator::next` — ce n'est pas un itérateur.
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Entier uniforme dans `0..bound` (0 si `bound == 0`).
    pub fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 {
            0
        } else {
            self.next_u64() % bound
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn est_deterministe_et_borne() {
        let mut a = Rng::seeded(1);
        let mut b = Rng::seeded(1);
        assert_eq!(a.next_u64(), b.next_u64());
        for _ in 0..1000 {
            assert!(a.below(10) < 10);
        }
    }

    #[test]
    fn below_zero_ne_panique_pas() {
        let mut r = Rng::seeded(42);
        assert_eq!(r.below(0), 0);
    }

    #[test]
    fn seeds_distinctes_divergent() {
        let mut a = Rng::seeded(1);
        let mut b = Rng::seeded(2);
        // Extrêmement improbable d'être égaux sur 4 tirages si les seeds diffèrent.
        let eq = (0..4).all(|_| a.next_u64() == b.next_u64());
        assert!(!eq);
    }
}
