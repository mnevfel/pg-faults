//! A small seedable generator for reproducible fault choices.
//!
//! SplitMix64 (Steele, Lea and Flood): one `u64` of state, a fixed odd
//! increment and a bit mixer. It is not meant for anything but picking which
//! message a probabilistic rule hits and how long a jittered delay lasts: the
//! point is that the same seed and the same traffic give the same faults, on
//! every platform and every release of this crate.

const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;

/// A seedable generator. Two generators with the same seed give the same
/// sequence.
#[derive(Debug, Clone)]
pub(crate) struct Rng {
    state: u64,
}

impl Rng {
    pub(crate) fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// The generator of one connection: a function of the proxy's seed and the
    /// connection's number, so connections do not share a stream and the
    /// outcome does not depend on which connection happens to run first.
    pub(crate) fn for_connection(seed: u64, connection: u64) -> Self {
        // Run the pair through the mixer to get a fresh seed. Offsetting one
        // stream by the connection number instead would make the streams
        // overlap, each a shifted copy of the next.
        let mut mixer = Self::new(seed ^ connection.wrapping_mul(0xD6E8_FEB8_6659_FD93));
        Self::new(mixer.next_u64())
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GAMMA);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// True with probability `p`. Always consumes exactly one value, so the
    /// position in the sequence does not depend on `p`.
    pub(crate) fn chance(&mut self, p: f64) -> bool {
        // The top 53 bits make a uniform f64 in [0, 1).
        let unit = (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64;
        unit < p
    }

    /// A value in `lo..=hi`, without modulo bias. Always consumes at least
    /// one value.
    pub(crate) fn range_inclusive(&mut self, lo: u64, hi: u64) -> u64 {
        debug_assert!(lo <= hi);
        let span = hi.wrapping_sub(lo).wrapping_add(1);
        if span == 0 {
            // The whole u64 range.
            return self.next_u64();
        }
        // Lemire's multiply-and-reject: the high half of x * span is uniform
        // once the few values of x that would favour small results are skipped.
        let mut m = u128::from(self.next_u64()) * u128::from(span);
        if (m as u64) < span {
            let threshold = span.wrapping_neg() % span;
            while (m as u64) < threshold {
                m = u128::from(self.next_u64()) * u128::from(span);
            }
        }
        lo + (m >> 64) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Reference values of SplitMix64 for seed 0 and seed 1234567, from the
    // published algorithm (computed independently of this file).
    #[test]
    fn matches_the_published_sequence() {
        let mut r = Rng::new(0);
        assert_eq!(r.next_u64(), 0xE220_A839_7B1D_CDAF);
        assert_eq!(r.next_u64(), 0x6E78_9E6A_A1B9_65F4);
        assert_eq!(r.next_u64(), 0x06C4_5D18_8009_454F);
        let mut r = Rng::new(1_234_567);
        assert_eq!(r.next_u64(), 6_457_827_717_110_365_317);
        assert_eq!(r.next_u64(), 3_203_168_211_198_807_973);
    }

    #[test]
    fn the_same_seed_gives_the_same_sequence_and_another_seed_does_not() {
        let a: Vec<u64> = {
            let mut r = Rng::new(42);
            (0..16).map(|_| r.next_u64()).collect()
        };
        let b: Vec<u64> = {
            let mut r = Rng::new(42);
            (0..16).map(|_| r.next_u64()).collect()
        };
        let c: Vec<u64> = {
            let mut r = Rng::new(43);
            (0..16).map(|_| r.next_u64()).collect()
        };
        assert_eq!(a, b);
        assert_ne!(a, c);
    }

    #[test]
    fn connections_get_their_own_stable_streams() {
        let first = |seed, conn| Rng::for_connection(seed, conn).next_u64();
        assert_eq!(first(7, 1), first(7, 1));
        assert_ne!(first(7, 1), first(7, 2));
        assert_ne!(first(7, 1), first(8, 1));
        // Not just a shifted copy of the base stream.
        let mut base = Rng::new(7);
        let early: Vec<u64> = (0..8).map(|_| base.next_u64()).collect();
        let mut conn = Rng::for_connection(7, 1);
        assert!(early.iter().all(|v| *v != conn.next_u64()));
    }

    #[test]
    fn chance_hits_its_extremes_and_roughly_its_rate() {
        let mut r = Rng::new(1);
        assert!((0..1000).all(|_| !r.chance(0.0)));
        assert!((0..1000).all(|_| r.chance(1.0)));
        let hits = (0..10_000).filter(|_| r.chance(0.25)).count();
        assert!((2_200..2_800).contains(&hits), "hits: {hits}");
    }

    #[test]
    fn chance_consumes_one_value_whatever_p_is() {
        let mut a = Rng::new(9);
        let mut b = Rng::new(9);
        a.chance(0.0);
        b.chance(1.0);
        assert_eq!(a.next_u64(), b.next_u64());
    }

    #[test]
    fn range_stays_inside_and_reaches_every_value() {
        let mut r = Rng::new(3);
        let mut seen = [false; 6];
        for _ in 0..500 {
            let v = r.range_inclusive(10, 15);
            assert!((10..=15).contains(&v));
            seen[(v - 10) as usize] = true;
        }
        assert!(seen.iter().all(|s| *s));
        assert_eq!(r.range_inclusive(5, 5), 5);
        // The whole u64 range does not overflow the span.
        let _ = r.range_inclusive(0, u64::MAX);
    }

    #[test]
    fn range_is_roughly_uniform() {
        let mut r = Rng::new(11);
        let mut counts = [0u32; 3];
        for _ in 0..30_000 {
            counts[r.range_inclusive(0, 2) as usize] += 1;
        }
        assert!(
            counts.iter().all(|c| (9_500..10_500).contains(c)),
            "{counts:?}"
        );
    }
}
