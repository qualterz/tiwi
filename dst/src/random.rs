//! Deterministic RNG stream splitting and declarative statistical distributions.
//!
//! Every random draw in a simulation comes from an explicit `(Seed, StreamId)` pair.
//! Streams are derived via SplitMix64 mixing into independent [`StdRng`] instances so
//! tweaking one model or adding a viewer never perturbs any other component's sequence.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

/// Root seed for a single simulation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Seed(pub u64);

impl Seed {
    /// Derives a collision-resistant 64-bit sub-seed for `stream` with zero heap
    /// allocations.
    pub const fn raw(self, stream: StreamId) -> u64 {
        let (tag, sub_id) = stream.key();
        let h = splitmix64(self.0 ^ 0x9e37_79b9_7f4a_7c15);
        let h = splitmix64(h ^ tag);
        splitmix64(h ^ sub_id)
    }

    /// Derives a collision-resistant 64-bit sub-seed from an arbitrary string label.
    pub const fn raw_named(self, name: &str) -> u64 {
        let hash = fnv1a_64(name.as_bytes());
        let h = splitmix64(self.0 ^ 0x9e37_79b9_7f4a_7c15);
        let h = splitmix64(h ^ 100);
        splitmix64(h ^ hash)
    }

    /// Creates an initialized [`StdRng`] isolated to `stream`.
    pub fn rng(self, stream: StreamId) -> StdRng {
        StdRng::seed_from_u64(self.raw(stream))
    }

    /// Creates an initialized [`StdRng`] isolated to a named caller stream.
    pub fn stream(self, name: &str) -> StdRng {
        StdRng::seed_from_u64(self.raw_named(name))
    }
}

/// Exhaustive registry of independent RNG streams owned by components of the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamId {
    /// Global thread-local `fastrand` seed used by `str0m`.
    Str0m,
    /// Video source VBR frame sizing and encoder stall generation.
    Source,
    /// Host uplink link-layer impairment RNG for media packets.
    HostUplinkMedia,
    /// Host uplink link-layer impairment RNG for control packets (STUN/DTLS/RTCP).
    HostUplinkCtrl,
    /// Host downlink link-layer impairment RNG for media packets.
    HostDownlinkMedia,
    /// Host downlink link-layer impairment RNG for control packets.
    HostDownlinkCtrl,
    /// Host transport `WouldBlock` RNG for media packets.
    HostWouldBlockMedia,
    /// Host transport `WouldBlock` RNG for control packets.
    HostWouldBlockCtrl,
    /// Host transport non-`WouldBlock` send-error RNG for media packets.
    HostSendErrorMedia,
    /// Host transport non-`WouldBlock` send-error RNG for control packets.
    HostSendErrorCtrl,
    /// Host transport non-`WouldBlock` recv-error RNG.
    HostRecvError,
    /// Per-viewer downlink impairment RNG for media packets, keyed by slot index.
    ViewerDownlinkMedia(u32),
    /// Per-viewer downlink impairment RNG for control packets, keyed by slot index.
    ViewerDownlinkCtrl(u32),
    /// Per-viewer uplink impairment RNG for media packets, keyed by slot index.
    ViewerUplinkMedia(u32),
    /// Per-viewer uplink impairment RNG for control packets, keyed by slot index.
    ViewerUplinkCtrl(u32),
}

impl StreamId {
    const fn key(self) -> (u64, u64) {
        match self {
            Self::Str0m => (1, 0),
            Self::Source => (3, 0),
            Self::HostUplinkMedia => (11, 0),
            Self::HostUplinkCtrl => (12, 0),
            Self::HostDownlinkMedia => (13, 0),
            Self::HostDownlinkCtrl => (14, 0),
            Self::HostWouldBlockMedia => (15, 0),
            Self::HostWouldBlockCtrl => (16, 0),
            Self::HostSendErrorMedia => (21, 0),
            Self::HostSendErrorCtrl => (22, 0),
            Self::HostRecvError => (23, 0),
            Self::ViewerDownlinkMedia(slot) => (17, slot as u64),
            Self::ViewerDownlinkCtrl(slot) => (18, slot as u64),
            Self::ViewerUplinkMedia(slot) => (19, slot as u64),
            Self::ViewerUplinkCtrl(slot) => (20, slot as u64),
        }
    }
}

/// Uniform continuous range `[min, max)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Range {
    /// Inclusive lower bound.
    pub min: f64,
    /// Exclusive upper bound.
    pub max: f64,
}

impl Range {
    /// Constructs a continuous range `[min, max)`.
    pub const fn new(min: f64, max: f64) -> Self {
        Self { min, max }
    }

    /// Samples uniformly from `[min, max)`, returning `min` when `min >= max` without
    /// consuming RNG state.
    pub fn sample(self, rng: &mut impl Rng) -> f64 {
        if self.min >= self.max {
            return self.min;
        }
        rng.gen_range(self.min..self.max)
    }
}

/// Uniform discrete integer range `[min, max]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsizeRange {
    /// Inclusive lower bound.
    pub min: usize,
    /// Inclusive upper bound.
    pub max: usize,
}

impl UsizeRange {
    /// Constructs an inclusive integer range `[min, max]`.
    pub const fn new(min: usize, max: usize) -> Self {
        Self { min, max }
    }

    /// Samples uniformly from `min..=max`, returning `min` when `min >= max` without
    /// consuming RNG state.
    pub fn sample(self, rng: &mut impl Rng) -> usize {
        if self.min >= self.max {
            return self.min;
        }
        rng.gen_range(self.min..=self.max)
    }
}

/// Bernoulli trial with success probability `prob` in `[0.0, 1.0]`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Chance {
    /// Success probability clamped to `[0.0, 1.0]` on sampling.
    pub prob: f64,
}

impl Chance {
    /// Constructs a Bernoulli probability.
    pub const fn new(prob: f64) -> Self {
        Self { prob }
    }

    /// Draws `true` with probability `prob` without consuming RNG state when `prob <= 0.0`
    /// or `prob >= 1.0`.
    pub fn hit(self, rng: &mut impl Rng) -> bool {
        if self.prob <= 0.0 {
            return false;
        }
        if self.prob >= 1.0 {
            return true;
        }
        rng.gen_bool(self.prob)
    }
}

/// Exponential waiting-time distribution with positive mean `mean`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Exp {
    /// Mean inter-arrival or dwell value (floored at `1e-6` when sampling).
    pub mean: f64,
}

impl Exp {
    /// Constructs an exponential distribution from its mean.
    pub const fn with_mean(mean: f64) -> Self {
        Self { mean }
    }

    /// Draws one sample in the same unit as `mean`.
    ///
    /// Uniform `u` is clamped below to `1e-12` so `ln(u)` is always finite.
    pub fn sample(self, rng: &mut impl Rng) -> f64 {
        let u = rng.gen_range(1e-12_f64..1.0_f64);
        -self.mean.max(1e-6) * u.ln()
    }
}

/// Log-normal distribution parameterized by `median` and log-space spread `sigma`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LogNormal {
    /// Median value when `sigma > 0.0`, or exact constant when `sigma <= 0.0`.
    pub median: f64,
    /// Standard deviation of the underlying normal exponent.
    pub sigma: f64,
}

impl LogNormal {
    /// Constructs a log-normal distribution with the given `median` and `sigma`.
    pub const fn new(median: f64, sigma: f64) -> Self {
        Self { median, sigma }
    }

    /// Draws `median * exp(sigma * Z)` floored at `0.0`.
    ///
    /// When `sigma <= 0.0`, returns `median.max(0.0)` without drawing from `rng`.
    pub fn sample(self, rng: &mut impl Rng) -> f64 {
        if self.sigma <= 0.0 {
            return self.median.max(0.0);
        }
        let z = standard_normal(rng);
        (self.median * (self.sigma * z).exp()).max(0.0)
    }

    /// Draws `median * exp(sigma * Z - 0.5 * sigma^2)` so the expected mean equals `median`.
    ///
    /// When `sigma <= 0.0`, returns `median.max(0.0)` without drawing from `rng`.
    pub fn sample_centered(self, rng: &mut impl Rng) -> f64 {
        if self.sigma <= 0.0 {
            return self.median.max(0.0);
        }
        let z = standard_normal(rng);
        let shift = 0.5 * self.sigma * self.sigma;
        (self.median * (self.sigma * z - shift).exp()).max(0.0)
    }
}

/// Const-backed categorical distribution over `(value, weight)` pairs.
#[derive(Debug, Clone, Copy)]
pub struct Weighted<T: 'static> {
    /// Non-empty `(item, positive_weight)` slice.
    pub items: &'static [(T, u32)],
}

impl<T: Copy + 'static> Weighted<T> {
    /// Wraps a static `(item, weight)` slice for zero-allocation weighted sampling.
    pub const fn new(items: &'static [(T, u32)]) -> Self {
        Self { items }
    }

    /// Selects an item proportionally to its `u32` weight.
    ///
    /// # Panics
    ///
    /// Panics if `items` is empty or the sum of weights is zero.
    pub fn pick(self, rng: &mut impl Rng) -> T {
        let total: u64 = self.items.iter().map(|&(_, w)| u64::from(w)).sum();
        assert!(total > 0, "Weighted::pick requires positive total weight");
        let (last, rest) = self
            .items
            .split_last()
            .expect("positive total weight implies non-empty items");
        let mut cursor = rng.gen_range(0..total);
        for &(item, weight) in rest {
            let w = u64::from(weight);
            if cursor < w {
                return item;
            }
            cursor -= w;
        }
        last.0
    }
}

pub(crate) const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

const fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
        i += 1;
    }
    hash
}

fn standard_normal(rng: &mut impl Rng) -> f64 {
    let u1 = rng.gen_range(1e-12_f64..1.0_f64);
    let u2 = rng.gen_range(0.0_f64..1.0_f64);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

#[cfg(test)]
mod tests {
    use rand::RngCore;

    use super::{Chance, Exp, LogNormal, Range, Seed, StreamId, UsizeRange, Weighted};

    #[test]
    fn seed_streams_are_deterministic_and_isolated() {
        let seed = Seed(42);
        let a = seed.raw(StreamId::Str0m);
        let b = seed.raw(StreamId::Source);
        assert_eq!(a, seed.raw(StreamId::Str0m));
        assert_ne!(a, b);
        assert_ne!(
            seed.raw(StreamId::ViewerDownlinkMedia(0)),
            seed.raw(StreamId::ViewerDownlinkMedia(1)),
        );
        assert_eq!(seed.raw_named("nat_rebinds"), seed.raw_named("nat_rebinds"));
        assert_ne!(
            seed.raw_named("nat_rebinds"),
            seed.raw_named("uplink_faults")
        );
        assert_ne!(seed.raw_named("source"), b);

        let mut r1 = seed.rng(StreamId::Source);
        let mut r2 = seed.rng(StreamId::Source);
        assert_eq!(r1.next_u64(), r2.next_u64());
        assert_eq!(r1.next_u64(), r2.next_u64());

        let mut n1 = seed.stream("viewer_churn");
        let mut n2 = seed.stream("viewer_churn");
        assert_eq!(n1.next_u64(), n2.next_u64());
    }

    #[test]
    fn degenerate_bounds_do_not_consume_rng() {
        let seed = Seed(7);
        let mut r1 = seed.rng(StreamId::Source);
        let mut r2 = seed.rng(StreamId::Source);

        assert_eq!(Range::new(3.5, 3.5).sample(&mut r1), 3.5);
        assert_eq!(UsizeRange::new(4, 2).sample(&mut r1), 4);
        assert_eq!(LogNormal::new(12.0, 0.0).sample(&mut r1), 12.0);
        assert_eq!(LogNormal::new(12.0, -1.0).sample_centered(&mut r1), 12.0);
        assert_eq!(r1.next_u64(), r2.next_u64());
    }

    #[test]
    fn distributions_stay_in_valid_bounds() {
        let mut rng = Seed(99).rng(StreamId::Source);
        const TABLE: Weighted<&str> = Weighted::new(&[("a", 1), ("b", 3)]);

        for _ in 0..128 {
            let v = Range::new(1.0, 5.0).sample(&mut rng);
            assert!((1.0..5.0).contains(&v));

            let i = UsizeRange::new(2, 6).sample(&mut rng);
            assert!((2..=6).contains(&i));

            assert!(Chance::new(1.0).hit(&mut rng));
            assert!(!Chance::new(0.0).hit(&mut rng));

            assert!(Exp::with_mean(0.5).sample(&mut rng) > 0.0);
            assert!(LogNormal::new(100.0, 0.5).sample(&mut rng) > 0.0);
            assert!(LogNormal::new(100.0, 0.5).sample_centered(&mut rng) > 0.0);
            assert!(matches!(TABLE.pick(&mut rng), "a" | "b"));
        }
    }
}
