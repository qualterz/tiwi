//! Fixed-size O(1)-memory streaming histogram for millisecond latency and RTT samples.

/// Streaming log-linear histogram covering `0..65,536 ms` with 1 ms exact resolution
/// below 64 ms and `<= 3.125%` bin width above 64 ms.
#[derive(Debug, Clone)]
pub struct LatencyHistogram {
    bins: [u64; NUM_BINS],
    count: u64,
    min_ms: Option<u64>,
    max_ms: Option<u64>,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    /// Creates an empty histogram (`~3.1 KB`, zero heap allocations).
    pub fn new() -> Self {
        Self {
            bins: [0; NUM_BINS],
            count: 0,
            min_ms: None,
            max_ms: None,
        }
    }

    /// Records one sample in milliseconds.
    pub fn record(&mut self, ms: u64) {
        self.bins[bucket_index(ms)] += 1;
        self.count += 1;
        self.min_ms = Some(self.min_ms.map_or(ms, |m| m.min(ms)));
        self.max_ms = Some(self.max_ms.map_or(ms, |m| m.max(ms)));
    }

    /// Merges another histogram's counts and extremes into `self`.
    pub fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        for (dst, &src) in self.bins.iter_mut().zip(&other.bins) {
            *dst += src;
        }
        self.count += other.count;
        if let Some(m) = other.min_ms {
            self.min_ms = Some(self.min_ms.map_or(m, |cur| cur.min(m)));
        }
        if let Some(m) = other.max_ms {
            self.max_ms = Some(self.max_ms.map_or(m, |cur| cur.max(m)));
        }
    }

    /// Maximum observed sample, if any.
    pub fn max(&self) -> Option<u64> {
        self.max_ms
    }

    /// Estimates the value at quantile `p` (`0.0..=1.0`), clamped to observed `[min, max]`.
    pub fn percentile(&self, p: f64) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        let target_rank = ((self.count - 1) as f64 * p.clamp(0.0, 1.0)).round() as u64;
        let mut cumulative = 0u64;
        for (idx, &bin_count) in self.bins.iter().enumerate() {
            if bin_count == 0 {
                continue;
            }
            if cumulative + bin_count > target_rank {
                let est = bucket_midpoint(idx);
                let lo = self.min_ms.unwrap_or(est);
                let hi = self.max_ms.unwrap_or(est);
                return Some(est.clamp(lo, hi));
            }
            cumulative += bin_count;
        }
        self.max_ms
    }
}

#[cfg(test)]
impl LatencyHistogram {
    /// Total number of recorded samples.
    fn count(&self) -> u64 {
        self.count
    }

    /// Minimum observed sample, if any.
    fn min(&self) -> Option<u64> {
        self.min_ms
    }
}

const EXACT_BINS: usize = 64;
const SUB_BINS: usize = 32; // 2^5 subdivisions per power-of-two octave
const SUB_SHIFT: u32 = 5;
const MIN_OCTAVE: u32 = 6; // 2^6 = 64
const MAX_OCTAVE: u32 = 16; // covers up to 2^16 = 65,536 ms
const OCTAVES: usize = (MAX_OCTAVE - MIN_OCTAVE) as usize;
const OVERFLOW_BIN: usize = EXACT_BINS + OCTAVES * SUB_BINS;
const NUM_BINS: usize = OVERFLOW_BIN + 1;

fn bucket_index(ms: u64) -> usize {
    if ms < EXACT_BINS as u64 {
        return ms as usize;
    }
    let bit = 63 - ms.leading_zeros();
    if bit >= MAX_OCTAVE {
        return OVERFLOW_BIN;
    }
    let octave = (bit - MIN_OCTAVE) as usize;
    let sub = ((ms >> (bit - SUB_SHIFT)) & ((SUB_BINS - 1) as u64)) as usize;
    EXACT_BINS + octave * SUB_BINS + sub
}

fn bucket_midpoint(idx: usize) -> u64 {
    if idx < EXACT_BINS {
        return idx as u64;
    }
    if idx >= OVERFLOW_BIN {
        return 1 << MAX_OCTAVE;
    }
    let rel = idx - EXACT_BINS;
    let octave = (rel / SUB_BINS) as u32;
    let sub = (rel % SUB_BINS) as u64;
    let bit = MIN_OCTAVE + octave;
    let step = 1u64 << (bit - SUB_SHIFT);
    let base = 1u64 << bit;
    base + sub * step + step / 2
}

#[cfg(test)]
mod tests {
    use super::LatencyHistogram;

    #[test]
    fn histogram_tracks_exact_small_and_bounded_large_percentiles() {
        let mut h = LatencyHistogram::new();
        assert_eq!(h.percentile(0.95), None);

        for ms in 1..=1_000u64 {
            h.record(ms);
        }
        assert_eq!(h.count(), 1_000);
        assert_eq!(h.min(), Some(1));
        assert_eq!(h.max(), Some(1_000));

        let p50 = h.percentile(0.50).expect("p50");
        let p95 = h.percentile(0.95).expect("p95");
        assert!((480..=520).contains(&p50), "p50={p50}");
        assert!((920..=980).contains(&p95), "p95={p95}");
    }

    #[test]
    fn histogram_merge_combines_counts_and_bounds() {
        let mut a = LatencyHistogram::new();
        let mut b = LatencyHistogram::new();
        a.record(5);
        a.record(10);
        b.record(500);
        a.merge(&b);

        assert_eq!(a.count(), 3);
        assert_eq!(a.min(), Some(5));
        assert_eq!(a.max(), Some(500));
    }
}
