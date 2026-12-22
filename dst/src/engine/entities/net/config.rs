//! Unidirectional link impairment configuration.

/// Bitrate unit multiplier from Mbps to bits per second.
pub const MBPS_TO_BPS: f64 = 1_000_000.0;

/// Unidirectional impairment profile for a host or viewer link.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Link {
    /// Drops every packet on this link (and at the endpoint receive socket).
    pub blackout: bool,
    /// Optional IP datagram MTU limit in bytes (payload + 28-byte IPv4/UDP header).
    pub mtu: Option<usize>,
    /// Shaper, AQM, or policer applied to queued traffic.
    pub rate: RateLimit,
    /// Packet loss model.
    pub loss: Loss,
    /// Constant one-way propagation delay in milliseconds.
    pub base_delay_ms: f64,
    /// Additive per-packet jitter model.
    pub jitter: Jitter,
    /// Probability (clamped to `[0.0, 0.5]`) of 8–25 ms extra reordering delay.
    pub reorder_prob: f64,
    /// Probability (clamped to `[0.0, 0.2]`) of emitting a duplicate copy with 0.5–15 ms extra delay.
    pub dup_prob: f64,
}

impl Link {
    /// Creates an unimpaired link configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enables or disables a link blackout.
    pub fn blackout(mut self, enabled: bool) -> Self {
        self.blackout = enabled;
        self
    }

    /// Sets the IP datagram MTU ceiling in bytes.
    pub fn mtu(mut self, mtu: usize) -> Self {
        self.mtu = Some(mtu);
        self
    }

    /// Configures a FIFO tail-drop shaper queue.
    pub fn shaper(mut self, mbps: f64, max_queue_ms: f64) -> Self {
        self.rate = RateLimit::shaper(mbps, max_queue_ms);
        self
    }

    /// Configures a linear RED AQM shaper queue.
    pub fn aqm(mut self, mbps: f64, soft_ms: f64, max_ms: f64) -> Self {
        self.rate = RateLimit::aqm(mbps, soft_ms, max_ms);
        self
    }

    /// Configures a token-bucket policer.
    pub fn policer(mut self, mbps: f64, burst_bytes: usize) -> Self {
        self.rate = RateLimit::policer(mbps, burst_bytes);
        self
    }

    /// Sets the constant base one-way delay in milliseconds.
    pub fn delay(mut self, base_ms: f64) -> Self {
        self.base_delay_ms = base_ms.max(0.0);
        self
    }

    /// Sets uniform additive jitter in `[0, max_ms]` on top of `base_ms`.
    pub fn delay_uniform(mut self, base_ms: f64, max_ms: f64) -> Self {
        self.base_delay_ms = base_ms.max(0.0);
        self.jitter = if max_ms > 0.0 {
            Jitter::Uniform { max_ms }
        } else {
            Jitter::None
        };
        self
    }

    /// Sets log-normal additive jitter with `median_ms` and log-space spread `sigma`.
    pub fn delay_lognormal(mut self, base_ms: f64, median_ms: f64, sigma: f64) -> Self {
        self.base_delay_ms = base_ms.max(0.0);
        self.jitter = if median_ms > 0.0 {
            if sigma <= 0.0 {
                Jitter::Uniform { max_ms: median_ms }
            } else {
                Jitter::LogNormal { median_ms, sigma }
            }
        } else {
            Jitter::None
        };
        self
    }

    /// Configures packet loss with stationary `rate` and mean burst length `mean_len`.
    pub fn burst_loss(mut self, rate: f64, mean_len: f64) -> Self {
        let clamped = rate.clamp(0.0, 1.0);
        self.loss = if clamped <= 0.0 {
            Loss::None
        } else if mean_len <= 1.0 {
            Loss::Bernoulli(clamped)
        } else {
            Loss::Burst {
                rate: clamped,
                mean_len: mean_len.max(1.0),
            }
        };
        self
    }

    /// Sets packet reordering probability, clamped to `[0.0, 0.5]`.
    pub fn reorder(mut self, prob: f64) -> Self {
        self.reorder_prob = prob.clamp(0.0, 0.5);
        self
    }

    /// Sets packet duplication probability, clamped to `[0.0, 0.2]`.
    pub fn dup(mut self, prob: f64) -> Self {
        self.dup_prob = prob.clamp(0.0, 0.2);
        self
    }
}

/// Bandwidth and queuing regime for a [`Link`].
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum RateLimit {
    /// Infinite capacity with zero queuing delay.
    #[default]
    Unlimited,
    /// FIFO queue (`soft_ms == max_ms`) or linear RED AQM (`soft_ms < max_ms`).
    Queue {
        /// Link transmission rate in Mbps.
        mbps: f64,
        /// Backlog threshold in milliseconds where RED early drops begin.
        soft_ms: f64,
        /// Hard backlog ceiling in milliseconds where packets tail-drop.
        max_ms: f64,
    },
    /// Token-bucket policer that drops excess packets immediately with 0 ms delay.
    Policer {
        /// Token refill rate in Mbps.
        mbps: f64,
        /// Maximum burst allowance in bytes.
        burst_bytes: f64,
    },
}

impl RateLimit {
    /// Builds a FIFO tail-drop shaper queue.
    ///
    /// # Panics
    ///
    /// Panics if `mbps <= 0.0` or `max_queue_ms <= 0.0`.
    pub fn shaper(mbps: f64, max_queue_ms: f64) -> Self {
        assert!(mbps > 0.0 && max_queue_ms > 0.0);
        Self::Queue {
            mbps,
            soft_ms: max_queue_ms,
            max_ms: max_queue_ms,
        }
    }

    /// Builds a linear RED AQM queue.
    ///
    /// # Panics
    ///
    /// Panics if `mbps <= 0.0`, `soft_ms <= 0.0`, or `soft_ms > max_ms`.
    pub fn aqm(mbps: f64, soft_ms: f64, max_ms: f64) -> Self {
        assert!(mbps > 0.0 && soft_ms > 0.0 && soft_ms <= max_ms);
        Self::Queue {
            mbps,
            soft_ms,
            max_ms,
        }
    }

    /// Builds a token-bucket policer.
    ///
    /// # Panics
    ///
    /// Panics if `mbps <= 0.0` or `burst_bytes == 0`.
    pub fn policer(mbps: f64, burst_bytes: usize) -> Self {
        assert!(mbps > 0.0 && burst_bytes > 0);
        Self::Policer {
            mbps,
            burst_bytes: burst_bytes as f64,
        }
    }

    /// Returns the configured bandwidth cap in bps, or `None` when unlimited.
    pub fn cap_bps(&self) -> Option<f64> {
        match *self {
            Self::Unlimited => None,
            Self::Queue { mbps, .. } | Self::Policer { mbps, .. } => Some(mbps * MBPS_TO_BPS),
        }
    }
}

/// Packet loss model for a [`Link`].
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum Loss {
    /// Zero packet loss.
    #[default]
    None,
    /// Independent per-packet drop probability `p`.
    Bernoulli(f64),
    /// Two-state Gilbert-Elliott Markov burst loss.
    Burst {
        /// Stationary long-run drop rate in `[0.0, 1.0]`.
        rate: f64,
        /// Mean consecutive burst length in packets.
        mean_len: f64,
    },
}

/// Additive one-way delay jitter model for a [`Link`].
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum Jitter {
    /// Zero jitter.
    #[default]
    None,
    /// Uniform jitter in `[0, max_ms]`.
    Uniform {
        /// Maximum uniform jitter in milliseconds.
        max_ms: f64,
    },
    /// Heavy-tailed log-normal jitter capped at `12 * median_ms`.
    LogNormal {
        /// Median jitter in milliseconds.
        median_ms: f64,
        /// Log-space spread parameter.
        sigma: f64,
    },
}

#[cfg(test)]
mod tests {
    use super::{Jitter, Link, Loss};

    #[test]
    fn link_builders_normalize_bounds() {
        let link = Link::new()
            .shaper(25.0, 40.0)
            .delay_lognormal(10.0, 2.0, 0.5)
            .burst_loss(0.05, 3.0)
            .reorder(0.9);
        assert_eq!(link.reorder_prob, 0.5);
        assert!(matches!(
            link.jitter,
            Jitter::LogNormal {
                median_ms: 2.0,
                sigma: 0.5
            }
        ));
        assert!(matches!(
            link.loss,
            Loss::Burst {
                rate: 0.05,
                mean_len: 3.0
            }
        ));

        let flat = Link::new()
            .delay_lognormal(5.0, 3.0, 0.0)
            .burst_loss(0.01, 1.0);
        assert_eq!(flat.jitter, Jitter::Uniform { max_ms: 3.0 });
        assert_eq!(flat.loss, Loss::Bernoulli(0.01));
    }
}
