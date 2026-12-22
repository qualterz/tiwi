use std::cell::RefCell;

use super::{Net, WouldBlockCounters};

/// Borrowed read-only handle over the [`RefCell<Net>`] medium, borrowing per read.
#[derive(Clone, Copy)]
pub struct NetView<'a> {
    net: &'a RefCell<Net>,
}

impl<'a> NetView<'a> {
    /// Creates a read view over `net`.
    pub(crate) fn new(net: &'a RefCell<Net>) -> Self {
        Self { net }
    }
}

impl NetView<'_> {
    /// Returns total payload bytes injected into the host uplink.
    pub fn host_tx_bytes_total(&self) -> u64 {
        self.net.borrow().host_tx_bytes_total
    }

    /// Returns total packets injected into the host uplink.
    pub fn host_tx_pkts_total(&self) -> u64 {
        self.net.borrow().host_tx_pkts_total
    }

    /// Returns the configured host uplink rate limit in bits per second, if capped.
    pub fn host_uplink_cap_bps(&self) -> Option<f64> {
        self.net.borrow().host_uplink.cfg.rate.cap_bps()
    }

    /// Returns the instantaneous host uplink shaper queue delay in microseconds.
    pub fn host_uplink_queue_delay_us(&self) -> u64 {
        let net = self.net.borrow();
        net.host_uplink.queue_delay_us(net.now)
    }

    /// Returns the peak host uplink queue delay observed across the run.
    pub fn host_uplink_peak_queue_delay_us(&self) -> u64 {
        let net = self.net.borrow();
        net.host_uplink.peek_peak_queue_delay_us(net.now)
    }

    /// Returns whether host uplink blackout is currently active.
    pub fn host_blackout(&self) -> bool {
        self.net.borrow().host_uplink.cfg.blackout
    }

    /// Returns the configured host UDP `WouldBlock` probability (`0.0..=1.0`).
    pub fn host_would_block_prob(&self) -> f64 {
        self.net.borrow().host_would_block_prob
    }

    /// Returns the configured host UDP non-`WouldBlock` send-error probability (`0.0..=1.0`).
    pub fn host_send_error_prob(&self) -> f64 {
        self.net.borrow().host_send_error_prob
    }

    /// Returns the configured host UDP non-`WouldBlock` recv-error probability (`0.0..=1.0`).
    pub fn host_recv_error_prob(&self) -> f64 {
        self.net.borrow().host_recv_error_prob
    }

    /// Returns cumulative host `WouldBlock` rejection counters.
    pub fn would_block(&self) -> WouldBlockCounters {
        self.net.borrow().would_block
    }

    /// Returns cumulative host non-`WouldBlock` `send_to` error counters.
    pub fn send_errors(&self) -> WouldBlockCounters {
        self.net.borrow().send_errors
    }

    /// Returns cumulative host non-`WouldBlock` `recv_from` error count.
    pub fn recv_errors(&self) -> u64 {
        self.net.borrow().recv_errors
    }

    /// Returns the count of live in-flight packets held by the network pool.
    pub fn in_flight_pkts(&self) -> usize {
        self.net.borrow().in_flight_pkts()
    }
}
