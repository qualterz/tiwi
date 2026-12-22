//! Logical simulation clock measured in integer microseconds since run start.

use std::cell::Cell;
use std::fmt;
use std::ops::{Add, Sub};
use std::time::{Duration, Instant};

thread_local! {
    static RUN_EPOCH: Cell<Instant> = Cell::new(Instant::now());
    static CURRENT_SIM_US: Cell<u64> = const { Cell::new(0) };
}

/// Monotonic simulated timestamp stored as microseconds since [`SimTime::ZERO`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SimTime(u64);

impl SimTime {
    /// Start of a simulation run (`0 us`).
    pub const ZERO: Self = Self(0);

    /// Creates a timestamp from raw microseconds.
    pub const fn from_micros(us: u64) -> Self {
        Self(us)
    }

    /// Creates a timestamp from milliseconds (saturating at `u64::MAX` microseconds).
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms.saturating_mul(1_000))
    }

    /// Creates a timestamp from whole seconds (saturating at `u64::MAX` microseconds).
    pub const fn from_secs(secs: u64) -> Self {
        Self(secs.saturating_mul(1_000_000))
    }

    /// Converts a [`Duration`] into a [`SimTime`] (saturating at `u64::MAX` microseconds).
    pub fn from_duration(duration: Duration) -> Self {
        Self(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX))
    }

    /// Returns the timestamp as integer microseconds.
    pub const fn as_micros(self) -> u64 {
        self.0
    }

    /// Returns the timestamp truncated to whole milliseconds.
    pub const fn as_millis(self) -> u64 {
        self.0 / 1_000
    }

    /// Returns the timestamp in floating-point seconds.
    pub fn as_secs_f64(self) -> f64 {
        self.0 as f64 / 1_000_000.0
    }

    /// Converts this timestamp into a [`Duration`] since [`SimTime::ZERO`].
    pub const fn to_duration(self) -> Duration {
        Duration::from_micros(self.0)
    }

    /// Advances the timestamp by `us` microseconds, saturating on overflow.
    pub const fn saturating_add_micros(self, us: u64) -> Self {
        Self(self.0.saturating_add(us))
    }

    /// Rewinds the timestamp by `us` microseconds, saturating at [`SimTime::ZERO`].
    pub const fn saturating_sub_micros(self, us: u64) -> Self {
        Self(self.0.saturating_sub(us))
    }

    /// Advances the timestamp by `duration`, saturating on overflow.
    pub fn saturating_add_duration(self, duration: Duration) -> Self {
        let delta = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        Self(self.0.saturating_add(delta))
    }

    /// Returns the elapsed [`Duration`] from `earlier` to `self`, or zero if `earlier > self`.
    pub const fn elapsed_since(self, earlier: Self) -> Duration {
        Duration::from_micros(self.elapsed_micros(earlier))
    }

    /// Returns the elapsed microseconds from `earlier` to `self`, or zero if `earlier > self`.
    pub const fn elapsed_micros(self, earlier: Self) -> u64 {
        self.0.saturating_sub(earlier.0)
    }

    /// Re-anchors the calling thread's synthetic [`Instant`] origin to `Instant::now()`.
    ///
    /// Called at the start of each simulation run so dependencies that read
    /// `Instant::now()` during setup (notably `sctp-proto::Endpoint::connect`) see
    /// `SimTime::ZERO` aligned with the current wall clock even across sequential runs.
    pub(in crate::engine) fn reset_run_epoch() {
        RUN_EPOCH.with(|cell| cell.set(Instant::now()));
    }

    /// Maps this logical time onto the thread's synthetic `Instant` timeline expected
    /// by `tiwi-daemon` and `str0m`.
    pub(in crate::engine) fn to_instant(self) -> Instant {
        epoch_instant() + self.to_duration()
    }

    /// Converts an `Instant` returned by `tiwi-daemon` or `str0m` back into logical time,
    /// clamping timestamps before the simulation epoch to [`SimTime::ZERO`].
    pub(in crate::engine) fn from_instant(instant: Instant) -> Self {
        Self::from_duration(instant.saturating_duration_since(epoch_instant()))
    }
}

impl Add<Duration> for SimTime {
    type Output = Self;

    fn add(self, rhs: Duration) -> Self::Output {
        self.saturating_add_duration(rhs)
    }
}

impl Sub<SimTime> for SimTime {
    type Output = Duration;

    fn sub(self, rhs: SimTime) -> Self::Output {
        self.elapsed_since(rhs)
    }
}

impl fmt::Display for SimTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}us", self.0)
    }
}

/// Returns the active thread's virtual simulation elapsed time.
pub fn current_sim_time() -> Duration {
    Duration::from_micros(CURRENT_SIM_US.with(Cell::get))
}

pub(crate) fn set_current_sim_time(now: SimTime) {
    CURRENT_SIM_US.with(|c| c.set(now.as_micros()));
}

fn epoch_instant() -> Instant {
    RUN_EPOCH.with(Cell::get)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::SimTime;

    #[test]
    fn constructs_and_converts_units() {
        assert_eq!(SimTime::ZERO.as_micros(), 0);
        assert_eq!(SimTime::from_micros(42_500).as_millis(), 42);
        assert_eq!(SimTime::from_millis(15).as_micros(), 15_000);
        assert_eq!(SimTime::from_secs(2).to_duration(), Duration::from_secs(2));
        assert_eq!(SimTime::from_secs(3).as_secs_f64(), 3.0);
        assert_eq!(
            SimTime::from_duration(Duration::from_millis(250)).as_micros(),
            250_000
        );
    }

    #[test]
    fn saturating_arithmetic_and_elapsed() {
        let t1 = SimTime::from_secs(10);
        let t2 = t1 + Duration::from_millis(500);
        assert_eq!(t2 - t1, Duration::from_millis(500));
        assert_eq!(t1 - t2, Duration::ZERO);
        assert_eq!(t1.elapsed_micros(t2), 0);
        assert_eq!(t2.elapsed_micros(t1), 500_000);
        assert_eq!(t1.saturating_sub_micros(20_000_000), SimTime::ZERO);
        assert_eq!(
            SimTime::from_micros(u64::MAX - 5).saturating_add_micros(100),
            SimTime::from_micros(u64::MAX)
        );
    }

    #[test]
    fn instant_round_trip_is_monotonic() {
        let t = SimTime::from_secs(3600);
        let inst = t.to_instant();
        assert_eq!(SimTime::from_instant(inst), t);

        let before_epoch = SimTime::ZERO
            .to_instant()
            .checked_sub(Duration::from_secs(1));
        if let Some(earlier) = before_epoch {
            assert_eq!(SimTime::from_instant(earlier), SimTime::ZERO);
        }
    }
}
