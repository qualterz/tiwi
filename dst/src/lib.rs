//! Narrow, callback-driven discrete-event deterministic simulation harness for `tiwi-daemon`.

pub mod assertions;
pub mod engine;
pub mod generator;
pub mod harness;
pub(crate) mod histogram;
pub mod log;
pub mod random;
pub mod trace;

pub use engine::{EncoderProfile, Engine, EventKind, Next, SimEvent, SimTime, ViewerView, World};
pub use generator::{RecoveryProbe, generate};
pub use harness::{
    FailureKind, RunConfig, RunFailure, RunSummary, Simulation, report::ViewerReport,
};
pub use log::{LogLevel, run_with_virtual_logger};
pub use random::Seed;
pub use trace::{COMMIT, ParquetWriter, TraceSummary, generate_run_id};
