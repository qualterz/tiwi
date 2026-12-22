//! Virtual-clock `tracing::Subscriber` emitting deterministic timestamps to stderr.

use std::fmt::{self, Write as _};
use std::io::{self, Write as _};
use std::sync::Once;

use clap::ValueEnum;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

use crate::engine::current_sim_time;

static INIT_FALLBACK: Once = Once::new();

/// Log verbosity filter corresponding to `--log-level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[repr(usize)]
pub enum LogLevel {
    /// Suppress all `tracing` events.
    Off = 0,
    /// Only errors.
    Error = 1,
    /// Warnings and errors.
    #[value(alias = "warning")]
    Warn = 2,
    /// Info, warnings, and errors.
    Info = 3,
    /// Debug and above.
    Debug = 4,
    /// Full trace level.
    Trace = 5,
}

impl LogLevel {
    fn allows(self, level: &Level) -> bool {
        let rank = match *level {
            Level::ERROR => 1,
            Level::WARN => 2,
            Level::INFO => 3,
            Level::DEBUG => 4,
            Level::TRACE => 5,
        };
        rank <= (self as usize)
    }
}

/// Runs `f` with a thread-scoped virtual-clock subscriber safe under parallel test execution.
pub fn run_with_virtual_logger<R>(level: LogLevel, f: impl FnOnce() -> R) -> R {
    INIT_FALLBACK.call_once(|| {
        let _ = tracing::subscriber::set_global_default(ScopedLogger {
            level: LogLevel::Off,
        });
    });
    let scoped = ScopedLogger { level };
    tracing::subscriber::with_default(scoped, f)
}

struct ScopedLogger {
    level: LogLevel,
}

impl Subscriber for ScopedLogger {
    fn register_callsite(&self, _metadata: &'static Metadata<'static>) -> Interest {
        Interest::sometimes()
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.level.allows(metadata.level())
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        if self.enabled(event.metadata()) {
            emit_formatted_event(event);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

fn emit_formatted_event(event: &Event<'_>) {
    let meta = event.metadata();
    let elapsed_us = current_sim_time().as_micros() as u64;
    let secs = elapsed_us / 1_000_000;
    let millis = (elapsed_us % 1_000_000) / 1_000;

    let mut line = String::with_capacity(160);
    let _ = write!(
        line,
        "[{secs:>5}.{millis:03}s] {:<5} {}: ",
        meta.level(),
        meta.target()
    );
    let mut visitor = LineVisitor {
        out: &mut line,
        first: true,
    };
    event.record(&mut visitor);
    line.push('\n');

    let mut stderr = io::stderr().lock();
    let _ = stderr.write_all(line.as_bytes());
}

struct LineVisitor<'a> {
    out: &'a mut String,
    first: bool,
}

impl LineVisitor<'_> {
    fn push_sep(&mut self) {
        if self.first {
            self.first = false;
        } else {
            self.out.push(' ');
        }
    }
}

impl Visit for LineVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.push_sep();
        if field.name() == "message" {
            let _ = write!(self.out, "{value:?}");
        } else {
            let _ = write!(self.out, "{}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.push_sep();
        if field.name() == "message" {
            self.out.push_str(value);
        } else {
            let _ = write!(self.out, "{}={value}", field.name());
        }
    }
}
