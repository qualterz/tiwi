//! Host-side simulation entities: synthetic media encoder and real `tiwi-daemon` relay shard.

pub mod encoder;
pub mod relay;
pub mod sent_window;

pub use encoder::{EncoderProfile, EncoderState, EncoderStats, EncoderView};
pub use relay::{Relay, RelayStats, RelayView};
pub use sent_window::{SentFrameMeta, SentFrameWindow};
