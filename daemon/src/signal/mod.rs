mod crypto;
mod mqtt;

use tokio::sync::oneshot;

pub use self::mqtt::run;

#[derive(Debug)]
pub struct ViewerOffer {
    pub viewer_id: String,
    pub sdp: String,
    pub video: bool,
    pub audio: bool,
    pub reply: oneshot::Sender<Result<String, String>>,
}

#[derive(Debug, Clone, Copy)]
pub enum SignalEvent {
    StreamStart,
    StreamStop,
}
