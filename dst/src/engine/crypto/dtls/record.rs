const RECORD_HEADER_LEN: usize = 6;
const RECORD_MAGIC: [u8; 4] = [0xFE, 0xFD, b'T', b'D'];
const CONTENT_ALERT: u8 = 21;
const CONTENT_HANDSHAKE: u8 = 22;
const CONTENT_APPDATA: u8 = 23;
const OP_CLIENT_HELLO: u8 = 1;
const OP_SERVER_HELLO: u8 = 2;
const OP_SERVER_HELLO_DONE: u8 = 6;
const OP_CLIENT_FINISHED: u8 = 3;
const OP_APP_DATA: u8 = 4;
const OP_CLOSE_NOTIFY: u8 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordOp {
    ClientHello,
    ServerHello,
    ServerHelloDone,
    ClientFinished,
    AppData,
    CloseNotify,
}

impl RecordOp {
    pub(super) fn encode(self, payload: &[u8]) -> Vec<u8> {
        let (content_type, opcode) = match self {
            Self::ClientHello => (CONTENT_HANDSHAKE, OP_CLIENT_HELLO),
            Self::ServerHello => (CONTENT_HANDSHAKE, OP_SERVER_HELLO),
            Self::ServerHelloDone => (CONTENT_HANDSHAKE, OP_SERVER_HELLO_DONE),
            Self::ClientFinished => (CONTENT_HANDSHAKE, OP_CLIENT_FINISHED),
            Self::AppData => (CONTENT_APPDATA, OP_APP_DATA),
            Self::CloseNotify => (CONTENT_ALERT, OP_CLOSE_NOTIFY),
        };
        let mut record = Vec::with_capacity(RECORD_HEADER_LEN + payload.len());
        record.push(content_type);
        record.extend_from_slice(&RECORD_MAGIC);
        record.push(opcode);
        record.extend_from_slice(payload);
        record
    }

    pub(super) fn decode(packet: &[u8]) -> Option<(Self, &[u8])> {
        if packet.len() < RECORD_HEADER_LEN || packet[1..5] != RECORD_MAGIC {
            return None;
        }
        let op = match (packet[0], packet[5]) {
            (CONTENT_HANDSHAKE, OP_CLIENT_HELLO) => Self::ClientHello,
            (CONTENT_HANDSHAKE, OP_SERVER_HELLO) => Self::ServerHello,
            (CONTENT_HANDSHAKE, OP_SERVER_HELLO_DONE) => Self::ServerHelloDone,
            (CONTENT_HANDSHAKE, OP_CLIENT_FINISHED) => Self::ClientFinished,
            (CONTENT_APPDATA, OP_APP_DATA) => Self::AppData,
            (CONTENT_ALERT, OP_CLOSE_NOTIFY) => Self::CloseNotify,
            _ => return None,
        };
        Some((op, &packet[RECORD_HEADER_LEN..]))
    }
}
