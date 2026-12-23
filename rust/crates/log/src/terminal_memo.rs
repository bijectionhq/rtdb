use bytes::Bytes;
use logkeeper_contract::MAX_TERMINAL_MEMO;
use uuid::Uuid;

/// The memo layout this build writes: `version ‖ successor id (16) ‖ capture digest (32)`. Ids and digests only.
pub const MEMO_VERSION: u8 = 1;

const MEMO_LEN: usize = 1 + 16 + 32;

const _: () = assert!(MEMO_LEN <= MAX_TERMINAL_MEMO);

/// A `seal_terminal` decision as the head records it: the successor the database is sealed in favour of, and the digest
/// the caller bound into the decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalMemo {
    pub successor: Uuid,
    pub capture_digest: [u8; 32],
}

/// A memo's bytes, which always lead with their version byte: built only by [`TerminalMemo::encode`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonEmptyMemo(Bytes);

impl NonEmptyMemo {
    pub fn bytes(&self) -> &Bytes { &self.0 }

    pub fn into_bytes(self) -> Bytes { self.0 }
}

impl TerminalMemo {
    pub fn encode(&self) -> NonEmptyMemo {
        let mut bytes = Vec::with_capacity(MEMO_LEN);
        bytes.push(MEMO_VERSION);
        bytes.extend_from_slice(self.successor.as_bytes());
        bytes.extend_from_slice(&self.capture_digest);
        NonEmptyMemo(Bytes::from(bytes))
    }

    /// `None` for an empty memo (a drop's), another version, or another length.
    pub fn decode(memo: &[u8]) -> Option<Self> {
        let (&MEMO_VERSION, rest) = memo.split_first()? else { return None };
        if rest.len() != MEMO_LEN - 1 {
            return None;
        }
        let (successor, capture_digest) = rest.split_first_chunk::<16>()?;
        Some(Self { successor: Uuid::from_bytes(*successor), capture_digest: capture_digest.try_into().ok()? })
    }
}
