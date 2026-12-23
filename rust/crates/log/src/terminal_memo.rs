use bytes::Bytes;
use logkeeper_contract::MAX_TERMINAL_MEMO;
use rtdb_value::codec::{image, read_image};
use uuid::Uuid;

mod stored;

const _: () = assert!(1 + 16 + 32 <= MAX_TERMINAL_MEMO);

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
    /// The version, the successor and the digest. Ids and digests only.
    pub fn encode(&self) -> NonEmptyMemo {
        NonEmptyMemo(Bytes::from(image(&stored::Memo {
            successor: self.successor.into_bytes(), capture_digest: self.capture_digest,
        })))
    }

    /// `None` for an empty memo (a drop's), another version, or another length.
    pub fn decode(memo: &[u8]) -> Option<Self> {
        let stored::Memo { successor, capture_digest } = read_image(memo).ok()?;
        Some(Self { successor: Uuid::from_bytes(successor), capture_digest })
    }
}
