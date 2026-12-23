//! What a recovery point is told of each object that it reaches.

use rtdb_blob::key::ObjectKey;
use rtdb_value::error::Anomaly;

/// What the object that names a stored object records of its bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The SHA-256 digest of the bytes as stored.
    Stored([u8; 32]),
    /// The SHA-256 digest of the bytes that the unit opens to.
    Opened([u8; 32]),
    /// The same, for a unit that an erase can puncture while it is still named.
    OpenedUntilErased([u8; 32]),
    /// No digest. The seal, whose key is bound to the object's name, is all there is to check.
    SealAlone,
}

/// A stored object that a root reaches, with what the object that names it records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    pub key: ObjectKey,
    pub recorded: Recorded,
}

/// What became of one object of a recovery point.
#[derive(Debug)]
#[must_use]
pub enum Shipment {
    /// The recovery history holds the recorded bytes.
    Held,
    /// It does not, and sending again changes nothing. The point that needs the object is incomplete.
    Missing(Anomaly),
}

/// How many copies are remembered as sent. At the bound all are forgotten, and an object is only sent again.
const REMEMBERED: usize = 1 << 16;

/// The copies that this process saw arrive whole in the recovery history. The names there take one object for good, so an
/// object that is remembered need not be read and sent by each pass over a point that stays incomplete.
#[derive(Default)]
pub(crate) struct SentCopies(parking_lot::Mutex<std::collections::BTreeSet<[u8; 32]>>);

impl SentCopies {
    pub(crate) fn add(&self, reached: &Reached) {
        let mut sent = self.0.lock();
        if sent.len() >= REMEMBERED { sent.clear(); }
        sent.insert(Self::name(reached));
    }

    pub(crate) fn contain(&self, reached: &Reached) -> bool { self.0.lock().contains(&Self::name(reached)) }

    /// The object and what is recorded of it, in one digest. The key goes last, because it alone has no fixed length.
    fn name(Reached { key, recorded }: &Reached) -> [u8; 32] {
        let (kind, digest) = match recorded {
            Recorded::Stored(digest) => (0, *digest),
            Recorded::Opened(digest) => (1, *digest),
            Recorded::OpenedUntilErased(digest) => (2, *digest),
            Recorded::SealAlone => (3, [0; 32]),
        };
        rtdb_store::sha256(&[&[kind][..], &digest[..], key.as_str().as_bytes()].concat())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_copy_is_remembered_only_under_what_was_recorded_of_it() {
        let object = |recorded| Reached { key: ObjectKey::new("~objects/a").unwrap(), recorded };
        let sent = SentCopies::default();
        sent.add(&object(Recorded::Stored([1; 32])));
        assert!(sent.contain(&object(Recorded::Stored([1; 32]))));
        assert!(!sent.contain(&object(Recorded::Stored([2; 32]))));
        assert!(!sent.contain(&object(Recorded::Opened([1; 32]))));
    }
}
