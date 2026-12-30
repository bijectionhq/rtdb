use rtdb_unit_contract::recovery_point::{self, Reached};

/// How many copies are remembered as sent. At the bound all are forgotten, and an object is only sent again.
const REMEMBERED: usize = 1 << 16;

/// The copies that this process saw arrive whole in the recovery history. The names there take one object for good, so an
/// object that is remembered need not be read and sent by each pass over a point that stays incomplete.
#[derive(Default)]
pub(crate) struct SentCopies(parking_lot::Mutex<std::collections::BTreeSet<[u8; 32]>>);

impl SentCopies {
    pub(crate) fn add(&self, reached: &Reached) {
        let mut sent = self.0.lock();
        if recovery_point::is_full(sent.len(), REMEMBERED) { sent.clear(); }
        sent.insert(Self::name(reached));
    }

    pub(crate) fn contain(&self, reached: &Reached) -> bool { self.0.lock().contains(&Self::name(reached)) }

    /// The object and what is recorded of it, in one digest. The key goes last, because it alone has no fixed length.
    fn name(Reached { key, recorded }: &Reached) -> [u8; 32] {
        let (kind, digest) = (recovery_point::kind_of(recorded), recovery_point::digest_or(recorded, [0; 32]));
        rtdb_store::sha256(&[&[kind][..], &digest[..], key.as_str().as_bytes()].concat())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_unit_contract::{ObjectKey, recovery_point::Recorded};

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
