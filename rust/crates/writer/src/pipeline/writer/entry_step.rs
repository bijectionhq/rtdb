//! A fresh log entry precedes the fold of time and the placement of the frame.

use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_tx::record_codec::Entry;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.epoch == epoch,
    out.record == record,
    out.sections == sections,
    out.coordinates == coordinates,
    out.fork is None,
    out.witnessed@.len() == 0,
))]
pub(super) fn fresh<R, F, S, W, C>(
    epoch: WriterEpoch, record: R, sections: S, coordinates: C,
) -> Entry<R, F, S, W, C> {
    Entry { epoch, record, sections, coordinates, fork: None, witnessed: Vec::new() }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_entry_keeps_the_supplied_fields_without_fork_or_witnesses() {
        let entry: Entry<u8, u8, u8, u8, u8> = fresh(WriterEpoch(7), 1, 2, 3);
        assert_eq!(entry.epoch, WriterEpoch(7));
        assert_eq!((entry.record, entry.sections, entry.coordinates), (1, 2, 3));
        assert!(entry.fork.is_none());
        assert!(entry.witnessed.is_empty());
    }
}
