use rtdb_reclaim_ledger::seal_archive::PackRange;
use rtdb_storage_encoding::coord::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The inclusive prefix to look up, from the segment base through the requested record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.first == base,
        out.last == through,
))]
pub(crate) fn archive_range(base: Lsn, through: Lsn) -> PackRange {
    PackRange { first: base, last: through }
}
