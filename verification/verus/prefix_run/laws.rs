//! A gap in the requested prefix prevents the writer from treating the prefix as archived.

use crate::archive_prefix::archive_range;
use crate::coord::Lsn;
use crate::kept::{Entry, accounted, first_missing};
use vstd::prelude::*;

verus! {

fn a_gap_stops_the_prefix(packs: &[Entry], retired: Lsn, birth: Lsn, through: Lsn, at: Ghost<u64>) -> (out: Option<Lsn>)
    requires
        birth.0 <= at@ <= through.0,
        !accounted(packs@, retired.0, at@),
    ensures
        out matches Some(gap) && birth.0 <= gap.0 <= at@,
{
    first_missing(packs, retired, archive_range(birth, through))
}

fn a_complete_prefix_covers_the_endpoint(packs: &[Entry], retired: Lsn, birth: Lsn, through: Lsn) -> (out: Option<Lsn>)
    requires birth.0 <= through.0,
    ensures out is None ==> accounted(packs@, retired.0, through.0),
{
    first_missing(packs, retired, archive_range(birth, through))
}

}
