//! On how many entries of a ledger a reader relies without knowing their units: the ones that left it.
//!
//! The head of the retirement counts them, and it can be lost. Taken alone it would then say that nothing was retired, and a
//! marker that was lost with it would leave no trace: the runs would answer "not closed" for a unit that an erase closed. So
//! the count is made only from a listing that holds, together with it, every entry that the masking mark counts.
//!
//! The count belongs to one reading. An entry that is retired later is not in it, so each question brings the count of its own
//! reading, and runs that were opened before the retirement refuse it.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::runs::reaches;
use crate::masking_mark::decision::{Counted, counted};
#[cfg(verus_keep_ghost)]
use crate::masking_mark::decision::{cuts, numbers};
use crate::retirement::{self, Retirement};
#[cfg(verus_keep_ghost)]
use crate::retirement::gone_of;

/// How many entries left the ledger of `issuer`, the first ones, as one reading found it. Only [`relied_on`] makes one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Relied {
    issuer: DatabaseId,
    entries: u64,
}

/// Why a reading gives no count.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Uncounted {
    /// The ledger moved on while it was read. The next reading can count.
    Moved,
    /// An entry that the mark counts is neither listed nor counted by the head.
    Short,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Relied {
    pub closed spec fn owner(self) -> DatabaseId { self.issuer }

    pub closed spec fn last(self) -> u64 { self.entries }
}

/// Each entry that the mark counts is listed, or is one of the `gone`. Without a position the mark counts none, and one entry
/// may stand that it did not reach yet.
pub open spec fn accounts(positions: Seq<u64>, through: Option<u64>, entries: u64, gone: u64) -> bool {
    match through {
        Some(through) => exists|n: int| #[trigger] cuts(positions, through, n) && numbers(entries as nat, gone as nat, n as nat),
        None => gone == 0 && positions.len() <= 1,
    }
}

}

/// What a reader of `issuer`'s ledger relies on, where its listing `positions`, the head of the retirement and the masking mark,
/// which counts `entries` through its position, agree. No count where an entry is missing, also where the head that counted it is.
/// The mark was read before the ledger, and a lost mark is refused before this ([`crate::masking_mark::decision::is_whole`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(relied) => relied.owner() == issuer && relied.last() == gone_of(retired)
            && accounts(positions@, through, entries, relied.last()),
        Err(Uncounted::Short) => through is Some,
        Err(Uncounted::Moved) => through matches Some(through) ==> (retired matches Some(retired) && through < retired.through),
    },
))]
pub(crate) fn relied_on(
    issuer: DatabaseId, positions: &[u64], through: Option<u64>, entries: u64, retired: Option<Retirement>,
) -> Result<Relied, Uncounted> {
    let gone = retirement::entries(retired);
    match through {
        Some(through) => match counted(positions, through, entries, retirement::through(retired), gone) {
            Counted::First(_) => {}
            Counted::Retired => return Err(Uncounted::Moved),
            Counted::Missing => return Err(Uncounted::Short),
        },
        None => match retired {
            Some(_) => return Err(Uncounted::Moved),
            None => if positions.len() > 1 { return Err(Uncounted::Moved); },
        },
    }
    Ok(Relied { issuer, entries: gone })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Relied {
    /// Whether runs of `issuer` that hold its first `entries` entries hold each one that this reader relies on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner() == issuer && self.last() <= entries)))]
    pub(crate) fn is_held(self, issuer: DatabaseId, entries: u64) -> bool {
        self.issuer.same(issuer) && reaches(entries, self.entries)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const ISSUER: DatabaseId = DatabaseId([1; 16]);

    /// Unrun.
    #[test]
    fn a_head_that_is_lost_does_not_say_that_nothing_was_retired() {
        let head = Some(Retirement { through: 20, floor: 21, digest: [0; 32], entries: 2 });
        let relied = |positions: &[u64], through, entries, retired| relied_on(ISSUER, positions, through, entries, retired).map(|relied| relied.entries);
        assert_eq!(relied(&[30, 40], Some(40), 4, head), Ok(2));
        assert_eq!(relied(&[30, 40], Some(40), 4, None), Err(Uncounted::Short), "the mark counts two entries more");
        assert_eq!(relied(&[], Some(40), 4, None), Err(Uncounted::Short));
        assert_eq!(relied(&[30, 40], Some(10), 1, head), Err(Uncounted::Moved), "entries behind the mark were retired after it was read");
        assert_eq!(relied(&[10, 20, 50], Some(20), 2, None), Ok(0), "the mark did not reach the last one");
        assert_eq!((relied(&[], None, 0, None), relied(&[10], None, 0, None)), (Ok(0), Ok(0)));
        assert_eq!((relied(&[], None, 0, head), relied(&[10, 20], None, 0, None)), (Err(Uncounted::Moved), Err(Uncounted::Moved)));
    }

    /// Unrun.
    #[test]
    fn runs_answer_no_reader_that_relies_on_more_or_on_another_ledger() {
        let relied = Relied { issuer: ISSUER, entries: 7 };
        assert!(relied.is_held(ISSUER, 7) && relied.is_held(ISSUER, 9));
        assert!(!relied.is_held(ISSUER, 4) && !relied.is_held(DatabaseId([2; 16]), 9));
    }
}
