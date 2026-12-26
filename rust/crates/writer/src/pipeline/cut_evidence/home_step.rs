//! What a page from the retained log may say, by what was read.
//!
//! The page of an owner names a version and a time. A commit names its own time. A record that only witnesses a time can
//! speak for a version only where the folded head has taken that time in, a root covers the record, and no restore undid it.
//! Nothing is told as absent after a read that failed.
//! `verification/verus/home_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an empty answer of the archive says that there is nothing. `refused` says that the keepers were asked before and
/// did not answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(refused && empty)))]
// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.pageAnswers
pub fn archive_speaks(refused: bool, empty: bool) -> bool { !(refused && empty) }

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: segment_archive = RTDB.Reclaim.SegmentArchive.archivePage
pub open spec fn archive_page_spec<T, E>(refused: Option<E>, kept: Vec<T>) -> Result<Vec<T>, E> {
    match refused {
        Some(error) => if kept@.len() == 0 { Err(error) } else { Ok(kept) },
        None => Ok(kept),
    }
}

}

/// A pack published during the keeper read can supply the seals.
/// Without a single archived batch, preserve the original refusal for retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == archive_page_spec(refused, kept)))]
pub fn archive_page<T, E>(refused: Option<E>, kept: Vec<T>) -> Result<Vec<T>, E> {
    let answers = archive_speaks(refused.is_some(), kept.is_empty());
    match refused {
        Some(error) => if answers { Ok(kept) } else { Err(error) },
        None => Ok(kept),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_empty_archive_preserves_the_keeper_refusal() {
    assert_eq!(archive_page::<u8, _>(Some(17), Vec::new()), Err(17));
    assert_eq!(archive_page::<u8, u8>(None, Vec::new()), Ok(Vec::new()));
    assert_eq!(archive_page(Some(17), vec![3, 5]), Ok(vec![3, 5]));
    assert_eq!(archive_page::<_, u8>(None, vec![7]), Ok(vec![7]));
}

/// Whether the folded head has taken in the time that a record witnessed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (witnessed matches Some(at) && head matches Some(folded) && at <= folded),
))]
pub fn time_folded(witnessed: Option<i64>, head: Option<i64>) -> bool {
    match (witnessed, head) {
        (Some(at), Some(folded)) => at <= folded,
        _ => false,
    }
}

/// Whether a page with no commit left to show may show a later time in place of one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!partial && limit <= after < top)))]
pub fn shows_time_alone(partial: bool, after: u64, limit: u64, top: u64) -> bool { !partial && after >= limit && top > after }

/// The record that proves a version, as far as its time goes.
#[derive(Clone, Copy)]
pub struct Proving {
    /// The record names its own time.
    pub timed: bool,
    /// The folded head has the time that it only witnessed.
    pub folded: bool,
    pub version: u64,
    /// The newest restore at or below that version.
    pub restored: u64,
    pub at: Option<u64>,
    /// The last record that a root covers.
    pub checkpoint: Option<u64>,
}

/// Whether the reader can judge the page's time from the proving record itself. Otherwise the page brings another record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (proving.timed || (proving.folded && proving.version > proving.restored
        && (proving.at matches Some(at) && proving.checkpoint matches Some(through) && at <= through))),
))]
pub fn judges_itself(proving: Proving) -> bool {
    let rooted = match (proving.at, proving.checkpoint) {
        (Some(at), Some(through)) => at <= through,
        _ => false,
    };
    proving.timed || (proving.folded && proving.version > proving.restored && rooted)
}

/// A record that is looked at from the newest down.
#[derive(Clone, Copy)]
pub struct Candidate {
    pub version: u64,
    /// It names a time, or witnesses one and a root covers it.
    pub tells_time: bool,
    /// A restore undid its version.
    pub undone: bool,
}

pub enum Pick {
    Take,
    Older,
    /// No older record can do.
    Stop,
}

/// Whether the record gives the time for a version after `after` and at most `through`. History below `floor` was collected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Take <==> floor <= record.version && after < record.version <= through && record.tells_time && !record.undone,
        out is Stop ==> record.version < floor || record.version <= after,
))]
pub fn picks(record: Candidate, floor: u64, after: u64, through: u64) -> Pick {
    if record.version < floor {
        Pick::Stop
    } else if record.version > through {
        Pick::Older
    } else if record.version <= after {
        Pick::Stop
    } else if !record.tells_time || record.undone {
        Pick::Older
    } else {
        Pick::Take
    }
}
