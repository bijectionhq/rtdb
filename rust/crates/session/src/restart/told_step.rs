//! What the client of a read is told once a file was lost after part of the answer was delivered.
//!
//! `verification/verus/loss_told` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the newest root says of the file that a read lost.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_told
pub(super) enum Newest {
    /// There is no guard to ask, or the error names no file of the read.
    NotAsked,
    Reads,
    Replaced,
    /// No confirmed head answered. The node may have lost the database to another one, whose root nobody here knows.
    Unknown,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: loss_told
pub(super) enum Told {
    /// The error as it is, which no repeat of the read cures.
    Loss,
    /// To read again, because a newer root reads another file.
    Replaced,
    /// To read again, because it is not known whether the loss is one for every read.
    Unsettled,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_told = RTDB.Query.ExplicitSession.fileAtRoot
pub(super) open spec fn file_at_root_spec<T>(head: u128, database: u128, file: T) -> Option<T> {
    if head == database { Some(file) } else { None }
}

// lean-link: loss_told = RTDB.Query.ExplicitSession.fileEvidence
pub(super) open spec fn newest_answer_spec<E>(answer: Result<bool, E>) -> Newest {
    match answer {
        Err(_lookup_failure) => Newest::Unknown,
        Ok(in_use) => if !in_use { Newest::Replaced } else { Newest::Reads },
    }
}

// lean-link: loss_told = RTDB.Query.ExplicitSession.fileReport
pub(super) open spec fn told_spec(gone: bool, newest: Newest) -> Told {
    if gone || newest is Replaced { Told::Replaced }
    else if newest is Unknown { Told::Unsettled }
    else { Told::Loss }
}
}

/// Return the exact file reference only to a head of its own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == file_at_root_spec(head, database, file),
    out is Some <==> head == database,
    out matches Some(kept) ==> kept == file,
))]
pub(super) fn file_at_root<T>(head: u128, database: u128, file: T) -> Option<T> {
    if head != database { None } else { Some(file) }
}

/// A failed lookup gives no evidence that the file is still read or was replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == newest_answer_spec(answer),
    out == match answer {
        Ok(true) => Newest::Reads,
        Ok(false) => Newest::Replaced,
        Err(_reason) => Newest::Unknown,
    },
))]
pub(super) fn newest_answer<E>(answer: Result<bool, E>) -> Newest {
    match answer {
        Ok(reads) => if reads { Newest::Reads } else { Newest::Replaced },
        Err(_) => Newest::Unknown,
    }
}

/// `gone` says that the store does not hold the file any more, which only a newer root brings about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == told_spec(gone, newest),
    out is Loss <==> !gone && (newest is Reads || newest is NotAsked),
    out is Replaced <==> gone || newest is Replaced,
    out is Unsettled <==> !gone && newest is Unknown,
))]
pub(super) fn told(gone: bool, newest: Newest) -> Told {
    if gone { return Told::Replaced; }
    match newest {
        Newest::NotAsked | Newest::Reads => Told::Loss,
        Newest::Replaced => Told::Replaced,
        Newest::Unknown => Told::Unsettled,
    }
}

#[cfg(test)]
#[test]
fn a_loss_is_final_only_where_the_newest_root_reads_the_file() {
    let file = (7u64, 13u64);
    assert_eq!(file_at_root(1, 1, file), Some(file));
    assert_eq!(file_at_root(1, 1 + (1u128 << 127), file), None);
    assert_eq!(told(false, newest_answer::<()>(Ok(true))), Told::Loss);
    assert_eq!(told(false, newest_answer(Err(()))), Told::Unsettled);
    assert_eq!(told(false, newest_answer::<()>(Ok(false))), Told::Replaced);
    assert_eq!(told(false, Newest::NotAsked), Told::Loss);
    assert_eq!(told(true, Newest::NotAsked), Told::Replaced);
    assert_eq!(told(true, Newest::Unknown), Told::Replaced);
    for gone in [false, true] {
        assert_eq!(told(gone, Newest::NotAsked), told(gone, Newest::Reads));
    }
}
