//! What a frontier says of a consumer's retained predecessor.
//!
//! `verification/verus/w33_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether what was retained at a position is still of the history that the frontier has.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retention {
    Kept,
    /// The history has another ancestry at the position.
    Forked,
    /// Nothing says what the history had there.
    Unproved,
}

/// Where the predecessor stands before anything of it is opened.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stand {
    Replaced,
    Invalid,
    Collected,
    Held,
}

/// How far one answer takes the reader.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Advance {
    Current,
    Invalid,
    /// The target is past the budget. `through` is the largest one within it.
    Exceeds { through: u64 },
    Changes,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The ancestry can be gone only below the floor, and then only a durable birth stands for it.
pub(super) open spec fn retention_of(proved: Option<bool>, durable: bool, position: u64, floor: u64) -> Retention {
    match proved {
        Some(true) => Retention::Kept,
        Some(false) => Retention::Forked,
        None => if durable && position < floor { Retention::Kept } else { Retention::Unproved },
    }
}

pub(super) open spec fn requested(floor: u64, head: u64, position: u64, through: u64) -> bool {
    floor <= head && position <= through <= head
}

pub(super) open spec fn stands(owned: bool, admitted: bool, position: u64, floor: u64) -> Stand {
    if !owned {
        Stand::Replaced
    } else if !admitted {
        Stand::Invalid
    } else if position < floor {
        Stand::Collected
    } else {
        Stand::Held
    }
}

pub(super) open spec fn advanced(position: u64, through: u64, head: u64, turns: u64) -> Advance {
    if through < position || (through == position && through != head) {
        Advance::Invalid
    } else if through == position {
        Advance::Current
    } else if through - position > turns {
        Advance::Exceeds { through: (position + turns) as u64 }
    } else {
        Advance::Changes
    }
}
}

/// Whether the history of the frontier can hold the predecessor: one database, writer and birth, and a head that reached it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> database && writer && birth && position <= head,
))]
pub(super) fn owns(database: bool, writer: bool, birth: bool, head: u64, position: u64) -> bool {
    database && writer && birth && position <= head
}

/// Whether the retained span of a history is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= head))]
pub(super) fn is_span(floor: u64, head: u64) -> bool {
    floor <= head
}

/// Whether what was retained at `position` stays. `proved` compares the ancestry there, where the history still has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retention_of(proved, durable, position, floor)))]
pub(super) fn retention(proved: Option<bool>, durable: bool, position: u64, floor: u64) -> Retention {
    match proved {
        Some(true) => Retention::Kept,
        Some(false) => Retention::Forked,
        None => if durable && position < floor { Retention::Kept } else { Retention::Unproved },
    }
}

/// Whether a target lies between the predecessor and the head of a sound span.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested(floor, head, position, through)))]
pub(super) fn is_request(floor: u64, head: u64, position: u64, through: u64) -> bool {
    is_span(floor, head) && position <= through && through <= head
}

/// Whether a predecessor names its relations once each, and no more of them than a plan takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= count <= 256 && ordered))]
pub(super) fn names_relations(count: usize, ordered: bool) -> bool {
    1 <= count && count <= 256 && ordered
}

/// A foreign predecessor is replaced whatever was asked, and a collected one is told only to a sound request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == stands(owned, admitted, position, floor),
        out is Held <==> owned && admitted && floor <= position,
))]
pub(super) fn stand(owned: bool, admitted: bool, position: u64, floor: u64) -> Stand {
    if !owned {
        Stand::Replaced
    } else if !admitted {
        Stand::Invalid
    } else if position < floor {
        Stand::Collected
    } else {
        Stand::Held
    }
}

/// How far an answer goes that may cover `turns`. A reader is current only at the head itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == advanced(position, through, head, turns),
        out matches Advance::Exceeds { through: next } ==> position <= next < through,
))]
pub(super) fn advance(position: u64, through: u64, head: u64, turns: u64) -> Advance {
    if through < position {
        return Advance::Invalid;
    }
    if through == position {
        return if through == head { Advance::Current } else { Advance::Invalid };
    }
    if through - position > turns {
        Advance::Exceeds { through: position + turns }
    } else {
        Advance::Changes
    }
}
