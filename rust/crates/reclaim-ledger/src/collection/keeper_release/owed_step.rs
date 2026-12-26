//! How many passes the keepers of a pool take for what they owe, and what a stored row and an answer say.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a pass heard of one member.
#[derive(Clone, Copy)]
pub(super) enum Heard {
    Nothing,
    /// The member holds nothing of the segment.
    Answer,
    /// An operator recorded that the store of the member is destroyed.
    Destroyed,
}

/// What stands at the key of a row that is owed.
#[derive(Clone, Copy)]
pub(super) enum Held {
    Nothing,
    /// The row of the same segment, which keeps the members that it settled.
    Same,
    /// A row that names something else, which nothing replaces.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn within_u32(count: int) -> int {
    if count > u32::MAX { u32::MAX as int } else { count }
}

/// How many passes of `each` rows take `rows` rows, the last of which may be short.
pub(super) open spec fn passes(rows: int, each: int) -> int {
    if rows % each == 0 { rows / each } else { rows / each + 1 }
}

/// Whether `segment` stands nowhere in the first `through` places of a journal.
pub(super) open spec fn absent(journal: Seq<u128>, segment: u128, through: int) -> bool {
    forall|i: int| 0 <= i < through ==> #[trigger] journal[i] != segment
}

}

/// A count as the factor of a duration, which has 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within_u32(count as int),
))]
pub(super) const fn factor(count: usize) -> u32 {
    if count > u32::MAX as usize { u32::MAX } else { count as u32 }
}

/// How many times one pass of `rows` rows asks, where it asks for `at_once` of them together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at_once > 0,
    ensures out == within_u32(rows as int / at_once as int),
))]
pub(super) const fn rounds_of(rows: usize, at_once: usize) -> u32 {
    factor(rows / at_once)
}

/// How many calls to one member stand one behind another in a pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within_u32(each * rounds),
))]
pub(super) const fn calls_of(each: u32, rounds: u32) -> u32 {
    match each.checked_mul(rounds) {
        Some(calls) => calls,
        None => u32::MAX,
    }
}

/// How many passes of `each` rows take the rows of `owed` segments.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires each > 0,
    ensures out == within_u32(passes(owed as int, each as int)),
))]
pub(super) const fn passes_for(owed: usize, each: usize) -> u32 {
    let whole = owed / each;
    if whole >= u32::MAX as usize {
        u32::MAX
    } else if owed % each == 0 {
        whole as u32
    } else {
        whole as u32 + 1
    }
}

/// Whether a stored row is one of this build and names a member. A row without a member would settle at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (format == expected && members > 0),
))]
pub(super) fn row_stands(format: u8, expected: u8, members: usize) -> bool {
    format == expected && members != 0
}

/// What stands at a key, where `same` says whether the row there names the same segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> same is None,
        out is Same <==> same == Some(true),
        out is Other <==> same == Some(false),
))]
pub(super) fn held_of(same: Option<bool>) -> Held {
    match same {
        None => Held::Nothing,
        Some(true) => Held::Same,
        Some(false) => Held::Other,
    }
}

/// What a pass heard of a member, where `destroyed` says of a member that was released whether its store is destroyed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> destroyed is None,
        out is Destroyed <==> destroyed == Some(true),
        out is Answer <==> destroyed == Some(false),
))]
pub(super) fn heard_of(destroyed: Option<bool>) -> Heard {
    match destroyed {
        None => Heard::Nothing,
        Some(true) => Heard::Destroyed,
        Some(false) => Heard::Answer,
    }
}

/// Whether a journal names `segment` nowhere. Its keepers then owe what the journal does not know of.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> absent(journal@, segment, journal@.len() as int),
))]
pub(super) fn is_outside(journal: &[u128], segment: u128) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= journal@.len(),
            absent(journal@, segment, at as int),
        decreases journal@.len() - at,
    ))]
    while at < journal.len() {
        if journal[at] == segment {
            return false;
        }
        at += 1;
    }
    true
}
