//! What the record of a lost region has to name, and in which order statements about lost regions stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an operator's statement leaves out or contradicts.
#[derive(Clone, Copy)]
pub(super) struct StatementParts {
    pub(super) unnamed_source: bool,
    pub(super) unnamed_loss: bool,
    pub(super) unnamed_replacement: bool,
    /// The lost Cell is the one that replaced it.
    pub(super) replaces_itself: bool,
    pub(super) blank: bool,
}

/// The kinds of decision about legal holds, by the number that the wire form gives each.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DecisionForm { NoneStands, Released, NoInstallation }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn tag_of(form: DecisionForm) -> int {
    match form { DecisionForm::NoneStands => 0, DecisionForm::Released => 1, DecisionForm::NoInstallation => 2 }
}

/// The length of the list that holds the tag and the parts of a decision.
pub(super) open spec fn fields_of(form: DecisionForm) -> int {
    match form { DecisionForm::NoneStands => 3, DecisionForm::Released => 2, DecisionForm::NoInstallation => 1 }
}

pub(super) open spec fn is_whole(parts: StatementParts) -> bool {
    !parts.unnamed_source && !parts.unnamed_loss && !parts.unnamed_replacement && !parts.replaces_itself && !parts.blank
}

pub(super) open spec fn strictly_ascending(places: Seq<usize>) -> bool {
    forall|at: int| 0 < at < places.len() ==> places[at - 1] < #[trigger] places[at]
}

pub(super) open spec fn later_of(held: Option<i64>, end: i64) -> i64 {
    match held { Some(last) => if last >= end { last } else { end }, None => end }
}
}

/// Whether a lost region names its Cell, its declared loss and itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cell > 0 && !nil_loss && region > 0),
))]
pub(super) fn names_loss(cell: usize, nil_loss: bool, region: usize) -> bool {
    cell != 0 && !nil_loss && region != 0
}

/// When the last of the images ends, once one more is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == later_of(held, end),
))]
pub(super) fn later_end(held: Option<i64>, end: i64) -> i64 {
    match held {
        Some(last) => if last >= end { last } else { end },
        None => end,
    }
}

/// Whether a statement speaks of a loss: of its operation and of its Cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_loss && same_cell),
))]
pub(super) fn speaks_of(same_loss: bool, same_cell: bool) -> bool {
    same_loss && same_cell
}

/// Whether two losses of one family are two: neither their operation nor their Cell is the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(same_loss || same_cell),
))]
pub(super) fn are_apart(same_loss: bool, same_cell: bool) -> bool {
    !same_loss && !same_cell
}

/// Whether statements follow the order of the losses, each loss at most once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> strictly_ascending(places@),
))]
pub(super) fn places_ascend(places: &[usize]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at,
            forall|before: int| 0 < before < at && before < places@.len() ==> places@[before - 1] < #[trigger] places@[before],
        decreases places@.len() - at,
    ))]
    while at < places.len() {
        if places[at - 1] >= places[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(places@[at as int - 1] < places@[at as int])); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a decision names what it rests on: a digest that is not all zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (exists|at: int| 0 <= at < 32 && #[trigger] digest@[at] != 0),
))]
pub(super) fn names_digest(digest: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            forall|before: int| 0 <= before < at ==> #[trigger] digest@[before] == 0,
        decreases 32 - at,
    ))]
    while at < 32 {
        if digest[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(digest@[at as int] != 0); }
            return true;
        }
        at += 1;
    }
    false
}

/// Whether the holds were read too early: no later than the certified cut, so that one which came back was missed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> read_at <= cut,
))]
pub(super) fn read_too_early(read_at: i64, cut: i64) -> bool {
    read_at <= cut
}

/// The number of a decision in its wire form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == tag_of(form),
))]
pub(super) fn decision_tag(form: DecisionForm) -> u8 {
    match form {
        DecisionForm::NoneStands => 0,
        DecisionForm::Released => 1,
        DecisionForm::NoInstallation => 2,
    }
}

/// How many items the wire form of a decision has, its number included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == fields_of(form),
))]
pub(super) fn decision_fields(form: DecisionForm) -> u64 {
    match form {
        DecisionForm::NoneStands => 3,
        DecisionForm::Released => 2,
        DecisionForm::NoInstallation => 1,
    }
}

/// The decision that a number and a count of items state. `None` where no decision has both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(form) => tag as int == tag_of(form) && fields as int == fields_of(form),
        None => forall|form: DecisionForm| tag as int == tag_of(form) ==> fields as int != #[trigger] fields_of(form),
    },
))]
pub(super) fn decision_form(tag: u8, fields: u64) -> Option<DecisionForm> {
    match (tag, fields) {
        (0, 3) => Some(DecisionForm::NoneStands),
        (1, 2) => Some(DecisionForm::Released),
        (2, 1) => Some(DecisionForm::NoInstallation),
        _ => None,
    }
}

/// Whether a statement names all that it speaks of, and says something in at most `most` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_whole(parts) && bytes <= most),
))]
pub(super) fn states_destruction(parts: StatementParts, bytes: usize, most: usize) -> bool {
    !(parts.unnamed_source || parts.unnamed_loss || parts.unnamed_replacement || parts.replaces_itself || parts.blank)
        && bytes <= most
}

/// Whether the Cell that a statement was carried from is named and is another than the one that holds it now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!unnamed && !same_cell),
))]
pub(super) fn carried_from_another(unnamed: bool, same_cell: bool) -> bool {
    !unnamed && !same_cell
}
