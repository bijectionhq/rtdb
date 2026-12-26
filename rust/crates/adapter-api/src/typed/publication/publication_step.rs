//! Which submission a publication target binds, where its tables lie, and what its parts carry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What one source says, and what the other says where the first is silent.
pub open spec fn first_of(one: Option<bool>, other: Option<bool>) -> Option<bool> {
    if one is Some { one } else { other }
}

}

/// Whether a target names this submission, and the submission asks for nothing that a publication cannot keep.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_database && same_key && !blinded && !fenced),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.publicationTarget
pub(super) fn binds_target(same_database: bool, same_key: bool, blinded: bool, fenced: bool) -> bool {
    same_database && same_key && !blinded && !fenced
}

/// Whether a table is placed: a definition in the request comes before what was described or found so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(stated, held)))]
pub(super) fn known_place(stated: Option<bool>, held: Option<bool>) -> Option<bool> {
    match stated {
        Some(placed) => Some(placed),
        None => held,
    }
}

/// Whether the caller must describe a table, since no definition in the request places it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> known is None))]
pub(super) fn owes_description(known: Option<bool>) -> bool {
    match known {
        Some(_) => false,
        None => true,
    }
}

/// Whether a part states a second arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (condition || edits > 0),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.carriesAlternative
pub(super) fn has_second_arm(condition: bool, edits: usize) -> bool {
    condition || edits > 0
}

/// Whether neither arm of a submission erases, so that the publication ends without a terminal part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (primary == 0 && second == 0),
))]
// lean-link: submit_order = RTDB.Transaction.Submission.noTerminal
pub(super) fn has_no_terminal(primary: usize, second: usize) -> bool {
    primary == 0 && second == 0
}

/// The number that names a part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ordinal as int))]
pub(super) fn part_number(ordinal: usize) -> u64 {
    ordinal as u64
}

/// Only a bound check with every group placed travels with the span edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if all_placed == Some(true) { (empty, piece) } else { (piece, empty) },
))]
pub(super) fn choice_cells<T>(all_placed: Option<bool>, piece: T, empty: T) -> (T, T) {
    match all_placed {
        Some(true) => (empty, piece),
        Some(false) | None => (piece, empty),
    }
}

/// The two cells each stage the choice between the two mutation arms.
/// Shared guards precede both cells and terminal erasures are never staged here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out[0] == (home, guards),
        out[1] == (home, primary.0),
        out[2] == (home, choice.0),
        out[3] == (home, fallback.0),
        out[4] == (span, primary.1),
        out[5] == (span, choice.1),
        out[6] == (span, fallback.1),
))]
pub(super) fn sections<C: Copy, T>(
    home: C, span: C, guards: T, primary: (T, T), choice: (T, T), fallback: (T, T),
) -> [(C, T); 7] {
    [
        (home, guards),
        (home, primary.0),
        (home, choice.0),
        (home, fallback.0),
        (span, primary.1),
        (span, choice.1),
        (span, fallback.1),
    ]
}

/// Only the information required to place an edit survives projection from a typed mutation.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Edit<T> {
    Define(T, bool),
    Schema(T),
    Row(T),
    Erase,
    Observe,
    Reaction,
    Maintenance,
    Fence,
    Global,
    OwnerCounter,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Address<T> {
    Schema(T, Option<bool>),
    Row(T),
    Home,
    Terminal,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (edit is Maintenance || edit is Fence || edit is Global || edit is OwnerCounter),
    out == Some(Address::Terminal) <==> edit is Erase,
    out == Some(Address::Home) <==> (edit is Observe || edit is Reaction),
    edit matches Edit::Define(table, placed) ==> out == Some(Address::Schema(table, Some(placed))),
    edit matches Edit::Schema(table) ==> out == Some(Address::Schema(table, None)),
    edit matches Edit::Row(table) ==> out == Some(Address::Row(table)),
))]
pub(super) fn edit_address<T>(edit: Edit<T>) -> Option<Address<T>> {
    match edit {
        Edit::Define(table, placed) => Some(Address::Schema(table, Some(placed))),
        Edit::Schema(table) => Some(Address::Schema(table, None)),
        Edit::Row(table) => Some(Address::Row(table)),
        Edit::Erase => Some(Address::Terminal),
        Edit::Observe | Edit::Reaction => Some(Address::Home),
        Edit::Maintenance | Edit::Fence | Edit::Global | Edit::OwnerCounter => None,
    }
}

/// A definition supplies the placement, a row only asks for it.
/// Index preparation and drops cannot change the placement of a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (address is Home || address is Terminal || (address matches Address::Schema(_, None))),
    address matches Address::Schema(table, Some(placed)) ==> out == Some((table, Some(placed))),
    address matches Address::Row(table) ==> out == Some((table, None)),
))]
pub(super) fn mention<T>(address: Address<T>) -> Option<(T, Option<bool>)> {
    match address {
        Address::Schema(table, Some(placed)) => Some((table, Some(placed))),
        Address::Row(table) => Some((table, None)),
        Address::Schema(_, None) | Address::Home | Address::Terminal => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Choice<G, T> {
    Bounds(G),
    ScopedUnique(T),
    Guards,
    RequireUniqueAll,
    RequireUnique,
    Adds,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Tables<G, T> {
    Groups(G),
    Scope(T),
    NoTables,
    Unsupported,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unsupported <==> (choice is RequireUnique || choice is Adds),
    out is NoTables <==> (choice is Guards || choice is RequireUniqueAll),
    choice matches Choice::Bounds(groups) ==> out == Tables::Groups(groups),
    choice matches Choice::ScopedUnique(table) ==> out == Tables::Scope(table),
))]
pub(super) fn choice_tables<G, T>(choice: Choice<G, T>) -> Tables<G, T> {
    match choice {
        Choice::Bounds(groups) => Tables::Groups(groups),
        Choice::ScopedUnique(table) => Tables::Scope(table),
        Choice::Guards | Choice::RequireUniqueAll => Tables::NoTables,
        Choice::RequireUnique | Choice::Adds => Tables::Unsupported,
    }
}

/// Only a write in the span prevents a later schema change in this arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if placed { Some(table) } else { None },
))]
pub(super) fn span_write<T>(table: T, placed: bool) -> Option<T> {
    if placed { Some(table) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if took_alternative { alternative } else { primary },
))]
pub(super) fn receipt_site<S>(took_alternative: bool, primary: S, alternative: S) -> S {
    if took_alternative { alternative } else { primary }
}
