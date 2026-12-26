//! Which floor a scoped read misses, and which declaration governs a row. Verus area `w21_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the catalog says of a table's rows at a cut.
pub enum RowRule<V> {
    Governed(V),
    /// The table is declared without a label column.
    Ungoverned,
    /// No live declaration names the table.
    Undeclared,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn missed<F>(position: u64, floor: Option<(u64, F)>) -> Option<F> {
    match floor {
        Some((least, at)) => if position < least { Some(at) } else { None },
        None => None,
    }
}

/// `definition` holds whether the declaration is dropped, and its label column.
pub open spec fn rule<V>(builtin: Option<V>, definition: Option<(bool, Option<V>)>) -> RowRule<V> {
    match (builtin, definition) {
        (Some(label), _) => RowRule::Governed(label),
        (None, Some((false, Some(label)))) => RowRule::Governed(label),
        (None, Some((false, None))) => RowRule::Ungoverned,
        _ => RowRule::Undeclared,
    }
}

pub open spec fn label_of<V>(rule: RowRule<V>) -> Option<V> {
    match rule { RowRule::Governed(label) => Some(label), _ => None }
}

pub open spec fn image_label<V>(rule: RowRule<V>) -> Option<Option<V>> {
    if rule is Undeclared { None } else { Some(label_of(rule)) }
}

pub open spec fn both<A, B>(one: Option<A>, other: Option<B>) -> Option<(A, B)> {
    match (one, other) { (Some(a), Some(b)) => Some((a, b)), _ => None }
}

}

/// The floor that a cut at `position` lies before, if it does. A cut at its floor holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missed(position, floor),
))]
pub(crate) fn missed_floor<F>(position: u64, floor: Option<(u64, F)>) -> Option<F> {
    match floor {
        Some((least, at)) => if position < least { Some(at) } else { None },
        None => None,
    }
}

/// The floor that a refusal names: only one that a restore undid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if undone { Some(floor) } else { None },
))]
pub(crate) fn undone_floor(undone: bool, floor: u64) -> Option<u64> {
    if undone { Some(floor) } else { None }
}

/// The cut that a reply names: the projected one, and the empty one where nothing is committed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match projected { Some(cut) => cut, None => empty },
))]
pub(crate) fn reply_basis<C>(projected: Option<C>, empty: C) -> C {
    match projected {
        Some(cut) => cut,
        None => empty,
    }
}

/// A publication is read only for a hold that stands, at a cut that has a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == both(hold, cut),
))]
pub(crate) fn sought_publication<H, C>(hold: Option<H>, cut: Option<C>) -> Option<(H, C)> {
    match (hold, cut) {
        (Some(held), Some(at)) => Some((held, at)),
        _ => None,
    }
}

/// What governs the rows of a table. A builtin label comes before any declaration, and a dropped one governs nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rule(builtin, definition),
))]
pub(crate) fn row_rule<V>(builtin: Option<V>, definition: Option<(bool, Option<V>)>) -> RowRule<V> {
    if let Some(label) = builtin {
        return RowRule::Governed(label);
    }
    match definition {
        Some((false, Some(label))) => RowRule::Governed(label),
        Some((false, None)) => RowRule::Ungoverned,
        _ => RowRule::Undeclared,
    }
}

/// The label column that an event is judged by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == label_of(rule),
))]
pub(crate) fn governing<V>(rule: RowRule<V>) -> Option<V> {
    match rule {
        RowRule::Governed(label) => Some(label),
        _ => None,
    }
}

/// The label column that a row image is judged by. The outer `None` hides every image of a table without a declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == image_label(rule),
))]
pub(crate) fn image_rule<V>(rule: RowRule<V>) -> Option<Option<V>> {
    match rule {
        RowRule::Governed(label) => Some(Some(label)),
        RowRule::Ungoverned => Some(None),
        RowRule::Undeclared => None,
    }
}

/// A reader of some labels sees no row of a table without a label column.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scoped && !governed),
))]
pub(crate) fn hides_unlabelled(governed: bool, scoped: bool) -> bool {
    scoped && !governed
}
