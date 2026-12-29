//! What a replica does with the sketch page of a table, by how it holds the page.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a replica holds a sketch page.
#[derive(Clone, Copy)]
pub(super) enum Holding {
    /// As stored, with its plaintext.
    Stored,
    /// Stored, and punctured before this replica read it.
    Punctured,
    /// Named and not yet stored, with its plaintext.
    Named,
    /// Named and not yet stored, over sketches that this replica cannot read.
    Unencodable,
}

/// What becomes of the page of a table when a root is prepared.
#[derive(Clone, Copy)]
pub(super) enum Renaming {
    Keep,
    Drop,
    /// A new page over the sketches that the registry holds.
    Encode,
    /// A new page whose plaintext this replica does not have.
    Blank,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The sketches of a table are beyond this replica's reach: it cannot read their page, and no clear came after it.
pub open spec fn lost(changed: bool, unreadable: bool, cleared: bool) -> bool {
    unreadable && !(changed && cleared)
}
}

/// Whether the replica has the plaintext of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (page is Stored || page is Named),
))]
pub(super) fn is_readable(page: Holding) -> bool {
    matches!(page, Holding::Stored | Holding::Named)
}

/// Whether the sketches changed since their page was punctured, so that this replica cannot store the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> page is Unencodable,
))]
pub(super) fn is_pending(page: Holding) -> bool {
    matches!(page, Holding::Unencodable)
}

/// Whether an image takes the page from the root that names it before the two are compared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> page is Stored,
))]
pub(super) fn awaits_root(page: Holding) -> bool {
    !matches!(page, Holding::Stored)
}

/// The oid that a table had, where it was renewed since.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held is Some && held->Some_0 != now,
        out is Some ==> out == held,
))]
pub(super) fn renewed_from(held: Option<u32>, now: u32) -> Option<u32> {
    match held { Some(was) if was != now => Some(was), _ => None }
}

/// What becomes of a table's page. A clear since the last root makes the sketches of an unreadable page known again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !changed,
        out is Blank <==> changed && lost(changed, unreadable, cleared),
        out is Drop <==> changed && !lost(changed, unreadable, cleared) && empty,
        out is Encode <==> changed && !lost(changed, unreadable, cleared) && !empty,
))]
pub(super) fn renaming(changed: bool, unreadable: bool, cleared: bool, empty: bool) -> Renaming {
    if !changed {
        Renaming::Keep
    } else if unreadable && !cleared {
        Renaming::Blank
    } else if empty {
        Renaming::Drop
    } else {
        Renaming::Encode
    }
}

/// Whether the registry gives up the sketches that it holds of a table, since they are not all that the table has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lost(changed, unreadable, cleared) && !empty),
))]
pub(super) fn forgets(changed: bool, unreadable: bool, cleared: bool, empty: bool) -> bool {
    unreadable && !empty && (!changed || !cleared)
}

/// Whether two things that are both known differ. `None` where one of them is not known.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(false),
))]
pub(super) fn differs(same: Option<bool>) -> bool {
    match same { Some(same) => !same, None => false }
}

/// Whether the page that a root names is the one held here: a punctured page by its digest too, one not yet stored by its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        page is Stored ==> !out,
        page is Punctured ==> out == same_page,
        page is Named || page is Unencodable ==> out == same_name,
))]
pub(super) fn takes_page(page: Holding, same_page: bool, same_name: bool) -> bool {
    match page {
        Holding::Stored => false,
        Holding::Punctured => same_page,
        Holding::Named | Holding::Unencodable => same_name,
    }
}

/// Whether a sketch may hold a value of the erase: in the issuer's own database until its image passes the erase, and in
/// another until the sketches were dropped for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures own ==> out == before, !own ==> out == undropped,
))]
pub(super) fn may_hold_erased(own: bool, before: bool, undropped: bool) -> bool {
    if own { before } else { undropped }
}

/// Whether a table was sketched before an erase. One whose sketches are in no register may have been.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> predate == Some(false),
))]
pub(super) fn sketched_before(predate: Option<bool>) -> bool {
    match predate { Some(predate) => predate, None => true }
}
