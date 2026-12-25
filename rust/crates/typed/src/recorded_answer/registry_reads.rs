//! Whether an answer was read through the registries that its query names, and through no other.
//!
//! A held answer is judged by the ranges of the registry that it notes. If a selector of the query had no range there, or the
//! range of another one, a commit that adds a member would pass unseen and the old answer would stand.
//!
//! The Verus area is `registry_reads`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::lex;
use std::cmp::Ordering;

/// One part of a registry: the table and the place that hold its rows, the family whose members they name, and the keys.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Part<'a> {
    pub(super) schema: &'a [u8],
    pub(super) table: &'a [u8],
    pub(super) place: &'a [u8],
    pub(super) family: &'a [u8],
    pub(super) keys: (&'a [u8], &'a [u8]),
}

/// What a selector of the query asks: a part, at the valid times `during`.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Sought<'a> { pub(super) part: Part<'a>, pub(super) during: (i64, i64) }

/// What the read noted. A registry without valid time notes no window.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Noted<'a> { pub(super) part: Part<'a>, pub(super) during: Option<(i64, i64)> }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn one_part(a: Part<'_>, b: Part<'_>) -> bool {
    &&& a.schema@ == b.schema@ && a.table@ == b.table@
    &&& a.place@ == b.place@ && a.family@ == b.family@
    &&& a.keys.0@ == b.keys.0@ && a.keys.1@ == b.keys.1@
}

/// The read noted just what the selector asks.
pub(super) open spec fn noted_as(sought: Sought<'_>, noted: Noted<'_>) -> bool {
    one_part(sought.part, noted.part) && (noted.during matches Some(during) ==> during == sought.during)
}

/// Each selector has its own note, in turn, and there is no note besides.
pub(super) open spec fn all_noted(sought: Seq<Sought<'_>>, noted: Seq<Noted<'_>>) -> bool {
    sought.len() == noted.len() && forall|i: int| 0 <= i < sought.len() ==> noted_as(#[trigger] sought[i], noted[i])
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a@ == b@)))]
fn same(a: &[u8], b: &[u8]) -> bool { matches!(lex::compare(a, b), Ordering::Equal) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == all_noted(sought@, noted@)))]
pub(super) fn reads_what_is_named(sought: &[Sought<'_>], noted: &[Noted<'_>]) -> bool {
    if sought.len() != noted.len() { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= sought@.len(), sought@.len() == noted@.len(),
            forall|i: int| 0 <= i < at ==> noted_as(#[trigger] sought@[i], noted@[i]),
        decreases sought@.len() - at,
    ))]
    while at < sought.len() {
        let (asked, read) = (&sought[at], &noted[at]);
        let (a, b) = (&asked.part, &read.part);
        let timed = match read.during {
            Some((from, to)) => from == asked.during.0 && to == asked.during.1,
            None => true,
        };
        let fits = same(a.schema, b.schema) && same(a.table, b.table) && same(a.place, b.place) && same(a.family, b.family)
            && same(a.keys.0, b.keys.0) && same(a.keys.1, b.keys.1) && timed;
        #[cfg(verus_keep_ghost)]
        proof! { assert(fits == noted_as(sought@[at as int], noted@[at as int])); }
        if !fits { return false; }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_selector_without_its_own_note_or_a_note_too_many_is_found() {
        let part = |family: &'static [u8]| Part { schema: b"app", table: b"teams", place: b"p", family, keys: (b"a", b"b") };
        let sought = |family| Sought { part: part(family), during: (3, 4) };
        let noted = |family, during| Noted { part: part(family), during };
        assert!(reads_what_is_named(&[], &[]));
        assert!(reads_what_is_named(&[sought(b"x"), sought(b"y")], &[noted(b"x", None), noted(b"y", Some((3, 4)))]));
        assert!(!reads_what_is_named(&[sought(b"x")], &[noted(b"x", Some((3, 5)))]));
        assert!(!reads_what_is_named(&[sought(b"x")], &[noted(b"y", None)]));
        assert!(!reads_what_is_named(&[sought(b"x")], &[]));
        assert!(!reads_what_is_named(&[], &[noted(b"x", None)]));
    }
}
