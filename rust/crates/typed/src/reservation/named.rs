//! What a widened footprint names: the step of `Footprint::widened` that decides it.
//!
//! `RTDB.Writer.WidenedTurn.widen` is this list, with every table over all its rows and every section over its whole range.
//! The step names no less than the guards depend on. That it names no key, value or filter is its type. The Verus area is
//! `widened_turn`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one guard depends on: the table of its predicate, and each index section with the table it indexes. A section has
/// no table where its name is not one a commit can change.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Held<'a, T, S> {
    pub(super) table: &'a T,
    pub(super) sections: Vec<(&'a S, Option<T>)>,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The section is named beside the guard's table, and so is the table it indexes.
    pub(super) open spec fn holds_section<T, S>(
        tables: Seq<&T>, sections: Seq<(&S, &T)>, table: &T, section: (&S, Option<T>),
    ) -> bool {
        &&& sections.contains((section.0, table))
        &&& section.1 matches Some(own) ==> tables.contains(&own)
    }

    /// Everything the guard depends on is named.
    pub(super) open spec fn holds<T, S>(tables: Seq<&T>, sections: Seq<(&S, &T)>, one: Held<'_, T, S>) -> bool {
        &&& tables.contains(one.table)
        &&& forall|j: int| 0 <= j < one.sections@.len() ==>
                holds_section(tables, sections, one.table, #[trigger] one.sections@[j])
    }

    /// A longer list holds what the shorter one did, and its last item.
    proof fn pushed<X>(items: Seq<X>, last: X)
        ensures
            items.push(last).contains(last),
            forall|x: X| #[trigger] items.contains(x) ==> items.push(last).contains(x),
    {
        assert(items.push(last)[items.len() as int] == last);
        assert forall|x: X| #[trigger] items.contains(x) implies items.push(last).contains(x) by {
            let i = choose|i: int| 0 <= i < items.len() && items[i] == x;
            assert(items.push(last)[i] == x);
        }
    }
}

/// The tables and the sections of a footprint that every change of `held` changes too. Each section comes with the table of
/// the guard that names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < held@.len() ==> holds(out.0@, out.1@, #[trigger] held@[i]),
))]
pub(super) fn named<'a, T, S>(held: &'a [Held<'a, T, S>]) -> (Vec<&'a T>, Vec<(&'a S, &'a T)>) {
    let mut tables: Vec<&'a T> = Vec::new();
    let mut sections: Vec<(&'a S, &'a T)> = Vec::new();
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= held@.len(),
            forall|i: int| 0 <= i < at ==> holds(tables@, sections@, #[trigger] held@[i]),
        decreases held@.len() - at,
    ))]
    while at < held.len() {
        let one = &held[at];
        #[cfg(verus_keep_ghost)]
        proof! { pushed(tables@, one.table); }
        tables.push(one.table);
        let mut next = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < held@.len(),
                *one == held@[at as int],
                next <= one.sections@.len(),
                tables@.contains(one.table),
                forall|i: int| 0 <= i < at ==> holds(tables@, sections@, #[trigger] held@[i]),
                forall|j: int| 0 <= j < next ==> holds_section(tables@, sections@, one.table, #[trigger] one.sections@[j]),
            decreases one.sections@.len() - next,
        ))]
        while next < one.sections.len() {
            let section = &one.sections[next];
            #[cfg(verus_keep_ghost)]
            proof! { pushed(sections@, (section.0, one.table)); }
            sections.push((section.0, one.table));
            if let Some(own) = &section.1 {
                #[cfg(verus_keep_ghost)]
                proof! { pushed(tables@, own); }
                tables.push(own);
            }
            next += 1;
        }
        at += 1;
    }
    (tables, sections)
}
