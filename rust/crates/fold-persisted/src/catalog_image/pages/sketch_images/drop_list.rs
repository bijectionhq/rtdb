//! The tables whose sketches a writer drops before a root, each once, with the time of the newest erase that the drop covers.
//!
//! Verus area `sketch_drop`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The list drops the sketches of the table `oid` for each erase through `through`.
pub(crate) open spec fn covers(drops: Seq<(u32, i64)>, oid: u32, through: i64) -> bool {
    exists|i: int| 0 <= i < drops.len() && (#[trigger] drops[i]).0 == oid && through <= drops[i].1
}

/// The list drops the sketches of the table `oid`.
pub(crate) open spec fn names(drops: Seq<(u32, i64)>, oid: u32) -> bool { covers(drops, oid, i64::MIN) }

/// The list names each table once.
pub(crate) open spec fn once(drops: Seq<(u32, i64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < drops.len() ==> (#[trigger] drops[i]).0 != (#[trigger] drops[j]).0
}

/// `next` drops all that `drops` does, and of the other tables at most `oid`.
pub(crate) open spec fn adds(drops: Seq<(u32, i64)>, next: Seq<(u32, i64)>, oid: u32) -> bool {
    &&& forall|other: u32, through: i64| #[trigger] covers(drops, other, through) ==> covers(next, other, through)
    &&& forall|other: u32| #[trigger] names(next, other) ==> names(drops, other) || other == oid
    &&& once(drops) ==> once(next)
}

}

/// The list with the table `oid`, dropped through `through` at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures covers(out@, oid, through), adds(drops@, out@, oid)))]
fn with_table(drops: Vec<(u32, i64)>, oid: u32, through: i64) -> Vec<(u32, i64)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = drops@; }
    let mut next = drops;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= next@.len(),
            next@ == before, before == drops@,
            forall|j: int| 0 <= j < i ==> (#[trigger] before[j]).0 != oid,
        decreases next@.len() - i,
    ))]
    while i < next.len() {
        let held = next[i];
        if held.0 == oid {
            if held.1 < through { next[i] = (oid, through); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(next@[i as int].0 == oid && through <= next@[i as int].1);
                assert forall|j: int| 0 <= j < before.len() implies
                    (#[trigger] next@[j]).0 == before[j].0 && before[j].1 <= next@[j].1 by {}
                assert forall|other: u32, least: i64| #[trigger] covers(before, other, least) implies covers(next@, other, least) by {
                    let j = choose|j: int| 0 <= j < before.len() && (#[trigger] before[j]).0 == other && least <= before[j].1;
                    assert(next@[j].0 == other && least <= next@[j].1);
                }
                assert forall|other: u32| #[trigger] names(next@, other) implies names(before, other) by {
                    let j = choose|j: int| 0 <= j < next@.len() && (#[trigger] next@[j]).0 == other && i64::MIN <= next@[j].1;
                    assert(before[j].0 == other);
                }
                if once(before) {
                    assert forall|a: int, b: int| 0 <= a < b < next@.len()
                        implies (#[trigger] next@[a]).0 != (#[trigger] next@[b]).0 by { assert(before[a].0 != before[b].0); }
                }
            }
            return next;
        }
        i += 1;
    }
    next.push((oid, through));
    #[cfg(verus_keep_ghost)]
    proof! {
        let last = before.len() as int;
        assert(next@[last] == (oid, through));
        assert forall|j: int| 0 <= j < before.len() implies #[trigger] next@[j] == before[j] by {}
        assert forall|other: u32, least: i64| #[trigger] covers(before, other, least) implies covers(next@, other, least) by {
            let j = choose|j: int| 0 <= j < before.len() && (#[trigger] before[j]).0 == other && least <= before[j].1;
            assert(next@[j].0 == other && least <= next@[j].1);
        }
        assert forall|other: u32| #[trigger] names(next@, other) implies names(before, other) || other == oid by {
            let j = choose|j: int| 0 <= j < next@.len() && (#[trigger] next@[j]).0 == other && i64::MIN <= next@[j].1;
            if j < last { assert(before[j].0 == other); }
        }
    }
    next
}

/// The list with each of the tables, dropped through `through` at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|oid: u32, least: i64| #[trigger] covers(drops@, oid, least) ==> covers(out@, oid, least),
    forall|i: int| 0 <= i < tables@.len() ==> covers(out@, #[trigger] tables@[i], through),
    forall|oid: u32| #[trigger] names(out@, oid) ==> names(drops@, oid) || tables@.contains(oid),
    once(drops@) ==> once(out@),
))]
fn with_all(drops: Vec<(u32, i64)>, tables: &[u32], through: i64) -> Vec<(u32, i64)> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = drops@; }
    let mut next = drops;
    let mut n = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n <= tables@.len(),
            forall|oid: u32, least: i64| #[trigger] covers(before, oid, least) ==> covers(next@, oid, least),
            forall|i: int| 0 <= i < n ==> covers(next@, #[trigger] tables@[i], through),
            forall|oid: u32| #[trigger] names(next@, oid) ==> names(before, oid) || tables@.contains(oid),
            once(before) ==> once(next@),
        decreases tables@.len() - n,
    ))]
    while n < tables.len() {
        let oid = tables[n];
        #[cfg(verus_keep_ghost)]
        proof! { assert(tables@.contains(oid)); }
        next = with_table(next, oid, through);
        n += 1;
    }
    next
}

/// The drops of a writer. `named` are the tables that an erase of the lineage names, each once. `unnamed` are those that may
/// hold a value which the erase admitted at `erase` took without naming them. `unreadable` are those whose sketch page this
/// replica cannot read, for which any drop is enough. A drop through 0 covers no erase, since each is admitted later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|oid: u32, through: i64| #[trigger] covers(named@, oid, through) ==> covers(out@, oid, through),
    forall|i: int| 0 <= i < unnamed@.len() ==> covers(out@, #[trigger] unnamed@[i], erase),
    forall|i: int| 0 <= i < unreadable@.len() ==> covers(out@, #[trigger] unreadable@[i], 0),
    forall|oid: u32| #[trigger] names(out@, oid)
        ==> names(named@, oid) || unnamed@.contains(oid) || unreadable@.contains(oid),
    once(named@) ==> once(out@),
))]
pub(super) fn sketch_drops(named: Vec<(u32, i64)>, unnamed: &[u32], erase: i64, unreadable: &[u32]) -> Vec<(u32, i64)> {
    with_all(with_all(named, unnamed, erase), unreadable, 0)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_table_is_named_once_with_the_newest_erase_that_its_drop_covers() {
        let drops = sketch_drops(vec![(4, 10), (2, 30)], &[4, 2, 7], 20, &[2, 9]);
        assert_eq!(drops, [(4, 20), (2, 30), (7, 20), (9, 0)]);
        assert_eq!(sketch_drops(Vec::new(), &[], 0, &[]), []);
    }
}
