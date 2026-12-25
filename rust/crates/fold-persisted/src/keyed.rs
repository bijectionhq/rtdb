//! A map by table whose changes name the one entry that they make.
//!
//! [`Tables`] is what the live tables and the table definitions ask of the persistent map: it gives back what was put into it,
//! and putting one entry leaves the others. [`change_one`] is a change of one entry. The Verus area `one_table` proves it and
//! `live_install` proves the group of writes; that `imbl::OrdMap` is a map is the premise of both.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_value::id::TableRef;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Shown<K, L> {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<K, L, M> Shown<K, L> for M {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    pub trait Shown<K, L> {
        spec fn held(&self, table: K) -> Option<L>;
    }

    pub open spec fn owned<L>(held: Option<&L>) -> Option<L> {
        match held { Some(table) => Some(*table), None => None }
    }

    /// `change` makes `made` from the entry `held`.
    pub open spec fn makes<L, E, Change: FnOnce(Option<&L>) -> Result<L, E>>(change: Change, held: Option<L>, made: L) -> bool {
        exists|given: Option<&L>| owned(given) == held && #[trigger] call_ensures(change, (given,), Ok::<L, E>(made))
    }

    /// `after` holds `made` for `table`, and for every other table what `before` held.
    pub open spec fn only<K, L, M: Shown<K, L>>(before: M, after: M, table: K, made: L) -> bool {
        forall|other: K| #[trigger] after.held(other) == if other == table { Some(made) } else { before.held(other) }
    }
}

/// The entries by table.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Tables<K, L>: Shown<K, L> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures owned(out) == self.held(*table)))]
    fn get(&self, table: &K) -> Option<&L>;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        ensures forall|other: K| #[trigger] final(self).held(other)
            == if other == table { Some(made) } else { old(self).held(other) },
    ))]
    fn set(&mut self, table: K, made: L);
}

/// Believed of `imbl`, which has no proof here: `insert` puts one entry in place and leaves the others, in this map alone and not
/// in the maps that share its nodes, and `get` gives the entry of its key. `a_shared_map_is_a_map` compares it with a plain one.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<'a, L: Clone> Tables<&'a TableRef, L> for imbl::OrdMap<TableRef, L> {
    fn get(&self, table: &&'a TableRef) -> Option<&L> { imbl::OrdMap::get(self, *table) }
    fn set(&mut self, table: &'a TableRef, made: L) { self.insert(table.clone(), made); }
}

/// Puts what `change` makes of the entry of `table` in its place. No other entry changes, and a refusal changes none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|held: Option<&L>| #[trigger] call_requires(change, (held,)),
    ensures
        out is Ok ==> exists|made: L| #[trigger] makes(change, old(tables).held(table), made)
            && only(*old(tables), *final(tables), table, made),
        out is Err ==> *final(tables) == *old(tables),
))]
pub(crate) fn change_one<K: Copy, L, E, M: Tables<K, L>, Change: FnOnce(Option<&L>) -> Result<L, E>>(
    tables: &mut M, table: K, change: Change,
) -> Result<(), E> {
    let held = tables.get(&table);
    let made = match change(held) {
        Ok(made) => made,
        Err(refused) => return Err(refused),
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(makes(change, tables.held(table), made)); }
    tables.set(table, made);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use super::*;

    #[test]
    fn a_shared_map_is_a_map() {
        let names: Vec<_> = (0..200).map(|i| TableRef::new("public", &format!("t{}", i * 37 % 200))).collect();
        let shows = |shared: &imbl::OrdMap<TableRef, usize>, plain: &BTreeMap<TableRef, usize>| {
            for name in &names { assert_eq!(Tables::get(shared, &name), plain.get(name), "{name:?}"); }
        };
        let (mut shared, mut plain) = (imbl::OrdMap::new(), BTreeMap::new());
        let mut before = Vec::new();
        for (made, name) in names.iter().chain(&names[..50]).enumerate() {
            if made % 50 == 0 { before.push((shared.clone(), plain.clone())); }
            shared.set(name, made);
            plain.insert(name.clone(), made);
            shows(&shared, &plain);
        }
        for (shared, plain) in &before { shows(shared, plain); }
    }
}
