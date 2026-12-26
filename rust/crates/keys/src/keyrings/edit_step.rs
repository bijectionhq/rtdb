//! What one edit does to the state of a keyring that it finds.
//!
//! A shared keyring gives an object the ordinal after every one that it names, so no two objects are sealed under one
//! (`next_ordinal`), and it never names an ordinal twice (`name_step`). A successor goes on a leaf only over exactly the
//! successors that its patch was built from, and an edit that landed is not made again (`successor_step`).
//!
//! The Verus area `keyring_edit` proves this file. The link area of the same name binds the fresh ordinal to Lean
//! `RTDB.Erase.OrdinalAllocation` and the successor to `RTDB.Erase.PageSuccessors`.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

/// What the keyring does with a name for an ordinal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum NameStep {
    Name,
    /// The ordinal has this name.
    Keep,
    /// The ordinal has another name.
    Refuse,
}

/// What the keyring does with a change of a leaf's successors.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: keyring_edit
pub(super) enum SuccessorStep {
    /// The leaf shows that the change landed.
    Keep,
    Write,
    /// The leaf is no longer the one that the change was built from.
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use axiom_key_obeys_cmp_spec_meaning;

/// The question was put to the entry at `at`, and it said this.
pub(super) open spec fn told<V, F: Fn(&V) -> bool>(names: Map<u32, V>, is_it: F, at: u32, said: bool) -> bool {
    names.contains_key(at) && call_ensures(is_it, (&names[at],), said)
}

/// No entry is the one that is asked for, and each has a smaller ordinal than `at`.
pub(super) open spec fn fresh_among<V, F: Fn(&V) -> bool>(names: Map<u32, V>, is_it: F, at: int) -> bool {
    forall|held: u32| #[trigger] names.contains_key(held) ==> held < at && told(names, is_it, held, false)
}

pub(super) open spec fn number(at: Option<u32>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

/// The ordinal after `greatest`, the greatest that has a name.
// lean-link: keyring_edit = RTDB.Erase.OrdinalAllocation.Step
pub(super) open spec fn fresh_ordinal(greatest: Option<nat>) -> nat {
    match greatest { Some(greatest) => greatest + 1, None => 0 }
}

/// `landed` says that the leaf shows the change, and `same_base` that it holds what the change was built from.
// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.swap
pub(super) open spec fn edited(landed: bool, same_base: bool) -> SuccessorStep {
    if landed { SuccessorStep::Keep } else if same_base { SuccessorStep::Write } else { SuccessorStep::Refuse }
}

// lean-link: keyring_edit = RTDB.Erase.PageSuccessors.nearest
pub(super) open spec fn same_scope_spec(recorded: nat, reader: nat) -> bool {
    recorded == reader
}

}

/// One lookup in a nearest-first walk. Each identifier is the complete 16-byte database name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_scope_spec(scope as nat, database as nat),
))]
pub(super) fn same_scope(scope: u128, database: u128) -> bool {
    scope == database
}

/// The ordinal for an object that the keyring names at `named`, with `greatest` the greatest ordinal that has a name.
/// `None` past the last ordinal of a unit seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        named matches Some(named) ==> (out is Some <==> named <= u16::MAX) && (out matches Some(out) ==> out == named),
        named is None ==> (out is Some <==> fresh_ordinal(number(greatest)) <= u16::MAX)
            && (out matches Some(out) ==> out == fresh_ordinal(number(greatest))),
))]
pub(super) fn next_ordinal(named: Option<u32>, greatest: Option<u32>) -> Option<u16> {
    let ordinal = match (named, greatest) {
        (Some(named), _) => named,
        (None, None) => 0,
        (None, Some(greatest)) => {
            if greatest >= u16::MAX as u32 {
                return None;
            }
            greatest + 1
        }
    };
    if ordinal > u16::MAX as u32 { None } else { Some(ordinal as u16) }
}

/// The ordinal of an object on a keyring: the one at which `names` holds it, and otherwise one after every ordinal with a name.
/// `None` where that is past the last ordinal of a unit seal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        obeys_cmp::<u32>(), btree_map_inv(names),
        forall|held: &V| #[trigger] call_requires(is_it, (held,)),
    ensures
        out matches Some(at) ==> told(names@, is_it, at as u32, true) || fresh_among(names@, is_it, at as int),
        out is None ==> exists|held: u32| #[trigger] names@.contains_key(held) && held >= u16::MAX,
))]
pub(super) fn ordinal_among<V, F: Fn(&V) -> bool>(names: &BTreeMap<u32, V>, is_it: F) -> Option<u16> {
    let walk = names.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = walk.remaining(); }
    let mut greatest: Option<u32> = None;
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            forall|held: &V| #[trigger] call_requires(is_it, (held,)),
            forall|k: int| 0 <= k < all.len() ==> names@.contains_key(*(#[trigger] all[k]).0) && names@[*all[k].0] == *all[k].1,
            forall|held: u32| #[trigger] names@.contains_key(held) ==> all.contains((&held, &names@[held])),
            greatest matches Some(greatest) ==> names@.contains_key(greatest),
            iter.index@ > 0 ==> greatest is Some,
            forall|k: int| 0 <= k < iter.index@ ==> told(names@, is_it, *(#[trigger] all[k]).0, false)
                && (greatest matches Some(g) && *all[k].0 <= g),
    ))]
    for (ordinal, held) in walk {
        #[cfg(verus_keep_ghost)]
        proof! { assert(all[iter.index@ as int] == (ordinal, held)); }
        if is_it(held) {
            return next_ordinal(Some(*ordinal), None);
        }
        let raises = match greatest {
            Some(greatest) => greatest < *ordinal,
            None => true,
        };
        if raises {
            greatest = Some(*ordinal);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(names@.contains_key(*ordinal) && names@[*ordinal] == *held);
            assert(told(names@, is_it, *ordinal, false));
            assert(greatest matches Some(g) && *ordinal <= g);
        }
    }
    let out = next_ordinal(None, greatest);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(at) = out {
            assert forall|held: u32| #[trigger] names@.contains_key(held) implies held < at && told(names@, is_it, held, false) by {
                let k = choose|k: int| 0 <= k < all.len() && all[k] == (&held, &names@[held]);
                assert(*all[k].0 == held);
            }
        }
    }
    out
}

/// `held` is the name of the ordinal, `None` for one without: whether it is this name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Name <==> held is None,
        out is Keep <==> held == Some(true),
))]
pub(super) fn name_step(held: Option<bool>) -> NameStep {
    match held {
        None => NameStep::Name,
        Some(true) => NameStep::Keep,
        Some(false) => NameStep::Refuse,
    }
}

/// The step for a change of a leaf's successors, as `edited` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == edited(landed, same_base)))]
pub(super) fn successor_step(landed: bool, same_base: bool) -> SuccessorStep {
    if landed {
        SuccessorStep::Keep
    } else if same_base {
        SuccessorStep::Write
    } else {
        SuccessorStep::Refuse
    }
}
