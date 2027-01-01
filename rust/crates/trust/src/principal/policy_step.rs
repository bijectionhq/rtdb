//! Which configured entry decides a database for an account, and who is the one root account.
//!
//! An account has entries for named databases and one default, `*`. The entry of the database decides alone where there is
//! one, also if it gives less than the default. An account that the configuration does not name has a default without any
//! right. The Verus area `configured_grant` checks this file.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, collections::BTreeMap};

use crate::rights::{Right, RightSet};
use rtdb_scalar::text_lookup::under;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::text_order::{texts_compare_by_their_bytes, two_texts};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// The entry that decides `database` and the name it stands under: that of the database, or else the default `*`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures btree_map_inv(entries) ==> {
        ||| exists|held: String| #[trigger] entries@.contains_key(held) && held@ == database@
            && out.0@ == database@ && *out.1 == entries@[held]
        ||| (forall|held: String| #[trigger] entries@.contains_key(held) ==> held@ != database@)
            && out.0@ == "*"@ && *out.1 == *default
    },
))]
pub(crate) fn deciding<'a, 'n, G>(
    entries: &'a BTreeMap<String, G>, default: &'a G, database: &'n str,
) -> (&'n str, &'a G) {
    match under(entries, database) {
        Some(grant) => (database, grant),
        None => ("*", default),
    }
}

/// A policy revision includes an implicit denial exactly when no default is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(entries) ==> (out <==> (forall|held: String|
        #[trigger] entries@.contains_key(held) ==> held@ != "*"@)),
))]
pub(super) fn needs_implicit_denial<G>(entries: &BTreeMap<String, G>) -> bool {
    under(entries, "*").is_none()
}

/// The footprint cache records whether any grant seen so far permits a whole footprint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> seen || rights.holds(Right::ReadFootprint),
))]
pub(super) fn include_footprint(seen: bool, rights: RightSet) -> bool {
    seen || rights.contains(Right::ReadFootprint)
}

/// A role has no configured rights, even when it also carries a proved account.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    configured is None ==> out.mask() == 0,
    configured matches Some(rights) ==> out == rights,
))]
pub(super) fn configured_rights(configured: Option<RightSet>) -> RightSet {
    match configured {
        Some(rights) => rights,
        None => RightSet::empty(),
    }
}

/// Whether `user` is the root account `root` of a configuration that has this account alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (root_alone && user@ == root@)))]
pub fn is_root(root_alone: bool, user: &str, root: &str) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        texts_compare_by_their_bytes();
        two_texts(user@, root@);
    }
    root_alone && matches!(str::cmp(user, root), Ordering::Equal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_entry_of_a_database_decides_alone_and_any_other_falls_to_the_default() {
        let entries = BTreeMap::from([("orders".to_owned(), 1), ("orders2".to_owned(), 2)]);
        assert_eq!(deciding(&entries, &9, "orders"), ("orders", &1));
        for other in ["order", "orders3", "", "ORDERS", "*"] {
            assert_eq!(deciding(&entries, &9, other), ("*", &9), "{other}");
        }
    }

    #[test]
    fn only_the_exact_name_is_the_root_account_and_only_where_it_is_alone() {
        assert!(is_root(true, "rtdb", "rtdb"));
        assert!(!is_root(false, "rtdb", "rtdb"));
        for other in ["", "rtd", "rtdb ", "RTDB"] {
            assert!(!is_root(true, other, "rtdb"), "{other}");
        }
    }
}
