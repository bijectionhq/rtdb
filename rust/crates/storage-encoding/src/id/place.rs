#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The unit of ownership a row's iid names (SHARD-v1 §1, §7): `Home`, the place of every row of a table declared with
/// no placement, or a placed table's four-byte iid prefix.
/// Every row of a database that never placed a table is at `Home`, and its iid is the whole 16-byte keyed digest.
///
/// **Ownership is decided by a cell, not by a place** (SHARD-v2 R57 §1): a place is the unit of locality, and the unit of
/// ownership is the 64-bit `rtdb_domain::cell::Cell` a row's iid starts with (`iid[0..4] ‖ iid[4..8]`). A place with one
/// owner at a cut is read by asking that owner (`sole_owner_at`); a place several shards own is read by asking each of
/// `owners_at`. `Home` has no cells and cannot be split.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Place {
    Home,
    At([u8; 4]),
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition that the default is Home.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Place {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Home))]
    fn default() -> Self { Self::Home }
}

#[cfg(verus_keep_ghost)]
verus! {

impl vstd::view::DeepView for Place {
    type V = Place;
    open spec fn deep_view(&self) -> Place { *self }
}

} // verus!

impl Place {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Home)))]
    pub fn is_home(&self) -> bool { matches!(self, Self::Home) }
}
