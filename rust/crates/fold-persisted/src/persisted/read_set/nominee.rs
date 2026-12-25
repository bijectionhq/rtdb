//! The key that a stored put names where its header and the bytes of its id tell all of it. The Verus area is `primary_walk`.

#![allow(unexpected_cfgs)]

use rtdb_format::key_bound::in_payload;

#[cfg(verus_keep_ghost)]
use rtdb_format::key_bound::{tagged, within};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A range of binary ids in a table whose rows no unit column masks. Only there does the header of a put tell whether an erase
/// hides it, so a row need not be decoded.
pub struct HeaderRange<'a> { lo: &'a [u8], hi: &'a [u8] }

#[cfg(verus_keep_ghost)]
verus! {

impl HeaderRange<'_> {
    /// The payloads `[lo, hi)`. An empty `hi` leaves them unbounded.
    pub closed spec fn ends(self) -> (Seq<u8>, Seq<u8>) { (self.lo@, self.hi@) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> HeaderRange<'a> {
    /// `unit_columns` are the columns that a mask of the table reads, `binary` the payloads of a range within binary ids.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> unit_columns@.len() == 0 && binary is Some,
        out matches Some(range) ==> range.ends() == ((binary->Some_0).0@, (binary->Some_0).1@),
    ))]
    pub fn of(unit_columns: &[&str], binary: Option<(&'a [u8], &'a [u8])>) -> Option<Self> {
        if unit_columns.len() > 0 { return None; }
        match binary {
            Some((lo, hi)) => Some(Self { lo, hi }),
            None => None,
        }
    }

    /// The typed key of a put with the bytes `id`, unless an erase hides it, its row was given out or the range leaves it out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> !hidden && !given && within(self.ends().0, self.ends().1, id@),
        out matches Some(key) ==> key@ == tagged(tag, id@),
    ))]
    pub fn key(&self, tag: u8, id: &[u8], hidden: bool, given: bool) -> Option<Vec<u8>> {
        if hidden || given || !in_payload(self.lo, self.hi, id) { return None; }
        Some(typed_key(tag, id))
    }
}

/// A payload with the tag of its type before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == tagged(tag, payload@)))]
pub fn typed_key(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(payload.len().saturating_add(1));
    key.push(tag);
    key.extend_from_slice(payload);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= tagged(tag, payload@)); }
    key
}
