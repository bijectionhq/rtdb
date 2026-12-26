//! Which names a storage domain may have, and what a drifted service still guarantees.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `[a-z0-9-]` in ASCII.
pub open spec fn plain(byte: u8) -> bool { 97 <= byte <= 122 || 48 <= byte <= 57 || byte == 45 }

/// A name that is safe in object keys, encryption contexts and IAM conditions.
pub open spec fn domain_name(name: Seq<u8>) -> bool {
    1 <= name.len() <= 63 && forall|i: int| 0 <= i < name.len() ==> plain(#[trigger] name[i])
}

}

/// Whether a byte is a lowercase letter, a digit or a hyphen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plain(byte)))]
pub(super) fn is_plain(byte: u8) -> bool {
    (byte >= 97 && byte <= 122) || (byte >= 48 && byte <= 57) || byte == 45
}

/// Whether a name has 1 to 63 bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= length <= 63))]
pub(super) fn name_fits(length: usize) -> bool {
    length != 0 && length <= 63
}

/// Whether a storage domain may have the name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> domain_name(name@)))]
pub(super) fn names_domain(name: &[u8]) -> bool {
    if !name_fits(name.len()) {
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= name@.len() <= 63,
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> plain(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !is_plain(name[at]) {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether the service says that its replica is in step. `ceiling` is what its media guarantee while they show no drift.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (ceiling && !drifted)))]
pub(super) fn is_in_step(drifted: bool, ceiling: bool) -> bool {
    ceiling && !drifted
}
