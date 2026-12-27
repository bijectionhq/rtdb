//! Names, page turns, tenure and pacing rules for the bindings of receipt keys.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a sweep does with the binding at hand.
pub(crate) enum BirthTurn {
    /// Its key is not over.
    Keep,
    /// The page deleted as many as it may.
    Stop,
    Drop,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn may_bind_rule(valid: bool, same_feed: bool, member: bool) -> bool {
    valid && member && same_feed
}

/// The value of one hexadecimal digit, in either case.
pub open spec fn digit_of(byte: u8) -> Option<u8> {
    if 48 <= byte <= 57 {
        Some((byte - 48) as u8)
    } else if 65 <= byte <= 70 {
        Some((byte - 55) as u8)
    } else if 97 <= byte <= 102 {
        Some((byte - 87) as u8)
    } else {
        None
    }
}

pub open spec fn byte_of(high: u8, low: u8) -> Option<u8> {
    match (digit_of(high), digit_of(low)) {
        (Some(high), Some(low)) => Some((high * 16 + low) as u8),
        _ => None,
    }
}

pub open spec fn byte_at(hex: Seq<u8>, i: int) -> Option<u8> {
    byte_of(hex[2 * i], hex[2 * i + 1])
}

/// `hex` spells `bytes`, two digits for each.
pub open spec fn spells(hex: Seq<u8>, bytes: Seq<u8>) -> bool {
    &&& hex.len() == 2 * bytes.len()
    &&& forall|i: int| 0 <= i < bytes.len() ==> (#[trigger] byte_at(hex, i)) == Some(bytes[i])
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == digit_of(byte)))]
fn hex_digit(byte: u8) -> Option<u8> {
    if byte < 48 {
        None
    } else if byte <= 57 {
        Some(byte - 48)
    } else if byte < 65 {
        None
    } else if byte <= 70 {
        Some(byte - 55)
    } else if byte < 97 {
        None
    } else if byte <= 102 {
        Some(byte - 87)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == byte_of(high, low)))]
fn hex_byte(high: u8, low: u8) -> Option<u8> {
    match (hex_digit(high), hex_digit(low)) {
        (Some(high), Some(low)) => Some(high * 16 + low),
        _ => None,
    }
}

/// The bytes that `hex` spells. `None` where a digit is left over or is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bytes) => spells(hex@, bytes@),
        None => hex@.len() % 2 != 0
            || exists|i: int| 0 <= i && 2 * i + 1 < hex@.len() && (#[trigger] byte_at(hex@, i)) is None,
    },
))]
pub(super) fn hex_decoded(hex: &[u8]) -> Option<Vec<u8>> {
    if hex.len() % 2 != 0 {
        return None;
    }
    let mut bytes: Vec<u8> = Vec::with_capacity(hex.len() / 2);
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            hex@.len() % 2 == 0,
            next <= hex@.len(),
            next == 2 * bytes@.len(),
            forall|i: int| 0 <= i < bytes@.len() ==> (#[trigger] byte_at(hex@, i)) == Some(bytes@[i]),
        decreases hex@.len() - next,
    ))]
    while next < hex.len() {
        match hex_byte(hex[next], hex[next + 1]) {
            Some(byte) => bytes.push(byte),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(byte_at(hex@, bytes@.len() as int) is None); }
                return None;
            }
        }
        next += 2;
    }
    Some(bytes)
}

/// Whether a birth names a database and a feed key of a length that the log takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nil && 1 <= key && key <= longest),
))]
pub(super) fn names_a_feed(nil: bool, key: usize, longest: usize) -> bool {
    !nil && key > 0 && key <= longest
}

/// A page takes no more than was asked for, and no more than a step may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= asked, out <= most, out == asked || out == most,
))]
pub(super) fn page_bound(asked: usize, most: usize) -> usize {
    if asked < most { asked } else { most }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (listed == 0 || deleted == 0),
))]
pub(super) fn asks_nothing(listed: usize, deleted: usize) -> bool {
    listed == 0 || deleted == 0
}

/// What to do with a readable binding whose key is over, or is not, once the page deleted `deleted` of `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !over,
        out is Stop <==> (over && deleted >= limit),
        out is Drop <==> (over && deleted < limit),
))]
pub(super) fn birth_turn(over: bool, deleted: usize, limit: usize) -> BirthTurn {
    if !over {
        BirthTurn::Keep
    } else if deleted >= limit {
        BirthTurn::Stop
    } else {
        BirthTurn::Drop
    }
}

/// Whether a pass that reached its end has to begin again: it left a row unjudged, or did not sweep up to the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!incomplete && (swept matches Some(done) && done >= floor)),
))]
pub(super) fn another_pass(incomplete: bool, swept: Option<i64>, floor: i64) -> bool {
    match swept {
        Some(done) => incomplete || done < floor,
        None => true,
    }
}

/// Whether a witness raises the floor: the policy covers it, and it lies above what is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (covered && held < offered),
))]
pub(super) fn raises_floor(covered: bool, offered: i64, held: i64) -> bool {
    covered && offered > held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!raises && swept),
))]
pub(super) fn may_rest(raises: bool, swept: bool) -> bool {
    !raises && swept
}

/// Whether an owner goes on under the tenure that it holds, without another write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!fresh && own && swept),
))]
pub(super) fn keeps_tenure(fresh: bool, own: bool, swept: bool) -> bool {
    !fresh && own && swept
}

/// Whether the floor row is still the one that a lease was read from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_tag && same_write && same_tenure),
))]
pub(super) fn lease_stands(same_tag: bool, same_write: bool, same_tenure: bool) -> bool {
    same_tag && same_write && same_tenure
}

/// Whether another attempt follows the one numbered `attempt`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (attempt + 1 < budget),
))]
pub(super) fn tries_again(attempt: usize, budget: usize) -> bool {
    attempt < budget && budget - attempt > 1
}

/// Check the birth and its audience before looking up the current route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_bind_rule(valid, same_feed, member)))]
pub(super) fn may_bind(valid: bool, same_feed: bool, member: bool) -> bool {
    valid && same_feed && member
}

/// A missing route gives no pool authority to bind the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> here == Some(true)))]
pub(super) fn routed_here(here: Option<bool>) -> bool {
    matches!(here, Some(true))
}

/// A row answers for this key only if the owner and issued key match and its feed is well formed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_owner_key && valid))]
pub(super) fn answers_for(same_owner_key: bool, valid: bool) -> bool {
    same_owner_key && valid
}
