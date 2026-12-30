//! How the hash of a key takes in the hashes of its members.
//!
//! A list folds its members in their order (`fold_member`). A set, a map and a struct are equal whatever order their
//! members are stored in, so their hash is a sum (`add_member`). The sum of a run of members is their total modulo 2^32
//! (`sum_is_total`), and a total does not depend on the order (Lean `RTDB.Query.KeyHash.total_perm`), so two sets that
//! equality ties share a hash (`RTDB.Query.KeyHash.unordered_of_tied`).
//!
//! Verus area `member_hash` checks both steps against `folded` and `added`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The hash of a list after one more member.
// lean-link: member_hash = RTDB.Query.KeyHash.foldMember
pub open spec fn folded(hash: nat, member: nat) -> nat { (hash * 31 + member) % 4294967296 }

/// The hash of a set, a map or a struct after one more member.
// lean-link: member_hash = RTDB.Query.KeyHash.addMember
pub open spec fn added(sum: nat, member: nat) -> nat { (sum + member) % 4294967296 }

/// Lean `RTDB.Query.KeyHash.total`.
#[verifier::opaque]
pub open spec fn total(members: Seq<nat>) -> nat
    decreases members.len(),
{
    if members.len() == 0 { 0 } else { total(members.drop_last()) + members.last() }
}

/// The hash that production holds after it added every member, from an empty sum.
#[verifier::opaque]
pub open spec fn summed(members: Seq<nat>) -> nat
    decreases members.len(),
{
    if members.len() == 0 { 0 } else { added(summed(members.drop_last()), members.last()) }
}

/// What a set hashes to is the total of its members, reduced once.
pub proof fn sum_is_total(members: Seq<nat>)
    ensures summed(members) == total(members) % 4294967296,
    decreases members.len(),
{
    reveal(total);
    reveal(summed);
    if members.len() > 0 {
        let rest = members.drop_last();
        sum_is_total(rest);
        vstd::arithmetic::div_mod::lemma_add_mod_noop_right(members.last() as int, total(rest) as int, 4294967296);
    }
}

}

/// Folds one more member into the hash of a list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == folded(hash as nat, member as nat)))]
pub fn fold_member(hash: u32, member: u32) -> u32 { ((hash as u64 * 31 + member as u64) % 4_294_967_296) as u32 }

/// An interval contributes months, days and nanoseconds in that order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as nat == folded(folded(months as nat, days as nat), nanos as nat),
))]
pub(crate) fn interval_hash(months: u32, days: u32, nanos: u32) -> u32 {
    fold_member(fold_member(months, days), nanos)
}

/// Adds one more member to the hash of a set, a map or a struct.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as nat == added(sum as nat, member as nat)))]
pub fn add_member(sum: u32, member: u32) -> u32 { ((sum as u64 + member as u64) % 4_294_967_296) as u32 }
