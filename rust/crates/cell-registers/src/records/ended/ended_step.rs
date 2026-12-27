//! What the kept end of a database tells, to whom, and how the digests that it is asked by are formed and compared.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The identity of a member that a birth lists.
#[derive(Clone, Copy)]
pub(super) enum MemberForm {
    Local,
    Oidc,
    CapabilityKey,
}

/// Whether the caller hears how the database ended.
#[derive(Clone, Copy)]
pub(super) enum Hearing {
    /// The record keeps no audience.
    Unrecorded,
    Admitted,
    Refused,
}

/// What the record of a drop says.
#[derive(Clone, Copy)]
pub(super) struct DropFacts {
    pub(super) unreadable_by: i64,
    /// `None` in a record from before this was kept.
    pub(super) admitted_at: Option<i64>,
    pub(super) ordered: bool,
}

/// What the end of a database keeps of its drop.
#[derive(Clone, Copy)]
pub(super) struct KeptDrop {
    pub(super) unreadable_by: Option<i64>,
    pub(super) dropped_at: Option<i64>,
    pub(super) ordered: Option<bool>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The byte before the parts of a member, which tells the three forms apart.
pub(super) open spec fn form_byte(form: MemberForm) -> u8 {
    match form {
        MemberForm::Local => 0,
        MemberForm::Oidc => 1,
        MemberForm::CapabilityKey => 2,
    }
}

}

/// `admitted` is `None` where the record keeps no audience, and else whether the birth admitted the caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Unrecorded <==> admitted is None, out is Admitted <==> admitted == Some(true),
))]
pub(super) fn hearing(admitted: Option<bool>) -> Hearing {
    match admitted {
        None => Hearing::Unrecorded,
        Some(true) => Hearing::Admitted,
        Some(false) => Hearing::Refused,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == form_byte(form)))]
pub(super) fn member_byte(form: MemberForm) -> u8 {
    match form {
        MemberForm::Local => 0,
        MemberForm::Oidc => 1,
        MemberForm::CapabilityKey => 2,
    }
}

/// The word that stands before a part of a member in its digest: the length of the part, never shortened.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == length))]
pub(super) fn part_word(length: usize) -> u64 {
    length as u64
}

/// Whether somebody may ask for a planned birth again: only one that was held for its caller has an order to replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held_until is None))]
pub(super) fn is_asked_again(held_until: Option<i64>) -> bool {
    held_until.is_some()
}

/// What the end keeps of its drop. An end that is no drop keeps nothing, and a time that the drop doesn't state stays unstated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match drop {
        Some(facts) => out.unreadable_by == Some(facts.unreadable_by) && out.dropped_at == facts.admitted_at
            && out.ordered == Some(facts.ordered),
        None => out.unreadable_by is None && out.dropped_at is None && out.ordered is None,
    },
))]
pub(super) fn kept_drop(drop: Option<DropFacts>) -> KeptDrop {
    match drop {
        Some(facts) => KeptDrop {
            unreadable_by: Some(facts.unreadable_by), dropped_at: facts.admitted_at, ordered: Some(facts.ordered),
        },
        None => KeptDrop { unreadable_by: None, dropped_at: None, ordered: None },
    }
}

/// Whether the digest that a record holds is the one that the question gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held@ == asked@))]
pub(super) fn is_same_digest(held: &[u8; 32], asked: &[u8; 32]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= 32, forall|i: int| 0 <= i < at ==> (#[trigger] held@[i]) == asked@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if held[at] != asked[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(held@ =~= asked@); }
    true
}
