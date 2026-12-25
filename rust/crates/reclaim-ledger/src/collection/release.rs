//! What one row still owes for the bytes of one dropped segment. The segment's key can be gone while a keeper that missed
//! the drop still stores its ciphertext, so the key's settlement and each member's answer are separate facts.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one genesis member still holds, as far as the row knows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum MemberBytes {
    /// No answer proves the member holds nothing of the segment.
    Owed,
    /// The member answered the drop with its tombstone, or that it holds no such segment.
    Released,
    /// An operator recorded that the member's store is destroyed.
    StoreDestroyed,
}

/// One observation that a release pass can make about one member.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MemberEvidence {
    /// The segment's key is tombstoned in both regions. It says nothing about the member's disk.
    KeyTombstoned,
    /// The member did not answer, or refused. A member that has not read both retired copies of the key refuses.
    Silent,
    /// The member's answer that it holds nothing.
    Answered,
    /// The operator's record for this member's exact store.
    StoreDestroyed,
}

use MemberBytes::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What the row says of a member after one observation of it.
pub open spec fn settled(before: MemberBytes, evidence: MemberEvidence) -> MemberBytes {
    if before is Owed && evidence is Answered {
        Released
    } else if before is Owed && evidence is StoreDestroyed {
        StoreDestroyed
    } else {
        before
    }
}

/// What a pass observed of the member at `i`. It observed nothing of a member that it did not ask.
pub open spec fn observed(evidence: Seq<MemberEvidence>, i: int) -> MemberEvidence {
    if i < evidence.len() { evidence[i] } else { MemberEvidence::Silent }
}

pub open spec fn all_released(members: Seq<MemberBytes>) -> bool {
    members.len() > 0 && forall|i: int| 0 <= i < members.len() ==> !(#[trigger] members[i] is Owed)
}

}

/// A member stops owing only on its own answer or the operator's record. The caller relies on the key's tombstone and a
/// member's silence leaving the debt in place, and on a settled member never owing again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == settled(before, evidence),
))]
pub fn settle_member(before: MemberBytes, evidence: MemberEvidence) -> MemberBytes {
    match (before, evidence) {
        (Owed, MemberEvidence::Answered) => Released,
        (Owed, MemberEvidence::StoreDestroyed) => StoreDestroyed,
        _ => before,
    }
}

/// What follows for the row of a dropped segment whose key is gone, once the answers of its members are written in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowNext {
    /// Every member settled, so the row goes.
    Delete,
    /// A member still owes, and another one settled.
    Store,
    /// A member still owes, and the row says all that is known.
    Keep,
}

/// Writes what each member answered into the row. The caller deletes the row on `Delete` and keeps it as it is on `Keep`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0@.len() == members@.len(),
        forall|i: int| 0 <= i < members@.len() ==> #[trigger] out.0@[i] == settled(members@[i], observed(evidence@, i)),
        out.1 is Delete <==> all_released(out.0@),
        out.1 is Keep ==> forall|i: int| 0 <= i < members@.len() ==> #[trigger] out.0@[i] == members@[i],
))]
pub fn settle_row(members: &[MemberBytes], evidence: &[MemberEvidence]) -> (Vec<MemberBytes>, RowNext) {
    let mut next: Vec<MemberBytes> = Vec::with_capacity(members.len());
    let mut changed = false;
    let mut place = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            place <= members.len(),
            next@.len() == place,
            forall|i: int| 0 <= i < place ==> #[trigger] next@[i] == settled(members@[i], observed(evidence@, i)),
            !changed ==> forall|i: int| 0 <= i < place ==> #[trigger] next@[i] == members@[i],
        decreases members.len() - place,
    ))]
    while place < members.len() {
        let before = members[place];
        let seen = if place < evidence.len() { evidence[place] } else { MemberEvidence::Silent };
        let after = settle_member(before, seen);
        if matches!(before, Owed) && !matches!(after, Owed) {
            changed = true;
        }
        next.push(after);
        place += 1;
    }
    let row = if release_complete(true, next.as_slice()) {
        RowNext::Delete
    } else if changed {
        RowNext::Store
    } else {
        RowNext::Keep
    };
    (next, row)
}

/// Whether the row may be deleted. The caller forgets the segment for good on `true`, so it relies on the key being gone
/// and on every genesis member having settled. A row that names no member proves nothing and stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key_tombstoned && all_released(members@)),
))]
pub fn release_complete(key_tombstoned: bool, members: &[MemberBytes]) -> bool {
    if !key_tombstoned || members.is_empty() {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= members.len(),
            forall|i: int| 0 <= i < at ==> !(#[trigger] members@[i] is Owed),
        decreases members.len() - at,
    ))]
    while at < members.len() {
        if matches!(members[at], Owed) {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether an ended log's drop journal alone settles the log. The caller skips the key listing on `true`. A segment whose
/// members are recorded or owed outside the journal can still have a live key, which only that listing finds, so the
/// caller relies on there being none. `tiled` says that the settled rows cover the log from its start to its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (tiled && !recorded && !owed_outside_journal)))]
pub fn journal_settles_log(tiled: bool, recorded: bool, owed_outside_journal: bool) -> bool {
    tiled && !recorded && !owed_outside_journal
}

/// Whether an ended database can be forgotten. The caller deletes the last record that leads to its log on `true`, so it
/// relies on no key being left to drop, after which no new row can appear, and on no keeper owing a dropped segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (keys_settled && !keepers_owe)))]
pub fn drops_complete(keys_settled: bool, keepers_owe: bool) -> bool {
    keys_settled && !keepers_owe
}
