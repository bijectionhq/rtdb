//! Pure verified decision steps for `memory/purge.rs`.
//!
//! Covers instant-series edit forgetting flags, member open/singleton status,
//! key-name retention, lineage decision inheritance, family reflection
//! and reachability, erase deadline origin and pending status, settlement event
//! exclusion, payload-purge triggers, and snapshot decode validation.
//!
//! `verification/verus/w9_typed_mem_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure flags mirroring `rtdb_typed_model::changes::EditSeen` for `SeriesInstants::forget`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SeriesForgetFlags {
    pub reached: bool,
    pub unseen: bool,
    pub stands: bool,
}

/// Computes the `EditSeen` flags for forgetting erased samples from an instant-series edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.unseen <==> before_is_none,
        out.reached <==> (
            (is_put || within_gone)
            || (has_gone_key && ended_empty && !(before_is_none && within_standing))
        ),
        out.reached ==> (out.stands <==> !ended_empty),
        !out.reached ==> (out.stands <==> within_standing),
))]
pub fn series_forget_flags(
    is_put: bool,
    within_gone: bool,
    has_gone_key: bool,
    ended_empty: bool,
    before_is_none: bool,
    within_standing: bool,
) -> SeriesForgetFlags {
    let hit = is_put || within_gone;
    let named = hit || has_gone_key;
    let kept = !ended_empty || (before_is_none && within_standing);
    let reached = hit || (named && !kept);
    let stands = if reached { !ended_empty } else { within_standing };
    SeriesForgetFlags {
        reached,
        unseen: before_is_none,
        stands,
    }
}

/// Checks whether a family member is still open (non-terminal with a live lease).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!terminal && strong_count > 0usize),
))]
pub fn member_is_open(terminal: bool, strong_count: usize) -> bool {
    !terminal && strong_count > 0
}

/// A sealed member can still hold its history. Only the last owner releases it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (owners > 0)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.retainedHistory
pub fn history_retained(owners: usize) -> bool {
    owners != 0
}

/// Absence from the directory is distinct from a recorded member with no parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (parent == Some(false))))]
// lean-link: family_member = RTDB.Read.FamilyIntake.registeredRoot
pub fn registered_root(parent: Option<bool>) -> bool {
    matches!(parent, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (owners > 0 && same_parent && birth == Some(cut)),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.directChild
pub fn direct_child(owners: usize, same_parent: bool, birth: Option<u64>, cut: u64) -> bool {
    history_retained(owners) && same_parent && match birth {
        Some(at) => at == cut,
        None => false,
    }
}

/// Checks whether `Family::detach_snapshot` can take the O(1) standalone-root fast path.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (members_len == 1usize && contains_id),
))]
pub fn detach_is_singleton(members_len: usize, contains_id: bool) -> bool {
    members_len == 1 && contains_id
}

/// Checks whether an erase's `names_keys` commit has fallen strictly below `told`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match names_keys {
            Some(at) => at < told,
            None => false,
        },
))]
pub fn release_key_expired(names_keys: Option<u64>, told: u64) -> bool {
    match names_keys {
        Some(at) => at < told,
        None => false,
    }
}

/// Checks whether a decision cut lies within the shared birth cap on a lineage member.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cut_through <= shared,
))]
pub fn inherits_decision_step(cut_through: u64, shared: u64) -> bool {
    cut_through <= shared
}

/// Tightens the shared ancestor birth bound while walking a member's lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= shared && out <= birth,
        out == shared || out == birth,
))]
pub fn shared_birth_min(shared: u64, birth: u64) -> u64 {
    if shared <= birth { shared } else { birth }
}

/// Checks whether an erase after `epoch` reaches a folded set on database `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erase_seq > epoch && (!same_db || folded_reached)),
))]
pub fn reached_since_erase(
    erase_seq: usize,
    epoch: usize,
    same_db: bool,
    folded_reached: bool,
) -> bool {
    erase_seq > epoch && (!same_db || folded_reached)
}

/// Checks whether `Family::reflect` can return the borrowed carry book unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!force_reflect && reflected_erases == family_epoch),
))]
pub fn reflect_skip_up_to_date(
    force_reflect: bool,
    reflected_erases: usize,
    family_epoch: usize,
) -> bool {
    !force_reflect && reflected_erases == family_epoch
}

/// Checks whether an ancestor erase mask must be reflected into a descendant's carry book.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!same_db && erase_seq > reflected_erases),
))]
pub fn reflect_mask_applies(same_db: bool, erase_seq: usize, reflected_erases: usize) -> bool {
    !same_db && erase_seq > reflected_erases
}

/// Chooses the timestamp origin of an erase's legal deadline (`min(requested_at, system_time)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= system_time,
        requested_at matches Some(r) ==> (out <= r && (out == r || out == system_time)),
        requested_at is None ==> out == system_time,
))]
pub fn erase_deadline_origin(requested_at: Option<i64>, system_time: i64) -> i64 {
    match requested_at {
        Some(req) => if req < system_time { req } else { system_time },
        None => system_time,
    }
}

/// A standalone issuer settles its copy in the issuing turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (members > 1)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.scanPeers
pub fn scan_peers(members: usize) -> bool {
    members > 1
}

/// Settled members have no outstanding lease. A forgotten fork has no owners left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (owners != None && owners != Some(0)),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.awaitingMember
pub fn awaiting_member(owners: Option<usize>) -> bool {
    match owners {
        Some(count) => history_retained(count),
        None => false,
    }
}

/// A single history can owe keys at several resolution positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if prior < next { next } else { prior }),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.latestKeyTarget
pub fn latest_key_target(prior: u64, next: u64) -> u64 {
    if next > prior { next } else { prior }
}

/// Checks whether an erase remains `ErasureState::Pending` due to awaiting live members or retained keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (any_awaiting_live || any_names_keys),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.erasePending
pub fn erase_status_is_pending(any_awaiting_live: bool, any_names_keys: bool) -> bool {
    any_awaiting_live || any_names_keys
}

/// Whether a row event is excluded from both the local refund and the advance of its table's version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!same_owner || !erased_by_units || erased_by_closed),
))]
// lean-link: memory_epoch = RTDB.Read.EpochSlice.excludedFromPurge
pub fn purge_settled_event_excluded(
    same_owner: bool,
    erased_by_units: bool,
    erased_by_closed: bool,
) -> bool {
    !same_owner || !erased_by_units || erased_by_closed
}

/// Checks whether a retained cut requires mutating its state during `purge_payloads`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (removed_rows || affected_series_nonempty),
))]
pub fn cut_needs_payload_purge(
    removed_rows: bool,
    affected_series_nonempty: bool,
) -> bool {
    removed_rows || affected_series_nonempty
}

/// Checks whether a single-database snapshot can be encoded without a full family checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (members_len == 1usize && !has_parent),
))]
pub fn single_snapshot_allowed(members_len: usize, has_parent: bool) -> bool {
    members_len == 1 && !has_parent
}

/// A durable receipt requires a recorded publication even when no member work remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!durable || published)))]
// lean-link: embedded_wal = RTDB.Erase.Physical.receiptBacked
pub(super) fn receipt_backed(durable: bool, published: bool) -> bool {
    published || !durable
}

/// A single-member image can owe only the issuing commit's keys.
/// A published erase has already discharged that obligation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (target == None || (target == Some(at) && !published)),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.snapshotTarget
pub fn snapshot_key_matches(at: u64, target: Option<u64>, published: bool) -> bool {
    match target {
        None => true,
        Some(position) => position == at && !published,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_an_unpublished_erase_can_restore_its_own_key_target() {
    assert!(receipt_backed(false, false));
    assert!(!receipt_backed(true, false));
    assert!(receipt_backed(true, true));
    assert!(snapshot_key_matches(7, None, true));
    assert!(snapshot_key_matches(7, None, false));
    assert!(snapshot_key_matches(7, Some(7), false));
    assert!(!snapshot_key_matches(7, Some(7), true));
    assert!(!snapshot_key_matches(7, Some(6), false));
    assert!(!snapshot_key_matches(7, Some(8), false));
}

/// Validates a decoded erase record in `Family::decode_snapshot`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            same_db
            && at > previous
            && at <= head
            && !ids_empty
            && observed >= erased_time
        ),
))]
pub fn snapshot_erase_entry_valid(
    same_db: bool,
    at: u64,
    previous: u64,
    head: u64,
    ids_empty: bool,
    observed: i64,
    erased_time: i64,
) -> bool {
    same_db && at > previous && at <= head && !ids_empty && observed >= erased_time
}

/// Validates a decoded erase record header in `Family::decode_full_snapshot`.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            has_issuer
            && same_db_as_issuer
            && pos_matches_at
            && (!issuer_is_self || at <= head)
            && sequence > 0usize
            && sequence <= epoch
            && !ids_empty
        ),
))]
pub fn full_snapshot_erase_valid(
    has_issuer: bool,
    same_db_as_issuer: bool,
    pos_matches_at: bool,
    issuer_is_self: bool,
    at: u64,
    head: u64,
    sequence: usize,
    epoch: usize,
    ids_empty: bool,
) -> bool {
    has_issuer
        && same_db_as_issuer
        && pos_matches_at
        && (!issuer_is_self || at <= head)
        && sequence > 0
        && sequence <= epoch
        && !ids_empty
}

/// Checks whether a settled member's observed purge timestamp is at or after the erase timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> observed >= erased_time,
))]
pub fn settled_observed_time_valid(observed: i64, erased_time: i64) -> bool {
    observed >= erased_time
}

/// A pending publication reserves the same slot as an observed timestamp of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == observed.is_some(),
    out.1 == (match observed { Some(stamp) => stamp, None => 0i64 }),
))]
pub(super) fn publication_slot(observed: Option<i64>) -> (bool, i64) {
    match observed {
        Some(stamp) => (true, stamp),
        None => (false, 0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_publication_is_distinct_from_epoch_zero() {
        assert_eq!(publication_slot(None), (false, 0));
        assert_eq!(publication_slot(Some(0)), (true, 0));
        assert_eq!(publication_slot(Some(i64::MIN)), (true, i64::MIN));
    }
}
