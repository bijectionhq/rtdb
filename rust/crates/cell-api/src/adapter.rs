//! The sealed feed's projection of a terminal database's touches, and the refusals and seals the adapter routes share.
//!
//! The sealed feed stays keyed by row id: a typed put is delivered as a touch of its id with no value, and a reader
//! reads the row's version through a typed read at the touch's position.

use std::collections::BTreeMap;

use rtdb_session::feeds::retained_changes::{GroupAdmission, Retained, feed::{Effect, KeyRange, Poll, Wait}};

use crate::protocol::{DatabaseId, FeedValue, Outcome, Rows, proto::{self, refusal::Reason}, select_changes};

/// The groups one sealed change page selects at most.
const MAX_CHANGE_GROUPS: usize = 1024;

/// Applies visibility, custody withholding, and erase masking through the retained-changes kernel before paging.
#[allow(clippy::too_many_arguments)]
pub(crate) fn project_adapter_changes(
    database: DatabaseId,
    table: &proto::Table,
    request: &proto::SealedChangesRequest,
    seen: u64,
    through: u64,
    touches: &[rtdb_session::feeds::AdapterTouch],
    times: &BTreeMap<u64, rtdb_value::timestamp::Timestamp>,
    wait: Wait,
) -> Outcome<Poll<(proto::ChangePage, Rows)>> {
    use rtdb_session::feeds::AdapterChange;

    let after = request.after;
    let incomplete = || Reason::IncompleteHistory(proto::Empty {});
    let mut entries: Vec<Option<Vec<Effect<'_, FeedValue<'_>>>>> = (after..through).map(|_| None).collect();
    // A touch the scope cannot see is left out of the history, as the kernel would skip it; every other admission
    // field is the key's own, so the kernel's admission looks it up by key without erase-range aliasing.
    let mut admissions = BTreeMap::<&[u8], GroupAdmission>::new();
    let mut erase_withheld = false;
    for touch in touches {
        let Some(offset) = touch.at.checked_sub(after + 1).filter(|_| touch.at <= through && touch.visible) else { continue };
        let admission = GroupAdmission { visible: true, withheld: touch.withheld, latest_erasure: touch.latest_erasure };
        let effect = match &touch.change {
            AdapterChange::Put { .. } => {
                admissions.insert(&touch.key, admission);
                Effect::Key { key: &touch.key, group: FeedValue::Put(&[]) }
            }
            AdapterChange::Delete => {
                admissions.insert(&touch.key, admission);
                Effect::Key { key: &touch.key, group: FeedValue::Delete }
            }
            AdapterChange::Erase { end } => {
                erase_withheld |= touch.withheld;
                Effect::Erase { scope: KeyRange::new(&touch.key, end.as_deref()).ok_or_else(incomplete)? }
            }
        };
        entries[offset as usize].get_or_insert_with(Vec::new).push(effect);
    }
    let history = Retained { trimmed_through: after, history_floor: after, entries: &entries };
    let mut bounded = request.clone();
    bounded.through = Some(through);
    let max_groups = std::num::NonZeroUsize::new(MAX_CHANGE_GROUPS).expect("a positive group limit");
    let page = match select_changes(history, &bounded, through, wait, max_groups, |_, effect| match effect {
        Effect::Key { key, .. } => admissions.get(*key).copied().unwrap_or(GroupAdmission { visible: false, withheld: false, latest_erasure: None }),
        Effect::Erase { .. } => GroupAdmission { visible: true, withheld: erase_withheld, latest_erasure: None },
    })? {
        Poll::Ready(page) => page,
        Poll::Pending { .. } => return Ok(Poll::Pending { observed: seen }),
    };
    let inspected = page.inspected_through();
    let time = times.get(&inspected).ok_or_else(incomplete)?;
    let cut = proto::Cut { database_id: database.to_wire(), position: inspected, time_micros: (inspected > 0).then_some(time.0) };
    let (mut page, rows) = page.into_wire(table, cut)?;
    page.seen = seen;
    Ok(Poll::Ready((page, rows)))
}

/// The refusal of a cursor below the floor, with the newest restore it missed, or the confirmation that it missed none.
pub fn cursor_expired(floor: proto::Cut, last_restore: Option<rtdb_session::feeds::ExpiredRestore>) -> Reason {
    use proto::refusal::cursor_expired::Restores;
    let restores = match last_restore {
        Some(restore) => Restores::LastRestore(proto::ChangesRestored {
            cap: Some(restore.cap),
            at: Some(restore.at),
            cap_time_micros: restore.cap_time.map(|time| time.0),
        }),
        None => Restores::NoRestore(proto::Empty {}),
    };
    Reason::CursorExpired(proto::refusal::CursorExpired { floor: Some(floor), restores: Some(restores), keeper_feed_floor: None })
}

/// `exact` as a reply carries it, its genesis inlined so that it verifies with nothing else, or `SealUnavailable`.
pub fn sealed_exactly(exact: Option<rtdb_log::writer_seal::WriterSeal>, cut: &proto::Cut) -> Outcome<proto::SealEvidence> {
    let unavailable = || Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut.clone()) });
    let exact = exact.filter(|exact| exact.seal.is_some()).ok_or_else(unavailable)?;
    Ok(crate::protocol::seal_evidence::seal_evidence(&exact.genesis, exact.seal.as_ref(), proto::SealKind::Exact))
}
