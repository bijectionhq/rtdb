//! Admission codecs for the positioned keyed Changes wire and ordered lane edits.

use rtdb_typed::{
    changes::{KeySelector, LossReason, LostHistory, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneCount, LaneGuard}},
    interest::{ChangeProjection, Selection},
    model::{MAX_KEY_BYTES, declared_identifier},
    submit::reaction::{EnrollmentFiring, MemberStart, MemberWake, ReactionAddress, ReactionFiring, ReactionLaneLookup, ReactionLaneMutation, reaction_id},
};
use rtdb_history::row_deadline::RowAddress;
use rtdb_value::{coord::Version};
use rtdb_domain::{cell::KeyHashRange};
use rtdb_wire::status::Status;
use uuid::Uuid;

use super::proto;
use crate::{status::{field_refused, invalid_request_status as invalid}, told::field::present};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod keyed_step;
use keyed_step::{CursorForm, GuardForm};

pub const FEATURE: &str = "typed.keyed-reactions";
pub const FIXED_FANOUT_FEATURE: &str = "typed.keyed-reactions-fixed-fanout";
pub const FIRING_LOOKUP_FEATURE: &str = "typed.reaction-lane-lookup";
pub const MEMBER_START_FEATURE: &str = "typed.reaction-member-start";
pub const DEBT_FEATURE: &str = "typed.reaction-debt";

pub fn reaction_firing(wire: &proto::LookupReactionLaneRequest) -> Result<ReactionFiring, Status> {
    let invalid_firing = || invalid("The lookup requires an exact keyed reaction firing");
    let address = wire.address.as_ref().ok_or_else(invalid_firing)?;
    let table = super::super::table(address.table.as_ref())?;
    if address.purpose != rtdb_history::row_deadline::REACTION_PURPOSE {
        return Err(invalid_firing());
    }
    let event = reaction_id(&wire.event_id).ok_or_else(invalid_firing)?;
    ReactionFiring::new(table.table_ref(), &address.row_key, event).ok_or_else(invalid_firing)
}

/// A whole enrollment uses the member lookup with an empty host cursor.
/// Its only positive answer is the authenticated loss named by the writer.
pub fn enrollment_loss_request(database_id: bytes::Bytes, firing: &EnrollmentFiring) -> proto::LookupReactionLaneRequest {
    let row = firing.address().row();
    let (position, event) = keyed_step::enrollment_host();
    proto::LookupReactionLaneRequest {
        database_id,
        address: Some(proto::RowDeadlineAddress {
            table: Some(proto::Table { schema: row.table.schema.clone(), name: row.table.table.clone() }),
            row_key: row.row_key.clone().into(),
            purpose: rtdb_history::row_deadline::REACTION_PURPOSE.into(),
        }),
        event_id: bytes::Bytes::copy_from_slice(firing.event().as_bytes()),
        host: Some(proto::ChangeCursor { position, event }),
        ..Default::default()
    }
}

/// Admit only the enrollment-wide loss, never a member's expired cursor.
pub fn enrollment_loss_through(lost: LostHistory) -> Result<Version, Status> {
    keyed_step::enrollment_loss(lost.reason == LossReason::Erased, lost.through.0)
        .map(Version).ok_or_else(|| invalid("An enrollment firing names a nonzero erased version"))
}

/// The pending wake of an unkeyed reaction, or of a whole enrollment, where the lookup names the cursor of its host.
pub fn member_wake(wire: &proto::LookupReactionLaneRequest) -> Result<Option<MemberWake>, Status> {
    let Some(host) = &wire.host else { return Ok(None); };
    let invalid_wake = || invalid("A lookup with the cursor of the host requires an exact firing of a reaction without a key");
    let address = wire.address.as_ref().ok_or_else(invalid_wake)?;
    let reaction = address.purpose == rtdb_history::row_deadline::REACTION_PURPOSE;
    if !keyed_step::wakes_whole(reaction, ReactionAddress::lane_parts(&address.row_key).is_some()) { return Err(invalid_wake()); }
    let row = RowAddress { table: super::super::table(address.table.as_ref())?.table_ref(), row_key: address.row_key.to_vec() };
    Ok(Some(MemberWake {
        address: ReactionAddress::try_from(row).map_err(|_| invalid_wake())?,
        event: reaction_id(&wire.event_id).ok_or_else(invalid_wake)?,
        host: change_cursor(Some(host))?,
    }))
}

pub fn lane_guard_to_wire(guard: LaneGuard) -> proto::ReactionLaneGuard {
    proto::ReactionLaneGuard {
        start: Some(guard.start), layout_generation: Some(guard.layout_generation.0), revised_at: Some(guard.revised_at.0),
    }
}

pub fn lane_count(count: Option<u32>) -> Result<LaneCount, Status> {
    let count = count.ok_or_else(|| invalid("A keyed reaction requires an explicit lane count"))?;
    LaneCount::try_from(count).map_err(|error| invalid(error.to_string()))
}

pub fn key_selector(wire: Option<&proto::ChangeKeySelector>) -> Result<KeySelector, Status> {
    use proto::change_key_selector::By;
    match wire.and_then(|wire| wire.by.as_ref()) {
        Some(By::RowId(_)) => Ok(KeySelector::RowId),
        Some(By::DeclaredColumn(name)) if declared_identifier(name) => Ok(KeySelector::DeclaredColumn(name.clone())),
        _ => Err(invalid("Keyed Changes requires a row id or a declared column name")),
    }
}

pub(crate) fn key_selector_to_wire(key: &KeySelector) -> proto::ChangeKeySelector {
    use proto::change_key_selector::By;
    let by = match key {
        KeySelector::RowId => By::RowId(proto::Empty {}),
        KeySelector::DeclaredColumn(name) => By::DeclaredColumn(name.clone()),
    };
    proto::ChangeKeySelector { by: Some(by) }
}

pub fn hash_range(wire: Option<&proto::CoordinateRange>) -> Result<KeyHashRange, Status> {
    let empty = || invalid("A reaction lane requires a nonempty hash range");
    let range = wire.ok_or_else(empty)?;
    let start = present("reaction_lane.range.start", range.start).map_err(field_refused)?;
    KeyHashRange::new(start, range.end).ok_or_else(empty)
}

pub struct KeyedRows {
    pub selection: Selection,
    pub lane_range: KeyHashRange,
    pub key: KeySelector,
    pub binding: Option<(Uuid, LaneGuard)>,
}

pub fn keyed_rows(wire: &proto::interest::KeyedRows) -> Result<KeyedRows, Status> {
    let key = key_selector(wire.key.as_ref())?;
    let range = hash_range(wire.lane_range.as_ref())?;
    let table = super::super::table(wire.table.as_ref())?;
    if !keyed_step::place_stands(wire.place.len(), MAX_KEY_BYTES) { return Err(invalid("Keyed Changes requires an exact typed place")); }
    let selection = Selection { table, places: [wire.place.to_vec()].into(), families: Default::default(),
        filter: None, projection: if wire.ids_only { ChangeProjection::Ids } else { ChangeProjection::Full } };
    Ok(KeyedRows { selection, lane_range: range, key, binding: binding(wire, range)? })
}

/// The reaction and the guard of the lane that an interest in `range` is bound to, if to any.
fn binding(wire: &proto::interest::KeyedRows, range: KeyHashRange) -> Result<Option<(Uuid, LaneGuard)>, Status> {
    if keyed_step::is_unbound(wire.reaction.is_empty(), wire.lane.is_none()) { return Ok(None); }
    let id = reaction_id(&wire.reaction).ok_or_else(|| invalid("A bound lane requires its reaction id"))?;
    let guard = lane_guard(wire.lane.as_ref())?;
    if !keyed_step::starts_range(guard.start, range.start()) { return Err(invalid("The lane guard must start at the requested range")); }
    Ok(Some((id, guard)))
}

fn lane_guard(wire: Option<&proto::ReactionLaneGuard>) -> Result<LaneGuard, Status> {
    let guard = wire.ok_or_else(|| invalid("A lane edit requires its guard"))?;
    match keyed_step::guard_form(guard.start, guard.layout_generation, guard.revised_at) {
        GuardForm::Whole { start, layout, revised } =>
            Ok(LaneGuard { start, layout_generation: Version(layout), revised_at: Version(revised) }),
        GuardForm::NoStart => Err(invalid("A lane guard requires its start hash")),
        GuardForm::NoRevision => Err(invalid("A lane guard requires its revision")),
        GuardForm::NoLayout => Err(invalid("A lane guard requires its layout generation")),
    }
}

fn change_cursor(wire: Option<&proto::ChangeCursor>) -> Result<WriterChangeCursor, Status> {
    let cursor = wire.ok_or_else(|| invalid("A lane edit requires its consumed cursor"))?;
    let position = present("change_cursor.position", cursor.position).map_err(field_refused)?;
    let receipt: &[u8] = cursor.event.as_ref().map_or(&[], |event| &event.event_key[..]);
    match keyed_step::cursor_form(position, cursor.event.as_ref().map(|event| event.event_key.len())) {
        CursorForm::Commit => Ok(WriterChangeCursor::commit(Version(position))),
        CursorForm::Event => Ok(WriterChangeCursor::event(Version(position), receipt.try_into().map_err(|_| short_receipt())?)),
        CursorForm::NoReceipts => Err(invalid("The empty commit has no writer receipts")),
        CursorForm::BadReceipt => Err(short_receipt()),
    }
}

fn short_receipt() -> Status { invalid("A writer receipt is 32 bytes") }

fn change_cursor_to_wire(cursor: WriterChangeCursor, interest: u64) -> proto::ChangeCursor {
    proto::ChangeCursor {
        position: Some(cursor.version().0),
        event: cursor.receipt().map(|receipt| proto::ChangeEventPosition { event_key: receipt.to_vec().into(), interest }),
    }
}

pub fn lost_history(wire: &proto::LostHistory) -> Result<LostHistory, Status> {
    let through = Version(wire.through.ok_or_else(|| invalid("A loss names the last version given up"))?);
    Ok(LostHistory { through, reason: loss_reason(wire.reason)? })
}

fn loss_reason(wire: i32) -> Result<LossReason, Status> {
    let unknown = || invalid("A loss names a known reason");
    match proto::LossReason::try_from(wire).map_err(|_| unknown())? {
        proto::LossReason::BelowFloor => Ok(LossReason::BelowFloor),
        proto::LossReason::Inherited => Ok(LossReason::Inherited),
        proto::LossReason::Unsigned => Ok(LossReason::Unsigned),
        proto::LossReason::Erased => Ok(LossReason::Erased),
        proto::LossReason::Unspecified => Err(unknown()),
    }
}

pub fn lost_history_to_wire(lost: LostHistory) -> proto::LostHistory {
    let reason = match lost.reason {
        LossReason::BelowFloor => proto::LossReason::BelowFloor,
        LossReason::Inherited => proto::LossReason::Inherited,
        LossReason::Unsigned => proto::LossReason::Unsigned,
        LossReason::Erased => proto::LossReason::Erased,
    };
    proto::LostHistory { through: Some(lost.through.0), reason: reason.into() }
}

pub fn lane_edit(wire: &proto::ReactionLaneEdit) -> Result<ReactionLaneMutation, Status> {
    use proto::reaction_lane_edit::Edit;
    let reaction = reaction_id(&wire.reaction).ok_or_else(|| invalid("A lane edit requires its reaction id"))?;
    if !keyed_step::place_stands(wire.place.len(), MAX_KEY_BYTES) { return Err(invalid("A lane edit requires an exact typed place")); }
    let commit = match wire.edit.as_ref().ok_or_else(|| invalid("Missing lane edit"))? {
        Edit::Advance(advance) => LaneCommit::Advance {
            lane: lane_guard(advance.lane.as_ref())?,
            firing: reaction_id(&advance.event_id).ok_or_else(|| invalid("A lane advance requires the pending firing"))?,
            through: change_cursor(advance.through.as_ref())?,
            lost: advance.lost.as_ref().map(lost_history).transpose()?,
        },
        Edit::CheckFiring(check) => LaneCommit::CheckFiring {
            lane: lane_guard(check.lane.as_ref())?,
            firing: reaction_id(&check.event_id).ok_or_else(|| invalid("A firing check requires the pending firing"))?,
            through: change_cursor(check.through.as_ref())?,
        },
    };
    Ok(ReactionLaneMutation { reaction, place: wire.place.to_vec(), commit })
}

pub fn lane_edit_to_wire(edit: &ReactionLaneMutation) -> proto::ReactionLaneEdit {
    use proto::reaction_lane_edit::{Advance, CheckFiring, Edit};
    let guard = |lane| Some(lane_guard_to_wire(lane));
    let encoded = match edit.commit {
        LaneCommit::Advance { lane, firing, through, lost } => Edit::Advance(Advance {
            lane: guard(lane), event_id: firing.as_bytes().to_vec().into(),
            through: Some(change_cursor_to_wire(through, 0)), lost: lost.map(lost_history_to_wire),
        }),
        LaneCommit::CheckFiring { lane, firing, through } => Edit::CheckFiring(CheckFiring {
            lane: guard(lane), event_id: firing.as_bytes().to_vec().into(),
            through: Some(change_cursor_to_wire(through, 0)),
        }),
    };
    proto::ReactionLaneEdit { reaction: edit.reaction.as_bytes().to_vec().into(), place: edit.place.clone().into(), edit: Some(encoded) }
}

pub fn lane_cursor_to_wire(lane: &Lane<WriterChangeCursor>, interest: u64) -> proto::ReactionLaneCursor {
    let range = |range: KeyHashRange| proto::CoordinateRange { start: Some(range.start()), end: range.end() };
    proto::ReactionLaneCursor {
        guard: Some(lane_guard_to_wire(lane.guard())),
        lane_range: Some(range(lane.range())),
        windows: lane.windows().map(|(window, cursor)| proto::reaction_lane_cursor::Window {
            range: Some(range(window)),
            after: Some(change_cursor_to_wire(cursor, interest)),
        }).collect(),
    }
}

pub fn reaction_lane_lookup_to_wire(lookup: &ReactionLaneLookup<WriterChangeCursor>) -> proto::LookupReactionLaneReply {
    let proto::ReactionLaneCursor { guard, lane_range, windows } = lane_cursor_to_wire(&lookup.lane, 0);
    proto::LookupReactionLaneReply { guard, lane_range, windows, key: Some(key_selector_to_wire(&lookup.key)), member: None }
}

pub fn member_start_to_wire(start: MemberStart) -> proto::LookupReactionLaneReply {
    use proto::reaction_member_start::Start;
    let start = match start {
        MemberStart::After(version) => Start::After(version.0),
        MemberStart::OwesEarlier { through } => Start::OwesThrough(through.0),
        MemberStart::OwnCursor => Start::OwnCursor(proto::Empty {}),
    };
    proto::LookupReactionLaneReply { member: Some(proto::ReactionMemberStart { start: Some(start) }), ..Default::default() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn the_enrollment_lookup_binds_its_table_interest_and_event() {
        let table = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let firing = EnrollmentFiring::new(table.table_ref(), Uuid::from_u128(1), Uuid::from_u128(2)).unwrap();
        let request = enrollment_loss_request(bytes::Bytes::from_static(&[7; 16]), &firing);
        assert_eq!(request.host, Some(proto::ChangeCursor { position: Some(0), event: None }));
        let wake = member_wake(&request).unwrap().unwrap();
        assert_eq!(wake.host, WriterChangeCursor::commit(Version(0)));
        assert_eq!(&wake.address, firing.address());
        assert_eq!(wake.event, firing.event());
        assert!(reaction_firing(&request).is_err());
        let lost = |at, reason| enrollment_loss_through(LostHistory { through: Version(at), reason });
        assert_eq!(lost(9, LossReason::Erased).unwrap(), Version(9));
        assert!(lost(0, LossReason::Erased).is_err());
        assert_eq!(lost(u64::MAX, LossReason::Erased).unwrap(), Version(u64::MAX));
        for reason in [LossReason::BelowFloor, LossReason::Inherited, LossReason::Unsigned] {
            assert!(lost(9, reason).is_err());
        }
    }

    #[test]
    fn only_a_lookup_with_the_cursor_of_the_host_asks_where_an_unkeyed_reaction_starts() {
        use proto::reaction_member_start::Start;

        let table = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"queue", Uuid::from_u128(1)).unwrap();
        let request = |address: &ReactionAddress, host| proto::LookupReactionLaneRequest {
            address: Some(proto::RowDeadlineAddress {
                table: Some(super::super::super::table_to_wire(&table)), row_key: address.row().row_key.clone().into(),
                purpose: rtdb_history::row_deadline::REACTION_PURPOSE.into(),
            }),
            event_id: Uuid::from_u128(2).as_bytes().to_vec().into(), host, ..Default::default()
        };
        let host = || Some(proto::ChangeCursor { position: Some(7), event: None });
        assert_eq!(member_wake(&request(&address, host())).unwrap(), Some(MemberWake {
            address: address.clone(), event: Uuid::from_u128(2), host: WriterChangeCursor::commit(Version(7)),
        }));
        assert_eq!(member_wake(&request(&address, None)).unwrap(), None);
        assert!(reaction_firing(&request(&address, None)).is_err(), "an unkeyed reaction has no lane");
        assert!(member_wake(&request(&address.lane(Version(3), 0), host())).is_err(), "a lane holds its own frontier");

        for (start, wire) in [
            (MemberStart::After(Version(89)), Start::After(89)), (MemberStart::OwesEarlier { through: Version(20) }, Start::OwesThrough(20)),
            (MemberStart::OwnCursor, Start::OwnCursor(proto::Empty {})),
        ] {
            let reply = member_start_to_wire(start);
            assert_eq!(reply.member.unwrap().start, Some(wire));
            assert!(reply.guard.is_none() && reply.windows.is_empty());
        }
    }

    #[test]
    fn reaction_lane_lookup_encodes_current_range_and_receipt_windows() {
        use rtdb_typed::changes::lanes::{LaneProgress, Layout};

        let end = 1u64 << 32;
        let pivot = 1u32 << 31;
        let two = Layout { generation: Version(2), count: LaneCount::try_from(2).unwrap() };
        let one = Layout { generation: Version(6), count: LaneCount::ONE };
        let before = WriterChangeCursor::commit(Version(1));
        let receipt = [9; 32];
        let through = WriterChangeCursor::event(Version(4), receipt);
        let progress = LaneProgress::new(before);
        let lane = progress.lane(two, 0).unwrap();
        let progress = progress.advance(two, &lane, through, Version(5)).unwrap();
        let key = KeySelector::DeclaredColumn("tenant".into());
        let lookup = ReactionLaneLookup { key: key.clone(), lane: progress.lane(one, 0).unwrap() };
        let encoded = reaction_lane_lookup_to_wire(&lookup).encode_to_vec();
        let reply = proto::LookupReactionLaneReply::decode(encoded.as_slice()).unwrap();
        assert_eq!(reply.guard, Some(proto::ReactionLaneGuard {
            start: Some(0), layout_generation: Some(6), revised_at: Some(6),
        }));
        assert_eq!(reply.lane_range, Some(proto::CoordinateRange { start: Some(0), end }));
        assert_eq!(reply.windows, [
            proto::reaction_lane_cursor::Window {
                range: Some(proto::CoordinateRange { start: Some(0), end: u64::from(pivot) }),
                after: Some(proto::ChangeCursor {
                    position: Some(4), event: Some(proto::ChangeEventPosition { event_key: receipt.to_vec().into(), interest: 0 }),
                }),
            },
            proto::reaction_lane_cursor::Window {
                range: Some(proto::CoordinateRange { start: Some(pivot), end }),
                after: Some(proto::ChangeCursor { position: Some(1), event: None }),
            },
        ]);

        let id = Uuid::from_u128(1);
        let rows = keyed_rows(&proto::interest::KeyedRows {
            table: Some(proto::Table { schema: "app".into(), name: "jobs".into() }),
            place: b"queue".to_vec().into(),
            key: reply.key,
            lane_range: reply.lane_range,
            ids_only: false,
            reaction: id.as_bytes().to_vec().into(),
            lane: reply.guard,
        }).unwrap();
        assert_eq!(rows.key, key);
        assert_eq!(rows.lane_range, lookup.lane.range());
        assert_eq!(rows.binding, Some((id, lookup.lane.guard())));
    }

    #[test]
    fn keyed_changes_wire_retains_the_key_selector_and_lane_guard() {
        let id = Uuid::from_u128(1);
        let target = proto::interest::KeyedRows {
            table: Some(proto::Table { schema: "app".into(), name: "jobs".into() }),
            place: b"queue".to_vec().into(),
            key: Some(proto::ChangeKeySelector { by: Some(proto::change_key_selector::By::DeclaredColumn("tenant".into())) }),
            lane_range: Some(proto::CoordinateRange { start: Some(5), end: 100 }),
            ids_only: true,
            reaction: id.as_bytes().to_vec().into(),
            lane: Some(proto::ReactionLaneGuard { start: Some(5), layout_generation: Some(7), revised_at: Some(9) }),
        };
        let decoded = proto::interest::KeyedRows::decode(target.encode_to_vec().as_slice()).unwrap();
        let rows = keyed_rows(&decoded).unwrap();
        assert_eq!(rows.key, KeySelector::DeclaredColumn("tenant".into()));
        assert_eq!(rows.selection.places.first().unwrap(), b"queue");
        assert_eq!(rows.binding, Some((id, LaneGuard { start: 5, layout_generation: Version(7), revised_at: Version(9) })));
        assert!(keyed_rows(&proto::interest::KeyedRows { lane: None, ..target }).is_err());
    }

    #[test]
    fn check_firing_requires_generation_event_and_consumed_cursor() {
        let wire = |generation, event_id, through| proto::ReactionLaneEdit {
            reaction: Uuid::from_u128(1).as_bytes().to_vec().into(), place: b"queue".to_vec().into(),
            edit: Some(proto::reaction_lane_edit::Edit::CheckFiring(proto::reaction_lane_edit::CheckFiring {
                lane: Some(proto::ReactionLaneGuard { start: Some(0), revised_at: Some(4), layout_generation: generation }),
                event_id, through,
            })),
        };
        let event = Uuid::from_u128(2);
        let through = WriterChangeCursor::event(Version(6), [7; 32]);
        let cursor = Some(change_cursor_to_wire(through, 0));
        assert!(lane_edit(&wire(None, event.as_bytes().to_vec().into(), cursor.clone())).is_err());
        assert!(lane_edit(&wire(Some(3), Default::default(), cursor.clone())).is_err());
        let missing = lane_edit(&wire(Some(3), event.as_bytes().to_vec().into(), None)).unwrap_err();
        assert_eq!(missing.code(), rtdb_wire::status::Code::InvalidArgument);
        let accepted = lane_edit(&wire(Some(3), event.as_bytes().to_vec().into(), cursor)).unwrap();
        assert_eq!(accepted.commit, LaneCommit::CheckFiring {
            lane: LaneGuard { start: 0, layout_generation: Version(3), revised_at: Version(4) }, firing: event, through,
        });
        assert_eq!(lane_edit(&lane_edit_to_wire(&accepted)).unwrap(), accepted);
    }
}
