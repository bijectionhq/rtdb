//! Admission codecs for the positioned keyed Changes wire and ordered lane edits.

use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard}},
    interest::Selection,
    model::{MAX_KEY_BYTES, declared_identifier},
    submit::reaction::{ReactionFiring, ReactionLaneLookup, ReactionLaneMutation, ReactionLaneNeighbor, reaction_id},
};
use rtdb_value::{cell::KeyHashRange, coord::Version};
use tonic::Status;
use uuid::Uuid;

use super::proto;
use crate::status::invalid_request_status as invalid;

pub const FEATURE: &str = "typed.keyed-reactions";
pub const FIRING_LOOKUP_FEATURE: &str = "typed.reaction-lane-lookup";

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

pub fn lane_guard_to_wire(guard: LaneGuard) -> proto::ReactionLaneGuard {
    proto::ReactionLaneGuard { start: Some(guard.start), revised_at: Some(guard.revised_at.0) }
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
    wire.and_then(|range| KeyHashRange::new(range.start, range.end))
        .ok_or_else(|| invalid("A reaction lane requires a nonempty hash range"))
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
    if wire.place.is_empty() || wire.place.len() > MAX_KEY_BYTES {
        return Err(invalid("Keyed Changes requires an exact typed place"));
    }
    let selection = Selection { table, places: [wire.place.to_vec()].into(), families: Default::default(),
        filter: None, ids_only: wire.ids_only };
    let binding = if wire.reaction.is_empty() && wire.lane.is_none() {
        None
    } else {
        let id = reaction_id(&wire.reaction).ok_or_else(|| invalid("A bound lane requires its reaction id"))?;
        let guard = lane_guard(wire.lane.as_ref())?;
        if guard.start != range.start() { return Err(invalid("The lane guard must start at the requested range")); }
        Some((id, guard))
    };
    Ok(KeyedRows { selection, lane_range: range, key, binding })
}

fn lane_guard(wire: Option<&proto::ReactionLaneGuard>) -> Result<LaneGuard, Status> {
    let guard = wire.ok_or_else(|| invalid("A lane edit requires its guard"))?;
    let start = guard.start.ok_or_else(|| invalid("A lane guard requires its start hash"))?;
    let revised_at = guard.revised_at.filter(|at| *at != 0).ok_or_else(|| invalid("A lane guard requires its revision"))?;
    Ok(LaneGuard { start, revised_at: Version(revised_at) })
}

fn change_cursor(wire: Option<&proto::ChangeCursor>) -> Result<WriterChangeCursor, Status> {
    let cursor = wire.ok_or_else(|| invalid("A lane advance requires its consumed cursor"))?;
    let version = Version(cursor.position);
    match &cursor.event {
        Some(event) if cursor.position != 0 => {
            let receipt = event.event_key.as_ref().try_into().map_err(|_| invalid("A writer receipt is 32 bytes"))?;
            Ok(WriterChangeCursor::event(version, receipt))
        }
        Some(_) => Err(invalid("The empty commit has no writer receipts")),
        None => Ok(WriterChangeCursor::commit(version)),
    }
}

pub fn lane_edit(wire: &proto::ReactionLaneEdit) -> Result<ReactionLaneMutation, Status> {
    use proto::reaction_lane_edit::Edit;
    let reaction = reaction_id(&wire.reaction).ok_or_else(|| invalid("A lane edit requires its reaction id"))?;
    if wire.place.is_empty() || wire.place.len() > MAX_KEY_BYTES {
        return Err(invalid("A lane edit requires an exact typed place"));
    }
    let commit = match wire.edit.as_ref().ok_or_else(|| invalid("Missing lane edit"))? {
        Edit::Advance(advance) => LaneCommit::Advance {
            lane: lane_guard(advance.lane.as_ref())?,
            firing: reaction_id(&advance.event_id).ok_or_else(|| invalid("A lane advance requires the pending firing"))?,
            through: change_cursor(advance.through.as_ref())?,
        },
        Edit::Split(split) => LaneCommit::Split {
            lane: lane_guard(split.lane.as_ref())?,
            at_hash: split.at_hash.ok_or_else(|| invalid("A lane split requires its split hash"))?,
        },
        Edit::Merge(merge) => LaneCommit::Merge {
            left: lane_guard(merge.left.as_ref())?,
            right: lane_guard(merge.right.as_ref())?,
        },
    };
    Ok(ReactionLaneMutation { reaction, place: wire.place.to_vec(), commit })
}

pub fn lane_edit_to_wire(edit: &ReactionLaneMutation) -> proto::ReactionLaneEdit {
    use proto::reaction_lane_edit::{Advance, Edit, Merge, Split};
    let guard = |lane| Some(lane_guard_to_wire(lane));
    let encoded = match edit.commit {
        LaneCommit::Advance { lane, firing, through } => Edit::Advance(Advance {
            lane: guard(lane), event_id: firing.as_bytes().to_vec().into(),
            through: Some(proto::ChangeCursor {
                position: through.version().0,
                event: through.receipt().map(|receipt| proto::ChangeEventPosition { event_key: receipt.to_vec().into(), interest: 0 }),
            }),
        }),
        LaneCommit::Split { lane, at_hash } => Edit::Split(Split { lane: guard(lane), at_hash: Some(at_hash) }),
        LaneCommit::Merge { left, right } => Edit::Merge(Merge { left: guard(left), right: guard(right) }),
    };
    proto::ReactionLaneEdit { reaction: edit.reaction.as_bytes().to_vec().into(), place: edit.place.clone().into(), edit: Some(encoded) }
}

pub fn lane_cursor_to_wire(lane: &Lane<WriterChangeCursor>, interest: u64) -> proto::ReactionLaneCursor {
    let range = |range: KeyHashRange| proto::CoordinateRange { start: range.start(), end: range.end() };
    proto::ReactionLaneCursor {
        guard: Some(lane_guard_to_wire(lane.guard())),
        lane_range: Some(range(lane.range())),
        windows: lane.windows().map(|(window, cursor)| proto::reaction_lane_cursor::Window {
            range: Some(range(window)),
            after: Some(proto::ChangeCursor {
                position: cursor.version().0,
                event: cursor.receipt().map(|receipt| proto::ChangeEventPosition { event_key: receipt.to_vec().into(), interest }),
            }),
        }).collect(),
    }
}

pub fn reaction_lane_lookup_to_wire(lookup: &ReactionLaneLookup<WriterChangeCursor>) -> proto::LookupReactionLaneReply {
    let proto::ReactionLaneCursor { guard, lane_range, windows } = lane_cursor_to_wire(&lookup.lane, 0);
    let neighbor = |neighbor: &ReactionLaneNeighbor<WriterChangeCursor>| proto::lookup_reaction_lane_reply::Neighbor {
        cursor: Some(lane_cursor_to_wire(&neighbor.lane, 0)),
        owes_work: neighbor.owes_work,
    };
    proto::LookupReactionLaneReply {
        guard,
        lane_range,
        windows,
        key: Some(key_selector_to_wire(&lookup.key)),
        previous: lookup.previous.as_ref().map(neighbor),
        next: lookup.next.as_ref().map(neighbor),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn reaction_lane_lookup_encodes_current_range_and_receipt_windows() {
        use rtdb_typed::changes::lanes::{LaneEdit, LanePartition};

        let end = 1u64 << 32;
        let range = KeyHashRange::new(5, end).unwrap();
        let guard = |start, version| LaneGuard { start, revised_at: Version(version) };
        let before = WriterChangeCursor::commit(Version(1));
        let receipt = [9; 32];
        let through = WriterChangeCursor::event(Version(4), receipt);
        let partition = LanePartition::new(range, before, Version(2))
            .decide(LaneEdit::Split { lane: guard(5, 2), at_hash: 10 }, Version(3)).unwrap()
            .decide(LaneEdit::Split { lane: guard(10, 3), at_hash: 20 }, Version(4)).unwrap()
            .decide(LaneEdit::Advance { lane: guard(10, 4), through }, Version(5)).unwrap()
            .decide(LaneEdit::Merge { left: guard(10, 5), right: guard(20, 4) }, Version(6)).unwrap();
        let key = KeySelector::DeclaredColumn("tenant".into());
        let lookup = ReactionLaneLookup {
            key: key.clone(),
            lane: partition.lane(10).unwrap().clone(),
            previous: Some(ReactionLaneNeighbor { lane: partition.lane(5).unwrap().clone(), owes_work: true }),
            next: None,
        };
        let encoded = reaction_lane_lookup_to_wire(&lookup).encode_to_vec();
        let reply = proto::LookupReactionLaneReply::decode(encoded.as_slice()).unwrap();
        assert_eq!(reply.guard, Some(proto::ReactionLaneGuard { start: Some(10), revised_at: Some(6) }));
        assert_eq!(reply.lane_range, Some(proto::CoordinateRange { start: 10, end }));
        assert_eq!(reply.windows, [
            proto::reaction_lane_cursor::Window {
                range: Some(proto::CoordinateRange { start: 10, end: 20 }),
                after: Some(proto::ChangeCursor {
                    position: 4, event: Some(proto::ChangeEventPosition { event_key: receipt.to_vec().into(), interest: 0 }),
                }),
            },
            proto::reaction_lane_cursor::Window {
                range: Some(proto::CoordinateRange { start: 20, end }),
                after: Some(proto::ChangeCursor { position: 1, event: None }),
            },
        ]);
        assert!(reply.next.is_none());
        let previous = reply.previous.unwrap();
        assert!(previous.owes_work);
        assert_eq!(previous.cursor, Some(lane_cursor_to_wire(partition.lane(5).unwrap(), 0)));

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
            lane_range: Some(proto::CoordinateRange { start: 5, end: 100 }),
            ids_only: true,
            reaction: id.as_bytes().to_vec().into(),
            lane: Some(proto::ReactionLaneGuard { start: Some(5), revised_at: Some(9) }),
        };
        let decoded = proto::interest::KeyedRows::decode(target.encode_to_vec().as_slice()).unwrap();
        let rows = keyed_rows(&decoded).unwrap();
        assert_eq!(rows.key, KeySelector::DeclaredColumn("tenant".into()));
        assert_eq!(rows.selection.places.first().unwrap(), b"queue");
        assert_eq!(rows.binding, Some((id, LaneGuard { start: 5, revised_at: Version(9) })));
        assert!(keyed_rows(&proto::interest::KeyedRows { lane: None, ..target }).is_err());
    }

    #[test]
    fn keyed_changes_wire_requires_both_merge_guards() {
        let edit = |right| proto::ReactionLaneEdit {
            reaction: Uuid::from_u128(1).as_bytes().to_vec().into(), place: b"queue".to_vec().into(),
            edit: Some(proto::reaction_lane_edit::Edit::Merge(proto::reaction_lane_edit::Merge {
                left: Some(proto::ReactionLaneGuard { start: Some(0), revised_at: Some(4) }), right,
            })),
        };
        assert!(lane_edit(&edit(None)).is_err());
        let right = LaneGuard { start: 100, revised_at: Version(7) };
        let accepted = lane_edit(&edit(Some(proto::ReactionLaneGuard { start: Some(right.start), revised_at: Some(right.revised_at.0) }))).unwrap();
        assert_eq!(accepted.commit, LaneCommit::Merge { left: LaneGuard { start: 0, revised_at: Version(4) }, right });
        assert_eq!(lane_edit(&lane_edit_to_wire(&accepted)).unwrap(), accepted);
    }
}
