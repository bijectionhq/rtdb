//! Topology markers derived from authenticated change-feed certificates.

use rtdb_history::{
    certificate::{Invalid, OwnerIdentity, Verified, VerifiedBoundary},
    mark_fold::TrailKind,
};
use rtdb_value::{cell::{CellRange, KeyHashRange}, error::Result};

use crate::data::v1 as proto;

/// A stream generation named by an authenticated owner row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamIdentity {
    pub shard: u32,
    pub database: [u8; 16],
    pub epoch: u64,
}

impl From<&OwnerIdentity> for StreamIdentity {
    fn from(row: &OwnerIdentity) -> Self {
        Self { shard: row.shard, database: row.database, epoch: row.epoch }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamEvent {
    PlacementChanged {
        version: u64,
        kind: TrailKind,
        owners_before: Vec<OwnerIdentity>,
        owners_after: Vec<OwnerIdentity>,
    },
    StreamBorn { stream: StreamIdentity, at: u64 },
    StreamComplete { stream: StreamIdentity, through: u64 },
}

/// Derives markers between successive certified replies for the same selection.
/// Seed the first transition with a certificate at the opening cursor.
/// Ordinary pages can cover several versions, while a boundary page advances by exactly one.
pub fn stream_events(previous: &Verified, current: &Verified) -> Result<Vec<StreamEvent>> {
    if previous.database != current.database || current.feed_after != Some(previous.version) || previous.version >= current.version {
        return Err(Invalid::Feed.anomaly());
    }
    let mut events = Vec::new();
    if let Some(VerifiedBoundary { version, kind, .. }) = current.boundary {
        events.push(StreamEvent::PlacementChanged {
            version, kind, owners_before: previous.rows.clone(), owners_after: current.rows.clone(),
        });
        for row in &previous.rows {
            let stream = StreamIdentity::from(row);
            if !current.rows.iter().any(|next| StreamIdentity::from(next) == stream)
                && !fence(row).is_some_and(|through| through <= previous.version)
            {
                events.push(StreamEvent::StreamComplete { stream, through: previous.version });
            }
        }
    }
    for row in &current.rows {
        let stream = StreamIdentity::from(row);
        let before = previous.rows.iter().find(|old| StreamIdentity::from(*old) == stream);
        if before.is_none() {
            if let Some(at) = current.boundary.map(|boundary| boundary.version)
                .or_else(|| (previous.version < row.epoch_from && row.epoch_from <= current.version).then_some(row.epoch_from))
            {
                events.push(StreamEvent::StreamBorn { stream, at });
            }
        }
        if let Some(through) = fence(row).filter(|through| *through <= current.version) {
            if previous.version < through || before.is_some_and(|old| fence(old) != Some(through)) {
                events.push(StreamEvent::StreamComplete { stream, through });
            }
        }
    }
    Ok(events)
}

fn fence(row: &OwnerIdentity) -> Option<u64> {
    (row.fenced_through != 0 && row.epoch_from <= row.fenced_through).then_some(row.fenced_through)
}

/// Splits the hash interval within one place into owner scopes from a verified cut.
/// Pass the placed table named by the certificate's selection and reuse its version as each scope's end cut.
pub fn hash_range_owner_scopes(
    verified: &Verified, table: &proto::Table, place: u32, hashes: KeyHashRange,
) -> Result<Vec<proto::OwnerScope>> {
    let start = (u64::from(place) << 32) | u64::from(hashes.start());
    let window = CellRange::new(start, CellRange::end_bound(place, hashes.end())?)?;
    let parts: Vec<_> = verified.owner_windows.iter().filter_map(|leaf| {
        let owned = CellRange { start: leaf.start, end: leaf.end };
        owned.intersect(&window).map(|cells| (leaf.shard, cells))
    }).collect();
    let cells: Vec<_> = parts.iter().map(|(_, cells)| *cells).collect();
    CellRange::tiles(&cells, &window).map_err(|_| Invalid::Placement.anomaly())?;
    Ok(parts.into_iter().map(|(owner, cells)| proto::OwnerScope {
        table: Some(table.clone()),
        cells: Some(proto::CellWindow { start: cells.start, end: cells.end }),
        owner_hint: Some(owner),
        tenancy: None,
    }).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(version: u64, feed_after: Option<u64>, row: OwnerIdentity, boundary: Option<VerifiedBoundary>) -> Verified {
        Verified {
            database: [1; 16], version, placed_from: 1, incarnation_lsn: Default::default(), undone: Vec::new(),
            feed_after, rows: vec![row], boundary,
            w: 13, home_epoch: 4, judge_time: None, owners: vec![row.shard], owner_windows: Vec::new(), owner_leaves: Vec::new(), owner_page: None, tenancy: Vec::new(),
        }
    }

    #[test]
    fn hash_range_owner_scopes_split_inside_the_last_place_and_refuse_unproved_cells() {
        use rtdb_history::mark_fold::PlacementLeaf;
        let row = OwnerIdentity { shard: 2, database: [2; 16], epoch: 3, epoch_from: 8, fenced_through: 0 };
        let mut cut = page(11, None, row, None);
        let last_place = u64::from(u32::MAX) << 32;
        cut.owner_windows = vec![
            PlacementLeaf { start: last_place + 7, end: Some(last_place + 20), shard: 0 },
            PlacementLeaf { start: last_place + 20, end: None, shard: 2 },
        ];
        let table = proto::Table { schema: "app".into(), name: "items".into() };
        let scopes = hash_range_owner_scopes(&cut, &table, u32::MAX, KeyHashRange::new(8, 1 << 32).unwrap()).unwrap();
        assert_eq!(scopes, [
            proto::OwnerScope {
                table: Some(table.clone()), cells: Some(proto::CellWindow { start: last_place + 8, end: Some(last_place + 20) }),
                owner_hint: Some(0), tenancy: None,
            },
            proto::OwnerScope {
                table: Some(table.clone()), cells: Some(proto::CellWindow { start: last_place + 20, end: None }),
                owner_hint: Some(2), tenancy: None,
            },
        ]);
        assert_eq!(hash_range_owner_scopes(&cut, &table, u32::MAX, KeyHashRange::new(6, 8).unwrap()).unwrap_err().code,
            rtdb_history::errors::CERTIFICATE_INVALID);
    }

    #[test]
    fn stream_events_report_the_completed_generation_and_birth_at_succession() {
        let giver = OwnerIdentity { shard: 2, database: [2; 16], epoch: 3, epoch_from: 8, fenced_through: 0 };
        let receiver = OwnerIdentity { database: [3; 16], epoch: 4, epoch_from: 12, fenced_through: 11, ..giver };
        let before = page(11, Some(9), giver, None);
        let boundary = Some(VerifiedBoundary { version: 12, kind: TrailKind::ShardSuccession, first_placement: false });
        let after = page(12, Some(11), receiver, boundary);
        assert_eq!(stream_events(&before, &after).unwrap(), [
            StreamEvent::PlacementChanged {
                version: 12, kind: TrailKind::ShardSuccession, owners_before: vec![giver], owners_after: vec![receiver],
            },
            StreamEvent::StreamComplete { stream: (&giver).into(), through: 11 },
            StreamEvent::StreamBorn { stream: (&receiver).into(), at: 12 },
        ]);
        assert_eq!(stream_events(&before, &page(13, Some(12), receiver, None)).unwrap_err().code,
            rtdb_history::errors::CERTIFICATE_INVALID);
        assert!(stream_events(&after, &page(13, Some(12), receiver, None)).unwrap().is_empty());
    }
}
