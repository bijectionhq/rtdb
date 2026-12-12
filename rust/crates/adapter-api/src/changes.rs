//! Topology markers derived from authenticated change-feed certificates.

use rtdb_history::{
    certificate::{Invalid, OwnerIdentity, Verified, VerifiedBoundary},
    mark_fold::TrailKind,
};
use rtdb_value::error::Result;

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
    if let Some(VerifiedBoundary { version, kind }) = current.boundary {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn page(version: u64, feed_after: Option<u64>, row: OwnerIdentity, boundary: Option<VerifiedBoundary>) -> Verified {
        Verified {
            database: [1; 16], version, feed_after, rows: vec![row], boundary,
            w: 13, home_epoch: 4, judge_time: None, owners: vec![row.shard], owner_page: None, tenancy: Vec::new(),
        }
    }

    #[test]
    fn stream_events_report_the_completed_generation_and_birth_at_succession() {
        let giver = OwnerIdentity { shard: 2, database: [2; 16], epoch: 3, epoch_from: 8, fenced_through: 0 };
        let receiver = OwnerIdentity { database: [3; 16], epoch: 4, epoch_from: 12, fenced_through: 11, ..giver };
        let before = page(11, Some(9), giver, None);
        let boundary = Some(VerifiedBoundary { version: 12, kind: TrailKind::ShardSuccession });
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
