use std::{collections::BTreeMap, sync::Mutex};

use rtdb_logkeeper::log::{KeeperId, Lsn, Record, SegmentId};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeeperCopy {
    pub keeper: KeeperId,
    pub zone: String,
}

#[derive(Debug, Eq, PartialEq)]
pub struct RecordCopies {
    pub position: Lsn,
    pub members: Vec<KeeperCopy>,
}

type SyncedRecords = Vec<(Lsn, Record)>;

/// A physical keeper's captured media survives process stops and reopens.
pub struct KeeperMedia {
    keeper: KeeperCopy,
    segments: Mutex<BTreeMap<SegmentId, SyncedRecords>>,
}

impl KeeperMedia {
    pub fn new(keeper: KeeperId, zone: impl Into<String>) -> Self {
        Self {
            keeper: KeeperCopy {
                keeper,
                zone: zone.into(),
            },
            segments: Mutex::default(),
        }
    }

    /// Accept a segment's full image of synced frames in position order.
    pub fn synced_records(&self, segment: SegmentId, records: Vec<(Lsn, Record)>) {
        self.segments.lock().unwrap().insert(segment, records);
    }

    pub fn erase(&self) {
        self.segments.lock().unwrap().clear();
    }
}

/// Sample within the acknowledgment effect, before the scheduler delivers another effect.
pub fn acknowledged_copies<'a>(
    keepers: impl IntoIterator<Item = &'a KeeperMedia>,
    segment: SegmentId,
    first: Lsn,
    last: Lsn,
    submitted: &[Record],
) -> Vec<RecordCopies> {
    let mut copies: Vec<_> = submitted
        .iter()
        .zip(first.0..=last.0)
        .map(|(_, position)| RecordCopies {
            position: Lsn(position),
            members: Vec::new(),
        })
        .collect();

    for keeper in keepers {
        let segments = keeper.segments.lock().unwrap();
        let Some(records) = segments.get(&segment) else {
            continue;
        };
        for (report, record) in copies.iter_mut().zip(submitted) {
            if let Ok(index) = records.binary_search_by_key(&report.position.0, |(at, _)| at.0)
                && &records[index].1 == record
            {
                report.members.push(keeper.keeper.clone());
            }
        }
    }
    for report in &mut copies {
        report.members.sort_by_key(|member| member.keeper.0);
    }
    copies
}
