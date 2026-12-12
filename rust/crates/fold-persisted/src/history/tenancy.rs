//! Placed-only tenancy edits and the rewindable owner register.

use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

use prost::Message;
use rtdb_typed::{
    fence::FenceIncarnation,
    tenancy::{SeatEdit, Tenancy, TenancyMatch, TenancySeat, TenancySpan},
};
use rtdb_value::{
    cell::KeyHashRange,
    coord::Version,
    error::Result,
    schema::{Schema, SchemaId},
};

use super::{
    DbHead, IndexHead, require_admitted_family,
    snapshots::{invalid, malformed, required},
};
use crate::{
    proto::{self, tenancy_edits as wire, tenancy_snapshot as snapshot},
    schemas::{TENANCY_EDITS_ID, TENANCY_EDITS_NAME, TENANCY_SNAPSHOT_ID, TENANCY_SNAPSHOT_NAME},
};

type PlacePrefix = [u8; 4];
type PlaceHistory = BTreeMap<Version, Arc<Tenancy>>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenancyEdits {
    incarnation: FenceIncarnation,
    changes: BTreeMap<PlacePrefix, SeatEdit>,
}

impl TenancyEdits {
    pub fn new(incarnation: FenceIncarnation, changes: BTreeMap<PlacePrefix, SeatEdit>) -> Option<Self> {
        (!changes.is_empty()).then_some(Self { incarnation, changes })
    }
}

/// A checkpoint keeps the editions needed to read a retained cut and rewind to it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TenancySnapshot(BTreeMap<PlacePrefix, Arc<PlaceHistory>>);

impl TenancySnapshot {
    pub(super) fn is_empty(&self) -> bool { self.0.is_empty() }

    fn at(&self, place: PlacePrefix, at: Version) -> Option<&Tenancy> {
        self.0.get(&place)?.range(..=at).next_back().map(|(_, spans)| spans.as_ref())
    }

    fn apply(&mut self, edit: &TenancyEdits, at: Version, max_spans: usize) -> Result<()> {
        let version = tenure(at.0)?;
        let mut staged = Vec::new();
        for (&place, change) in &edit.changes {
            let history = self.0.get(&place);
            if history.and_then(|history| history.last_key_value()).is_some_and(|(&prior, _)| at <= prior) {
                return Err(invalid("A tenancy edition must advance its prior version"));
            }
            let empty = Tenancy::default();
            let before = self.at(place, at).unwrap_or(&empty);
            let seats = before.replace(change, version, edit.incarnation, max_spans)
                .map_err(|refusal| invalid(format!("A committed tenancy edit fails its compare-and-replace: {refusal:?}")))?;
            staged.push((place, Arc::new(seats)));
        }
        for (place, spans) in staged {
            Arc::make_mut(self.0.entry(place).or_default()).insert(at, spans);
        }
        Ok(())
    }

    pub(super) fn rewind(&mut self, at: Version) {
        self.0.retain(|_, history| {
            if history.last_key_value().is_some_and(|(&held, _)| held > at) {
                Arc::make_mut(history).retain(|held, _| *held <= at);
            }
            !history.is_empty()
        });
    }

    /// Keep the edition still in force at the floor and every later edition.
    pub(super) fn trim_below(&mut self, floor: Version) {
        for history in self.0.values_mut() {
            if let Some((&baseline, _)) = history.range(..=floor).next_back()
                && history.first_key_value().is_some_and(|(&first, _)| first < baseline)
            {
                *history = Arc::new(history.range(baseline..).map(|(&at, spans)| (at, Arc::clone(spans))).collect());
            }
        }
    }

    pub(super) fn through(&self, at: Version) -> Self {
        let mut retained = self.clone();
        retained.rewind(at);
        retained
    }

    pub(super) fn require_through(&self, at: Version) -> Result<()> {
        if self.0.values().any(|history| history.last_key_value().is_some_and(|(&held, _)| held > at)) {
            return Err(invalid("A tenancy snapshot has an edition above its checkpoint"));
        }
        Ok(())
    }
}

fn fixed<const N: usize>(bytes: Vec<u8>) -> Result<[u8; N]> {
    bytes.try_into().map_err(|_| invalid("A tenancy field has the wrong width"))
}

fn tenure(value: u64) -> Result<NonZeroU64> {
    NonZeroU64::new(value).ok_or_else(|| invalid("A tenancy tenure is a positive commit version"))
}

fn range_wire(range: KeyHashRange) -> proto::TenancyRange {
    proto::TenancyRange { start: range.start(), end: range.end() }
}

fn range_of(range: proto::TenancyRange) -> Result<KeyHashRange> {
    KeyHashRange::new(range.start, range.end).ok_or_else(|| invalid("A tenancy range lies inside one place"))
}

fn seat_wire(seat: TenancySeat) -> proto::TenancySeat {
    proto::TenancySeat { range: Some(range_wire(seat.range)), participant_digest: seat.participant.to_vec(), claims_required: seat.claims_required }
}

fn seat_of(seat: proto::TenancySeat) -> Result<TenancySeat> {
    Ok(TenancySeat {
        range: range_of(required(seat.range, "a tenancy seat range")?)?,
        participant: fixed(seat.participant_digest)?,
        claims_required: seat.claims_required,
    })
}

impl Schema for TenancyEdits {
    const NAME: &'static str = TENANCY_EDITS_NAME;
    const ID: SchemaId = TENANCY_EDITS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let changes = self.changes.iter().map(|(place, edit)| wire::Change {
            place: place.to_vec(), decision_digest: edit.decision.to_vec(),
            replaced: edit.replaced.iter().map(|span| proto::TenancyExpected {
                range: Some(range_wire(span.range)), participant_digest: span.participant.to_vec(), tenure: span.tenure.get(),
            }).collect(),
            seats: edit.seats.iter().copied().map(seat_wire).collect(),
            vacate: edit.vacate.iter().copied().map(range_wire).collect(),
        }).collect();
        Ok(proto::TenancyEdits { incarnation: self.incarnation.bytes().to_vec(), changes }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::TenancyEdits::decode(bytes).map_err(malformed)?;
        let incarnation = FenceIncarnation::from_bytes(fixed(wire.incarnation)?);
        let mut changes = BTreeMap::new();
        for change in wire.changes {
            let place = fixed(change.place)?;
            if changes.last_key_value().is_some_and(|(&held, _)| held >= place) {
                return Err(invalid("Tenancy edits require distinct places in cell order"));
            }
            let replaced = change.replaced.into_iter().map(|span| Ok(TenancyMatch {
                range: range_of(required(span.range, "a replaced tenancy range")?)?,
                participant: fixed(span.participant_digest)?, tenure: tenure(span.tenure)?,
            })).collect::<Result<_>>()?;
            changes.insert(place, SeatEdit {
                replaced,
                seats: change.seats.into_iter().map(seat_of).collect::<Result<_>>()?,
                vacate: change.vacate.into_iter().map(range_of).collect::<Result<_>>()?,
                decision: fixed(change.decision_digest)?,
            });
        }
        Self::new(incarnation, changes).ok_or_else(|| invalid("An empty tenancy edit section is omitted"))
    }
}

impl Schema for TenancySnapshot {
    const NAME: &'static str = TENANCY_SNAPSHOT_NAME;
    const ID: SchemaId = TENANCY_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let editions = self.0.iter().flat_map(|(place, history)| history.iter().map(move |(&version, state)| {
            let spans = state.spans().map(|span| snapshot::Span {
                seat: Some(seat_wire(TenancySeat { range: span.range, participant: span.participant, claims_required: span.claims_required })),
                tenure: span.tenure.get(), decision_digest: span.decision.to_vec(), seated_in: span.seated_in.bytes().to_vec(),
            }).collect();
            snapshot::Edition { place: place.to_vec(), version: version.0, spans }
        })).collect();
        Ok(proto::TenancySnapshot { editions }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::TenancySnapshot::decode(bytes).map_err(malformed)?;
        let mut state = Self::default();
        let mut last = None;
        for edition in wire.editions {
            let place = fixed(edition.place)?;
            let version = Version(tenure(edition.version)?.get());
            if last.is_some_and(|key| key >= (place, version)) {
                return Err(invalid("Tenancy snapshots require ordered, distinct editions"));
            }
            let spans = edition.spans.into_iter().map(|row| {
                let seat = seat_of(required(row.seat, "a tenancy snapshot seat")?)?;
                let tenure = tenure(row.tenure)?;
                if tenure.get() > version.0 {
                    return Err(invalid("A tenancy snapshot seat postdates its edition"));
                }
                Ok(TenancySpan {
                    range: seat.range, participant: seat.participant, claims_required: seat.claims_required,
                    tenure, decision: fixed(row.decision_digest)?, seated_in: FenceIncarnation::from_bytes(fixed(row.seated_in)?),
                })
            }).collect::<Result<Vec<_>>>()?;
            let spans = Tenancy::from_ordered_spans(spans).map_err(|_| invalid("A tenancy edition's spans overlap or are out of order"))?;
            Arc::make_mut(state.0.entry(place).or_default()).insert(version, Arc::new(spans));
            last = Some((place, version));
        }
        if state.is_empty() {
            return Err(invalid("An empty tenancy snapshot is omitted"));
        }
        Ok(state)
    }
}

impl IndexHead {
    pub(super) fn fold_tenancy(&mut self, edits: &TenancyEdits) -> Result<()> {
        require_admitted_family::<TenancyEdits>(&self.admitted)?;
        require_admitted_family::<TenancySnapshot>(&self.admitted)?;
        let incarnation = FenceIncarnation {
            database: self.cut.basis.database,
            marker: Version(self.last_restore_marker().unwrap_or_default()),
        };
        if edits.incarnation != incarnation {
            return Err(invalid("A committed tenancy edit names another incarnation"));
        }
        self.tenancy.apply(edits, self.cut.basis.version(), self.limits.tenancy_spans_per_place)
    }
}

impl DbHead {
    pub fn tenancy_at(&self, place: PlacePrefix, at: Version) -> Option<&Tenancy> {
        self.index.tenancy.at(place, at)
    }

    /// The retained home register in authenticated cell order at the selected version.
    pub fn tenancy_leaves_at(&self, at: Version) -> Result<Vec<rtdb_history::mark_fold::TenancyLeaf>> {
        use rtdb_history::mark_fold::TenancyLeaf;
        use rtdb_value::cell::CellRange;

        let mut leaves = Vec::new();
        for &prefix in self.index.tenancy.0.keys() {
            let Some(state) = self.tenancy_at(prefix, at) else { continue };
            let place = u32::from_be_bytes(prefix);
            for span in state.spans() {
                let start = (u64::from(place) << 32) | u64::from(span.range.start());
                let cells = CellRange::new(start, CellRange::end_bound(place, span.range.end())?)?;
                leaves.push(TenancyLeaf {
                    cells, participant: span.participant, tenure: span.tenure.get(), decision: span.decision,
                    seated_database: span.seated_in.database.0, seated_marker: span.seated_in.marker.0,
                    claims_required: span.claims_required,
                });
            }
        }
        Ok(leaves)
    }

    pub fn with_tenancy_edits(&self, edits: &TenancyEdits) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_tenancy(edits)?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_typed::tenancy;
    use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

    use super::*;
    use crate::{catalog::{publish::ForkEdge, roots::host_inventory}, history::Restore, meta::HeadLimits, sections::TxBatch};

    #[test]
    fn tenancy_snapshots_rewind_and_keep_the_original_seating_at_birth() -> Result<()> {
        let database = [1; 16];
        let timed = |n| TimedCut { basis: Cut::new(database, n), system_time: Timestamp(n as i64) };
        let open = DbHead::genesis(database);
        assert!(open.snapshots()?.section(TenancySnapshot::NAME).is_none());
        let inventory = host_inventory();
        let admission = open.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let open = open.admit_schemas(admission, &inventory)?;
        let place = [1, 2, 3, 4];
        let range = KeyHashRange::new(0, 40).unwrap();
        let participant = tenancy::digest(b"participant");
        let incarnation = open.fence_incarnation();
        let set = |replaced| TenancyEdits::new(incarnation, [(place, SeatEdit {
            replaced, seats: vec![TenancySeat { range, participant, claims_required: true }],
            vacate: Vec::new(), decision: tenancy::digest(b"decision"),
        })].into()).unwrap();
        let first = set(vec![]);
        let section = Framed::encode(&first)?.into_untyped();
        let orphan = rtdb_history::Entry::new(vec![section.clone()])?;
        assert!(open.fold(timed(1).basis, Some(Timestamp(1)), None, &orphan, &inventory).is_err());
        let batch = Framed::encode(&TxBatch { payload: vec![], objects: vec![] })?.into_untyped();
        let entry = rtdb_history::Entry::new(vec![section, batch])?;
        let one = open.fold(timed(1).basis, Some(Timestamp(1)), None, &entry, &inventory)?;
        let predecessor = TenancyMatch { range, participant, tenure: tenure(1)? };
        let two = one.advance(timed(2))?.with_tenancy_edits(&set(vec![predecessor]))?;
        let loaded = DbHead::restore(&two.snapshots()?, &inventory)?;
        assert!(loaded.tenancy_leaves_at(Version(0))?.is_empty());
        let at_one = loaded.tenancy_leaves_at(Version(1))?;
        assert_eq!(at_one.len(), 1);
        assert_eq!(at_one[0].tenure, 1);
        assert_eq!(at_one[0].cells.start, u64::from(u32::from_be_bytes(place)) << 32);
        assert_eq!(loaded.tenancy_leaves_at(Version(2))?[0].tenure, 2);

        let rewind = Restore {
            position: 1, cap: Timestamp(1), at: 3, through: 2, root: [4; 32],
            kept: None, scope_change: None, previous_marker: None,
        };
        let restored = loaded.restored(rewind)?;
        let at = restored.tenancy_at(place, Version(3)).unwrap().covering(0).unwrap();
        assert_eq!(at.tenure.get(), 1);
        assert!(!at.is_seated(restored.fence_incarnation()));

        let child = DbHead::fork_child(&loaded, database, [2; 16], 2, Some(timed(1)), ForkEdge {
            predecessor: crate::catalog::database_id(uuid::Uuid::from_bytes(database)), through: Version(2), evidence: [5; 32],
        }, HeadLimits::default())?;
        let successor = loaded.rebase_fork_birth([3; 16])?.succeeding_loss(database)
            .with_succession(1, Timestamp(1), 3, 2, [4; 32])?;
        for heir in [child, successor] {
            let at = heir.tenancy_at(place, Version(3)).unwrap().covering(0).unwrap();
            assert_eq!(at.tenure.get(), 1);
            assert_eq!(at.seated_in, incarnation);
            assert!(!at.is_seated(heir.fence_incarnation()));
            let admissions = heir.inherited_birth_admission()?.unwrap();
            assert!(admissions.schemas().any(|(name, id)| name == TenancyEdits::NAME && id == TenancyEdits::ID));
            assert!(admissions.schemas().any(|(name, id)| name == TenancySnapshot::NAME && id == TenancySnapshot::ID));
        }
        Ok(())
    }
}
