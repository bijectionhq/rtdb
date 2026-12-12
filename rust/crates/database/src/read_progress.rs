use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{HeadState};
use rtdb_fold_core::{erasure::LineageErasures};
use rtdb_fold_core::erasure::{EraseBasis, EraseHead, EraseInflight, require_within};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::WriterHandle;
use tokio::time::Instant;

/// Progress of an attached database, without a lease on the attachment itself. Across shards (SHARD-v1 §4) it also
/// watches each shard writer's acknowledged head, so a write to any shard wakes a waiter, not only home's.
pub struct AppliedProgress(AppliedWatch, Vec<ShardWake>);

/// One shard writer's progress, and the head a waiter last saw.
struct ShardWake {
    reader: rtdb_shard::ShardReader,
    seen: rtdb_value::coord::Version,
}

impl AppliedProgress {
    pub(crate) fn watch(applied: AppliedWatch) -> Self {
        Self(applied, Vec::new())
    }

    /// This progress, also woken by each of `readers`' writers applying a version (SHARD-v1 §4). At one shard there
    /// are none, and only home's applied position wakes it.
    pub fn with_shards(mut self, readers: impl IntoIterator<Item = rtdb_shard::ShardReader>) -> Self {
        self.1 = readers.into_iter().map(|reader| ShardWake { seen: reader.applied(), reader }).collect();
        self
    }

    pub fn mark_seen(&mut self) {
        self.0.mark_seen();
        for wake in &mut self.1 {
            wake.seen = wake.reader.applied();
        }
    }

    pub async fn changed(&mut self, until: Instant) -> Result<()> {
        if self.1.is_empty() {
            return self.0.changed(until).await;
        }
        let shards = futures::future::select_all(self.1.iter().map(|wake| Box::pin(wake.reader.applied_after(wake.seen))));
        tokio::select! {
            changed = self.0.changed(until) => changed,
            _ = shards => Ok(()),
        }
    }

    /// Waits on the serving writer and on any owner progress captured for this read.
    pub async fn local_changed(&mut self) -> Result<()> {
        if self.1.is_empty() {
            return self.0.local_changed().await;
        }
        let shards = futures::future::select_all(self.1.iter().map(|wake| Box::pin(wake.reader.applied_after(wake.seen))));
        tokio::select! {
            changed = self.0.local_changed() => changed,
            _ = shards => Ok(()),
        }
    }
}

/// Evidence that an attached mirror still agrees with the live read quorum.
#[derive(Clone, Copy)]
pub(crate) struct MirrorEvidence(QuorumHead);

impl MirrorEvidence {
    pub(crate) async fn probe(source: &FreshProbe) -> Result<Self> {
        source.quorum_head().await.map(Self)
    }

    pub(crate) fn agrees_through(self, position: Lsn) -> Result<bool> {
        self.0.agrees_through(position)
    }
}

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    position: u64,
    masks: Arc<LineageErasures>,
}

/// The table and place selection driving an attached feed's applied wake.
#[derive(Default)]
pub struct FeedWatch {
    tables: BTreeMap<rtdb_value::id::TableRef, WatchedPlaces>,
    /// A keyed lane revision or certificate boundary is not represented by row addresses.
    pub control_progress: bool,
}

enum WatchedPlaces {
    Whole,
    Places(BTreeSet<Vec<u8>>),
}

impl FeedWatch {
    pub fn whole(&mut self, table: rtdb_value::id::TableRef) {
        self.tables.insert(table, WatchedPlaces::Whole);
    }

    pub fn place(&mut self, table: rtdb_value::id::TableRef, place: &[u8]) {
        if let WatchedPlaces::Places(places) = self.tables.entry(table).or_insert_with(|| WatchedPlaces::Places(BTreeSet::new())) {
            places.insert(place.to_vec());
        }
    }

    pub(crate) fn has_placed_table(&self, head: &HeadState) -> bool {
        !head.meta.shard_placement().is_absent()
            && self.tables.keys().any(|table| !head.snapshot().placement(table).is_home())
    }

    pub(crate) fn applied(&self, head: &HeadState) -> AppliedFeedWatch<'_> {
        let keys = head.snapshot().lineage_keys();
        let places = self.tables.iter().map(|(table, places)| {
            let places = match places {
                WatchedPlaces::Whole => None,
                WatchedPlaces::Places(places) => Some(places.iter().map(|place| keys.change_place(table, place)).collect()),
            };
            (table, places)
        }).collect();
        AppliedFeedWatch(places)
    }
}

/// Place names translated by the same lineage key that the writer used for its signed addresses.
pub(crate) struct AppliedFeedWatch<'a>(
    BTreeMap<&'a rtdb_value::id::TableRef, Option<BTreeSet<rtdb_value::id::Iid>>>,
);

impl AppliedFeedWatch<'_> {
    fn observes(&self, table: &rtdb_value::id::TableRef, place: Option<rtdb_value::id::Iid>) -> bool {
        self.0.get(&table).is_some_and(|places| match (places, place) {
            (Some(places), Some(place)) => places.contains(&place),
            (None, _) | (_, None) => true,
        })
    }

    /// Inspect writer receipts in this newly applied window. Unknown locations are table-wide.
    pub(crate) fn touched(&self, head: &HeadState, after: u64, through: u64) -> bool {
        use rtdb_fold_persisted::sections::RowAddresses;
        use rtdb_value::{coord::Version, schema::Schema};

        if through <= after { return false; }
        let index = head.meta.index();
        if index.changed_catalog().is_some_and(|cut| cut.position() > after)
            && self.0.keys().any(|table| index.defined_at(table).is_some_and(|cut| cut.position() > after))
        {
            return true;
        }
        // Erase notices can mask an address even when no signed row route survives. The normal
        // page must judge those boundaries with its ordinary read-admission and erasure rules.
        if !head.meta.erases_above(after).is_empty() {
            return true;
        }
        if !head.meta.admitted_schemas().schemas()
            .any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID)
        {
            return true;
        }
        index.row_addresses(Version(after + 1)..=Version(through))
            .any(|commit| commit.touches().any(|(table, place)| self.observes(table, place)))
    }
}

/// The immutable family baseline of an open change feed.
pub struct FeedFamilyBasis(pub(crate) Arc<LineageErasures>);

pub enum FeedAdvance {
    Applied,
    FamilyMaskAdvanced,
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        Self { position: basis.erase_position(), masks: basis.erase_masks() }
    }

    pub(crate) fn require_family_unchanged(&self, masks: &LineageErasures) -> Result<()> {
        if masks.family_advanced_since(&self.masks) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read missed a fork-family erasure; re-open it"));
        }
        Ok(())
    }

    /// The erases `current` holds that this basis does not: those of a ledger its masks read through an earlier
    /// entry, by their earliest recorded deadline, `unrecorded` giving one for an erase that recorded none, and the
    /// database's own folded above its position, whose recorded bounds its ledger holds.
    fn missed(&self, current: &impl EraseHead, unrecorded: EraseInflight) -> Option<Missed> {
        let masks = current.erase_masks();
        let ledgers = if Arc::ptr_eq(&masks, &self.masks) { None } else {
            masks.earliest_unheld_deadline(&self.masks, |t_e| unrecorded.deadline(t_e))
        };
        let own = current.erases_above(self.position);
        (ledgers.is_some() || !own.is_empty()).then_some(Missed { ledgers, own })
    }
}

/// The erases a piece of work in flight misses.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Missed {
    /// The earliest in-flight deadline of those its chain's ledgers hold.
    pub ledgers: Option<Timestamp>,
    /// Its own database's, by position, with their admission times.
    pub own: Vec<(u64, Timestamp)>,
}

impl Missed {
    /// The earliest deadline of every missed erase, `bound` giving each own erase's recorded bound by its position.
    fn deadline(&self, mut bound: impl FnMut(u64) -> Result<EraseInflight>) -> Result<Timestamp> {
        let mut earliest = self.ledgers;
        for (position, t_e) in &self.own {
            let deadline = bound(*position)?.deadline(*t_e);
            earliest = Some(earliest.map_or(deadline, |earliest| earliest.min(deadline)));
        }
        earliest.ok_or_else(|| Anomaly::from_code(crate::errors::NO_MISSED_ERASE, "Work missed no erase"))
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time.
pub(crate) async fn check_erased_since(
    writes: &WriterHandle, head: &HeadState, basis: &InflightBasis,
) -> Result<()> {
    use rtdb_fold_persisted::ledger::retirement;
    let site = writes.erase_site().await?;
    retirement::require_basis(&site.store, &site.domain, site.database, basis.position).await?;
    for ancestor in head.meta.ancestors() {
        let database = uuid::Uuid::from_bytes(ancestor.database_id);
        let retired = retirement::frontier(&site.store, &site.domain, database).await?.map(|record| record.through);
        if retired > basis.masks.ancestor_read_through_entry(ancestor.database_id) {
            return Err(retirement::erase_retired());
        }
    }
    let positions = head.erases_above(basis.position).into_iter().map(|(position, _)| position).collect();
    let (current, bounds, keeper_time) = writes.erase_inflight(positions).await?;
    let Some(missed) = basis.missed(head, current) else { return Ok(()) };
    let deadline = missed.deadline(|position| Ok(bounds[&position]))?;
    let witnessed = match keeper_time {
        Some(time) => time.witness(rtdb_log::time::fresh_nonce()).await,
        None => Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "no seat")),
    };
    match witnessed {
        Ok(now) => require_within(deadline, now.lower()),
        Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, format!(
            "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
            deadline.0, error.code))),
    }
}

#[cfg(test)]
#[test]
fn mirror_evidence_rejects_a_regressed_head_and_reports_new_masking() {
    let evidence = MirrorEvidence(QuorumHead { head: Lsn(12), last_masking: Lsn(10) });
    assert!(evidence.agrees_through(Lsn(10)).unwrap());
    assert!(!evidence.agrees_through(Lsn(9)).unwrap());
    assert_eq!(evidence.agrees_through(Lsn(13)).unwrap_err().code.name, "rtdb/log-regressed");
}

#[cfg(test)]
#[test]
fn missed_erase_uses_the_bound_recorded_at_its_position() {
    let hour = std::time::Duration::from_secs(60 * 60);
    let missed = Missed { ledgers: None, own: vec![(7, Timestamp(100))] };
    let recorded = EraseInflight::recorded(hour).unwrap();
    assert_eq!(missed.deadline(|position| { assert_eq!(position, 7); Ok(recorded) }).unwrap(), Timestamp(100 + i64::try_from(hour.as_micros()).unwrap()));
    assert_eq!(Missed { ledgers: Some(Timestamp(50)), ..missed }.deadline(|_| Ok(recorded)).unwrap(), Timestamp(50));
}
