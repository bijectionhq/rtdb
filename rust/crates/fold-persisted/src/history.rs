//! The database generation produced by folding owner records in one history entry.

use std::sync::Arc;

use rtdb_format::schema::Schema;
use rtdb_history::{
    Entry, Register, RegisterSet, Section,
    admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory},
    lineage::{ForkMaterialized, ForkPinned, ForkReleased, Restored, fork_pins::{ForkPins, PinnedRoot}},
};
use crate::sections::{
    CatalogPublish, FlushCut, HistoryPin, HistoryPinReleased, HistoryWindow, LineageMask,
    Punctured, Removed, RootPublish, SketchesDropped, TxBatch,
};
use rtdb_value::{
    coord::{Cut, TimedCut},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};
use event_listener::Event;
use parking_lot::RwLock;

#[derive(Clone, Debug)]
pub struct IndexHead {
    cut: TimedCut,
    admitted: AdmittedSchemas,
    fork_pins: ForkPins,
    materialized_through: Option<rtdb_value::coord::Version>,
    history_window_micros: u64,
    history_pins: imbl::OrdMap<String, crate::meta::HeldPin>,
    punctured: Vec<Punctured>,
    applied_lineage_erases: imbl::OrdMap<[u8; 16], u64>,
    last_restore_marker: Option<u64>,
    pending_flush_cut: Option<FlushCut>,
    last_root_publish: Option<rtdb_budget::kernel::RootPublish>,
}

#[derive(Clone, Debug)]
pub struct Head<R: RegisterSet<IndexHead>> {
    index: Arc<IndexHead>,
    rest: R,
}

enum IndexFamily {
    SchemaAdmitted(SchemaAdmitted),
    ForkPinned(ForkPinned),
    ForkReleased(ForkReleased),
    ForkMaterialized(ForkMaterialized),
    Restored(Restored),
    HistoryPin(HistoryPin),
    HistoryPinReleased(HistoryPinReleased),
    HistoryWindow(HistoryWindow),
    Punctured(Punctured),
    LineageMask(LineageMask),
    CatalogPublish(CatalogPublish),
    RootPublish(RootPublish),
    Removed(Removed),
    FlushCut(FlushCut),
    SketchesDropped(SketchesDropped),
    TxBatch(TxBatch),
}

impl IndexFamily {
    fn decode(section: &Section) -> Result<Option<Self>> {
        match section.family() {
            SchemaAdmitted::NAME => Ok(Some(Self::SchemaAdmitted(section.decode()?))),
            ForkPinned::NAME => Ok(Some(Self::ForkPinned(section.decode()?))),
            ForkReleased::NAME => Ok(Some(Self::ForkReleased(section.decode()?))),
            ForkMaterialized::NAME => Ok(Some(Self::ForkMaterialized(section.decode()?))),
            Restored::NAME => Ok(Some(Self::Restored(section.decode()?))),
            HistoryPin::NAME => Ok(Some(Self::HistoryPin(section.decode()?))),
            HistoryPinReleased::NAME => Ok(Some(Self::HistoryPinReleased(section.decode()?))),
            HistoryWindow::NAME => Ok(Some(Self::HistoryWindow(section.decode()?))),
            Punctured::NAME => Ok(Some(Self::Punctured(section.decode()?))),
            LineageMask::NAME => Ok(Some(Self::LineageMask(section.decode()?))),
            CatalogPublish::NAME => Ok(Some(Self::CatalogPublish(section.decode()?))),
            RootPublish::NAME => Ok(Some(Self::RootPublish(section.decode()?))),
            Removed::NAME => Ok(Some(Self::Removed(section.decode()?))),
            FlushCut::NAME => Ok(Some(Self::FlushCut(section.decode()?))),
            SketchesDropped::NAME => Ok(Some(Self::SketchesDropped(section.decode()?))),
            TxBatch::NAME => Ok(Some(Self::TxBatch(section.decode()?))),
            _ => Ok(None),
        }
    }
}

impl IndexHead {
    const FAMILIES: &[&str] = &[
        SchemaAdmitted::NAME,
        ForkPinned::NAME,
        ForkReleased::NAME,
        ForkMaterialized::NAME,
        Restored::NAME,
        HistoryPin::NAME,
        HistoryPinReleased::NAME,
        HistoryWindow::NAME,
        Punctured::NAME,
        LineageMask::NAME,
        CatalogPublish::NAME,
        RootPublish::NAME,
        Removed::NAME,
        FlushCut::NAME,
        SketchesDropped::NAME,
        TxBatch::NAME,
    ];
    const SNAPSHOTS: &[&str] = &[<AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT];

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn admitted(&self) -> &AdmittedSchemas { &self.admitted }

    pub fn fork_pins(&self) -> &ForkPins { &self.fork_pins }

    pub fn materialized_through(&self) -> Option<rtdb_value::coord::Version> { self.materialized_through }

    pub fn last_restore_marker(&self) -> Option<u64> { self.last_restore_marker }

    pub fn history_window(&self) -> std::time::Duration { std::time::Duration::from_micros(self.history_window_micros) }

    pub fn history_pin(&self, name: &str) -> Option<crate::meta::HeldPin> { self.history_pins.get(name).copied() }

    pub fn punctured(&self) -> &[Punctured] { &self.punctured }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> {
        self.applied_lineage_erases.get(&ancestor).copied()
    }

    pub fn pending_flush_cut(&self) -> Option<FlushCut> { self.pending_flush_cut }

    pub fn last_root_publish(&self) -> Option<&rtdb_budget::kernel::RootPublish> { self.last_root_publish.as_ref() }

    fn fold(&mut self, record: IndexFamily, inventory: &SchemaInventory) -> Result<()> {
        match record {
            IndexFamily::SchemaAdmitted(record) => self.admitted = self.admitted.apply(record, inventory)?,
            IndexFamily::ForkPinned(record) => {
                self.fork_pins.pin_fork(record.child.0, PinnedRoot { at: record.at.0, root: record.root })?;
            }
            IndexFamily::ForkReleased(record) => {
                self.fork_pins.release_fork(&record.child.0);
            }
            IndexFamily::ForkMaterialized(record) => {
                self.materialized_through = Some(self.materialized_through.map_or(record.at, |prev| prev.max(record.at)));
            }
            IndexFamily::Restored(record) => {
                if record.previous_marker.map(|m| m.0) != self.last_restore_marker {
                    return Err(invalid("The restore section's predecessor marker disagrees with the head"));
                }
                if let Some(kept) = record.kept {
                    self.fork_pins.pin_fork(kept.child.0, PinnedRoot { at: record.at.0, root: record.root })?;
                }
                self.last_restore_marker = Some(self.cut.basis.position());
            }
            IndexFamily::HistoryPin(record) => {
                let most = i64::try_from(crate::meta::MAX_HISTORY_WINDOW.as_micros()).unwrap_or(i64::MAX);
                if record.expires <= record.time || record.expires.saturating_sub(record.time) > most {
                    return Err(Anomaly::incorrect(
                        rtdb_value::error::PIN_OUT_OF_WINDOW,
                        "A pin expires after its time and within the maximum history window of it",
                    ));
                }
                let pin = crate::meta::HeldPin {
                    time: Timestamp(record.time),
                    expires: Timestamp(record.expires),
                    at: Some(record.original_at.map_or(self.cut.basis.position(), |at| at.0)),
                    after: record.after.map(|after| after.0),
                };
                match self.history_pins.get(&record.name) {
                    Some(held) if held.time == pin.time && held.after == pin.after => {
                        self.history_pins.insert(record.name, crate::meta::HeldPin {
                            expires: held.expires.max(pin.expires),
                            at: held.at.or(pin.at),
                            ..pin
                        });
                    }
                    Some(_) => return Err(Anomaly::incorrect(
                        rtdb_value::error::PIN_CONFLICT,
                        "A pin of that name holds another time",
                    )),
                    None => { self.history_pins.insert(record.name, pin); }
                }
            }
            IndexFamily::HistoryPinReleased(record) => {
                self.history_pins.remove(&record.name);
            }
            IndexFamily::HistoryWindow(record) => {
                if u128::from(record.micros) > crate::meta::MAX_HISTORY_WINDOW.as_micros() {
                    return Err(Anomaly::incorrect("rtdb.multi/history-window", "History window exceeds the maximum"));
                }
                self.history_window_micros = record.micros;
            }
            IndexFamily::Punctured(record) => {
                self.punctured.push(record);
            }
            IndexFamily::LineageMask(record) => {
                for (ancestor, position) in record.erases {
                    let current = self.applied_lineage_erases.get(&ancestor.0).copied().unwrap_or(0);
                    if position.0 > current {
                        self.applied_lineage_erases.insert(ancestor.0, position.0);
                    }
                }
            }
            IndexFamily::CatalogPublish(_) | IndexFamily::Removed(_) | IndexFamily::SketchesDropped(_)
            | IndexFamily::TxBatch(_) => {}
            IndexFamily::FlushCut(cut) => {
                self.pending_flush_cut = Some(cut);
            }
            IndexFamily::RootPublish(root) => {
                self.pending_flush_cut = None;
                self.last_root_publish = Some(root.0);
            }
        }
        Ok(())
    }

    fn snapshots(&self) -> Result<Vec<Section>> { Ok(vec![self.admitted.snapshot()?]) }

    fn restore(cut: TimedCut, snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        let name = <AdmittedSchemas as Register<SchemaInventory>>::SNAPSHOT;
        let snapshot = snapshots.section(name).ok_or_else(|| invalid("The admitted-schema snapshot is absent"))?;
        Ok(Self {
            cut,
            admitted: AdmittedSchemas::restore(snapshot, inventory)?,
            fork_pins: ForkPins::default(),
            materialized_through: None,
            history_window_micros: 0,
            history_pins: imbl::OrdMap::new(),
            punctured: Vec::new(),
            applied_lineage_erases: imbl::OrdMap::new(),
            last_restore_marker: None,
            pending_flush_cut: None,
            last_root_publish: None,
        })
    }
}

impl<R: RegisterSet<IndexHead>> Head<R> {
    pub fn new(cut: TimedCut, rest: R) -> Result<Self> {
        Self::validate_claims()?;
        let index = Arc::new(IndexHead {
            cut,
            admitted: AdmittedSchemas::default(),
            fork_pins: ForkPins::default(),
            materialized_through: None,
            history_window_micros: 0,
            history_pins: imbl::OrdMap::new(),
            punctured: Vec::new(),
            applied_lineage_erases: imbl::OrdMap::new(),
            last_restore_marker: None,
            pending_flush_cut: None,
            last_root_publish: None,
        });
        Ok(Self { index, rest })
    }

    pub fn index(&self) -> &Arc<IndexHead> { &self.index }

    pub fn rest(&self) -> &R { &self.rest }

    pub fn fold(&self, cut: Cut, system_time: Option<Timestamp>, entry: &Entry, inventory: &SchemaInventory) -> Result<Self>
    where R: Clone {
        let current = self.index.cut;
        if current.basis.database != cut.database || current.basis.version >= cut.version {
            return Err(invalid("The entry must advance the version of the same database"));
        }
        if system_time.is_none() && entry.section(TxBatch::NAME).is_some() {
            return Err(invalid("A transaction batch section requires a committed entry system time"));
        }
        let system_time = system_time.unwrap_or(current.system_time);
        if system_time < current.system_time {
            return Err(invalid("The entry's system time regressed"));
        }
        let mut index = (*self.index).clone();
        index.cut = TimedCut { basis: cut, system_time };
        let mut remaining = Vec::new();
        for section in entry.sections() {
            match IndexFamily::decode(section)? {
                Some(record) => index.fold(record, inventory)?,
                None => remaining.push(section),
            }
        }
        let mut rest = self.rest.clone();
        for section in remaining {
            rest = rest.fold(section, &index)?.ok_or_else(|| invalid(format!(
                "No register claims section family {}", section.family(),
            )))?;
        }
        Ok(Self { index: Arc::new(index), rest })
    }

    pub fn snapshots(&self) -> Result<Entry> {
        let mut sections = self.index.snapshots()?;
        sections.extend(self.rest.snapshots()?);
        Entry::new(sections)
    }

    pub fn restore(cut: TimedCut, snapshots: &Entry, inventory: &SchemaInventory) -> Result<Self> {
        Self::validate_claims()?;
        let rest_families = R::snapshot_families()?;
        for section in snapshots.sections() {
            if !IndexHead::SNAPSHOTS.contains(&section.family()) && !rest_families.contains(section.family()) {
                return Err(invalid(format!("Unclaimed register snapshot {}", section.family())));
            }
        }
        let index = Arc::new(IndexHead::restore(cut, snapshots, inventory)?);
        let rest = R::restore(snapshots, &index)?;
        Ok(Self { index, rest })
    }

    fn validate_claims() -> Result<()> {
        let families = R::families()?;
        let snapshots = R::snapshot_families()?;
        if IndexHead::FAMILIES.iter().any(|family| families.contains(family))
            || IndexHead::SNAPSHOTS.iter().any(|family| snapshots.contains(family))
        {
            return Err(invalid("A host register duplicates a claim made by the index"));
        }
        Ok(())
    }
}

pub struct HeadWatch<R: RegisterSet<IndexHead>> {
    publication: Arc<Publication<R>>,
}

pub struct HeadReader<R: RegisterSet<IndexHead>> {
    publication: Arc<Publication<R>>,
}

struct Publication<R: RegisterSet<IndexHead>> {
    state: RwLock<PublishedHead<R>>,
    changed: Event,
}

struct PublishedHead<R: RegisterSet<IndexHead>> {
    head: Arc<Head<R>>,
    closed: bool,
}

impl<R: RegisterSet<IndexHead>> HeadWatch<R> {
    pub fn new(initial: Head<R>) -> Self {
        let state = PublishedHead { head: Arc::new(initial), closed: false };
        let publication = Arc::new(Publication { state: RwLock::new(state), changed: Event::new() });
        Self { publication }
    }

    pub fn head(&self) -> Arc<Head<R>> { Arc::clone(&self.publication.state.read().head) }

    pub fn reader(&self) -> HeadReader<R> { HeadReader { publication: Arc::clone(&self.publication) } }

    pub fn publish(&mut self, head: Head<R>) -> Result<()> {
        {
            let mut state = self.publication.state.write();
            let previous = state.head.index.cut.basis;
            let next = head.index.cut.basis;
            if previous.database != next.database || previous.version >= next.version {
                return Err(invalid("A head publication must advance the version of the same database"));
            }
            state.head = Arc::new(head);
        }
        self.publication.changed.notify(usize::MAX);
        Ok(())
    }
}

impl<R: RegisterSet<IndexHead>> Drop for HeadWatch<R> {
    fn drop(&mut self) {
        self.publication.state.write().closed = true;
        self.publication.changed.notify(usize::MAX);
    }
}

impl<R: RegisterSet<IndexHead>> HeadReader<R> {
    pub fn capture(&self) -> (TimedCut, Arc<IndexHead>) {
        let state = self.publication.state.read();
        let index = &state.head.index;
        (index.cut, Arc::clone(index))
    }

    pub async fn wait_for_cut(&self, cut: Cut) -> Result<(TimedCut, Arc<IndexHead>)> {
        loop {
            let changed = self.publication.changed.listen();
            {
                let state = self.publication.state.read();
                let index = &state.head.index;
                if index.cut.basis.database != cut.database {
                    return Err(invalid("The requested cut belongs to another database"));
                }
                if index.cut.basis.version >= cut.version {
                    return Ok((index.cut, Arc::clone(index)));
                }
                if state.closed {
                    return Err(Anomaly::fault("rtdb.history/watch-closed", "The database head publisher closed"));
                }
            }
            changed.await;
        }
    }
}

impl<R: RegisterSet<IndexHead>> Clone for HeadReader<R> {
    fn clone(&self) -> Self { Self { publication: Arc::clone(&self.publication) } }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.history/invalid-fold", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::schema::{Framed, SchemaId};

    fn initial<R: RegisterSet<IndexHead>>(rest: R) -> Head<R> {
        Head::new(TimedCut { basis: Cut::new([1; 16], 0), system_time: Timestamp(10) }, rest).unwrap()
    }

    #[test]
    fn an_unclaimed_section_refuses_the_whole_generation() {
        let head = initial(());
        let mut inventory = SchemaInventory::default();
        inventory.add::<Entry>().unwrap();
        let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
        let entry = Entry::new(vec![
            Framed::encode(&admission).unwrap().into_untyped(),
            Section::from_parts("rtdb.test.Unclaimed".into(), SchemaId([1; 32]), Vec::new()),
        ]).unwrap();
        assert_eq!(head.fold(Cut::new([1; 16], 1), None, &entry, &inventory).unwrap_err().code, "rtdb.history/invalid-fold");
        assert!(head.index.admitted().schemas().next().is_none());
        assert_eq!(head.index.cut().basis, Cut::new([1; 16], 0));
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SeesAdmission(bool);

    impl Register<IndexHead> for SeesAdmission {
        const FAMILIES: &'static [&'static str] = &[Entry::NAME];
        const SNAPSHOT: &'static str = "rtdb.test.SeenAdmission";

        fn fold(&self, _: &Section, index: &IndexHead) -> Result<Self> {
            Ok(Self(index.admitted().schemas().any(|(family, id)| family == Entry::NAME && id == Entry::ID)))
        }

        fn snapshot(&self) -> Result<Section> {
            Ok(Section::from_parts(Self::SNAPSHOT.into(), Entry::ID, vec![u8::from(self.0)]))
        }

        fn restore(snapshot: &Section, _: &IndexHead) -> Result<Self> {
            match snapshot.bytes() {
                [0] => Ok(Self(false)),
                [1] => Ok(Self(true)),
                _ => Err(invalid("Invalid test snapshot")),
            }
        }
    }

    #[test]
    fn host_registers_see_the_index_folds_of_the_same_entry() {
        let head = initial((SeesAdmission(false),));
        let mut inventory = SchemaInventory::default();
        inventory.add::<Entry>().unwrap();
        let admission = head.index.admitted().admissions(&inventory).unwrap().unwrap();
        let entry = Entry::new(vec![
            Framed::encode(&Entry::default()).unwrap().into_untyped(),
            Framed::encode(&admission).unwrap().into_untyped(),
        ]).unwrap();
        let folded = head.fold(Cut::new([1; 16], 1), None, &entry, &inventory).unwrap();
        assert_eq!(folded.rest(), &(SeesAdmission(true),));
        assert_eq!(head.rest(), &(SeesAdmission(false),));
        let snapshots = folded.snapshots().unwrap();
        let restored = Head::<(SeesAdmission,)>::restore(folded.index().cut(), &snapshots, &inventory).unwrap();
        assert_eq!(restored.rest(), folded.rest());
    }

    #[tokio::test]
    async fn a_beacon_advances_the_reader_generation_without_advancing_time() {
        let mut watch = HeadWatch::new(initial(()));
        let reader = watch.reader();
        let cut = Cut::new([1; 16], 1);
        let folded = watch.head().fold(cut, None, &Entry::default(), &SchemaInventory::default()).unwrap();
        let waiting = reader.wait_for_cut(cut);
        futures::pin_mut!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        watch.publish(folded).unwrap();
        let (reached, index) = waiting.await.unwrap();
        assert_eq!(reached, TimedCut { basis: cut, system_time: Timestamp(10) });
        assert_eq!(index.cut(), reached);
    }

    #[test]
    fn index_head_folds_lineage_pin_release_and_materialized_sections() {
        let head = initial(());
        let inventory = crate::catalog::roots::host_inventory();
        let child = rtdb_value::coord::DatabaseId([2; 16]);
        let pinned = Entry::new(vec![
            Framed::encode(&ForkPinned { child, at: rtdb_value::coord::Lsn(5), root: [3; 32] }).unwrap().into_untyped(),
        ]).unwrap();
        let after_pin = head.fold(Cut::new([1; 16], 1), None, &pinned, &inventory).unwrap();
        assert_eq!(after_pin.index().fork_pins().fork_pin(&child.0), Some(PinnedRoot { at: 5, root: [3; 32] }));

        let released = Entry::new(vec![
            Framed::encode(&ForkReleased { child }).unwrap().into_untyped(),
            Framed::encode(&ForkMaterialized { at: rtdb_value::coord::Version(5) }).unwrap().into_untyped(),
        ]).unwrap();
        let after_release = after_pin.fold(Cut::new([1; 16], 2), None, &released, &inventory).unwrap();
        assert_eq!(after_release.index().fork_pins().fork_pin(&child.0), None);
        assert_eq!(after_release.index().materialized_through(), Some(rtdb_value::coord::Version(5)));

        let retention = Entry::new(vec![
            Framed::encode(&HistoryWindow { micros: 60_000_000 }).unwrap().into_untyped(),
            Framed::encode(&HistoryPin {
                name: "nightly".into(), time: 10, expires: 100, after: None, original_at: None,
            }).unwrap().into_untyped(),
            Framed::encode(&Punctured {
                issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: rtdb_value::coord::Version(2),
            }).unwrap().into_untyped(),
        ]).unwrap();
        let after_retention = after_release.fold(Cut::new([1; 16], 3), None, &retention, &inventory).unwrap();
        assert_eq!(after_retention.index().history_window(), std::time::Duration::from_micros(60_000_000));
        assert_eq!(after_retention.index().history_pin("nightly").map(|pin| pin.time), Some(Timestamp(10)));
        assert_eq!(after_retention.index().punctured().len(), 1);

        let drop_pin = Entry::new(vec![
            Framed::encode(&HistoryPinReleased { name: "nightly".into() }).unwrap().into_untyped(),
        ]).unwrap();
        let after_drop = after_retention.fold(Cut::new([1; 16], 4), None, &drop_pin, &inventory).unwrap();
        assert!(after_drop.index().history_pin("nightly").is_none());
    }
}
