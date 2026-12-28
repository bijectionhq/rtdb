//! The bounded catalog fold (3-storage-engine §2.8): per table, the live files, the lifetime of every file not yet
//! `Removed`, and scalars in place of the applied-publication and erasure lists.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_w42_step;
use publish_w42_step::{FileFault, HistoryFault, Report};

use std::sync::Arc;

use imbl::OrdMap;
use crate::{PublishRecord, proto::publication};
use crate::{Decision, account::{Grants, agrees}};
use rtdb_format::trie::{FileClass, FileMeta};
use {
    rtdb_storage_encoding::coord::{Lsn, Version},
    rtdb_value::{error::Result, timestamp::Timestamp},
    rtdb_storage_encoding::id::TableRef,
    rtdb_storage_encoding::object::{ObjectName, ObjectRef},
    rtdb_storage_encoding::coord::SpaceId,
    rtdb_storage_encoding::hash::Digest,
};

use rtdb_fold_core::publish::{self as rule, Verdict};

/// The predecessor's catalog space and the checkpoint the fork pins, by both of its coordinates: `through` is its log
/// position, which the child's log follows, and `frontier` its version, which the child's line of versions follows. They
/// differ where the predecessor descends from an import ([`RootPublish`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ForkEdge {
    pub predecessor: SpaceId,
    pub through: Lsn,
    pub frontier: Version,
    pub evidence: Digest,
}

/// A catalog root's publication (SHARD-v1 §8). It has two coordinates, equal in aligned mode with offset 0.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootPublish {
    /// The version the root covers: what readers, image completeness and the live index compare against.
    pub frontier: Version,
    /// The log position of the record the root covers: the root's object name, where replay resumes, and what trim uses.
    pub through: Lsn,
    pub root: Digest,
    pub chain: Digest,
    pub fold: Digest,
    pub t_through: Timestamp,
    pub reader_lease_floor: Timestamp,
    pub writer_history_floor: u64,
}

impl RootPublish {
    pub fn covers_version(&self, version: Version) -> bool {
        version <= self.frontier
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Publication {
    /// The oid the database's table registry gave the table: a publication is a log record, which names no table.
    pub table_oid: u32,
    /// The catalog position the job was planned at: the log position of the record the planning catalog had folded
    /// through, which the catalog compares with its own fold positions (SHARD-v1 §11 F1, engine audit A8).
    pub base: Lsn,
    pub inputs: Vec<ObjectName>,
    /// The versions `(lo, hi]` of the live rows a flush publishes.
    pub tail: Option<(Version, Version)>,
    pub outputs: Vec<ObjectRef>,
    /// The version of the erase transaction the outputs absorb.
    pub absorbs_erase: Option<Version>,
    /// The compaction horizon the job was planned under: versions superseded at or before it are dropped.
    pub horizon: Option<Timestamp>,
}

impl Publication {
    /// The planning cut on the catalog's version line, where every publication decision compares it.
    /// The Home log folds in aligned mode with offset 0 (SHARD-v1 §8), so a record's version is its log position; this
    /// is the one place a publication crosses from the log coordinate to the version coordinate.
    pub fn base_version(&self) -> Version { Version(self.base.0) }
}

/// When a file was admitted, the lowest position of the rows it may hold, the database id whose catalog admitted it,
/// and, once an applied publication consumed it, when it stopped being live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Life {
    /// A position in the producer's log; a reader compares it only as [`Life::admitted_in`] its own.
    pub admitted: Version,
    pub removed: Option<Version>,
    pub first: Version,
    /// A catalog that reads a file another database id admitted has inherited it.
    pub producer: SpaceId,
    /// The logical database catalog whose version line the bytes use, retained across re-admission.
    pub source_catalog: SpaceId,
}

impl Life {
    /// Records that a publication at `at` took the file out. A file leaves once.
    fn take(&mut self, at: Version) {
        self.removed = Some(Version(publish_w29_step::taken_at(self.removed.map(|first| first.0), at.0)));
    }

    /// The position the file was admitted at in `own`'s log. An inherited file's admission is a position in an
    /// ancestor's log, which can lie above where `own`'s began, though the file was live from its start.
    pub fn admitted_in(&self, own: SpaceId) -> Version { if self.producer == own { self.admitted } else { Version(0) } }

    /// The position that the caps `own` inherited are compared with for `file`, whose life this is.
    pub fn capped_at(&self, own: SpaceId, file: &LiveFile) -> Version {
        Version(publish_step::input_cap(self.producer == own, self.admitted.0, file.through().0))
    }
}

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    position: rtdb_format_keys::table_keys::TrieKey,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        let (meta, position) = super::publish_record::file_identity(&descriptor)?;
        Ok(Self { meta, position, descriptor: Arc::new(descriptor) })
    }
    pub fn meta(&self) -> &FileMeta { &self.meta }
    pub fn through(&self) -> Version { self.position.through() }
    /// Where the file stands in its table ([`rtdb_format_keys::table_keys::TrieKey::position`]).
    pub fn position(&self) -> &rtdb_format_keys::table_keys::TrieKey { &self.position }
    pub fn descriptor(&self) -> &Arc<publication::File> { &self.descriptor }
}

/// The `live` and `life` entries of one IID partition prefix of a table: the unit a catalog leaf page holds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leaf {
    pub live: OrdMap<ObjectName, LiveFile>,
    pub life: OrdMap<ObjectName, Life>,
}

impl Leaf {
    pub fn is_empty(&self) -> bool { publish_step::empty_leaf(self.live.len(), self.life.len()) }
}

/// A table's partition pages and the location of each file whose lifetime they hold.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableLeaves {
    by_prefix: OrdMap<Vec<u8>, Arc<Leaf>>,
    by_name: OrdMap<ObjectName, Vec<u8>>,
}

impl TableLeaves {
    pub fn from_pages(by_prefix: OrdMap<Vec<u8>, Arc<Leaf>>) -> Result<Self> {
        let mut by_name = OrdMap::new();
        for (prefix, leaf) in &by_prefix {
            for name in leaf.life.keys() {
                if by_name.insert(*name, prefix.clone()).is_some() {
                    return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_TABLE_CATALOG,
                        format!("File {name:?} has a lifetime in two partitions")));
                }
            }
            if leaf.live.iter().any(|(name, file)| !leaf.life.contains_key(name) || file.meta().part != *prefix) {
                return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_TABLE_CATALOG,
                    "A live file requires a lifetime in the partition named by its descriptor"));
            }
        }
        Ok(Self { by_prefix, by_name })
    }

    pub fn by_prefix(&self) -> &OrdMap<Vec<u8>, Arc<Leaf>> { &self.by_prefix }

    fn of(&self, name: &ObjectName) -> Option<&Leaf> {
        self.by_prefix.get(self.by_name.get(name)?).map(Arc::as_ref)
    }

    fn admit(&mut self, file: LiveFile, life: Life) -> &mut Leaf {
        let name = file.meta().object.name;
        let prefix = file.meta().part.clone();
        if publish_w34_step::changes_partition(self.by_name.get(&name).map(|previous| *previous == prefix)) {
            self.edit(&name, |leaf| {
                leaf.life.remove(&name);
                leaf.live.remove(&name);
            });
        }
        self.by_name.insert(name, prefix.clone());
        let leaf = Arc::make_mut(self.by_prefix.entry(prefix).or_default());
        leaf.life.insert(name, life);
        leaf.live.insert(name, file);
        leaf
    }

    #[allow(clippy::expect_used, reason = "`from_pages` and `admit` index a name only to a leaf that stands, and a lost edit would leave a removed file live.")]
    fn edit(&mut self, name: &ObjectName, edit: impl FnOnce(&mut Leaf)) {
        let Some(prefix) = self.by_name.get(name) else { return; };
        let leaf = Arc::make_mut(self.by_prefix.get_mut(prefix).expect("indexed leaf"));
        edit(leaf);
        match publish_w34_step::after_edit(leaf.life.contains_key(name), leaf.is_empty()) {
            publish_w34_step::Edited::Named => {}
            publish_w34_step::Edited::Forgotten => { self.by_name.remove(name); }
            publish_w34_step::Edited::Emptied => {
                self.by_prefix.remove(prefix);
                self.by_name.remove(name);
            }
        }
    }
}

/// `TableCat := { live, life, flushed, last_erase, forgotten }`, with `live` and `life`
/// partitioned into leaves by IID partition prefix.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCat {
    pub leaves: TableLeaves,
    pub flushed: Version,
    pub last_erase: Option<Version>,
    /// Each file whose lifetime a `Removed` forgot was taken at or below this version.
    pub forgotten: Version,
}

/// A catalog event that was not applied; the catalog is unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogRefusal(pub Decision);

/// What the catalog folds. `Publish` carries the record as logged, with the descriptor of each output, because a
/// kernel output names only the object and its digest.
#[derive(Clone, Debug, PartialEq)]
pub enum CatalogEvent {
    Publish(PublishRecord),
    /// Forgets the lifetimes of these files, which publications of this table took.
    Removed { table_oid: u32, names: Vec<ObjectName> },
    /// Steps a table's `last_erase`; only [`super::Taint`]'s constructors build one.
    Erase(super::Taint),
    /// Advances the ordered cursor without changing any table.
    Advance,
    /// Drops the column sketches of the tables a `SketchesDropped` names by oid.
    DropSketches(Vec<rtdb_format::catalog::entry::DroppedSketches>),
}

impl CatalogEvent {
    /// The tables this event names, which the schema must hold an oid for; a `Publish` names its table by oid, which
    /// `BoundedCatalog::published_table` resolves.
    pub fn named_tables(&self) -> Vec<&TableRef> {
        match self {
            Self::Publish(_) => Vec::new(),
            Self::Erase(taint) => vec![taint.table()],
            Self::Removed { .. } | Self::Advance | Self::DropSketches(_) => Vec::new(),
        }
    }
}

impl TableCat {
    pub fn live(&self) -> impl Iterator<Item = &FileMeta> { self.live_files().map(LiveFile::meta) }
    pub fn live_files(&self) -> impl Iterator<Item = &LiveFile> { self.leaves.by_prefix.values().flat_map(|leaf| leaf.live.values()) }
    pub fn life(&self) -> impl Iterator<Item = (&ObjectName, &Life)> { self.leaves.by_prefix.values().flat_map(|leaf| leaf.life.iter()) }
    pub fn live_file(&self, name: &ObjectName) -> Option<&FileMeta> { self.live_entry(name).map(LiveFile::meta) }
    pub fn live_entry(&self, name: &ObjectName) -> Option<&LiveFile> { self.leaves.of(name)?.live.get(name) }
    pub fn life_of(&self, name: &ObjectName) -> Option<&Life> { self.leaves.of(name)?.life.get(name) }
    pub fn l0_count(&self) -> u32 {
        publish_step::level_zero_count(self.live().filter(|file| file.class == FileClass::L0).count())
    }

    /// Files consumed by a publication but not yet `Removed`: the second term of CB-4's bound.
    pub fn retiring(&self) -> usize { self.life().filter(|(_, life)| life.removed.is_some()).count() }

    /// The decision on `record` at `at` in the catalog of `own`: a derived publication's by
    /// `decide_derived`, any other's by `decide_files`.
    pub fn decide(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        if record.is_derived() { self.decide_derived(at, own, record) } else { self.decide_files(at, own, record) }
    }

    /// What the rule on publications reads of this table beside its files.
    fn stands(&self) -> rule::Table {
        rule::Table { flushed: self.flushed, last_erase: self.last_erase, forgotten: self.forgotten }
    }

    /// Each of `names` with what this catalog, that of `own`, knows of it. `held` says of a live file whether a cold manifest
    /// describes it as it is.
    fn named(&self, own: SpaceId, names: impl IntoIterator<Item = ObjectName>, held: impl Fn(ObjectName) -> bool) -> Vec<rule::Named<ObjectName>> {
        let mut seen = std::collections::BTreeSet::new();
        names.into_iter().map(|name| rule::Named {
            name, live: self.live_file(&name).is_some(),
            life: self.life_of(&name).map(|life| rule::Lifetime { admitted: life.admitted_in(own), removed: life.removed }),
            again: !seen.insert(name), held: held(name),
        }).collect()
    }

    /// The decision that `verdict` on a record with this `witness` states. The erase of a refusal is this table's latest.
    fn told(&self, verdict: Verdict<ObjectName>, witness: Option<Version>) -> Decision {
        match publish_w42_step::report(verdict, witness, self.last_erase, self.forgotten) {
            Report::Applied => Decision::Applied,
            Report::AlreadyApplied => Decision::AlreadyApplied,
            Report::Empty => Decision::Empty,
            Report::NotAfterPlan => Decision::BaseNotBeforePublication,
            Report::TailMismatch => Decision::TailMismatch,
            Report::File(fault) => Self::file_refusal(fault),
            Report::History(fault) => Self::history_refusal(fault),
        }
    }

    fn file_refusal(fault: FileFault<ObjectName>) -> Decision {
        match fault {
            FileFault::InputNotLive(name) => Decision::InputNotLive(name),
            FileFault::OutputNotFresh(name) => Decision::OutputNotFresh(name),
            FileFault::Tainted(name, erase) => Decision::TaintedInput { name, erase },
            FileFault::WrongHeldEvidence(name) => Decision::InvalidHeldEvidence(name),
            FileFault::Unread(name) => Decision::HorizonInputMissing(name),
        }
    }

    fn history_refusal(fault: HistoryFault) -> Decision {
        match fault {
            HistoryFault::FalseWitness(at) => Decision::InvalidErasureWitness(at),
            HistoryFault::ErasedSincePlan(erase) => Decision::ErasedSincePlan(erase),
            HistoryFault::PlanForgotten(forgotten) => Decision::PlannedBelowForgotten(forgotten),
        }
    }

    /// A derived publication applies iff every trie it extends is still live and none of its new derived files reuses a
    /// name the catalog knows; it is already applied once no live trie records a file it retires and every derived file
    /// it adds is already held on its trie (either by object name or by an unretired file covering the same logical slot:
    /// kind, definition ordinal, encoding, definition version, format generation and owner view).
    /// One that adds files is refused, as a data file would be, if it was planned before the table's latest erase or adds
    /// to a trie admitted before it without a witness to the erasure it masked. A witness the table's erases do not name
    /// exactly, or one at or after the record's own position, is refused as invalid.
    fn decide_derived(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        let p = record.publication();
        let mut tries = Vec::with_capacity(record.derivations().len());
        let mut names = std::collections::BTreeSet::new();
        for derivation in record.derivations() {
            let trie = derivation.trie();
            let (Some(live), Some(life)) = (self.live_entry(&trie), self.life_of(&trie)) else {
                tries.push(rule::Extended { name: trie, live: false, admitted: Version(0), adds: false });
                continue;
            };
            let before = names.len();
            names.extend(added_by(&live.descriptor, record, derivation));
            // PublishRecord rejects repeated object names across all derivations.
            tries.push(rule::Extended { name: trie, live: true, admitted: life.admitted_in(own), adds: publish_w29_step::adds(before, names.len()) });
        }
        let retiring = !record.retirements().is_empty() && self.live_files().any(|live| record.retirements().iter()
            .any(|retirement| retires(&live.descriptor, retirement)));
        let reused = self.reused(&names);
        // `at` is the log position this catalog folds the record at, as the planning cut `base` is (engine audit A39).
        let plan = rule::Plan { at, base: p.base_version(), witness: p.absorbs_erase };
        self.told(rule::judge_derived(&self.stands(), &plan, &tries, retiring, reused), plan.witness)
    }

    /// The first of `names` that this catalog holds or held already.
    fn reused(&self, names: &std::collections::BTreeSet<ObjectName>) -> Option<ObjectName> {
        self.live_files().flat_map(|live| live.descriptor.object_names())
            .filter(|name| names.contains(name))
            .chain(names.iter().copied().filter(|name| self.life_of(name).is_some()))
            .min()
    }

    fn matches_cold_input(&self, name: ObjectName, own: SpaceId, cold: &crate::ColdReplacement) -> bool {
        let (Some(file), Some(life)) = (self.live_entry(&name), self.life_of(&name)) else { return false; };
        if !publish_step::cold_eligible(file.meta().class == FileClass::Historical, file.meta().level,
            cold.summary.erase_settled_through.0, self.last_erase.unwrap_or(Version(0)).0) {
            return false;
        }
        let descriptor = file.descriptor().descriptor_body();
        cold.manifest.entries.iter().any(|entry| entry.first == Some(life.first)
            && entry.source.as_ref().is_some_and(|source| publish_step::source_matches(
                source.descriptor == descriptor, source.source_catalog == life.source_catalog,
                source.producer == life.producer, source.admitted == life.admitted_in(own))))
    }

    /// The decision on a publication that is no derived one. A cold manifest's successor changes no live file. Whether the
    /// archive holds its predecessor, and so whether it applies or is already applied, is the ordering head's to say
    /// (`HeadState::check_cold_successor`).
    fn decide_files(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        let p = record.publication();
        // An offload rewrites no row. An input older than the latest erase leaves only with the proof that each erase since its
        // admission was asked about it, and `ColdReplacement` holds that proof to be made for these inputs.
        let witness = p.absorbs_erase.or_else(|| record.cold_replacement()?.asked_through());
        let plan = rule::Plan { at, base: p.base_version(), witness };
        if let Some(cold) = record.cold_successor() {
            let settles = cold.erase_settlement().map(crate::ColdEraseSettlement::through);
            return self.told(rule::judge_successor(
                &self.stands(), &plan, cold.root.frontier, cold.summary.erase_settled_through, settles), witness);
        }
        let cold = record.cold_replacement();
        let inputs = self.named(own, p.inputs.iter().copied(), |name| cold.is_some_and(|cold| self.matches_cold_input(name, own, cold)));
        let outputs = self.named(own, p.outputs.iter().map(|output| output.name), |_| false);
        let verdict = rule::judge_files(&self.stands(), &plan, &self.claim(record), &inputs, &outputs);
        if verdict != Verdict::Applied { return self.told(verdict, witness); }
        if let Some(name) = self.taken_position(record) { return Decision::PositionTaken(name); }
        self.unaccounted(own, record, |_, _| Grants::every()).unwrap_or(Decision::Applied)
    }

    /// What `record` says of itself. A pruning one also names the first live file that it leaves.
    fn claim(&self, record: &PublishRecord) -> rule::Claim<ObjectName> {
        let p = record.publication();
        let prunes = record.pruning_horizon().is_some();
        rule::Claim {
            complete: p.horizon.is_some(), tail: p.tail, cold: record.cold_replacement().map(|cold| cold.root.frontier), prunes,
            left: if prunes { self.live().map(|file| file.object.name).filter(|name| !p.inputs.contains(name)).min() } else { None },
        }
    }

    /// The file whose position an output of `record` would take while it is live: a file of the table that the record leaves live,
    /// or an earlier output. A table's view holds one file at a position, so no reader could open the table after it.
    fn taken_position(&self, record: &PublishRecord) -> Option<ObjectName> {
        let mut positions = std::collections::BTreeMap::new();
        for output in record.files() {
            if let Some(name) = positions.insert(output.position(), output.meta().object.name) { return Some(name); }
        }
        if positions.is_empty() { return None; }
        let inputs = &record.publication().inputs;
        self.live_files().find(|file| positions.contains_key(file.position()) && !inputs.contains(&file.meta().object.name))
            .map(|file| file.meta().object.name)
    }

    /// The first input whose rows `record` does not account for by what this catalog holds: the rows its own entry records,
    /// not those the builder says it read, and the reasons it can check. `others` gives the reasons this catalog cannot
    /// judge, from the position the caps of the file are compared at and whether an input of `record` records an erase, which
    /// can cover rows of every input. `None` when every input is accounted for.
    pub fn unaccounted(&self, own: SpaceId, record: &PublishRecord, others: impl Fn(Version, bool) -> Grants) -> Option<Decision> {
        let erase = record.rewritten().any(|(name, _)| {
            self.live_entry(&name).is_some_and(|file| super::publish_record::records_erase(file.descriptor()))
        });
        record.rewritten().find_map(|(name, tally)| {
            let (Some(file), Some(life)) = (self.live_entry(&name), self.life_of(&name)) else {
                return Some(Decision::InputNotLive(name));
            };
            let recorded = super::publish_record::held_rows(file.descriptor());
            let known = Grants {
                level_zero: file.meta().level == 0,
                retry_floor: record.retry_floor().is_some(),
                horizon: record.publication().horizon.is_some(),
                generation: record.dropped_below().is_some(),
                ..Grants::every()
            };
            let grants = known.and(others(life.capped_at(own, file), erase));
            (!agrees(tally, &grants, Some(recorded))).then_some(Decision::Unaccounted { name, recorded, read: tally.read })
        })
    }

    /// Applies `record` at `at` in the catalog of `own`, whose files' bytes use the version line of `source_catalog`.
    pub fn publish(&self, at: Version, own: SpaceId, source_catalog: SpaceId, record: &PublishRecord) -> std::result::Result<Self, CatalogRefusal> {
        match self.decide(at, own, record) {
            Decision::Applied => {}
            other => return Err(CatalogRefusal(other)),
        }
        Ok(match publish_w34_step::course(record.is_derived(), record.cold_successor().is_some()) {
            publish_w34_step::Course::Derived => self.derive(record),
            publish_w34_step::Course::Unchanged => self.clone(),
            publish_w34_step::Course::Files => self.publish_files(at, own, source_catalog, record),
        })
    }

    /// Takes the inputs of an applied `record` out and admits its files.
    fn publish_files(&self, at: Version, own: SpaceId, source_catalog: SpaceId, record: &PublishRecord) -> Self {
        let p = record.publication();
        let firsts: Vec<Version> = p.inputs.iter().filter_map(|input| self.life_of(input)).map(|life| life.first).collect();
        let first = rule::first_version(&firsts, p.tail.map(|(lower, _)| lower), at, record.dropped_below().map(|below| below.0));
        let mut next = self.clone();
        for input in &p.inputs {
            next.leaves.edit(input, |leaf| {
                leaf.live.remove(input);
                if let Some(life) = leaf.life.get_mut(input) { life.take(at); }
            });
        }
        for file in record.files() {
            next.leaves.admit(file.clone(), Life { admitted: at, removed: None, first, producer: own, source_catalog });
        }
        next.flushed = Version(publish_w29_step::flushed_through(p.tail.map(|(_, end)| end.0), next.flushed.0));
        next
    }

    /// Drops every derived file each retirement names from every live trie, rewriting only the leaves that held one, then
    /// records each derivation's derived files on the trie it extends when no remaining file already holds its name or
    /// logical slot.
    /// The tries' data and metadata objects, and their lifetimes, are unchanged; a dropped file's object is reachable from
    /// the catalog no longer.
    fn derive(&self, record: &PublishRecord) -> Self {
        let mut next = self.clone();
        if !record.retirements().is_empty() {
            next.retire_from(self, record);
        }
        for derivation in record.derivations() {
            next.leaves.edit(&derivation.trie(), |leaf| {
                let Some(live) = leaf.live.get_mut(&derivation.trie()) else { return; };
                let descriptor = Arc::make_mut(&mut live.descriptor);
                if let Some((_, backfill)) = derivation.backfill() {
                    descriptor.record_backfill(backfill);
                }
                for (name, artefact) in derivation.artefacts() {
                    append_derived(descriptor, *name, artefact);
                }
            });
        }
        next
    }

    fn retire_from(&mut self, original: &Self, record: &PublishRecord) {
        let retiring = |file: &publication::File| record.retirements().iter().any(|retirement| retires(file, retirement));
        for (prefix, leaf) in &original.leaves.by_prefix {
            if !leaf.live.values().any(|live| retiring(&live.descriptor)) { continue; }
            let mut updated = Leaf::clone(leaf);
            for (name, entry) in &leaf.live {
                if retiring(&entry.descriptor) {
                    let mut live = entry.clone();
                    retire_files(Arc::make_mut(&mut live.descriptor), record);
                    updated.live.insert(*name, live);
                }
            }
            self.leaves.by_prefix.insert(prefix.clone(), Arc::new(updated));
        }
    }

    /// CB-1: refuses `RemovedLive` if any name is live; otherwise forgets the lifetimes of `names`.
    pub fn remove(&self, names: &[ObjectName]) -> std::result::Result<Self, CatalogRefusal> {
        if let Some(name) = names.iter().find(|name| self.live_file(name).is_some()) {
            return Err(CatalogRefusal(Decision::RemovedLive(*name)));
        }
        let ended: Vec<Version> = names.iter().filter_map(|name| self.life_of(name)?.removed).collect();
        let mut next = self.clone();
        for name in names { next.leaves.edit(name, |leaf| { leaf.life.remove(name); }); }
        next.forgotten = rule::forgotten_through(self.forgotten, &ended);
        Ok(next)
    }

    /// The files whose lifetimes a `Removed` may forget now that a published root covers `covered`, at most `most` of them.
    pub fn forgettable(&self, covered: Version, most: usize) -> Vec<ObjectName> {
        let (names, removed): (Vec<_>, Vec<_>) = self.life().map(|(name, life)| (*name, life.removed)).unzip();
        rule::ended_lives(&removed, covered, most).into_iter().filter_map(|at| names.get(at).copied()).collect()
    }
}

/// The objects that `derivation` adds to the live file described by `descriptor`: those that it does not hold yet.
fn added_by(descriptor: &publication::File, record: &PublishRecord, derivation: &super::publish_record::Derivation) -> Vec<ObjectName> {
    let Some(((identity, generation), backfill)) = derivation.backfill() else {
        return derivation.artefacts().iter()
            .filter(|(name, file)| !holds_artefact(descriptor, record, *name, file)).map(|(name, _)| *name).collect();
    };
    let built = descriptor.sections.iter().any(|section| {
        section.identity.as_deref() == Some(identity.as_slice()) && section.generation == Some(*generation)
    });
    let outranks = descriptor.index_backfills.iter().any(|other| other.same_section(backfill) && !other.yields_to(backfill));
    if publish_w29_step::section_held(built, outranks) { Vec::new() } else { derivation.object_names().collect() }
}

/// Whether a derived file of `descriptor` stands for the new `file` under `name`, once the retirements of `record` are done.
fn holds_artefact(descriptor: &publication::File, record: &PublishRecord, name: ObjectName, file: &publication::DerivedFile) -> bool {
    let slot = derived_slot(file);
    descriptor.artefacts.iter().any(|artefact| publish_w29_step::artefact_held(
        artefact.object.as_ref().and_then(super::publish_record::object_name) == Some(name),
        record.retirements().iter().any(|retirement| retirement.matches(artefact)),
        slot.is_some(), derived_slot(artefact) == slot,
    ))
}

fn append_derived(descriptor: &mut publication::File, name: ObjectName, artefact: &publication::DerivedFile) {
    let slot = derived_slot(artefact);
    let name_held = descriptor.object_names().any(|held| held == name);
    let slot_held = descriptor.artefacts.iter().any(|held| publish_step::same_slot(slot.is_some(), derived_slot(held) == slot));
    if publish_step::append_artefact(name_held, slot_held) {
        descriptor.artefacts.push(artefact.clone());
    }
}

fn retire_files(descriptor: &mut publication::File, record: &PublishRecord) {
    let retirements = record.retirements();
    descriptor.artefacts.retain(|file| !retirements.iter().any(|r| r.matches(file)));
    descriptor.sections.retain(|section| !retirements.iter().any(|r| r.matches_section(section)));
    descriptor.index_backfills.retain_mut(|backfill| retain_backfill(backfill, record));
}

fn retain_backfill(backfill: &mut publication::IndexBackfill, record: &PublishRecord) -> bool {
    use publication::index_backfill::Outcome;
    let retired = |object: &publication::PhysicalObject| record.retirements().iter().any(|r| r.matches_object(object));
    match &mut backfill.outcome {
        Some(Outcome::Runs(runs)) => {
            runs.objects.retain(|object| !retired(object));
            publish_step::retain_runs(runs.objects.len())
        }
        Some(Outcome::Failure(failure)) => publish_step::retain_failure(failure.marker.as_ref().map(retired)),
        None => false,
    }
}

fn derived_slot(file: &publication::DerivedFile) -> Option<(&str, u32, &str, i64, Option<u32>, Option<&str>)> {
    let record = file.metadata.as_ref()?;
    Some((
        record.kind(),
        record.definition_ordinal(),
        record.encoding(),
        record.definition_version(),
        record.format_generation,
        record.owner_view.as_deref().filter(|view| publish_step::has_owner_view(view.len())),
    ))
}

fn retires(file: &publication::File, retirement: &crate::Retirement) -> bool {
    file.artefacts.iter().any(|artefact| retirement.matches(artefact))
        || file.sections.iter().any(|section| retirement.matches_section(section))
        || file.index_backfills.iter().flat_map(publication::IndexBackfill::objects)
            .any(|object| retirement.matches_object(object))
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::coord::SpaceId;

    use super::*;

    #[test]
    fn a_root_covers_its_version_frontier_on_an_offset_log() {
        let publication = RootPublish {
            through: Lsn(7), frontier: Version(47), root: [0; 32], chain: [0; 32], fold: [0; 32],
            t_through: Timestamp(100), reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        };
        assert!(publication.covers_version(Version(46)));
        assert!(publication.covers_version(Version(47)));
        assert!(!publication.covers_version(Version(48)));
    }

    const PRODUCER: SpaceId = SpaceId([7; 32]);
    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_storage_encoding::object::ObjectSpace::from_bytes([7; 32]), seq } }
    fn object(seq: u64) -> ObjectRef { ObjectRef { name: name(seq), digest: [seq as u8; 32] } }
    /// The record publishing `p`, each of whose outputs is a level-0 file.
    fn record(p: Publication) -> PublishRecord {
        let outputs = p.outputs.iter().map(|output| publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_format_keys::table_keys::TrieKey::l0(rtdb_storage_encoding::coord::Version(output.name.seq)).unwrap().to_string()),
            ..Default::default()
        }).collect();
        PublishRecord::fixture(&p, outputs).unwrap()
    }
    const TABLE: u32 = 1;
    fn flush(lo: u64, hi: u64, out: u64) -> Publication {
        Publication { table_oid: TABLE, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))), outputs: vec![object(out)],
            absorbs_erase: None, horizon: None }
    }
    fn compact(base: u64, inputs: &[u64], out: u64) -> Publication {
        Publication { table_oid: TABLE, base: Lsn(base), inputs: inputs.iter().map(|seq| name(*seq)).collect(), tail: None,
            outputs: vec![object(out)], absorbs_erase: None, horizon: None }
    }

    #[test]
    fn a_tail_publication_advances_flushed_and_a_replay_is_already_applied() {
        let empty = TableCat::default();
        let flushed = empty.publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        assert_eq!(flushed.flushed, Version(5));
        assert_eq!(flushed.l0_count(), 1);
        assert_eq!(flushed.decide(Version(7), PRODUCER, &record(flush(0, 5, 1))), Decision::AlreadyApplied);
        assert_eq!(flushed.decide(Version(9), PRODUCER, &record(flush(4, 8, 2))), Decision::TailMismatch);
    }

    #[test]
    fn compaction_retires_its_inputs_and_removed_forgets_only_retired_names() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, PRODUCER, &record(flush(5, 7, 2))).unwrap();
        let compacted = catalog.publish(Version(10), PRODUCER, PRODUCER, &record(compact(9, &[1, 2], 3))).unwrap();
        assert_eq!(compacted.retiring(), 2);
        assert_eq!(compacted.remove(&[name(3)]), Err(CatalogRefusal(Decision::RemovedLive(name(3)))));
        assert!(compacted.forgettable(Version(9), 8).is_empty(), "a start from a root at 9 reads the compaction at 10 again");
        assert_eq!(compacted.forgettable(Version(10), 8), [name(1), name(2)]);
        assert_eq!(compacted.forgettable(Version(10), 1), [name(1)]);
        let removed = compacted.remove(&[name(1), name(2)]).unwrap();
        assert_eq!(removed.retiring(), 0);
        let late = |base| record(Publication { base: Lsn(base), horizon: Some(Timestamp(1)), ..compact(10, &[3], 4) });
        assert_eq!(removed.decide(Version(12), PRODUCER, &late(10)), Decision::Applied);
        assert_eq!(TableCat { forgotten: Version(11), ..removed.clone() }.decide(Version(12), PRODUCER, &late(10)),
            Decision::PlannedBelowForgotten(Version(11)), "a file that was live at the base may be forgotten");
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(compact(9, &[1, 1], 3))), Decision::InputNotLive(name(1)),
            "a file is read once, or its rows would stand twice in the output");
        assert_eq!(removed.decide(Version(11), PRODUCER, &record(compact(9, &[1, 2], 3))), Decision::InputNotLive(name(1)),
            "a re-applied publication whose receipt names are removed refuses without change (CB-2)");
        assert_eq!(removed.decide(Version(11), PRODUCER, &record(compact(10, &[3], 1))), Decision::Applied,
            "a removed name is forgotten: its freshness rests on the writer's create-only naming (FreshOutputs)");
    }

    /// `p`, whose one output is a file of `level` that records `rows` rows, with `counts` for its inputs.
    fn counted(p: &Publication, level: i64, rows: i64, counts: Vec<crate::account::Tally>, retry_floor: Option<i64>) -> PublishRecord {
        counted_of(p, level, rows, counts, retry_floor, None)
    }

    /// [`counted`], where the output records whether it may hold an erase.
    fn counted_of(
        p: &Publication, level: i64, rows: i64, counts: Vec<crate::account::Tally>, retry_floor: Option<i64>, erase: Option<bool>,
    ) -> PublishRecord {
        let output = p.outputs[0];
        let through = Version(output.name.seq);
        let key = if level == 0 { rtdb_format_keys::table_keys::TrieKey::l0(through) } else {
            rtdb_format_keys::table_keys::TrieKey::new(level, None, vec![], through)
        };
        let file = publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), ..Default::default()
            }),
            trie_key: Some(key.unwrap().to_string()),
            summary: Some(publication::Summary {
                metadata: Some(rtdb_format::trie::proto::TrieMetadata { row_count: Some(rows), ..Default::default() }),
                may_hold_erase: erase, ..Default::default()
            }),
            ..Default::default()
        };
        let mut wire = PublishRecord::fixture(p, vec![file]).unwrap().wire().clone();
        if !counts.is_empty() { wire.rows = counts.into_iter().map(Into::into).collect(); }
        wire.retry_floor = retry_floor;
        PublishRecord::try_from(wire).unwrap()
    }

    #[test]
    fn an_output_takes_no_position_of_a_file_that_stays_live() {
        let at = |key: &str, seq: u64| publication::File {
            data: Some(publication::PhysicalObject {
                name: Some(name(seq).into()), sha256: Some(object(seq).digest.to_vec()), length: Some(1), ..Default::default()
            }),
            trie_key: Some(key.into()), ..Default::default()
        };
        let mut catalog = TableCat::default();
        for (seq, key) in [(1, "l01-rc-b01"), (2, "l01-r20200106-b01")] {
            let flushed = PublishRecord::fixture(&flush(seq - 1, seq, seq), vec![at(key, seq)]).unwrap();
            catalog = catalog.publish(Version(seq + 1), PRODUCER, PRODUCER, &flushed).unwrap();
        }
        let decide = |inputs: &[u64], keys: &[&str]| {
            let publication = Publication { outputs: (0..keys.len() as u64).map(|nth| object(9 + nth)).collect(), ..compact(3, inputs, 9) };
            let files = keys.iter().zip(9..).map(|(key, seq)| at(key, seq)).collect();
            catalog.decide(Version(4), PRODUCER, &PublishRecord::fixture(&publication, files).unwrap())
        };
        assert_eq!(decide(&[1], &["l01-r20200106-b01-e07"]), Decision::PositionTaken(name(2)), "a later epoch is no other position");
        assert_eq!(decide(&[1], &["l01-r20200106-b01-s01-e07"]), Decision::Applied);
        assert_eq!(decide(&[2], &["l01-r20200106-b01-e01"]), Decision::Applied, "a rewrite in place takes its input's");
        assert_eq!(decide(&[1, 2], &["l01-rc-b02", "l01-rc-b02-e01"]), Decision::PositionTaken(name(9)));
    }

    #[test]
    fn a_rewrite_is_held_to_the_rows_and_the_reasons_this_catalog_knows() {
        use crate::account::Tally;
        let catalog = TableCat::default()
            .publish(Version(6), PRODUCER, PRODUCER, &counted(&flush(0, 5, 1), 0, 5, vec![], None)).unwrap();
        let decide = |catalog: &TableCat, input: u64, p: Publication, tally: Tally, floor: Option<i64>| {
            let rewrite = counted(&p, 1, tally.kept as i64, vec![tally], floor);
            let decision = catalog.decide(Version(9), PRODUCER, &rewrite);
            assert!(matches!(decision, Decision::Applied)
                || decision == Decision::Unaccounted { name: name(input), recorded: 5, read: tally.read }, "{decision:?}");
            decision == Decision::Applied
        };
        let whole = Tally { read: 5, kept: 5, ..Tally::default() };
        assert!(decide(&catalog, 1, compact(6, &[1], 2), whole, None));
        assert!(!decide(&catalog, 1, compact(6, &[1], 2), Tally { read: 4, kept: 4, ..whole }, None), "a page the builder did not read");
        assert!(!decide(&catalog, 1, compact(6, &[1], 2), Tally { kept: 4, superseded: 1, ..whole }, None), "the record names no horizon");
        let pruning = Publication { horizon: Some(Timestamp(3)), ..compact(6, &[1], 2) };
        assert!(decide(&catalog, 1, pruning, Tally { kept: 4, superseded: 1, ..whole }, None));
        assert!(!decide(&catalog, 1, compact(6, &[1], 2), Tally { kept: 4, expired: 1, ..whole }, None), "the record names no retry floor");
        assert!(decide(&catalog, 1, compact(6, &[1], 2), Tally { kept: 4, expired: 1, ..whole }, Some(3)));
        assert!(decide(&catalog, 1, compact(6, &[1], 2), Tally { kept: 4, overwritten: 1, ..whole }, None));

        let rewritten = catalog.publish(Version(7), PRODUCER, PRODUCER,
            &counted(&compact(6, &[1], 2), 1, 5, vec![whole], None)).unwrap();
        assert!(!decide(&rewritten, 2, compact(7, &[2], 3), Tally { kept: 4, overwritten: 1, ..whole }, None), "only a level-0 file has rows of one time");
        assert_eq!(catalog.unaccounted(PRODUCER, &counted(&compact(6, &[1], 2), 1, 4,
            vec![Tally { kept: 4, capped: 1, ..whole }], None), |_, _| Grants { cap: false, ..Grants::every() }),
            Some(Decision::Unaccounted { name: name(1), recorded: 5, read: 5 }), "a cap only the head knows of");
    }

    #[test]
    fn a_rewrite_leaves_out_the_rows_of_a_dropped_table_only_below_the_version_it_names_and_its_output_starts_there() {
        use crate::account::Tally;
        let catalog = TableCat::default()
            .publish(Version(6), PRODUCER, PRODUCER, &counted(&flush(0, 5, 1), 0, 5, vec![], None)).unwrap();
        let rewrite = |below: Option<u64>| {
            let mut wire = counted(&compact(6, &[1], 2), 1, 4, vec![Tally { read: 5, kept: 4, dropped: 1, ..Tally::default() }], None)
                .wire().clone();
            wire.dropped_below = below;
            PublishRecord::try_from(wire).unwrap()
        };
        assert_eq!(catalog.decide(Version(9), PRODUCER, &rewrite(None)),
            Decision::Unaccounted { name: name(1), recorded: 5, read: 5 }, "the record names no drop");
        let rewritten = catalog.publish(Version(9), PRODUCER, PRODUCER, &rewrite(Some(4))).unwrap();
        assert_eq!(catalog.life_of(&name(1)).unwrap().first, Version(1));
        assert_eq!(rewritten.life_of(&name(2)).unwrap().first, Version(4), "or the file would be rewritten for ever");
        let mut flushed = counted(&flush(0, 5, 1), 0, 5, vec![], None).wire().clone();
        flushed.dropped_below = Some(4);
        assert!(PublishRecord::try_from(flushed).is_err(), "a flush leaves out no row");
    }

    #[test]
    fn an_erase_that_one_input_records_covers_the_rows_of_every_input() {
        use crate::account::Tally;
        let behind = [Tally { read: 5, kept: 4, marked: 1, ..Tally::default() }, Tally { read: 5, kept: 5, ..Tally::default() }];
        for (second, admitted) in [(Some(false), false), (Some(true), true), (None, true)] {
            let catalog = TableCat::default()
                .publish(Version(6), PRODUCER, PRODUCER, &counted_of(&flush(0, 5, 1), 0, 5, vec![], None, Some(false))).unwrap()
                .publish(Version(8), PRODUCER, PRODUCER, &counted_of(&flush(5, 7, 2), 0, 5, vec![], None, second)).unwrap();
            let rewrite = counted(&compact(8, &[1, 2], 3), 1, 9, behind.to_vec(), None);
            let refused = catalog.unaccounted(PRODUCER, &rewrite, |_, erase| Grants { marker: erase, ..Grants::every() });
            assert_eq!(refused, (!admitted).then_some(Decision::Unaccounted { name: name(1), recorded: 5, read: 5 }), "{second:?}");
        }
    }

    #[test]
    fn the_leaf_index_tracks_checkpoint_load_supersession_and_removal() {
        let home = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let publication = compact(6, &[1], 2);
        let mut wire = record(publication.clone()).wire().outputs[0].clone();
        let prefix = vec![2, 0, 1, 3];
        wire.trie_key = Some(rtdb_format_keys::table_keys::TrieKey::new(4, None, prefix.clone(), Version(5)).unwrap().to_string());
        let published = home.publish(Version(7), PRODUCER, PRODUCER,
            &PublishRecord::fixture(&publication, vec![wire]).unwrap()).unwrap();
        let leaves = TableLeaves::from_pages(published.leaves.by_prefix().clone()).unwrap();
        let restored = TableCat { leaves, ..published };
        assert_eq!(restored.live_file(&name(2)).unwrap().part, prefix);
        assert!(restored.live_file(&name(1)).is_none());
        assert_eq!(restored.life_of(&name(1)).unwrap().removed, Some(Version(7)));
        let removed = restored.remove(&[name(1)]).unwrap();
        assert!(removed.life_of(&name(1)).is_none());
        assert_eq!(removed.leaves.by_prefix().keys().collect::<Vec<_>>(), [&prefix]);
    }

    #[test]
    fn an_erase_after_the_plan_refuses_unless_witnessed() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(compact(7, &[1], 2))), Decision::ErasedSincePlan(Version(8)));
        let witnessed = Publication { absorbs_erase: Some(Version(8)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(witnessed)), Decision::Applied);
        let early = Publication { absorbs_erase: Some(Version(9)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(early)), Decision::InvalidErasureWitness(Version(9)));
    }

    #[test]
    fn a_publish_planned_after_erase_cannot_clear_taint_without_its_mask() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let ordinary = compact(9, &[1], 2);
        let stale = Publication { absorbs_erase: Some(Version(7)), ..ordinary.clone() };
        let witnessed = Publication { absorbs_erase: Some(Version(8)), ..ordinary.clone() };
        let refusal = CatalogRefusal(Decision::TaintedInput { name: name(1), erase: Version(8) });
        assert_eq!(catalog.publish(Version(10), PRODUCER, PRODUCER, &record(ordinary)), Err(refusal.clone()));
        assert_eq!(catalog.publish(Version(10), PRODUCER, PRODUCER, &record(stale)), Err(refusal));
        assert!(catalog.live_file(&name(1)).is_some());
        assert!(catalog.live_file(&name(2)).is_none());

        let next = catalog.publish(Version(10), PRODUCER, PRODUCER, &record(witnessed)).unwrap();
        assert_eq!(next.life_of(&name(1)).unwrap().removed, Some(Version(10)));
        assert!(next.live_file(&name(2)).is_some());
    }

    const GIVER: SpaceId = SpaceId([9; 32]);
    #[test]
    fn an_inherited_file_is_tainted_by_any_erase_of_this_catalog() {
        let giver = TableCat::default().publish(Version(6), GIVER, GIVER, &record(flush(0, 5, 1))).unwrap();
        let inherited = TableCat { leaves: giver.leaves.clone(), last_erase: Some(Version(8)), ..TableCat::default() };
        assert_eq!(inherited.life_of(&name(1)).unwrap().admitted_in(PRODUCER), Version(0), "another catalog's file is inherited");
        assert_eq!(inherited.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "an inherited file is tainted by an erase of this catalog that holds none of its rows");
    }

    /// One input `1` replaced under each job kind's publication shape, planned at `base`.
    fn every_kind(base: u64) -> [(&'static str, Publication); 4] {
        let one_for_one = compact(base, &[1], 2);
        [
            ("ordinary", compact(base, &[1, 3], 2)),
            ("horizon", Publication { outputs: Vec::new(), horizon: Some(Timestamp(5)), ..one_for_one.clone() }),
            ("cap rewrite", one_for_one.clone()),
            ("re-seal", one_for_one),
        ]
    }

    #[test]
    fn every_job_kind_planned_before_the_latest_erase_is_refused_at_publish() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &record(flush(5, 6, 3))).unwrap();
        catalog.last_erase = Some(Version(8));
        for (kind, publication) in every_kind(7) {
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(publication)), Decision::ErasedSincePlan(Version(8)), "{kind}");
        }
    }

    #[test]
    fn every_job_kind_planned_after_the_erase_over_a_file_admitted_before_it_is_refused_without_the_witness() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &record(flush(5, 6, 3))).unwrap();
        catalog.last_erase = Some(Version(8));
        for (kind, publication) in every_kind(9) {
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(publication.clone())), Decision::TaintedInput { name: name(1), erase: Version(8) }, "{kind}");
            let witnessed = Publication { absorbs_erase: Some(Version(8)), ..publication };
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(witnessed)), Decision::Applied, "{kind} that applied the erase's mask");
        }
    }

    #[test]
    fn a_replacement_input_must_have_been_live_at_the_planning_cut() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let too_early = record(compact(5, &[1], 2));
        assert_eq!(catalog.decide(Version(7), PRODUCER, &too_early), Decision::InputNotLive(name(1)));
        assert_eq!(catalog.decide(Version(7), PRODUCER, &record(compact(6, &[1], 2))), Decision::Applied);
    }

    #[test]
    fn a_stale_live_entry_cannot_overrule_its_recorded_removal() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.leaves.edit(&name(1), |leaf| {
            leaf.life.get_mut(&name(1)).unwrap().removed = Some(Version(7));
        });
        let replacement = record(compact(7, &[1], 2));
        assert!(catalog.live_file(&name(1)).is_some());
        assert_eq!(catalog.publish(Version(8), PRODUCER, PRODUCER, &replacement),
            Err(CatalogRefusal(Decision::InputNotLive(name(1)))));
        assert_eq!(catalog.publish(Version(7), PRODUCER, PRODUCER, &record(compact(6, &[1], 2))),
            Err(CatalogRefusal(Decision::InputNotLive(name(1)))));
    }

    #[test]
    fn a_publication_requires_a_position_after_the_catalog_erase() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let before_erase = record(compact(6, &[1], 2));
        assert_eq!(catalog.publish(Version(7), PRODUCER, PRODUCER, &before_erase),
            Err(CatalogRefusal(Decision::ErasedSincePlan(Version(8)))));
        assert_eq!(catalog.publish(Version(8), PRODUCER, PRODUCER, &before_erase),
            Err(CatalogRefusal(Decision::ErasedSincePlan(Version(8)))));
    }

    fn derived(trie: u64, seq: u64, version: i64) -> publication::DerivedFile {
        publication::DerivedFile {
            object: Some(publication::PhysicalObject { sealed: None, name: Some(name(seq).into()), sha256: Some(vec![1; 32]), length: Some(4), version: None }),
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord { kind: Some("entity-history".into()), definition_ordinal: Some(16_390 + trie as u32), encoding: Some("f3".into()),
                definition_version: Some(version), scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32), ..Default::default() }),
            planned: None,
        }
    }
    fn derive(base: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        crate::derived_publication(TABLE, Version(base),
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
    }
    fn artefacts_of(cat: &TableCat, trie: u64) -> Vec<ObjectName> {
        cat.live_entry(&name(trie)).unwrap().descriptor().artefacts.iter()
            .map(|artefact| artefact.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap()).collect()
    }

    #[test]
    fn an_index_backfill_replaces_its_failure_and_preserves_every_run_on_replay() {
        use publication::index_backfill::Outcome;
        let object = |seq| publication::PhysicalObject {
            name: Some(name(seq).into()), sha256: Some(vec![1; 32]), length: Some(4), ..Default::default()
        };
        let build = |base, outcome| crate::index_backfill(TABLE, Version(base), name(1), [1; 32], 2, outcome).unwrap();
        let failure = |seq, row: Option<[u8; 16]>| Outcome::Failure(publication::IndexBuildFailure {
            marker: Some(object(seq)), error_code: Some(crate::errors::ADMISSION.name.into()), row: row.map(|row| row.to_vec()),
        });
        let marker = build(6, failure(50, None));
        let of_a_row = build(6, failure(60, Some([7; 16])));
        let runs = build(7, Outcome::Runs(publication::IndexRuns { objects: vec![object(51), object(52)] }));
        let initial = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let failed = initial.publish(Version(7), PRODUCER, PRODUCER, &marker).unwrap();
        assert_eq!(failed.decide(Version(8), PRODUCER, &build(6, failure(61, None))), Decision::AlreadyApplied);
        let ended = failed.publish(Version(8), PRODUCER, PRODUCER, &of_a_row).unwrap();
        assert_eq!(ended.live_entry(&name(1)).unwrap().descriptor().index_objects().collect::<Vec<_>>(), [([1; 32], name(60))]);
        assert_eq!(ended.decide(Version(9), PRODUCER, &marker), Decision::AlreadyApplied, "a failure that can pass takes back no final one");
        let ready = ended.publish(Version(9), PRODUCER, PRODUCER, &runs).unwrap();

        let file = ready.live_entry(&name(1)).unwrap().descriptor();
        assert_eq!(file.index_objects().collect::<Vec<_>>(), [([1; 32], name(51)), ([1; 32], name(52))]);
        assert!(file.artefacts.is_empty());
        for earlier in [&runs, &marker, &of_a_row] { assert_eq!(ready.decide(Version(10), PRODUCER, earlier), Decision::AlreadyApplied); }
        assert_eq!(ready.life_of(&name(1)), initial.life_of(&name(1)));
    }

    #[test]
    fn backfill_replacement_keeps_other_generations_and_projections_in_order() {
        use publication::index_backfill::Outcome;
        let build = |identity, generation, seq| {
            let object = derived(1, seq, 1).object.unwrap();
            let outcome = if seq == 50 {
                Outcome::Failure(publication::IndexBuildFailure {
                    marker: Some(object), error_code: Some(crate::errors::ADMISSION.name.into()), row: None,
                })
            } else {
                Outcome::Runs(publication::IndexRuns { objects: vec![object] })
            };
            crate::index_backfill(TABLE, Version(6), name(1), [identity; 32], generation, outcome).unwrap()
        };
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        for (at, record) in [(7, build(1, 2, 50)), (8, build(1, 3, 51)), (9, build(2, 2, 52)), (10, build(1, 2, 53))] {
            catalog = catalog.publish(Version(at), PRODUCER, PRODUCER, &record).unwrap();
        }
        let file = catalog.live_entry(&name(1)).unwrap().descriptor();
        assert_eq!(file.index_objects().collect::<Vec<_>>(), [([1; 32], name(51)), ([2; 32], name(52)), ([1; 32], name(53))]);
    }

    #[test]
    fn a_derived_publication_records_its_files_on_the_live_trie_and_a_replay_is_already_applied() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let publication = derive(6, &[(1, derived(1, 50, 1))]);
        let extended = catalog.publish(Version(8), PRODUCER, PRODUCER, &publication).unwrap();
        assert_eq!(artefacts_of(&extended, 1), vec![name(50)]);
        assert_eq!(extended.live_file(&name(1)), catalog.live_file(&name(1)), "the trie's objects and class are unchanged");
        assert_eq!(extended.life_of(&name(1)), catalog.life_of(&name(1)));
        assert_eq!(extended.flushed, catalog.flushed);
        assert_eq!(extended.decide(Version(9), PRODUCER, &publication), Decision::AlreadyApplied);
        assert_eq!(
            extended.decide(Version(10), PRODUCER, &derive(9, &[(1, derived(1, 51, 1))])),
            Decision::AlreadyApplied,
            "a duplicate build with a fresh object name for an already-covered logical slot is already applied"
        );

        let mut patched = derived(1, 51, 1);
        patched.metadata.as_mut().unwrap().owner_view = Some("patched-meta".into());
        let with_patched = extended.publish(Version(10), PRODUCER, PRODUCER, &derive(9, &[(1, patched)])).unwrap();
        assert_eq!(artefacts_of(&with_patched, 1), vec![name(50), name(51)], "a different owner view occupies its own slot");
        let replace = crate::derived_retirement(TABLE, Version(10),
            vec![crate::Retirement::File(name(50)), crate::Retirement::File(name(51))],
            vec![(name(1), vec![derived(1, 52, 1)])]).unwrap();
        assert_eq!(with_patched.decide(Version(11), PRODUCER, &replace), Decision::Applied);
        let replaced = with_patched.publish(Version(11), PRODUCER, PRODUCER, &replace).unwrap();
        assert_eq!(artefacts_of(&replaced, 1), vec![name(52)], "a replacement retires its inputs and adds its output in one step");
        assert_eq!(replaced.decide(Version(12), PRODUCER, &replace), Decision::AlreadyApplied);
        let racing_replace = crate::derived_retirement(TABLE, Version(10),
            vec![crate::Retirement::File(name(50))],
            vec![(name(1), vec![derived(1, 53, 1)])]).unwrap();
        assert_eq!(
            replaced.decide(Version(12), PRODUCER, &racing_replace),
            Decision::AlreadyApplied,
            "a racing replacement for an already-retired file whose slot is already covered is already applied"
        );
    }

    #[test]
    fn a_derived_publication_refuses_a_compacted_trie_a_reused_name_or_a_future_base() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, PRODUCER, &record(flush(5, 7, 2))).unwrap();
        let compacted = catalog.publish(Version(10), PRODUCER, PRODUCER, &record(compact(9, &[1, 2], 3))).unwrap();
        assert_eq!(compacted.decide(Version(11), PRODUCER, &derive(8, &[(1, derived(1, 50, 1))])), Decision::InputNotLive(name(1)),
            "the builder retries on the compaction's output");
        assert_eq!(compacted.decide(Version(11), PRODUCER, &derive(10, &[(3, derived(3, 2, 1))])), Decision::OutputNotFresh(name(2)),
            "a name with a lifetime is not fresh");
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(8, &[(1, derived(1, 2, 1))])), Decision::OutputNotFresh(name(2)),
            "a live trie's data object is not fresh");
        let extended = catalog.publish(Version(9), PRODUCER, PRODUCER, &derive(8, &[(1, derived(1, 50, 1))])).unwrap();
        assert_eq!(extended.decide(Version(10), PRODUCER, &derive(9, &[(2, derived(2, 50, 1))])), Decision::OutputNotFresh(name(50)),
            "another trie's derived file is not fresh");
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(9, &[(1, derived(1, 50, 1))])), Decision::BaseNotBeforePublication);
        assert!(crate::derived_publication(TABLE, Version(8),
            vec![(name(1), vec![derived(1, 50, 1)]), (name(2), vec![derived(2, 50, 1)])]).is_err());
    }

    #[test]
    fn partial_replay_checks_taint_only_for_new_objects() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &derive(6, &[(1, derived(1, 50, 1))])).unwrap();
        catalog.last_erase = Some(Version(8));
        let catalog = catalog.publish(Version(11), PRODUCER, PRODUCER, &record(flush(5, 10, 2))).unwrap();
        let partial = derive(11, &[(1, derived(1, 51, 1)), (2, derived(2, 52, 1))]);
        let applied = catalog.publish(Version(12), PRODUCER, PRODUCER, &partial).unwrap();
        assert_eq!(artefacts_of(&applied, 1), [name(50)]);
        assert_eq!(artefacts_of(&applied, 2), [name(52)]);
        assert_eq!(applied.decide(Version(13), PRODUCER, &partial), Decision::AlreadyApplied);
    }

    #[test]
    fn a_derived_publication_over_data_from_before_the_latest_erase_is_refused() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        assert_eq!(catalog.decide(Version(10), PRODUCER, &derive(7, &[(1, derived(1, 50, 1))])), Decision::ErasedSincePlan(Version(8)),
            "planned before the erase");
        assert_eq!(catalog.decide(Version(10), PRODUCER, &derive(9, &[(1, derived(1, 50, 1))])), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "planned after it, over a trie admitted before it");
        let rewritten = catalog.publish(Version(10), PRODUCER, PRODUCER, &record(Publication { absorbs_erase: Some(Version(8)), ..compact(9, &[1], 2) })).unwrap();
        assert_eq!(rewritten.decide(Version(12), PRODUCER, &derive(11, &[(2, derived(2, 50, 1))])), Decision::Applied,
            "the erasure rewrite's output takes derived files");
        assert_eq!(catalog.decide(Version(10), PRODUCER, &retire(9, 1, &[])), Decision::AlreadyApplied,
            "a retirement adds nothing and is not refused for the erase");
    }

    #[test]
    fn a_derived_publication_witnessing_the_latest_erase_extends_a_trie_admitted_before_it() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let witnessed = |base: u64, erase: u64| derive(base, &[(1, derived(1, 50, 1))]).witnessing_erase(Version(erase)).unwrap();
        assert_eq!(catalog.decide(Version(10), PRODUCER, &witnessed(9, 8)), Decision::Applied);
        assert_eq!(catalog.decide(Version(10), PRODUCER, &witnessed(9, 7)), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "a witness to an older erase does not cover the latest");
        assert_eq!(catalog.decide(Version(10), PRODUCER, &witnessed(9, 9)), Decision::InvalidErasureWitness(Version(9)),
            "a witness past the table's latest erase is invalid");
        assert_eq!(catalog.decide(Version(8), PRODUCER, &witnessed(7, 8)), Decision::InvalidErasureWitness(Version(8)),
            "a witness at the record's own position is invalid");
        assert!(record(compact(9, &[1], 2)).witnessing_erase(Version(8)).is_err(), "a data publication takes no derived witness");
    }

    fn shared(seq: u64, version: i64) -> publication::DerivedFile {
        let mut file = derived(0, seq, version);
        file.metadata.as_mut().unwrap().definition_ordinal = Some(16_390);
        file
    }
    fn retirement(version: u64) -> crate::Retirement {
        crate::Retirement::Version { kind: "entity-history".into(), definition: rtdb_format_keys::table_keys::ArtefactId::new(16_390, "f3"), version }
    }
    fn retire(base: u64, version: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        crate::derived_retirement(TABLE, Version(base), vec![retirement(version)],
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
    }

    #[test]
    fn a_retirement_without_additions_still_validates_its_witness() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &derive(6, &[(1, shared(50, 1))])).unwrap();
        catalog.last_erase = Some(Version(8));
        let retirement = retire(7, 1, &[]);
        assert_eq!(catalog.decide(Version(10), PRODUCER, &retirement), Decision::Applied);
        let invalid = retirement.witnessing_erase(Version(9)).unwrap();
        assert_eq!(catalog.decide(Version(10), PRODUCER, &invalid), Decision::InvalidErasureWitness(Version(9)));
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(flush(5, 7, 2))), Decision::ErasedSincePlan(Version(8)));
    }

    #[test]
    fn a_retirement_drops_its_definition_versions_files_from_every_live_trie_and_a_replay_is_already_applied() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, PRODUCER, &record(flush(5, 7, 2))).unwrap()
            .publish(Version(9), PRODUCER, PRODUCER, &derive(8, &[(1, shared(50, 1)), (2, shared(51, 1))])).unwrap()
            .publish(Version(10), PRODUCER, PRODUCER, &derive(9, &[(1, derived(1, 52, 1))])).unwrap();
        let retirement = retire(10, 1, &[]);
        assert_eq!(catalog.decide(Version(11), PRODUCER, &retirement), Decision::Applied);
        let retired = catalog.publish(Version(11), PRODUCER, PRODUCER, &retirement).unwrap();
        assert_eq!(artefacts_of(&retired, 1), vec![name(52)], "another definition's file stays");
        assert_eq!(artefacts_of(&retired, 2), Vec::<ObjectName>::new());
        assert_eq!(retired.live_file(&name(1)), catalog.live_file(&name(1)), "the trie's objects and class are unchanged");
        assert_eq!(retired.decide(Version(12), PRODUCER, &retirement), Decision::AlreadyApplied);
        assert_eq!(TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap().decide(Version(7), PRODUCER, &retire(6, 1, &[])),
            Decision::AlreadyApplied, "a version no trie records is already retired");
    }

    #[test]
    fn a_retirement_with_derivations_replaces_one_version_with_the_next_in_one_step() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &derive(6, &[(1, shared(50, 1))])).unwrap();
        let replacement = retire(7, 1, &[(1, shared(51, 2))]);
        let replaced = catalog.publish(Version(8), PRODUCER, PRODUCER, &replacement).unwrap();
        assert_eq!(artefacts_of(&replaced, 1), vec![name(51)]);
        assert_eq!(replaced.decide(Version(9), PRODUCER, &replacement), Decision::AlreadyApplied);
        assert!(crate::derived_retirement(TABLE, Version(7), vec![retirement(2)], vec![(name(1), vec![shared(51, 2)])]).is_err(),
            "a publication does not add a file of a version it retires");
    }
}

#[cfg(test)]
mod fork_edge_tests {
    use super::*;

    #[test]
    fn fork_edge_serde_bytes_are_fixed() {
        let edge = ForkEdge { predecessor: SpaceId([1; 32]), through: Lsn(2), frontier: Version(2), evidence: [3; 32] };
        let mut golden = b"\xa4\x6bpredecessor\x98\x20".to_vec();
        golden.extend([1; 32]);
        golden.extend_from_slice(b"\x67through\x02\x68frontier\x02\x68evidence\x98\x20");
        golden.extend([3; 32]);
        let mut bytes = Vec::new();
        ciborium::into_writer(&edge, &mut bytes).unwrap();
        assert_eq!(bytes, golden);
        assert_eq!(ciborium::from_reader::<ForkEdge, _>(golden.as_slice()).unwrap(), edge);
    }
}
