//! The bounded catalog fold (3-storage-engine §2.8): per table, the live files, the lifetime of every file not yet
//! `Removed`, and scalars in place of the applied-publication and erasure lists.

use std::sync::Arc;

use imbl::OrdMap;
use crate::catalog::{PublishRecord, proto::publication};
use crate::catalog::Decision;
use rtdb_format::trie::{FileClass, FileMeta};
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}}, rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_value::hash::Digest};

use rtdb_fold_core::publish_step::{attaches_tail, can_close_below, covers_cut, erase_since_plan, erase_witness_covers_input, input_available};

/// The predecessor's catalog space and the version that the fork inherits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ForkEdge {
    pub predecessor: SpaceId,
    pub through: Version,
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
    pub codec: u64,
    pub chain: Digest,
    pub fold: Digest,
    pub t_through: Timestamp,
    pub reader_lease_floor: Timestamp,
    pub writer_history_floor: u64,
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
    /// The version below which the publication closes the table's markers.
    pub drop_markers_below: Option<Version>,
    /// The version of the erase transaction the outputs absorb.
    pub absorbs_erase: Option<Version>,
    /// The compaction horizon the job was planned under: versions superseded at or before it are dropped.
    pub horizon: Option<Timestamp>,
}

/// When a file was admitted, the lowest position of the rows it may hold, the database id whose catalog admitted it,
/// and, once an applied publication consumed it, when it stopped being live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Life {
    /// A position in the producer's log; a reader compares it only as [`Life::admitted_in`] its own.
    pub(super) admitted: Version,
    pub removed: Option<Version>,
    pub first: Version,
    /// A catalog that reads a file another database id admitted has inherited it.
    pub producer: SpaceId,
    /// The logical database catalog whose version line the bytes use, retained across re-admission.
    pub source_catalog: SpaceId,
}

impl Life {
    /// The position the file was admitted at in `own`'s log. An inherited file's admission is a position in an
    /// ancestor's log, which can lie above where `own`'s began, though the file was live from its start.
    pub fn admitted_in(&self, own: SpaceId) -> Version { if self.producer == own { self.admitted } else { Version(0) } }
}

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        Ok(Self { meta: crate::catalog::file_meta(&descriptor)?, descriptor: Arc::new(descriptor) })
    }
    pub fn meta(&self) -> &FileMeta { &self.meta }
    pub fn descriptor(&self) -> &Arc<publication::File> { &self.descriptor }
}

/// The `live` and `life` entries of one IID partition prefix of a table: the unit a catalog leaf page holds.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leaf {
    pub live: OrdMap<ObjectName, LiveFile>,
    pub life: OrdMap<ObjectName, Life>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableRetirement {
    pub at: Version,
    pub as_of: Timestamp,
}

impl Leaf {
    pub fn is_empty(&self) -> bool { self.live.is_empty() && self.life.is_empty() }
}

/// `TableCat := { live, life, flushed, last_write, last_erase, floor, retired }`, with `live` and `life`
/// partitioned into leaves by IID partition prefix.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCat {
    pub leaves: OrdMap<Vec<u8>, Arc<Leaf>>,
    pub flushed: Version,
    pub last_write: Version,
    pub last_erase: Option<Version>,
    pub floor: Version,
    pub retired: Option<TableRetirement>,
}

/// A catalog event that was not applied; the catalog is unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogRefusal(pub Decision);

/// What the catalog folds. `Publish` carries the record as logged, with the descriptor of each output, because a
/// kernel output names only the object and its digest.
#[derive(Clone, Debug, PartialEq)]
pub enum CatalogEvent {
    Publish(PublishRecord),
    Removed(Vec<ObjectName>),
    BatchTouch { tables: Vec<TableRef>, at: Version },
    /// Steps a table's `last_erase`; only [`super::Taint`]'s constructors build one.
    Erase(super::Taint),
    /// Advances the ordered cursor without changing any table.
    Advance,
    /// Drops the column sketches of the tables a `SketchesDropped` names by oid.
    DropSketches(Vec<rtdb_format::catalog::entry::DroppedSketches>),
    Floor(Version),
    TableFloor { table: TableRef, through: Version },
}

impl CatalogEvent {
    /// The tables this event names, which the schema must hold an oid for; a `Publish` names its table by oid, which
    /// `BoundedCatalog::published_table` resolves.
    pub fn named_tables(&self) -> Vec<&TableRef> {
        match self {
            Self::Publish(_) => Vec::new(),
            Self::BatchTouch { tables, .. } => tables.iter().collect(),
            Self::Erase(taint) => vec![taint.table()],
            Self::TableFloor { table, .. } => vec![table],
            Self::Removed(_) | Self::Advance | Self::Floor(_) | Self::DropSketches(_) => Vec::new(),
        }
    }
}

impl TableCat {
    pub fn live(&self) -> impl Iterator<Item = &FileMeta> { self.live_files().map(LiveFile::meta) }
    pub fn live_files(&self) -> impl Iterator<Item = &LiveFile> { self.leaves.values().flat_map(|leaf| leaf.live.values()) }
    pub fn life(&self) -> impl Iterator<Item = (&ObjectName, &Life)> { self.leaves.values().flat_map(|leaf| leaf.life.iter()) }
    pub fn live_file(&self, name: &ObjectName) -> Option<&FileMeta> { self.live_entry(name).map(LiveFile::meta) }
    pub fn live_entry(&self, name: &ObjectName) -> Option<&LiveFile> { self.leaves.values().find_map(|leaf| leaf.live.get(name)) }
    pub fn life_of(&self, name: &ObjectName) -> Option<&Life> { self.leaves.values().find_map(|leaf| leaf.life.get(name)) }
    pub fn l0_count(&self) -> u32 {
        self.live().filter(|file| file.class == FileClass::L0).count().try_into().unwrap_or(u32::MAX)
    }

    fn might_cover_below(&self, file: &FileMeta, bound: Version) -> bool {
        self.life_of(&file.object.name).is_some_and(|life| life.first <= bound)
    }
    /// Files consumed by a publication but not yet `Removed`: the second term of CB-4's bound.
    pub fn retiring(&self) -> usize { self.life().filter(|(_, life)| life.removed.is_some()).count() }

    /// The decision on `record` at `at` in the catalog of `own`: a derived publication's by `decide_derived`, any
    /// other's by `decide_files`.
    pub fn decide(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        if record.is_derived() { self.decide_derived(at, own, record) } else { self.decide_files(at, own, record) }
    }

    /// A derived publication applies iff every trie it extends is still live and none of its new derived files reuses a
    /// name the catalog knows; it is already applied once no live trie records a file of a definition version it retires
    /// and every derived file it adds is recorded on its trie.
    /// One that adds files is refused, as a data file would be, if it was planned before the table's latest erase or adds
    /// to a trie admitted before it without a witness to the erasure it masked.
    fn decide_derived(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        if self.retired.is_some() { return Decision::TableRetired; }
        let mut extended = Vec::with_capacity(record.derivations().len());
        for derivation in record.derivations() {
            match self.live_entry(&derivation.trie()) {
                Some(live) => extended.push((derivation, live)),
                None => return Decision::InputNotLive(derivation.trie()),
            }
        }
        let recorded = |live: &LiveFile, name: ObjectName| live.descriptor.object_names().any(|held| held == name);
        let held = |live: &LiveFile, name: ObjectName, file: &publication::DerivedFile| {
            let Some((identity, generation)) = file.index_sidecar_key().expect("checked sidecar") else {
                return recorded(live, name);
            };
            live.descriptor.sections.iter().any(|section| {
                section.identity.as_deref() == Some(identity.as_slice()) && section.generation == Some(generation)
            }) || live.descriptor.artefacts.iter().any(|other| {
                other.index_sidecar_key().ok().flatten() == Some((identity, generation))
                    && (other.index_failure().is_none() || file.index_failure().is_some())
            })
        };
        let fresh: Vec<ObjectName> = extended.iter()
            .flat_map(|&(derivation, live)| derivation.artefacts().iter().filter(move |(name, file)| !held(live, *name, file)).map(|(name, _)| *name))
            .collect();
        let retiring = record.retirements().iter()
            .any(|retirement| self.live_files().any(|live| live.descriptor.artefacts.iter().any(|file| retirement.matches(file))));
        if fresh.is_empty() && !retiring { return Decision::AlreadyApplied; }
        // `at` is the log position this catalog folds the record at, as the planning cut `base` is (engine audit A39).
        if Lsn(at.0) <= record.publication().base { return Decision::BaseNotBeforePublication; }
        let witness: Option<Version> = None;
        if !fresh.is_empty() && let Some(erase) = self.last_erase {
            if at <= erase || erase_since_plan(record.publication().base.0, erase.0, at.0, None) {
                return Decision::ErasedSincePlan(erase);
            }
            let adds = |derivation: &crate::catalog::Derivation, live: &LiveFile| derivation.artefacts().iter().any(|(name, file)| !held(live, *name, file));
            if let Some(name) = extended.iter().filter(|&&(derivation, live)| adds(derivation, live)).map(|(derivation, _)| derivation.trie())
                .find(|trie| self.life_of(trie).is_some_and(|life| !erase_witness_covers_input(life.admitted_in(own).0, erase.0, witness.map(|position| position.0))))
            {
                return Decision::TaintedInput { name, erase };
            }
        }
        if let Some(&name) = fresh.iter().find(|&&name| self.life_of(&name).is_some() || self.live_files().any(|live| recorded(live, name))) {
            return Decision::OutputNotFresh(name);
        }
        Decision::Applied
    }

    fn decide_files(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        let p = record.publication();
        if self.retired.is_some() { return Decision::TableRetired; }
        let output_names: Vec<_> = p.outputs.iter().map(|output| output.name).collect();
        if !output_names.is_empty() && output_names.iter().all(|name| self.life_of(name).is_some())
            && p.inputs.iter().all(|input| self.life_of(input).is_some_and(|life| life.removed.is_some()))
        {
            return Decision::AlreadyApplied;
        }
        if p.inputs.is_empty() && p.tail.is_none() { return Decision::Empty; }
        if Lsn(at.0) <= p.base { return Decision::BaseNotBeforePublication; }
        if let Some(input) = p.inputs.iter().find(|input| {
            let covers_cuts = self.life_of(input).is_some_and(|life| {
                let close = life.removed.map(|removed| removed.0);
                let admitted = life.admitted_in(own).0;
                covers_cut(admitted, close, p.base.0) && covers_cut(admitted, close, at.0)
            });
            !input_available(self.live_file(input).is_some(), covers_cuts)
        }) {
            return Decision::InputNotLive(*input);
        }
        let mut seen = std::collections::BTreeSet::new();
        if let Some(name) = output_names.iter().find(|name| self.life_of(name).is_some() || !seen.insert(**name)) {
            return Decision::OutputNotFresh(*name);
        }
        if let Some((lo, hi)) = p.tail && !attaches_tail(self.flushed.0, lo.0, hi.0, at.0) {
            return Decision::TailMismatch;
        }
        if let Some(witness) = p.absorbs_erase && (at <= witness || self.last_erase.is_none_or(|erase| witness > erase)) {
            return Decision::InvalidErasureWitness(witness);
        }
        if let Some(erase) = self.last_erase {
            let witness = p.absorbs_erase.map(|position| position.0);
            if at <= erase || erase_since_plan(p.base.0, erase.0, at.0, witness) {
                return Decision::ErasedSincePlan(erase);
            }
            if let Some(&name) = p.inputs.iter().find(|name| {
                self.life_of(name).is_some_and(|life| !erase_witness_covers_input(life.admitted_in(own).0, erase.0, witness))
            }) {
                return Decision::TaintedInput { name, erase };
            }
        }
        if let Some(prune) = p.drop_markers_below {
            if !can_close_below(prune.0, self.floor.0, self.flushed.0) { return Decision::MarkerAboveFloor; }
            if let Some(name) = self.live().filter(|file| !p.inputs.contains(&file.object.name) && self.might_cover_below(file, prune))
                .map(|file| file.object.name).min()
            {
                return Decision::IncompleteBelow(name);
            }
        }
        if record.pruning_horizon().is_some() {
            if self.last_write > self.flushed {
                return Decision::HorizonUnflushed;
            }
            if let Some(name) = self.live().map(|file| file.object.name).filter(|name| !p.inputs.contains(name)).min() {
                return Decision::HorizonInputMissing(name);
            }
        }
        Decision::Applied
    }

    /// Applies `record` at `at` in the catalog of `own`, which admits each of its outputs.
    pub fn publish(&self, at: Version, own: SpaceId, source_catalog: SpaceId, record: &PublishRecord) -> std::result::Result<Self, CatalogRefusal> {
        let p = record.publication();
        match self.decide(at, own, record) {
            Decision::Applied => {}
            other => return Err(CatalogRefusal(other)),
        }
        if record.is_derived() { return Ok(self.derive(record)); }
        let first = p.inputs.iter().filter_map(|input| self.life_of(input)).map(|life| life.first)
            .chain(p.tail.map(|(lo, _)| Version(lo.0.saturating_add(1)))).min().unwrap_or(at);
        let mut next = self.clone();
        for input in &p.inputs {
            next.edit_leaf_of(input, |leaf| {
                leaf.live.remove(input);
                if let Some(life) = leaf.life.get_mut(input) && life.removed.is_none() { life.removed = Some(at); }
            });
        }
        for (file, descriptor) in record.files().iter().zip(&record.wire().outputs) {
            let leaf = Arc::make_mut(next.leaves.entry(file.part.clone()).or_default());
            leaf.life.insert(file.object.name, Life { admitted: at, removed: None, first, producer: own, source_catalog });
            leaf.live.insert(file.object.name, LiveFile { meta: file.clone(), descriptor: Arc::new(descriptor.clone()) });
        }
        if let Some((_, hi)) = p.tail { next.flushed = hi; }
        Ok(next)
    }

    /// The catalog-only step of a merge (SHARD-v1 §8 step 3, E-FD6): re-admits at `at` every live file of `giver`, this
    /// table in the catalog of the shard `giver_id` merging into this one, with `producer = own` and `first` unchanged.
    /// The producer-relative checks ([`Life::admitted_in`], `erase_witness_covers_input`) then judge each as a file of
    /// this catalog admitted at the merge, not as an inherited one admitted at 0, which every earlier erase of this
    /// catalog would taint though the file holds no row of this shard's places.
    ///
    /// A file an erase of the giver still taints there keeps admission 0 here, so it stays tainted against the later of
    /// the two catalogs' erases until a rewrite witnesses it. This catalog's scalars stay its own: the giver's unflushed
    /// tail comes over as `Adopted`, not through these files.
    /// Refuses `AlreadyApplied` when every file is already re-admitted, so a replayed step changes nothing.
    pub fn readmit(&self, at: Version, own: SpaceId, giver: &TableCat, giver_id: SpaceId) -> std::result::Result<Self, CatalogRefusal> {
        if self.retired.is_some() { return Err(CatalogRefusal(Decision::TableRetired)); }
        let given: Vec<(&LiveFile, &Life)> = giver.live_files()
            .filter_map(|file| Some((file, giver.life_of(&file.meta().object.name)?))).collect();
        if given.is_empty() { return Err(CatalogRefusal(Decision::Empty)); }
        let readmitted = |file: &LiveFile| self.live_file(&file.meta().object.name).is_some()
            && self.life_of(&file.meta().object.name).is_some_and(|life| life.producer == own);
        if given.iter().all(|&(file, _)| readmitted(file)) { return Err(CatalogRefusal(Decision::AlreadyApplied)); }
        if let Some((file, _)) = given.iter().find(|(file, _)| self.life_of(&file.meta().object.name).is_some()) {
            return Err(CatalogRefusal(Decision::OutputNotFresh(file.meta().object.name)));
        }
        let mut next = self.clone();
        for (file, life) in given {
            let name = file.meta().object.name;
            let erased = giver.last_erase
                .is_some_and(|erase| !erase_witness_covers_input(life.admitted_in(giver_id).0, erase.0, None));
            let leaf = Arc::make_mut(next.leaves.entry(file.meta().part.clone()).or_default());
            leaf.life.insert(name, Life {
                admitted: if erased { Version(0) } else { at }, removed: None, first: life.first, producer: own,
                source_catalog: life.source_catalog,
            });
            leaf.live.insert(name, file.clone());
        }
        next.last_erase = self.last_erase.max(giver.last_erase);
        Ok(next)
    }

    /// Drops every derived file each retirement names from every live trie, rewriting only the leaves that held one, then
    /// records each derivation's derived files on the trie it extends, beside the files it already holds.
    /// A derived file is identified by its object name, so a trie may hold several of one definition version.
    /// The tries' data and metadata objects, and their lifetimes, are unchanged; a dropped file's object is reachable from
    /// the catalog no longer.
    fn derive(&self, record: &PublishRecord) -> Self {
        let mut next = self.clone();
        let retired = |file: &publication::DerivedFile| record.retirements().iter().any(|retirement| retirement.matches(file));
        if !record.retirements().is_empty() {
            for (prefix, leaf) in &self.leaves {
                if !leaf.live.values().any(|live| live.descriptor.artefacts.iter().any(retired)) { continue; }
                let updated = Arc::make_mut(next.leaves.get_mut(prefix).expect("source leaf"));
                for (name, entry) in &leaf.live {
                    if entry.descriptor.artefacts.iter().any(retired) {
                        let live = updated.live.get_mut(name).expect("source live file");
                        Arc::make_mut(&mut live.descriptor).artefacts.retain(|file| !retired(file));
                    }
                }
            }
        }
        for derivation in record.derivations() {
            next.edit_leaf_of(&derivation.trie(), |leaf| {
                let Some(live) = leaf.live.get_mut(&derivation.trie()) else { return; };
                let descriptor = Arc::make_mut(&mut live.descriptor);
                for (name, artefact) in derivation.artefacts() {
                    if descriptor.object_names().any(|held| held == *name) { continue; }
                    if let Some(key) = artefact.index_sidecar_key().expect("checked sidecar") && artefact.index_failure().is_none() {
                        descriptor.artefacts.retain(|held| held.index_failure().is_none()
                            || held.index_sidecar_key().ok().flatten() != Some(key));
                    }
                    descriptor.artefacts.push(artefact.clone());
                }
            });
        }
        next
    }

    /// CB-1: refuses `RemovedLive` if any name is live; otherwise forgets the lifetimes of `names`.
    pub fn remove(&self, names: &[ObjectName]) -> std::result::Result<Self, CatalogRefusal> {
        if let Some(name) = names.iter().find(|name| self.live_file(name).is_some()) {
            return Err(CatalogRefusal(Decision::RemovedLive(*name)));
        }
        let mut next = self.clone();
        for name in names { next.edit_leaf_of(name, |leaf| { leaf.life.remove(name); }); }
        Ok(next)
    }

    pub fn retire(&self, retirement: TableRetirement) -> Self {
        if self.retired.is_some() { return self.clone(); }
        let mut next = self.clone();
        for (prefix, leaf) in &self.leaves {
            let updated = Arc::make_mut(next.leaves.get_mut(prefix).expect("source leaf"));
            updated.live.clear();
            for (name, life) in &leaf.life {
                if life.removed.is_none() {
                    updated.life.get_mut(name).expect("source file lifetime").removed = Some(retirement.at);
                }
            }
        }
        next.retired = Some(retirement);
        next
    }

    fn edit_leaf_of(&mut self, name: &ObjectName, edit: impl FnOnce(&mut Leaf)) {
        let Some(prefix) = self.leaves.iter().find(|(_, leaf)| leaf.life.contains_key(name) || leaf.live.contains_key(name))
            .map(|(prefix, _)| prefix.clone()) else { return; };
        let leaf = self.leaves.get_mut(&prefix).expect("located leaf");
        edit(Arc::make_mut(leaf));
        if leaf.is_empty() { self.leaves.remove(&prefix); }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::coord::SpaceId;

    use super::*;

    const PRODUCER: SpaceId = SpaceId([7; 32]);
    fn name(seq: u64) -> ObjectName { ObjectName { space: rtdb_value::object::ObjectSpace::from_bytes([7; 32]), seq } }
    fn object(seq: u64) -> ObjectRef { ObjectRef { name: name(seq), digest: [seq as u8; 32] } }
    /// The record publishing `p`, each of whose outputs is a level-0 file.
    fn record(p: Publication) -> PublishRecord {
        let outputs = p.outputs.iter().map(|output| publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_format::table_keys::TrieKey::l0(rtdb_value::coord::Version(output.name.seq)).unwrap().to_string()),
            ..Default::default()
        }).collect();
        PublishRecord::new(&p, outputs).unwrap()
    }
    const TABLE: u32 = 1;
    fn flush(lo: u64, hi: u64, out: u64) -> Publication {
        Publication { table_oid: TABLE, base: Lsn(hi), inputs: vec![], tail: Some((Version(lo), Version(hi))), outputs: vec![object(out)],
            drop_markers_below: None, absorbs_erase: None, horizon: None }
    }
    fn compact(base: u64, inputs: &[u64], out: u64) -> Publication {
        Publication { table_oid: TABLE, base: Lsn(base), inputs: inputs.iter().map(|seq| name(*seq)).collect(), tail: None,
            outputs: vec![object(out)], drop_markers_below: None, absorbs_erase: None, horizon: None }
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
        let removed = compacted.remove(&[name(1), name(2)]).unwrap();
        assert_eq!(removed.retiring(), 0);
        assert_eq!(removed.decide(Version(11), PRODUCER, &record(compact(9, &[1, 2], 3))), Decision::InputNotLive(name(1)),
            "a re-applied publication whose receipt names are removed refuses without change (CB-2)");
        assert_eq!(removed.decide(Version(11), PRODUCER, &record(compact(10, &[3], 1))), Decision::Applied,
            "a removed name is forgotten: its freshness rests on the writer's create-only naming (FreshOutputs)");
    }

    #[test]
    fn retiring_a_table_closes_only_its_open_file_lifetimes() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, PRODUCER, &record(compact(6, &[1], 2))).unwrap();
        let retired = catalog.retire(TableRetirement { at: Version(9), as_of: Timestamp(0) });
        assert_eq!(retired.live_files().count(), 0);
        assert_eq!(retired.life_of(&name(1)).unwrap().removed, Some(Version(8)));
        assert_eq!(retired.life_of(&name(2)).unwrap().removed, Some(Version(9)));
        assert_eq!(catalog.life_of(&name(2)).unwrap().removed, None);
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
    fn re_admission_makes_a_merged_shard_s_files_this_catalog_s_own() {
        let giver = TableCat::default().publish(Version(6), GIVER, GIVER, &record(flush(0, 5, 1))).unwrap();
        let mut home = TableCat::default();
        home.last_erase = Some(Version(8));
        let inherited = TableCat { leaves: giver.leaves.clone(), ..home.clone() };
        assert_eq!(inherited.life_of(&name(1)).unwrap().admitted_in(PRODUCER), Version(0), "another catalog's file is inherited");
        assert_eq!(inherited.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "an inherited file is tainted by an erase of this catalog that holds none of its rows");

        let merged = home.readmit(Version(10), PRODUCER, &giver, GIVER).unwrap();
        let life = merged.life_of(&name(1)).unwrap();
        assert_eq!((life.producer, life.admitted_in(PRODUCER), life.first), (PRODUCER, Version(10), giver.life_of(&name(1)).unwrap().first));
        assert_eq!(merged.live_file(&name(1)), giver.live_file(&name(1)));
        assert_eq!((merged.flushed, merged.last_erase), (home.flushed, Some(Version(8))), "this catalog's scalars stay its own");
        assert_eq!(merged.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::Applied);
        assert_eq!(merged.readmit(Version(11), PRODUCER, &giver, GIVER), Err(CatalogRefusal(Decision::AlreadyApplied)));
        assert_eq!(home.readmit(Version(10), PRODUCER, &TableCat::default(), GIVER), Err(CatalogRefusal(Decision::Empty)));
    }

    #[test]
    fn a_re_admitted_file_keeps_its_segment_unit_filter() {
        // SHARD-v2 R53: a merge re-admits the giver's files by reference, so a file's no-false-negative unit filter
        // travels with its descriptor; an absent filter stays absent (unknown membership).
        let filter = crate::catalog::SegmentUnits::default().finish().unwrap().filter;
        let filtered = |seq: u64| {
            let p = flush(0, 5, seq);
            let outputs = p.outputs.iter().map(|output| publication::File {
                data: Some(publication::PhysicalObject { sealed: None,
                    name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), version: None,
                }),
                trie_key: Some(rtdb_format::table_keys::TrieKey::l0(rtdb_value::coord::Version(output.name.seq)).unwrap().to_string()),
                unit_filter: Some(filter.clone()),
                ..Default::default()
            }).collect();
            PublishRecord::new(&p, outputs).unwrap()
        };
        let giver = TableCat::default().publish(Version(6), GIVER, GIVER, &filtered(1)).unwrap();
        let merged = TableCat::default().readmit(Version(10), PRODUCER, &giver, GIVER).unwrap();
        assert_eq!(merged.live_entry(&name(1)).unwrap().descriptor().unit_filter, Some(filter), "the re-admitted descriptor is the giver's");
        let unfiltered = TableCat::default().publish(Version(6), GIVER, GIVER, &record(flush(0, 5, 2))).unwrap();
        let merged = TableCat::default().readmit(Version(10), PRODUCER, &unfiltered, GIVER).unwrap();
        assert_eq!(merged.live_entry(&name(2)).unwrap().descriptor().unit_filter, None);
    }

    #[test]
    fn a_file_an_erase_of_the_giver_still_taints_stays_tainted_after_re_admission() {
        let mut giver = TableCat::default().publish(Version(6), GIVER, GIVER, &record(flush(0, 5, 1))).unwrap();
        giver.last_erase = Some(Version(7));
        let merged = TableCat::default().readmit(Version(10), PRODUCER, &giver, GIVER).unwrap();
        assert_eq!(merged.life_of(&name(1)).unwrap().admitted_in(PRODUCER), Version(0));
        assert_eq!(merged.last_erase, Some(Version(7)), "the giver's erase joins this catalog's");
        assert_eq!(merged.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::TaintedInput { name: name(1), erase: Version(7) });
        let witnessed = Publication { absorbs_erase: Some(Version(7)), ..compact(11, &[1], 2) };
        assert_eq!(merged.decide(Version(12), PRODUCER, &record(witnessed)), Decision::Applied);

        let retired = TableCat::default().retire(TableRetirement { at: Version(9), as_of: Timestamp(0) });
        assert_eq!(retired.readmit(Version(10), PRODUCER, &giver, GIVER), Err(CatalogRefusal(Decision::TableRetired)));
        let clashing = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, PRODUCER, &record(compact(7, &[1], 2))).unwrap();
        assert_eq!(clashing.readmit(Version(10), PRODUCER, &giver, GIVER), Err(CatalogRefusal(Decision::OutputNotFresh(name(1)))),
            "a name this catalog already holds is never re-admitted over");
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
        catalog.edit_leaf_of(&name(1), |leaf| {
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
            metadata: Some(rtdb_format::trie::proto::ArtefactRecord { kind: Some("spatial".into()), definition_ordinal: Some(16_390 + trie as u32), encoding: Some("f3".into()),
                definition_version: Some(version), ..Default::default() }),
            planned: None,
        }
    }
    fn derive(base: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        crate::catalog::derived_publication(TABLE, Version(base),
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
    }
    fn artefacts_of(cat: &TableCat, trie: u64) -> Vec<ObjectName> {
        cat.live_entry(&name(trie)).unwrap().descriptor().artefacts.iter()
            .map(|artefact| artefact.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap()).collect()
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

        let second = extended.publish(Version(10), PRODUCER, PRODUCER, &derive(9, &[(1, derived(1, 51, 1))])).unwrap();
        assert_eq!(artefacts_of(&second, 1), vec![name(50), name(51)], "two files of one definition version are told apart by name");
        let merge = crate::catalog::derived_retirement(TABLE, Version(10),
            vec![crate::catalog::Retirement::File(name(50)), crate::catalog::Retirement::File(name(51))],
            vec![(name(1), vec![derived(1, 52, 1)])]).unwrap();
        assert_eq!(second.decide(Version(11), PRODUCER, &merge), Decision::Applied);
        let merged = second.publish(Version(11), PRODUCER, PRODUCER, &merge).unwrap();
        assert_eq!(artefacts_of(&merged, 1), vec![name(52)], "a merge retires its inputs and adds its output in one step");
        assert_eq!(merged.decide(Version(12), PRODUCER, &merge), Decision::AlreadyApplied);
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
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(8, &[(1, derived(1, 50, 1)), (2, derived(2, 50, 1))])), Decision::Applied,
            "a group artefact is one object recorded on each trie it covers");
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

    fn shared(seq: u64, version: i64) -> publication::DerivedFile {
        let mut file = derived(0, seq, version);
        file.metadata.as_mut().unwrap().definition_ordinal = Some(16_390);
        file
    }
    fn retirement(version: u64) -> crate::catalog::Retirement {
        crate::catalog::Retirement::Version { kind: "spatial".into(), definition: rtdb_format::table_keys::ArtefactId::new(16_390, "f3"), version }
    }
    fn retire(base: u64, version: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        crate::catalog::derived_retirement(TABLE, Version(base), vec![retirement(version)],
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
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
        let retired = catalog.retire(TableRetirement { at: Version(11), as_of: Timestamp(0) });
        assert_eq!(retired.decide(Version(12), PRODUCER, &retirement), Decision::TableRetired);
    }

    #[test]
    fn a_retirement_with_derivations_replaces_one_version_with_the_next_in_one_step() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, PRODUCER, &derive(6, &[(1, shared(50, 1))])).unwrap();
        let replacement = retire(7, 1, &[(1, shared(51, 2))]);
        let replaced = catalog.publish(Version(8), PRODUCER, PRODUCER, &replacement).unwrap();
        assert_eq!(artefacts_of(&replaced, 1), vec![name(51)]);
        assert_eq!(replaced.decide(Version(9), PRODUCER, &replacement), Decision::AlreadyApplied);
        assert!(crate::catalog::derived_retirement(TABLE, Version(7), vec![retirement(2)], vec![(name(1), vec![shared(51, 2)])]).is_err(),
            "a publication does not add a file of a version it retires");
    }
}

#[cfg(test)]
mod fork_edge_tests {
    use super::*;

    #[test]
    fn fork_edge_serde_bytes_are_unchanged() {
        let edge = ForkEdge { predecessor: SpaceId([1; 32]), through: Version(2), evidence: [3; 32] };
        let mut golden = b"\xa3\x6bpredecessor\x98\x20".to_vec();
        golden.extend([1; 32]);
        golden.extend_from_slice(b"\x67through\x02\x68evidence\x98\x20");
        golden.extend([3; 32]);
        let mut bytes = Vec::new();
        ciborium::into_writer(&edge, &mut bytes).unwrap();
        assert_eq!(bytes, golden);
        assert_eq!(ciborium::from_reader::<ForkEdge, _>(golden.as_slice()).unwrap(), edge);
    }
}
