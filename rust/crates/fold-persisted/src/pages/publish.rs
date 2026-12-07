//! The bounded catalog fold (3-storage-engine §2.8): per table, the live files, the lifetime of every file not yet
//! `Removed`, and scalars in place of the applied-publication and erasure lists.

use std::sync::Arc;

use imbl::OrdMap;
use rtdb_format::{PublishRecord, log::proto::publication};
use crate::table_catalog::Decision;
use rtdb_format::trie::{FileClass, FileMeta};
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}}, rtdb_budget::kernel::{DatabaseId, ObjectName}};

use rtdb_fold_core::publish_step::{attaches_tail, can_close_below, covers_cut, erase_since_plan, erase_witness_covers_input, exclusion_backed_by_plan, input_available, output_excludes_revoked_group, revocation_carried, revocation_witness_covers_input};
use super::Revocation;

/// When a file was admitted, the lowest position of the rows it may hold, the database id whose catalog admitted it,
/// and, once an applied publication consumed it, when it stopped being live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Life {
    /// A position in the producer's log; a reader compares it only as [`Life::admitted_in`] its own.
    pub(super) admitted: Version,
    pub removed: Option<Version>,
    pub first: Version,
    /// A catalog that reads a file another database id admitted has inherited it.
    pub producer: DatabaseId,
    /// For a file whose publication carried an input's revocation taint: that input's revocation position, which a
    /// revocation judges the file by in place of its admission.
    pub(super) carried: Option<Version>,
}

impl Life {
    /// The position the file was admitted at in `own`'s log. An inherited file's admission is a position in an
    /// ancestor's log, which can lie above where `own`'s began, though the file was live from its start.
    pub fn admitted_in(&self, own: DatabaseId) -> Version { if self.producer == own { self.admitted } else { Version(0) } }

    /// The position a custody revocation judges the file by in `own`'s log: its admission, or the position of the
    /// input whose revocation taint its publication carried.
    pub fn revocation_admitted_in(&self, own: DatabaseId) -> Version {
        if self.producer == own { self.carried.unwrap_or(self.admitted) } else { Version(0) }
    }
}

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        Ok(Self { meta: rtdb_format::file_meta(&descriptor)?, descriptor: Arc::new(descriptor) })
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

/// `TableCat := { live, life, flushed, last_write, last_erase, revocations, floor, retired }`, with `live` and `life`
/// partitioned into leaves by IID partition prefix.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCat {
    pub leaves: OrdMap<Vec<u8>, Arc<Leaf>>,
    pub flushed: Version,
    pub last_write: Version,
    pub last_erase: Option<Version>,
    /// The custody revocations that still taint a live file, oldest first.
    pub revocations: Vec<Revocation>,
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
    /// Taints, in every table, the files a custody revocation reaches; only [`Revocation::of`] builds one.
    Revoke(Revocation),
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
            Self::Removed(_) | Self::Advance | Self::Floor(_) | Self::DropSketches(_) | Self::Revoke(_) => Vec::new(),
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

    /// The revocation that taints live file `name` in the catalog of `own`, the oldest where several do.
    pub fn revoked_by(&self, name: &ObjectName, own: DatabaseId) -> Option<&Revocation> {
        let (live, life) = (self.live_entry(name)?, self.life_of(name)?);
        self.revocations.iter().find(|revocation| revocation.taints(life.revocation_admitted_in(own), live.descriptor()))
    }

    /// `revocations` less those that taint no live file in the catalog of `own`.
    pub fn outstanding(&self, revocations: &[Revocation], own: DatabaseId) -> Vec<Revocation> {
        revocations.iter().filter(|revocation| self.live_files().any(|live| {
            self.life_of(&live.meta().object.name).is_some_and(|life| revocation.taints(life.revocation_admitted_in(own), live.descriptor()))
        })).copied().collect()
    }

    /// The custody groups the table's live files may hold rows of: the join of their indexes.
    pub fn custody(&self) -> rtdb_format::CustodyIndex {
        self.live_files().fold(rtdb_format::CustodyIndex::none(), |index, file| index.join(rtdb_format::CustodyIndex::of_file(file.descriptor())))
    }

    /// The decision on `record` at `at` in the catalog of `own`: a derived publication's by `decide_derived`, any
    /// other's by `decide_files`.
    pub fn decide(&self, at: Version, own: DatabaseId, record: &PublishRecord) -> Decision {
        if record.is_derived() { self.decide_derived(at, own, record) } else { self.decide_files(at, own, record) }
    }

    /// A derived publication applies iff every trie it extends is still live and none of its new derived files reuses a
    /// name the catalog knows; it is already applied once no live trie records a file of a definition version it retires
    /// and every derived file it adds is recorded on its trie.
    /// One that adds files is refused, as a data file would be, if it was planned before the table's latest erase or adds
    /// to a trie admitted before it without a witness to the erasure it masked. A trie a custody revocation taints is
    /// refused even with an erase witness, since the trie still
    /// holds the revoked group's clear columns.
    fn decide_derived(&self, at: Version, own: DatabaseId, record: &PublishRecord) -> Decision {
        if self.retired.is_some() { return Decision::TableRetired; }
        let mut extended = Vec::with_capacity(record.derivations().len());
        for derivation in record.derivations() {
            match self.live_entry(&derivation.trie()) {
                Some(live) => extended.push((derivation, live)),
                None => return Decision::InputNotLive(derivation.trie()),
            }
        }
        let recorded = |live: &LiveFile, name: ObjectName| live.descriptor.object_names().any(|held| held == name);
        let fresh: Vec<ObjectName> = extended.iter()
            .flat_map(|&(derivation, live)| derivation.artefacts().iter().map(|(name, _)| *name).filter(move |name| !recorded(live, *name)))
            .collect();
        let retiring = record.retirements().iter()
            .any(|retirement| self.live_files().any(|live| live.descriptor.artefacts.iter().any(|file| retirement.matches(file))));
        if fresh.is_empty() && !retiring { return Decision::AlreadyApplied; }
        // `at` is the log position this catalog folds the record at, as the planning cut `base` is (engine audit A39).
        if Lsn(at.0) <= record.publication().base { return Decision::BaseNotBeforePublication; }
        let witness = record.ordered_index_erase();
        if let Some(witness) = witness
            && (at <= witness || self.last_erase.is_none_or(|erase| witness > erase))
        {
            return Decision::InvalidErasureWitness(witness);
        }
        if !fresh.is_empty() && let Some(erase) = self.last_erase {
            if at <= erase || erase_since_plan(record.publication().base.0, erase.0, at.0, None) {
                return Decision::ErasedSincePlan(erase);
            }
            let adds = |derivation: &rtdb_format::Derivation, live: &LiveFile| derivation.artefacts().iter().any(|(name, _)| !recorded(live, *name));
            if let Some(name) = extended.iter().filter(|&&(derivation, live)| adds(derivation, live)).map(|(derivation, _)| derivation.trie())
                .find(|trie| self.life_of(trie).is_some_and(|life| !erase_witness_covers_input(life.admitted_in(own).0, erase.0, witness.map(|position| position.0))))
            {
                return Decision::TaintedInput { name, erase };
            }
        }
        let adds = |derivation: &rtdb_format::Derivation, live: &LiveFile| derivation.artefacts().iter().any(|(name, _)| !recorded(live, *name));
        if let Some((name, revocation)) = extended.iter().filter(|&&(derivation, live)| adds(derivation, live))
            .find_map(|(derivation, _)| self.revoked_by(&derivation.trie(), own).map(|revocation| (derivation.trie(), revocation.at())))
        {
            return Decision::TaintedInput { name, erase: revocation };
        }
        if let Some(&name) = fresh.iter().find(|&&name| self.life_of(&name).is_some() || self.live_files().any(|live| recorded(live, name))) {
            return Decision::OutputNotFresh(name);
        }
        Decision::Applied
    }

    fn decide_files(&self, at: Version, own: DatabaseId, record: &PublishRecord) -> Decision {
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
        if let Err(refusal) = self.revocation_carry(own, record) { return refusal; }
        if let Some(prune) = p.drop_markers_below {
            if !can_close_below(prune.0, self.floor.0, self.flushed.0) { return Decision::MarkerAboveFloor; }
            if let Some(name) = self.live().filter(|file| !p.inputs.contains(&file.object.name) && self.might_cover_below(file, prune))
                .map(|file| file.object.name).min()
            {
                return Decision::IncompleteBelow(name);
            }
        }
        Decision::Applied
    }

    /// What `record` does with each custody revocation tainting one of its inputs in the catalog of `own`.
    /// It clears one only if planned at or after the revocation with every output's index excluding the group: a
    /// measured list without it, or an index past its bound whose exclusion of it the plan's filter set backs.
    /// It carries one, its outputs judged by the input's revocation position, only if planned at or after the revocation
    /// with a full filter set that leaves the group out, as a plan keeps the newest revocations past the bound.
    /// Any other is refused, as is an output whose index excludes a group the filter set does not name; an accepted
    /// record yields the lowest revocation position it carries.
    fn revocation_carry(&self, own: DatabaseId, record: &PublishRecord) -> std::result::Result<Option<Version>, Decision> {
        let p = record.publication();
        let filtered = record.filtered_custody();
        let full = filtered.len() == rtdb_format::CUSTODY_INDEX_GROUPS;
        let outputs: Vec<rtdb_format::CustodyIndex> = record.wire().outputs.iter().map(rtdb_format::CustodyIndex::of_file).collect();
        if let Some((output, _)) = p.outputs.iter().zip(&outputs).find(|(_, index)| {
            index.excluded().is_some_and(|excluded| !excluded.iter().all(|group| exclusion_backed_by_plan(true, filtered.contains(group))))
        }) {
            return Err(Decision::UnbackedCustodyExclusion(output.name));
        }
        let excluded = |group: &rtdb_format::CustodyGroup| outputs.iter()
            .all(|index| output_excludes_revoked_group(index.listed().is_some(), index.may_hold(group), filtered.contains(group)));
        let mut carried: Option<Version> = None;
        for name in &p.inputs {
            let (Some(live), Some(life)) = (self.live_entry(name), self.life_of(name)) else { continue };
            let position = life.revocation_admitted_in(own);
            for revocation in self.revocations.iter().filter(|revocation| revocation.taints(position, live.descriptor())) {
                let (base, revoked, group) = (p.base.0, revocation.at().0, revocation.group());
                if revocation_witness_covers_input(base, revoked, !excluded(group)) { continue; }
                if !revocation_carried(base, revoked, full, filtered.contains(group)) {
                    return Err(Decision::TaintedInput { name: *name, erase: revocation.at() });
                }
                carried = Some(carried.map_or(position, |lowest| lowest.min(position)));
            }
        }
        Ok(carried)
    }

    /// Applies `record` at `at` in the catalog of `own`, which admits each of its outputs.
    pub fn publish(&self, at: Version, own: DatabaseId, record: &PublishRecord) -> std::result::Result<Self, CatalogRefusal> {
        let p = record.publication();
        match self.decide(at, own, record) {
            Decision::Applied => {}
            other => return Err(CatalogRefusal(other)),
        }
        if record.is_derived() { return Ok(self.derive(record)); }
        let carried = self.revocation_carry(own, record).map_err(CatalogRefusal)?;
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
            leaf.life.insert(file.object.name, Life { admitted: at, removed: None, first, producer: own, carried });
            leaf.live.insert(file.object.name, LiveFile { meta: file.clone(), descriptor: Arc::new(descriptor.clone()) });
        }
        if let Some((_, hi)) = p.tail { next.flushed = hi; }
        next.revocations = next.outstanding(&self.revocations, own);
        Ok(next)
    }

    /// The catalog-only step of a merge (SHARD-v1 §8 step 3, E-FD6): re-admits at `at` every live file of `giver`, this
    /// table in the catalog of the shard `giver_id` merging into this one, with `producer = own` and `first` unchanged.
    /// The producer-relative checks ([`Life::admitted_in`], `erase_witness_covers_input`) then judge each as a file of
    /// this catalog admitted at the merge, not as an inherited one admitted at 0, which every earlier erase of this
    /// catalog would taint though the file holds no row of this shard's places.
    ///
    /// A file an erase of the giver still taints there keeps admission 0 here, so it stays tainted against the later of
    /// the two catalogs' erases until a rewrite witnesses it. A file a custody revocation taints there is judged by
    /// revocation position 0, and the giver's revocations join this catalog's. This catalog's scalars stay its own: the
    /// giver's unflushed tail comes over as `Adopted`, not through these files.
    /// Refuses `AlreadyApplied` when every file is already re-admitted, so a replayed step changes nothing.
    pub fn readmit(&self, at: Version, own: DatabaseId, giver: &TableCat, giver_id: DatabaseId) -> std::result::Result<Self, CatalogRefusal> {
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
            let revoked = giver.revoked_by(&name, giver_id).is_some();
            let leaf = Arc::make_mut(next.leaves.entry(file.meta().part.clone()).or_default());
            leaf.life.insert(name, Life {
                admitted: if erased { Version(0) } else { at }, removed: None, first: life.first, producer: own,
                carried: revoked.then_some(Version(0)),
            });
            leaf.live.insert(name, file.clone());
        }
        next.last_erase = self.last_erase.max(giver.last_erase);
        let mut revocations = self.revocations.clone();
        revocations.extend(giver.revocations.iter().filter(|revocation| !self.revocations.contains(revocation)));
        revocations.sort_by_key(|revocation| revocation.at());
        next.revocations = next.outstanding(&revocations, own);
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
        next.revocations.clear();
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
    use rtdb_budget::kernel::{DatabaseId, ObjectRef, Publication};

    use super::*;

    const PRODUCER: DatabaseId = DatabaseId([7; 32]);
    fn name(seq: u64) -> ObjectName { ObjectName { database_id: DatabaseId([7; 32]), seq } }
    fn object(seq: u64) -> ObjectRef { ObjectRef { name: name(seq), digest: [seq as u8; 32] } }
    /// The record publishing `p`, each of whose outputs is a level-0 file.
    fn record(p: Publication) -> PublishRecord {
        let outputs = p.outputs.iter().map(|output| publication::File {
            data: Some(publication::PhysicalObject { sealed: None,
                name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(1), version: None,
            }),
            trie_key: Some(rtdb_columnar::object_keys::TrieKey::l0(rtdb_value::coord::Version(output.name.seq)).unwrap().to_string()),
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
        let flushed = empty.publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        assert_eq!(flushed.flushed, Version(5));
        assert_eq!(flushed.l0_count(), 1);
        assert_eq!(flushed.decide(Version(7), PRODUCER, &record(flush(0, 5, 1))), Decision::AlreadyApplied);
        assert_eq!(flushed.decide(Version(9), PRODUCER, &record(flush(4, 8, 2))), Decision::TailMismatch);
    }

    #[test]
    fn compaction_retires_its_inputs_and_removed_forgets_only_retired_names() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, &record(flush(5, 7, 2))).unwrap();
        let compacted = catalog.publish(Version(10), PRODUCER, &record(compact(9, &[1, 2], 3))).unwrap();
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
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, &record(compact(6, &[1], 2))).unwrap();
        let retired = catalog.retire(TableRetirement { at: Version(9), as_of: Timestamp(0) });
        assert_eq!(retired.live_files().count(), 0);
        assert_eq!(retired.life_of(&name(1)).unwrap().removed, Some(Version(8)));
        assert_eq!(retired.life_of(&name(2)).unwrap().removed, Some(Version(9)));
        assert_eq!(catalog.life_of(&name(2)).unwrap().removed, None);
    }

    #[test]
    fn an_erase_after_the_plan_refuses_unless_witnessed() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(compact(7, &[1], 2))), Decision::ErasedSincePlan(Version(8)));
        let witnessed = Publication { absorbs_erase: Some(Version(8)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(witnessed)), Decision::Applied);
        let early = Publication { absorbs_erase: Some(Version(9)), ..compact(7, &[1], 2) };
        assert_eq!(catalog.decide(Version(10), PRODUCER, &record(early)), Decision::InvalidErasureWitness(Version(9)));
    }

    #[test]
    fn a_publish_planned_after_erase_cannot_clear_taint_without_its_mask() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let ordinary = compact(9, &[1], 2);
        let stale = Publication { absorbs_erase: Some(Version(7)), ..ordinary.clone() };
        let witnessed = Publication { absorbs_erase: Some(Version(8)), ..ordinary.clone() };
        let refusal = CatalogRefusal(Decision::TaintedInput { name: name(1), erase: Version(8) });
        assert_eq!(catalog.publish(Version(10), PRODUCER, &record(ordinary)), Err(refusal.clone()));
        assert_eq!(catalog.publish(Version(10), PRODUCER, &record(stale)), Err(refusal));
        assert!(catalog.live_file(&name(1)).is_some());
        assert!(catalog.live_file(&name(2)).is_none());

        let next = catalog.publish(Version(10), PRODUCER, &record(witnessed)).unwrap();
        assert_eq!(next.life_of(&name(1)).unwrap().removed, Some(Version(10)));
        assert!(next.live_file(&name(2)).is_some());
    }

    const GIVER: DatabaseId = DatabaseId([9; 32]);

    #[test]
    fn re_admission_makes_a_merged_shard_s_files_this_catalog_s_own() {
        let giver = TableCat::default().publish(Version(6), GIVER, &record(flush(0, 5, 1))).unwrap();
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
    fn a_file_an_erase_of_the_giver_still_taints_stays_tainted_after_re_admission() {
        let mut giver = TableCat::default().publish(Version(6), GIVER, &record(flush(0, 5, 1))).unwrap();
        giver.last_erase = Some(Version(7));
        let merged = TableCat::default().readmit(Version(10), PRODUCER, &giver, GIVER).unwrap();
        assert_eq!(merged.life_of(&name(1)).unwrap().admitted_in(PRODUCER), Version(0));
        assert_eq!(merged.last_erase, Some(Version(7)), "the giver's erase joins this catalog's");
        assert_eq!(merged.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::TaintedInput { name: name(1), erase: Version(7) });
        let witnessed = Publication { absorbs_erase: Some(Version(7)), ..compact(11, &[1], 2) };
        assert_eq!(merged.decide(Version(12), PRODUCER, &record(witnessed)), Decision::Applied);

        let retired = TableCat::default().retire(TableRetirement { at: Version(9), as_of: Timestamp(0) });
        assert_eq!(retired.readmit(Version(10), PRODUCER, &giver, GIVER), Err(CatalogRefusal(Decision::TableRetired)));
        let clashing = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, &record(compact(7, &[1], 2))).unwrap();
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
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, &record(flush(5, 6, 3))).unwrap();
        catalog.last_erase = Some(Version(8));
        for (kind, publication) in every_kind(7) {
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(publication)), Decision::ErasedSincePlan(Version(8)), "{kind}");
        }
    }

    #[test]
    fn every_job_kind_planned_after_the_erase_over_a_file_admitted_before_it_is_refused_without_the_witness() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, &record(flush(5, 6, 3))).unwrap();
        catalog.last_erase = Some(Version(8));
        for (kind, publication) in every_kind(9) {
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(publication.clone())), Decision::TaintedInput { name: name(1), erase: Version(8) }, "{kind}");
            let witnessed = Publication { absorbs_erase: Some(Version(8)), ..publication };
            assert_eq!(catalog.decide(Version(10), PRODUCER, &record(witnessed)), Decision::Applied, "{kind} that applied the erase's mask");
        }
    }

    #[test]
    fn a_replacement_input_must_have_been_live_at_the_planning_cut() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let too_early = record(compact(5, &[1], 2));
        assert_eq!(catalog.decide(Version(7), PRODUCER, &too_early), Decision::InputNotLive(name(1)));
        assert_eq!(catalog.decide(Version(7), PRODUCER, &record(compact(6, &[1], 2))), Decision::Applied);
    }

    #[test]
    fn a_stale_live_entry_cannot_overrule_its_recorded_removal() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.edit_leaf_of(&name(1), |leaf| {
            leaf.life.get_mut(&name(1)).unwrap().removed = Some(Version(7));
        });
        let replacement = record(compact(7, &[1], 2));
        assert!(catalog.live_file(&name(1)).is_some());
        assert_eq!(catalog.publish(Version(8), PRODUCER, &replacement),
            Err(CatalogRefusal(Decision::InputNotLive(name(1)))));
        assert_eq!(catalog.publish(Version(7), PRODUCER, &record(compact(6, &[1], 2))),
            Err(CatalogRefusal(Decision::InputNotLive(name(1)))));
    }

    #[test]
    fn a_publication_requires_a_position_after_the_catalog_erase() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let before_erase = record(compact(6, &[1], 2));
        assert_eq!(catalog.publish(Version(7), PRODUCER, &before_erase),
            Err(CatalogRefusal(Decision::ErasedSincePlan(Version(8)))));
        assert_eq!(catalog.publish(Version(8), PRODUCER, &before_erase),
            Err(CatalogRefusal(Decision::ErasedSincePlan(Version(8)))));
    }

    fn derived(trie: u64, seq: u64, version: i64) -> publication::DerivedFile {
        publication::DerivedFile {
            object: Some(publication::PhysicalObject { sealed: None, name: Some(name(seq).into()), sha256: Some(vec![1; 32]), length: Some(4), version: None }),
            metadata: Some(rtdb_format::log::proto::ArtefactRecord { kind: Some("spatial".into()), definition_ordinal: Some(16_390 + trie as u32), encoding: Some("f3".into()),
                definition_version: Some(version), ..Default::default() }),
            planned: None,
        }
    }
    fn derive(base: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        rtdb_format::derived_publication(TABLE, Version(base),
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
    }
    fn artefacts_of(cat: &TableCat, trie: u64) -> Vec<ObjectName> {
        cat.live_entry(&name(trie)).unwrap().descriptor().artefacts.iter()
            .map(|artefact| artefact.object.as_ref().unwrap().name.clone().unwrap().try_into().unwrap()).collect()
    }

    #[test]
    fn a_derived_publication_records_its_files_on_the_live_trie_and_a_replay_is_already_applied() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let publication = derive(6, &[(1, derived(1, 50, 1))]);
        let extended = catalog.publish(Version(8), PRODUCER, &publication).unwrap();
        assert_eq!(artefacts_of(&extended, 1), vec![name(50)]);
        assert_eq!(extended.live_file(&name(1)), catalog.live_file(&name(1)), "the trie's objects and class are unchanged");
        assert_eq!(extended.life_of(&name(1)), catalog.life_of(&name(1)));
        assert_eq!(extended.flushed, catalog.flushed);
        assert_eq!(extended.decide(Version(9), PRODUCER, &publication), Decision::AlreadyApplied);

        let second = extended.publish(Version(10), PRODUCER, &derive(9, &[(1, derived(1, 51, 1))])).unwrap();
        assert_eq!(artefacts_of(&second, 1), vec![name(50), name(51)], "two files of one definition version are told apart by name");
        let merge = rtdb_format::derived_retirement(TABLE, Version(10),
            vec![rtdb_format::Retirement::File(name(50)), rtdb_format::Retirement::File(name(51))],
            vec![(name(1), vec![derived(1, 52, 1)])]).unwrap();
        assert_eq!(second.decide(Version(11), PRODUCER, &merge), Decision::Applied);
        let merged = second.publish(Version(11), PRODUCER, &merge).unwrap();
        assert_eq!(artefacts_of(&merged, 1), vec![name(52)], "a merge retires its inputs and adds its output in one step");
        assert_eq!(merged.decide(Version(12), PRODUCER, &merge), Decision::AlreadyApplied);
    }

    #[test]
    fn a_derived_publication_refuses_a_compacted_trie_a_reused_name_or_a_future_base() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, &record(flush(5, 7, 2))).unwrap();
        let compacted = catalog.publish(Version(10), PRODUCER, &record(compact(9, &[1, 2], 3))).unwrap();
        assert_eq!(compacted.decide(Version(11), PRODUCER, &derive(8, &[(1, derived(1, 50, 1))])), Decision::InputNotLive(name(1)),
            "the builder retries on the compaction's output");
        assert_eq!(compacted.decide(Version(11), PRODUCER, &derive(10, &[(3, derived(3, 2, 1))])), Decision::OutputNotFresh(name(2)),
            "a name with a lifetime is not fresh");
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(8, &[(1, derived(1, 2, 1))])), Decision::OutputNotFresh(name(2)),
            "a live trie's data object is not fresh");
        let extended = catalog.publish(Version(9), PRODUCER, &derive(8, &[(1, derived(1, 50, 1))])).unwrap();
        assert_eq!(extended.decide(Version(10), PRODUCER, &derive(9, &[(2, derived(2, 50, 1))])), Decision::OutputNotFresh(name(50)),
            "another trie's derived file is not fresh");
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(9, &[(1, derived(1, 50, 1))])), Decision::BaseNotBeforePublication);
        assert_eq!(catalog.decide(Version(9), PRODUCER, &derive(8, &[(1, derived(1, 50, 1)), (2, derived(2, 50, 1))])), Decision::Applied,
            "a group artefact is one object recorded on each trie it covers");
    }

    #[test]
    fn an_ordered_index_can_publish_over_a_patched_trie_with_the_current_erase_witness() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        let mut pack = derived(1, 50, 1);
        pack.metadata.as_mut().unwrap().kind = Some(rtdb_columnar::object_keys::ORDERED_INDEX_ARTEFACT_KIND.into());
        let build = derive(9, &[(1, pack)]);
        let witnessed = |erase| {
            let mut wire = rtdb_format::log::proto::Publication::from(&build);
            wire.ordered_index_erase = Some(erase);
            PublishRecord::try_from(wire).unwrap()
        };
        assert_eq!(catalog.decide(Version(10), PRODUCER, &build), Decision::TaintedInput { name: name(1), erase: Version(8) });
        assert_eq!(catalog.decide(Version(10), PRODUCER, &witnessed(7)), Decision::TaintedInput { name: name(1), erase: Version(8) });
        assert_eq!(catalog.decide(Version(10), PRODUCER, &witnessed(9)), Decision::InvalidErasureWitness(Version(9)));

        let rebuilt = catalog.publish(Version(10), PRODUCER, &witnessed(8)).unwrap();
        assert_eq!(artefacts_of(&rebuilt, 1), [name(50)]);
        catalog.last_erase = Some(Version(10));
        assert_eq!(catalog.decide(Version(11), PRODUCER, &witnessed(8)), Decision::ErasedSincePlan(Version(10)));
    }

    #[test]
    fn a_derived_publication_over_data_from_before_the_latest_erase_is_refused() {
        let mut catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap();
        catalog.last_erase = Some(Version(8));
        assert_eq!(catalog.decide(Version(10), PRODUCER, &derive(7, &[(1, derived(1, 50, 1))])), Decision::ErasedSincePlan(Version(8)),
            "planned before the erase");
        assert_eq!(catalog.decide(Version(10), PRODUCER, &derive(9, &[(1, derived(1, 50, 1))])), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "planned after it, over a trie admitted before it");
        let rewritten = catalog.publish(Version(10), PRODUCER, &record(Publication { absorbs_erase: Some(Version(8)), ..compact(9, &[1], 2) })).unwrap();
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
    fn retirement(version: u64) -> rtdb_format::Retirement {
        rtdb_format::Retirement::Version { kind: "spatial".into(), definition: rtdb_columnar::object_keys::ArtefactId::new(16_390, "f3"), version }
    }
    fn retire(base: u64, version: u64, extends: &[(u64, publication::DerivedFile)]) -> PublishRecord {
        rtdb_format::derived_retirement(TABLE, Version(base), vec![retirement(version)],
            extends.iter().map(|(trie, artefact)| (name(*trie), vec![artefact.clone()])).collect()).unwrap()
    }

    #[test]
    fn a_retirement_drops_its_definition_versions_files_from_every_live_trie_and_a_replay_is_already_applied() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(8), PRODUCER, &record(flush(5, 7, 2))).unwrap()
            .publish(Version(9), PRODUCER, &derive(8, &[(1, shared(50, 1)), (2, shared(51, 1))])).unwrap()
            .publish(Version(10), PRODUCER, &derive(9, &[(1, derived(1, 52, 1))])).unwrap();
        let retirement = retire(10, 1, &[]);
        assert_eq!(catalog.decide(Version(11), PRODUCER, &retirement), Decision::Applied);
        let retired = catalog.publish(Version(11), PRODUCER, &retirement).unwrap();
        assert_eq!(artefacts_of(&retired, 1), vec![name(52)], "another definition's file stays");
        assert_eq!(artefacts_of(&retired, 2), Vec::<ObjectName>::new());
        assert_eq!(retired.live_file(&name(1)), catalog.live_file(&name(1)), "the trie's objects and class are unchanged");
        assert_eq!(retired.decide(Version(12), PRODUCER, &retirement), Decision::AlreadyApplied);
        assert_eq!(TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap().decide(Version(7), PRODUCER, &retire(6, 1, &[])),
            Decision::AlreadyApplied, "a version no trie records is already retired");
        let retired = catalog.retire(TableRetirement { at: Version(11), as_of: Timestamp(0) });
        assert_eq!(retired.decide(Version(12), PRODUCER, &retirement), Decision::TableRetired);
    }

    #[test]
    fn a_retirement_with_derivations_replaces_one_version_with_the_next_in_one_step() {
        let catalog = TableCat::default().publish(Version(6), PRODUCER, &record(flush(0, 5, 1))).unwrap()
            .publish(Version(7), PRODUCER, &derive(6, &[(1, shared(50, 1))])).unwrap();
        let replacement = retire(7, 1, &[(1, shared(51, 2))]);
        let replaced = catalog.publish(Version(8), PRODUCER, &replacement).unwrap();
        assert_eq!(artefacts_of(&replaced, 1), vec![name(51)]);
        assert_eq!(replaced.decide(Version(9), PRODUCER, &replacement), Decision::AlreadyApplied);
        assert!(rtdb_format::derived_retirement(TABLE, Version(7), vec![retirement(2)], vec![(name(1), vec![shared(51, 2)])]).is_err(),
            "a publication does not add a file of a version it retires");
    }
}
