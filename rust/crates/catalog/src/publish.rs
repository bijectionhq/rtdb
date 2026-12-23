//! The bounded catalog fold (3-storage-engine §2.8): per table, the live files, the lifetime of every file not yet
//! `Removed`, and scalars in place of the applied-publication and erasure lists.

use std::{collections::BTreeMap, sync::Arc};

use imbl::OrdMap;
use crate::{PublishRecord, proto::publication};
use crate::{Decision, account::{Grants, agrees}};
use rtdb_format::trie::{FileClass, FileMeta};
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, coord::{Lsn, Version}}, rtdb_value::object::{ObjectName, ObjectRef}, rtdb_value::coord::SpaceId, rtdb_value::hash::Digest};
use rtdb_domain::cell::{CellMask, CellRange};

use rtdb_fold_core::publish::{attaches_tail, can_close_below, covers_cut, erase_since_plan, erase_witness_covers_input, input_available};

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
    /// The version below which the publication closes the table's markers.
    pub drop_markers_below: Option<Version>,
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
    /// The position the file was admitted at in `own`'s log. An inherited file's admission is a position in an
    /// ancestor's log, which can lie above where `own`'s began, though the file was live from its start.
    pub fn admitted_in(&self, own: SpaceId) -> Version { if self.producer == own { self.admitted } else { Version(0) } }

    /// The position that the caps `own` inherited are compared with for `file`, whose life this is.
    pub fn capped_at(&self, own: SpaceId, file: &LiveFile) -> Version { if self.producer == own { self.admitted } else { file.through() } }
}

/// The owned-cells mask of a live file (SHARD-v2 R60 P1 §5): the cells of the file's span whose rows this catalog is
/// authoritative for, and the version it last changed at. A file is masked where a composition admitted it at
/// fewer cells than its span; every read, index lookup and compaction input then drops its rows outside `owned`. A file
/// with no mask reads its whole span, and so does a stored one whose `owned` is `None`, which keeps its `mask_at` for the
/// publications planned before (`InputMaskChanged`). Kept only for live files, in a leaf's mask page, never in its
/// lifetime; a never-placed database holds none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedCells {
    /// The cells of the file's span it is read at; `None` for all of them.
    pub owned: Option<CellMask>,
    /// The version of the composition that last changed the mask.
    pub mask_at: Version,
}

/// The cells a file of the trie partition `part` may hold rows of: the cells whose iids start with the partition's base-4
/// digits (two bits each), so a level-0 file, of the empty partition, spans every cell, and a partition deeper than a cell's
/// 64 bits lies within one cell.
#[allow(clippy::expect_used, reason = "At most 32 base-4 digits leave a span of at least one cell, and it ends at or below the last cell.")]
pub fn file_span(part: &[u8]) -> CellRange {
    let depth = part.len().min(32);
    let start = part.iter().take(depth).enumerate().fold(0u128, |cell, (depth, digit)| cell | (u128::from(*digit & 3) << (62 - 2 * depth)));
    let width = 1u128 << (64 - 2 * depth);
    CellRange::wide(start, start + width).expect("a partition's span is a nonempty range of cells")
}

/// The cells of `span` a file with mask `owned` is read at.
pub fn owned_cells(owned: Option<&OwnedCells>, span: &CellRange) -> CellMask {
    owned.and_then(|owned| owned.owned.as_ref()).map_or_else(|| CellMask::of([*span]), |mask| mask.within(span))
}

/// `cells` as the mask of a file of `span`: `None` where they cover the span, the cells within it otherwise.
fn normalized(cells: CellMask, span: &CellRange) -> Option<CellMask> {
    let within = cells.within(span);
    (!within.covers(span)).then_some(within)
}

/// A live file: the descriptor it was published with, and the catalog's view of it, projected from that descriptor.
#[derive(Clone, Debug, PartialEq)]
pub struct LiveFile {
    meta: FileMeta,
    through: Version,
    descriptor: Arc<publication::File>,
}

impl LiveFile {
    pub fn new(descriptor: publication::File) -> Result<Self> {
        let (meta, through) = super::publish_record::file_identity(&descriptor)?;
        Ok(Self { meta, through, descriptor: Arc::new(descriptor) })
    }
    pub fn meta(&self) -> &FileMeta { &self.meta }
    pub fn through(&self) -> Version { self.through }
    pub fn descriptor(&self) -> &Arc<publication::File> { &self.descriptor }
}

/// The `live` and `life` entries of one IID partition prefix of a table: the unit a catalog leaf page holds, and the
/// masks of its masked live files, which the leaf's mask page holds (SHARD-v2 R60 P1 §5).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leaf {
    pub live: OrdMap<ObjectName, LiveFile>,
    pub life: OrdMap<ObjectName, Life>,
    /// The mask of each live file a merge's composition masked; never a file that is not live.
    pub masks: OrdMap<ObjectName, OwnedCells>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableRetirement {
    pub at: Version,
    pub as_of: Timestamp,
}

impl Leaf {
    pub fn is_empty(&self) -> bool { self.live.is_empty() && self.life.is_empty() }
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
            if leaf.masks.keys().any(|name| !leaf.live.contains_key(name)) {
                return Err(rtdb_value::error::Anomaly::from_code(crate::errors::INVALID_TABLE_CATALOG,
                    "A file mask requires a live file in the same partition"));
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
        if self.by_name.get(&name).is_some_and(|previous| *previous != prefix) {
            self.edit(&name, |leaf| {
                leaf.life.remove(&name);
                leaf.live.remove(&name);
                leaf.masks.remove(&name);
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
        if !leaf.life.contains_key(name) {
            if leaf.is_empty() { self.by_prefix.remove(prefix); }
            self.by_name.remove(name);
        }
    }
}

/// `TableCat := { live, life, flushed, last_erase, floor, retired }`, with `live` and `life`
/// partitioned into leaves by IID partition prefix.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TableCat {
    pub leaves: TableLeaves,
    pub flushed: Version,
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
            Self::Erase(taint) => vec![taint.table()],
            Self::TableFloor { table, .. } => vec![table],
            Self::Removed(_) | Self::Advance | Self::Floor(_) | Self::DropSketches(_) => Vec::new(),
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
    /// The owned-cells mask of the live file `name`, `None` for a file read whole that no composition ever masked.
    pub fn owned_of(&self, name: &ObjectName) -> Option<&OwnedCells> { self.leaves.of(name)?.masks.get(name) }
    /// How many live files are read at fewer cells than their span: what materialization rewrites, and zero at N = 1.
    pub fn masked_files(&self) -> usize {
        self.leaves.by_prefix.values().map(|leaf| leaf.masks.values().filter(|owned| owned.owned.is_some()).count()).sum()
    }
    pub fn l0_count(&self) -> u32 {
        self.live().filter(|file| file.class == FileClass::L0).count().try_into().unwrap_or(u32::MAX)
    }

    fn might_cover_below(&self, file: &FileMeta, bound: Version) -> bool {
        self.life_of(&file.object.name).is_some_and(|life| life.first <= bound)
    }
    /// Files consumed by a publication but not yet `Removed`: the second term of CB-4's bound.
    pub fn retiring(&self) -> usize { self.life().filter(|(_, life)| life.removed.is_some()).count() }

    /// The decision on `record` at `at` in the catalog of `own`: a derived publication's by
    /// `decide_derived`, any other's by `decide_files`.
    pub fn decide(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        if record.is_derived() { self.decide_derived(at, own, record) } else { self.decide_files(at, own, record) }
    }

    /// The refusal of a publication planned at `base` that reads an input whose mask changed after `base`, narrowed or
    /// widened: an output would carry rows the catalog no longer reads, or miss rows it now does. A flush has no input.
    fn mask_refusal(&self, base: Lsn, inputs: &[ObjectName]) -> Option<Decision> {
        inputs.iter().find(|input| self.owned_of(input).is_some_and(|owned| owned.mask_at.0 > base.0))
            .map(|input| Decision::InputMaskChanged(*input))
    }

    fn invalid_witness(&self, at: Version, p: &Publication) -> Option<Decision> {
        let witness = p.absorbs_erase?;
        (at <= witness || self.last_erase.is_none_or(|erase| witness > erase))
            .then_some(Decision::InvalidErasureWitness(witness))
    }

    /// A derived publication applies iff every trie it extends is still live and none of its new derived files reuses a
    /// name the catalog knows; it is already applied once no live trie records a file it retires and every derived file
    /// it adds is already held on its trie (either by object name or by an unretired file covering the same logical slot:
    /// kind, definition ordinal, encoding, definition version, format generation and owner view).
    /// One that adds files is refused, as a data file would be, if it was planned before the table's latest erase or adds
    /// to a trie admitted before it without a witness to the erasure it masked. A witness the table's erases do not name
    /// exactly, or one at or after the record's own position, is refused as invalid.
    fn decide_derived(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        if self.retired.is_some() { return Decision::TableRetired; }
        let p = record.publication();
        let retired = |file: &publication::DerivedFile| record.retirements().iter().any(|retirement| retirement.matches(file));
        // The mask check covers every extended trie. Only tries adding objects must clear the erase gate.
        let mut tries = Vec::with_capacity(record.derivations().len());
        let mut additions = Vec::new();
        let mut names = std::collections::BTreeSet::new();
        for derivation in record.derivations() {
            let trie = derivation.trie();
            let Some(live) = self.live_entry(&trie) else { return Decision::InputNotLive(trie); };
            tries.push(trie);
            let before = names.len();
            if let Some(((identity, generation), backfill)) = derivation.backfill() {
                use publication::index_backfill::Outcome;
                let held = live.descriptor.sections.iter().any(|section| {
                    section.identity.as_deref() == Some(identity.as_slice()) && section.generation == Some(*generation)
                }) || live.descriptor.index_backfills.iter().any(|other| {
                    other.same_section(backfill)
                        && (matches!(other.outcome, Some(Outcome::Runs(_))) || matches!(backfill.outcome, Some(Outcome::Failure(_))))
                });
                if !held { names.extend(derivation.object_names()); }
            } else {
                for (name, file) in derivation.artefacts() {
                    let slot = derived_slot(file);
                    let held = live.descriptor.artefacts.iter().any(|artefact| {
                        artefact.object.as_ref().and_then(super::publish_record::object_name) == Some(*name)
                            || (!retired(artefact) && slot.is_some() && derived_slot(artefact) == slot)
                    });
                    if !held { names.insert(*name); }
                }
            }
            // PublishRecord rejects repeated object names across all derivations.
            if names.len() != before { additions.push(trie); }
        }
        let retiring = !record.retirements().is_empty() && self.live_files().any(|live| record.retirements().iter()
            .any(|retirement| retires(&live.descriptor, retirement)));
        if additions.is_empty() && !retiring { return Decision::AlreadyApplied; }
        // `at` is the log position this catalog folds the record at, as the planning cut `base` is (engine audit A39).
        if at <= p.base_version() { return Decision::BaseNotBeforePublication; }
        if let Some(refusal) = self.mask_refusal(p.base, &tries) { return refusal; }
        if let Some(refusal) = self.invalid_witness(at, p) { return refusal; }
        let witness = p.absorbs_erase;
        if !additions.is_empty() && let Some(erase) = self.last_erase {
            if at <= erase || erase_since_plan(p.base_version(), erase, at, witness) {
                return Decision::ErasedSincePlan(erase);
            }
            if let Some(name) = additions.iter().copied()
                .find(|trie| self.life_of(trie).is_some_and(|life| !erase_witness_covers_input(life.admitted_in(own), erase, witness)))
            {
                return Decision::TaintedInput { name, erase };
            }
        }
        if !names.is_empty() {
            let reused = self.live_files().flat_map(|live| live.descriptor.object_names())
                .filter(|name| names.contains(name))
                .chain(names.iter().copied().filter(|name| self.life_of(name).is_some()))
                .min();
            if let Some(name) = reused { return Decision::OutputNotFresh(name); }
        }
        Decision::Applied
    }

    fn matches_cold_input(&self, name: ObjectName, own: SpaceId, cold: &crate::ColdReplacement) -> bool {
        let (Some(file), Some(life)) = (self.live_entry(&name), self.life_of(&name)) else { return false; };
        if file.meta().class != FileClass::Historical || file.meta().level == 0
            || self.owned_of(&name).is_some_and(|mask| mask.owned.is_some())
            || cold.summary.erase_settled_through != self.last_erase.unwrap_or(Version(0))
        {
            return false;
        }
        let descriptor = file.descriptor().descriptor_body();
        cold.manifest.entries.iter().any(|entry| entry.first == Some(life.first)
            && entry.source.as_ref().is_some_and(|source| source.descriptor == descriptor
                && source.source_catalog == life.source_catalog && source.producer == life.producer
                && source.admitted == life.admitted_in(own)))
    }

    /// A cold manifest's successor changes no live file: it applies iff it was planned before `at` at a root whose frontier
    /// is below `at`, and no erase of the table follows its plan. A sections successor also needs the manifest's erasure
    /// settlement to reach the table's latest erase, so its sections were derived from the rows every reader reads; an
    /// erase settlement must settle through exactly that erase, which no later erase has overtaken
    /// (`spec/erasure.allium` `SettleColdErasure`). Whether the archive holds the predecessor, and so whether it applies or
    /// is already applied, is the ordering head's (`HeadState::check_cold_successor`).
    fn decide_cold_successor(&self, at: Version, p: &Publication, cold: &crate::ColdSuccessor) -> Decision {
        if at <= p.base_version() || cold.frontier >= at.0 { return Decision::BaseNotBeforePublication; }
        match self.last_erase {
            Some(erase) if at <= erase || erase_since_plan(p.base_version(), erase, at, None) => Decision::ErasedSincePlan(erase),
            last_erase => cold_successor_settles(
                last_erase,
                cold.summary.erase_settled_through,
                cold.erase_settlement().map(crate::ColdEraseSettlement::through),
            ),
        }
    }

    fn decide_files(&self, at: Version, own: SpaceId, record: &PublishRecord) -> Decision {
        let p = record.publication();
        if self.retired.is_some() { return Decision::TableRetired; }
        if let Some(cold) = record.cold_successor() { return self.decide_cold_successor(at, p, cold); }
        if !p.outputs.is_empty() && p.outputs.iter().all(|output| self.life_of(&output.name).is_some())
            && p.inputs.iter().all(|input| self.life_of(input).is_some_and(|life| life.removed.is_some()))
        {
            return Decision::AlreadyApplied;
        }
        if p.inputs.is_empty() && p.tail.is_none() { return Decision::Empty; }
        if at <= p.base_version() { return Decision::BaseNotBeforePublication; }
        if let Some(input) = p.inputs.iter().find(|input| {
            let covers_cuts = self.life_of(input).is_some_and(|life| {
                let admitted = life.admitted_in(own);
                covers_cut(admitted, life.removed, p.base_version()) && covers_cut(admitted, life.removed, at)
            });
            !input_available(self.live_file(input).is_some(), covers_cuts)
        }) {
            return Decision::InputNotLive(*input);
        }
        if let Some(refusal) = self.mask_refusal(p.base, &p.inputs) { return refusal; }
        let mut seen = std::collections::BTreeSet::new();
        if let Some(output) = p.outputs.iter().find(|output| self.life_of(&output.name).is_some() || !seen.insert(output.name)) {
            return Decision::OutputNotFresh(output.name);
        }
        if let Some((lo, hi)) = p.tail && !attaches_tail(self.flushed, lo, hi, at) {
            return Decision::TailMismatch;
        }
        if let Some(refusal) = self.invalid_witness(at, p) { return refusal; }
        if let Some(erase) = self.last_erase {
            let witness = p.absorbs_erase;
            if at <= erase || erase_since_plan(p.base_version(), erase, at, witness) {
                return Decision::ErasedSincePlan(erase);
            }
            if let Some(&name) = p.inputs.iter().find(|name| {
                self.life_of(name).is_some_and(|life| !erase_witness_covers_input(life.admitted_in(own), erase, witness))
            }) {
                return Decision::TaintedInput { name, erase };
            }
        }
        if let Some(cold) = record.cold_replacement() {
            if cold.frontier >= at.0 { return Decision::BaseNotBeforePublication; }
            if let Some(name) = p.inputs.iter().find(|name| !self.matches_cold_input(**name, own, cold)) {
                return Decision::InvalidHeldEvidence(*name);
            }
        }
        if let Some(prune) = p.drop_markers_below {
            if !can_close_below(prune, self.floor, self.flushed) { return Decision::MarkerAboveFloor; }
            if let Some(name) = self.live().filter(|file| !p.inputs.contains(&file.object.name) && self.might_cover_below(file, prune))
                .map(|file| file.object.name).min()
            {
                return Decision::IncompleteBelow(name);
            }
        }
        if record.pruning_horizon().is_some()
            && let Some(name) = self.live().map(|file| file.object.name).filter(|name| !p.inputs.contains(name)).min()
        {
            return Decision::HorizonInputMissing(name);
        }
        self.unaccounted(own, record, |_, _| Grants::every()).unwrap_or(Decision::Applied)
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
                cells: self.owned_of(&name).is_some_and(|mask| mask.owned.is_some()),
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
    /// An output carries no mask: a masked input's rows outside its mask were dropped as it was read (SHARD-v2 R60 P1).
    pub fn publish(&self, at: Version, own: SpaceId, source_catalog: SpaceId, record: &PublishRecord) -> std::result::Result<Self, CatalogRefusal> {
        let p = record.publication();
        match self.decide(at, own, record) {
            Decision::Applied => {}
            other => return Err(CatalogRefusal(other)),
        }
        if record.is_derived() { return Ok(self.derive(record)); }
        if record.cold_successor().is_some() { return Ok(self.clone()); }
        let first = p.inputs.iter().filter_map(|input| self.life_of(input)).map(|life| life.first)
            .chain(p.tail.map(|(lo, _)| Version(lo.0.saturating_add(1)))).min().unwrap_or(at);
        // The outputs hold no row below it, and a file that still said so would be rewritten again for ever.
        let first = record.dropped_below().map_or(first, |below| first.max(below));
        let mut next = self.clone();
        for input in &p.inputs {
            next.leaves.edit(input, |leaf| {
                leaf.live.remove(input);
                leaf.masks.remove(input);
                if let Some(life) = leaf.life.get_mut(input) && life.removed.is_none() { life.removed = Some(at); }
            });
        }
        for file in record.files() {
            next.leaves.admit(file.clone(), Life { admitted: at, removed: None, first, producer: own, source_catalog });
        }
        if let Some((_, hi)) = p.tail { next.flushed = hi; }
        Ok(next)
    }

    /// One table of a birth's composition (SHARD-v2 R60 P1 §4, `compose(Birth)`): the child's table out of `listings`, each
    /// a listing's table (home's image or a `P*` owner's root, at the birth's one `u`) with the cells of its share. No row is
    /// copied and no file is rewritten:
    ///
    /// - each live file `f` is read at `owned(f) = ⋃_L (owned_L(f) ∩ share_L ∩ span(f))`: a listing's existing mask is
    ///   honoured, since its rows outside it are another file's; `f` is not admitted where that is empty, and admitted
    ///   whole, with no mask, where it covers `span(f)`;
    /// - a name two listings hold is admitted once, under the lower `admitted` and `first` of the two and the `producer` of
    ///   the listing that admitted it lower, so every file stays a file this child inherited and today's taint rule holds;
    /// - a masked file's `mask_at` is `basis`, the child's first position: every publication the child plans is planned at
    ///   or above it, so none is refused `InputMaskChanged` for a mask it was born with;
    /// - `last_erase` and the history floor are the highest of the listings', and `flushed` too, the listings'
    ///   versions being one line's.
    ///
    /// Removed lifetimes are not carried: the files a listing retired are that listing's database's to collect. A listing
    /// whose table is retired gives nothing.
    pub fn compose_birth(listings: &[(&TableCat, &CellMask)], basis: Version) -> Self {
        let mut next = TableCat::default();
        let mut cells: BTreeMap<ObjectName, CellMask> = BTreeMap::new();
        for (listing, share) in listings.iter().filter(|(listing, _)| listing.retired.is_none()) {
            next.flushed = next.flushed.max(listing.flushed);
            next.floor = next.floor.max(listing.floor);
            next.last_erase = next.last_erase.max(listing.last_erase);
            for file in listing.live_files() {
                let name = file.meta().object.name;
                let Some(life) = listing.life_of(&name).copied() else { continue };
                let span = file_span(&file.meta().part);
                let contributed = owned_cells(listing.owned_of(&name), &span).intersect(share);
                if contributed.is_empty() { continue; }
                if let Some(held) = cells.get_mut(&name) {
                    *held = held.union(&contributed);
                    next.leaves.edit(&name, |leaf| {
                        let Some(kept) = leaf.life.get_mut(&name) else { return };
                        if life.admitted < kept.admitted {
                            kept.admitted = life.admitted;
                            kept.producer = life.producer;
                        }
                        kept.first = kept.first.min(life.first);
                    });
                    continue;
                }
                cells.insert(name, contributed);
                next.leaves.admit(file.clone(), Life { removed: None, ..life });
            }
        }
        for (name, read) in cells {
            let Some(span) = next.live_file(&name).map(|file| file_span(&file.part)) else { continue };
            if let Some(owned) = normalized(read, &span) {
                next.leaves.edit(&name, |leaf| { leaf.masks.insert(name, OwnedCells { owned: Some(owned), mask_at: basis }); });
            }
        }
        next
    }

    /// Drops every derived file each retirement names from every live trie, rewriting only the leaves that held one, then
    /// records each derivation's derived files on the trie it extends when no remaining file already holds its name or
    /// logical slot.
    /// The tries' data and metadata objects, and their lifetimes, are unchanged; a dropped file's object is reachable from
    /// the catalog no longer.
    fn derive(&self, record: &PublishRecord) -> Self {
        let mut next = self.clone();
        let retired = |file: &publication::DerivedFile| record.retirements().iter().any(|retirement| retirement.matches(file));
        let retire_section = |section: &publication::IndexSection| record.retirements().iter().any(|retirement| retirement.matches_section(section));
        let retire_object = |object: &publication::PhysicalObject| record.retirements().iter().any(|retirement| retirement.matches_object(object));
        let retiring = |file: &publication::File| record.retirements().iter().any(|retirement| retires(file, retirement));
        if !record.retirements().is_empty() {
            for (prefix, leaf) in &self.leaves.by_prefix {
                if !leaf.live.values().any(|live| retiring(&live.descriptor)) { continue; }
                let mut updated = Leaf::clone(leaf);
                for (name, entry) in &leaf.live {
                    if retiring(&entry.descriptor) {
                        let mut live = entry.clone();
                        let descriptor = Arc::make_mut(&mut live.descriptor);
                        descriptor.artefacts.retain(|file| !retired(file));
                        descriptor.sections.retain(|section| !retire_section(section));
                        descriptor.index_backfills.retain_mut(|backfill| {
                            use publication::index_backfill::Outcome;
                            match &mut backfill.outcome {
                                Some(Outcome::Runs(runs)) => {
                                    runs.objects.retain(|object| !retire_object(object));
                                    !runs.objects.is_empty()
                                }
                                Some(Outcome::Failure(failure)) => !failure.marker.as_ref().is_some_and(retire_object),
                                None => false,
                            }
                        });
                        updated.live.insert(*name, live);
                    }
                }
                next.leaves.by_prefix.insert(prefix.clone(), Arc::new(updated));
            }
        }
        for derivation in record.derivations() {
            next.leaves.edit(&derivation.trie(), |leaf| {
                let Some(live) = leaf.live.get_mut(&derivation.trie()) else { return; };
                let descriptor = Arc::make_mut(&mut live.descriptor);
                if let Some((_, backfill)) = derivation.backfill() {
                    descriptor.record_backfill(backfill);
                }
                for (name, artefact) in derivation.artefacts() {
                    let slot = derived_slot(artefact);
                    let held = descriptor.object_names().any(|held| held == *name)
                        || descriptor.artefacts.iter().any(|held| slot.is_some() && derived_slot(held) == slot);
                    if !held {
                        descriptor.artefacts.push(artefact.clone());
                    }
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
        for name in names { next.leaves.edit(name, |leaf| { leaf.life.remove(name); }); }
        Ok(next)
    }

    pub fn retire(&self, retirement: TableRetirement) -> Self {
        if self.retired.is_some() { return self.clone(); }
        let mut next = self.clone();
        for (prefix, leaf) in &self.leaves.by_prefix {
            let mut updated = Leaf::clone(leaf);
            updated.live.clear();
            updated.masks.clear();
            for (name, life) in &leaf.life {
                if life.removed.is_none() {
                    updated.life.insert(*name, Life { removed: Some(retirement.at), ..*life });
                }
            }
            next.leaves.by_prefix.insert(prefix.clone(), Arc::new(updated));
        }
        next.retired = Some(retirement);
        next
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
        record.owner_view.as_deref().filter(|view| !view.is_empty()),
    ))
}

fn retires(file: &publication::File, retirement: &crate::Retirement) -> bool {
    file.artefacts.iter().any(|artefact| retirement.matches(artefact))
        || file.sections.iter().any(|section| retirement.matches_section(section))
        || file.index_backfills.iter().flat_map(publication::IndexBackfill::objects)
            .any(|object| retirement.matches_object(object))
}

/// The erase gate of a cold manifest successor planned after `last_erase`, over a predecessor settled through
/// `settled`: a sections successor (`settles` is `None`) needs the predecessor settled through `last_erase`, and an erase
/// settlement must settle through exactly `last_erase` (`RTDB.Log.Settle.settlementApplies`). A settlement with no erase
/// to settle never applies.
fn cold_successor_settles(last_erase: Option<Version>, settled: Version, settles: Option<Version>) -> Decision {
    match (last_erase, settles) {
        (Some(erase), None) if settled < erase => Decision::ErasedSincePlan(erase),
        (Some(erase), Some(through)) if through != erase || settled >= erase => Decision::ErasedSincePlan(erase),
        (None, Some(_)) => Decision::BaseNotBeforePublication,
        _ => Decision::Applied,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::coord::SpaceId;

    use super::*;

    #[test]
    fn a_cold_erase_settlement_applies_only_through_the_latest_erase_over_a_lagging_manifest() {
        assert_eq!(cold_successor_settles(Some(Version(9)), Version(4), Some(Version(9))), Decision::Applied);
        assert_eq!(cold_successor_settles(Some(Version(9)), Version(4), Some(Version(6))), Decision::ErasedSincePlan(Version(9)));
        assert_eq!(cold_successor_settles(Some(Version(9)), Version(9), Some(Version(9))), Decision::ErasedSincePlan(Version(9)));
        assert_eq!(cold_successor_settles(None, Version(0), Some(Version(9))), Decision::BaseNotBeforePublication);
    }

    #[test]
    fn a_cold_sections_successor_applies_only_over_a_settled_manifest() {
        assert_eq!(cold_successor_settles(Some(Version(9)), Version(4), None), Decision::ErasedSincePlan(Version(9)));
        assert_eq!(cold_successor_settles(Some(Version(9)), Version(9), None), Decision::Applied);
        assert_eq!(cold_successor_settles(None, Version(0), None), Decision::Applied);
    }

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
        PublishRecord::fixture(&p, outputs).unwrap()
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
        let key = if level == 0 { rtdb_format::table_keys::TrieKey::l0(through) } else {
            rtdb_format::table_keys::TrieKey::new(level, None, vec![], through)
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
        assert!(!decide(&catalog, 1, compact(6, &[1], 2), Tally { kept: 4, unowned: 1, ..whole }, None), "no cell is another file's");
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
        wire.trie_key = Some(rtdb_format::table_keys::TrieKey::new(4, None, prefix.clone(), Version(5)).unwrap().to_string());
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
    fn an_inherited_file_is_tainted_by_any_erase_of_this_catalog() {
        let giver = TableCat::default().publish(Version(6), GIVER, GIVER, &record(flush(0, 5, 1))).unwrap();
        let inherited = TableCat { leaves: giver.leaves.clone(), last_erase: Some(Version(8)), ..TableCat::default() };
        assert_eq!(inherited.life_of(&name(1)).unwrap().admitted_in(PRODUCER), Version(0), "another catalog's file is inherited");
        assert_eq!(inherited.decide(Version(12), PRODUCER, &record(compact(11, &[1], 2))), Decision::TaintedInput { name: name(1), erase: Version(8) },
            "an inherited file is tainted by an erase of this catalog that holds none of its rows");
    }

    #[test]
    fn a_publication_over_an_input_whose_mask_changed_after_its_plan_is_refused() {
        let home = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let lower = CellMask::of([CellRange::new(0, Some(1 << 63)).unwrap()]);
        let masked = TableCat::compose_birth(&[(&home, &lower)], Version(10));
        assert_eq!(masked.owned_of(&name(1)), Some(&OwnedCells { owned: Some(lower), mask_at: Version(10) }));
        assert_eq!(masked.decide(Version(12), PRODUCER, &record(compact(9, &[1], 2))), Decision::InputMaskChanged(name(1)),
            "a job planned before the mask would write the rows that it now drops");
        let compacted = masked.publish(Version(12), PRODUCER, PRODUCER, &record(compact(10, &[1], 2))).unwrap();
        assert_eq!((compacted.owned_of(&name(1)), compacted.owned_of(&name(2))), (None, None), "an output carries no mask");
    }

    #[test]
    fn a_file_s_span_is_the_cells_its_partition_digits_name() {
        assert_eq!(file_span(&[]), CellRange::ALL, "a level-0 file spans every cell");
        assert_eq!(file_span(&[2]), CellRange::new(1 << 63, Some(3 << 62)).unwrap());
        assert_eq!(file_span(&[3, 3]), CellRange::new(15 << 60, None).unwrap());
        let deep = [1u8; 40];
        let cell = file_span(&deep);
        assert_eq!(cell.end_wide() - u128::from(cell.start), 1, "a partition deeper than a cell lies within one");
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
                definition_version: Some(version), ..Default::default() }),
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
        let marker = build(6, Outcome::Failure(publication::IndexBuildFailure {
            marker: Some(object(50)), error_code: Some(crate::errors::ADMISSION.name.into()),
        }));
        let runs = build(7, Outcome::Runs(publication::IndexRuns { objects: vec![object(51), object(52)] }));
        let initial = TableCat::default().publish(Version(6), PRODUCER, PRODUCER, &record(flush(0, 5, 1))).unwrap();
        let failed = initial.publish(Version(7), PRODUCER, PRODUCER, &marker).unwrap();
        let ready = failed.publish(Version(8), PRODUCER, PRODUCER, &runs).unwrap();

        let file = ready.live_entry(&name(1)).unwrap().descriptor();
        assert_eq!(file.index_objects().collect::<Vec<_>>(), [([1; 32], name(51)), ([1; 32], name(52))]);
        assert!(file.artefacts.is_empty());
        assert_eq!(ready.decide(Version(9), PRODUCER, &runs), Decision::AlreadyApplied);
        assert_eq!(ready.decide(Version(9), PRODUCER, &marker), Decision::AlreadyApplied);
        assert_eq!(ready.life_of(&name(1)), initial.life_of(&name(1)));
    }

    #[test]
    fn backfill_replacement_keeps_other_generations_and_projections_in_order() {
        use publication::index_backfill::Outcome;
        let build = |identity, generation, seq| {
            let object = derived(1, seq, 1).object.unwrap();
            let outcome = if seq == 50 {
                Outcome::Failure(publication::IndexBuildFailure {
                    marker: Some(object), error_code: Some(crate::errors::ADMISSION.name.into()),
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
        crate::Retirement::Version { kind: "entity-history".into(), definition: rtdb_format::table_keys::ArtefactId::new(16_390, "f3"), version }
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
