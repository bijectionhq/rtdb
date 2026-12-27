//! The index entries typed rows derive (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! Each maintained index of a typed table is a [`Projection`]. A staged write derives, for every index of every
//! typed table it writes, the signed entries of its events ([`derive_write`]).
//! An event retracts the entries it supersedes and asserts the resulting slices.
//! The versions a write starts from are read from the row's history at the write's basis
//! ([`RowHistories`]): the leader reads them in the decision's read set, a follower and a replay prefetch them for the
//! entry they apply, so nothing derived is logged.
//!
//! A version an erase by unit named exactly is read as a delete over its own slice, as every read takes it: its entries
//! were asserted when it was put and are hidden by the erase from then on, never retracted.
//! A version written before its table's generation belongs to an earlier table, whose entries a reader never reads.

use rtdb_typed::summary_witness::SummaryWitness;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::occupancy;
use rtdb_index::derive::{Asserted, Edit, IndexTarget, Timeline, carries_valid_slices, signed};
use rtdb_typed::index_projection::{Image, index_targets, maintained_keys, router_target, section_keys};
use rtdb_text_epochs::{epochs::{PartitionDelta, PlaceEpochs, SourceDeltas, TextLabel}, signed_corpus_delta};
use rtdb_fold_core::erasure::{EraseMark, LineageErasures, Slot};
use rtdb_index::{projection::{Kind, Projection, VersionId}, section::{Section, SectionKey, Sign, SignedEntry, ValidSlice}};
use std::sync::Arc;

use rtdb_fold_persisted::{head::HeadState, index::{Maintained, Projections, SectionDerivation, derive::{derive_events, derive_file, version_of}, sql::SqlDerivation}, live::StagedWrite, snapshot::Snapshot};
use rtdb_fold_persisted::persisted::{Shown, ShownRead};
use rtdb_fold_persisted::sections::{SqlTextWriteProjections, TextEraseCorrections, TextEraseSources, TextWriteEdit, TextWriteProjections, TextWriteUpdates};
use rtdb_row_deadlines::ExpiryDeadline;
use rtdb_index::section::IndexDelta;
use rtdb_history::row_deadline::RowAddress;
use rtdb_unit_store::cache::BufferPool;
use rtdb_index::read_token::TokenPayload;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_value::{
    coord::TimedCut,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    scope::{RowAccess, ScopeTagColumn},
    time::EventOp,
    timestamp::Timestamp,
    key_id::KeyId,
    value::Value as Stored,
};

use crate::text_name_step::{Correction, Said, Unheld, forgets, unheld_correction};
use crate::text_place_step::{self, Held, PlaceStep, Written, fits};
use super::derive_step::{self, AssertedEventAction, RegistryReadPlan, ReplayTextAction, UnheldNameKind};
use super::{cells, routers::{committed_routers, router_generations_table, router_models_table}};
use rtdb_index::router::CommittedRouter;
use rtdb_typed::erase::row_ends::{self, Ending, VersionName};
use rtdb_typed::model::{ColumnDef, Defined, ID, Row, TableName, Value};

/// Where a write's derivation reads the versions it starts from.
pub trait RowHistories {
    /// The versions of the entity `iid` of `table` that stand at the write's basis from `from` on, newest first: down to those
    /// that settle that time, or to its newest erase. A put or a delete at or after `from` changes the entries of these alone.
    fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]>;

    /// As [`Self::believed`] for a row that the write erases. A cell that no reader decodes is left out of its put, so it
    /// keeps no row from its erase.
    fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> { self.believed(table, iid, from) }

    /// Every event of the entity `iid` of `table` at the write's basis, newest first.
    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]>;

    /// As [`Self::history`] for a row that the write erases. A cell that no reader decodes is left out of its put.
    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.history(table, iid) }

    /// The columns that one of `events`, versions of rows of `table` read here, lacks because no reader decodes them.
    fn aside_of(&self, _table: &TableRef, _events: &[StoredEvent]) -> BTreeSet<String> { BTreeSet::new() }

    /// What the versions of a row ever showed in the columns of `read`, for an erase of the whole row.
    fn shown(&self, read: &ShownRead) -> Result<&Shown>;

    /// The newest-first histories under one logical place's storage prefix.
    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[StoredEvent]>>;

    /// Each row of a catalog table at the write's basis, its events newest first.
    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>>;

}

/// A follower's or a replay's prefetch of the reads a record derives its entries from
/// ([`crate::transact::TransactState::index_reads`]): a history it does not hold refuses `rtdb/read-set-miss`.
impl RowHistories for rtdb_fold_persisted::persisted::ReadSet {
    fn believed(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.believed(table, iid, crate::transact::db_writer::least_read(table, from))
    }

    fn standing(&self, table: &TableRef, iid: Iid, from: Timestamp) -> Result<&[StoredEvent]> {
        self.standing(table, iid, crate::transact::db_writer::least_read(table, from))
    }

    fn history(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.point(table, iid) }

    fn retained(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.retained(table, iid) }

    fn aside_of(&self, table: &TableRef, events: &[StoredEvent]) -> BTreeSet<String> { self.aside_of(table, events) }

    fn shown(&self, read: &ShownRead) -> Result<&Shown> { self.shown(read) }

    fn place_rows(&self, table: &TableRef, place: &[u8]) -> Result<Vec<&[StoredEvent]>> {
        let (lo, hi) = epoch_place_range(place);
        Ok(self.range(table, &lo, &hi)?.iter().map(|(_, events)| events.as_slice()).collect())
    }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>> {
        Ok(self.range(table, &[], &[])?.iter().map(|(_, events)| events.as_slice()).collect())
    }

}

/// The image of a stored put of `defined`'s table.
fn image(defined: &Defined, event: &StoredEvent, cells: &rtdb_value::ordered::StructFields<Stored>) -> Result<Image> {
    let Some(Stored::Binary(key)) = cells.get(ID) else {
        return Err(Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table)));
    };
    let mut row = cells::row(defined, key, event.valid_time, cells)?;
    if let Some(written) = cells::written_position(cells).and_then(|position| i64::try_from(position).ok()) {
        row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.into(), rtdb_typed::model::Value::Int64(written));
    }
    Ok(Image { row, version: version_of(event) })
}

/// The image of a put, selecting typed columns directly from its event page.
fn columnar_image(defined: &Defined, event: &EventRef<'_>) -> Result<Image> {
    let key = cells::event_binary(event, ID).ok_or_else(|| {
        Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table))
    })?;
    let mut row = cells::event_row(defined, event, key)?;
    if let Some(written) = cells::event_written_position(event).and_then(|position| i64::try_from(position).ok()) {
        row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.into(), Value::Int64(written));
    }
    Ok(Image { row, version: event.header().version().into() })
}

/// The versions of one row whose entries are asserted at the head of `history` (newest first), as every read takes it:
/// a version hidden by the lineage's erase ledgers is gone and one named exactly is a delete over its own slice, a put
/// before the table's `generation` belongs to an earlier table, and nothing before an erase stays.
fn classify_history_event<'e>(
    table: &TableRef, generation: u64, event: &'e StoredEvent, erasures: &LineageErasures,
) -> (AssertedEventAction, Option<&'e rtdb_value::ordered::StructFields<Stored>>, bool) {
    let erases = matches!(event.operation, StoredOperation::Erase);
    let slot = erasures.slot(table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal());
    let (stored_put, predates_gen) = match &event.operation {
        StoredOperation::Put(stored) => (Some(stored), rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored))),
        _ => (None, false),
    };
    let action = derive_step::classify_asserted_event(erases, slot == Some(Slot::Erased), slot.is_none(), stored_put.is_some(), predates_gen);
    (action, stored_put, erases)
}

fn asserted(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent], erasures: &LineageErasures,
) -> Result<Vec<Asserted<Image>>> {
    let mut timeline = Timeline::new();
    let mut asserted = Vec::new();
    for event in history {
        let (action, stored_put, erases) = classify_history_event(table, generation, event, erasures);
        let stored = match action {
            AssertedEventAction::SkipErased | AssertedEventAction::SkipPriorGeneration => continue,
            AssertedEventAction::ShowPut => stored_put,
            AssertedEventAction::HideOther => None,
        };
        let remaining = timeline.take(Edit {
            lo: event.valid_time.lower().0, hi: event.valid_time.upper().0, shows: stored.is_some(), erases,
        });
        if let Some(stored) = stored && !remaining.is_empty() {
            asserted.push(Asserted { image: image(defined, event, stored)?, remaining });
        }
        if timeline.settled(i64::MIN, i64::MAX) { break; }
    }
    Ok(asserted)
}

fn apply_written_definitions(
    batch: &rtdb_fold_persisted::live::IndexBatch, definitions: &mut BTreeMap<TableName, Defined>, named: &mut BTreeMap<Iid, TableName>,
) -> Result<()> {
    for row in 0..batch.len() {
        let event = batch.view().borrow_event(row)?;
        let header = event.header();
        match header.op {
            EventOp::Put => {
                let defined = cells::decode_definition_bytes(cells::event_binary(&event, cells::DEFINITION_CELL))?;
                named.insert(header.iid, defined.def.table.clone());
                definitions.insert(defined.def.table.clone(), defined);
            }
            EventOp::Delete | EventOp::Erase | EventOp::Redacted => {
                if let Some(table) = named.remove(&header.iid) { definitions.remove(&table); }
            }
        }
    }
    Ok(())
}

/// The typed definitions at the write's basis, with those the write itself puts or deletes in the registry.
fn definitions(write: &StagedWrite, histories: &dyn RowHistories) -> Result<BTreeMap<TableName, Defined>> {
    let mut definitions = BTreeMap::new();
    let mut named: BTreeMap<Iid, TableName> = BTreeMap::new();
    for events in histories.catalog_rows(&cells::definitions())? {
        if let Some(event) = events.first() && let StoredOperation::Put(stored) = &event.operation {
            let defined = cells::decode_definition(stored)?;
            named.insert(event.iid, defined.def.table.clone());
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    if let Some(batch) = write.tables().get(&cells::definitions()).and_then(|registry| registry.batch()) {
        apply_written_definitions(batch, &mut definitions, &mut named)?;
    }
    Ok(definitions)
}

/// The text projections `next` maintains at `time` under `generation` and `previous`, the definition it replaces, did not.
/// Its files may still hold sections of one maintained earlier, which name exactly the rows they cover. The statistics
/// held of it name no such thing: they stopped at the last write that maintained it.
pub(crate) fn begun_text_sections(previous: Option<&Defined>, next: &Defined, generation: u64, time: i64) -> BTreeSet<SectionKey> {
    if previous == Some(next) { return BTreeSet::new(); }
    let held: BTreeSet<_> = previous.into_iter().flat_map(|previous| maintained_keys(previous, generation, time))
        .map(|(.., key)| key.identity).collect();
    maintained_keys(next, generation, time)
        .filter(|(_, projection, _, key)| matches!(projection.kind, Kind::Text { .. }) && !held.contains(&key.identity))
        .flat_map(|(_, projection, _, key)| statistics_names(&key, &projection))
        .filter(|name| !held.contains(&name.identity)).collect()
}

/// The names of the text projections that `defined` declares under `generation`, also of a stage whose lease ended.
fn declared_text_names(defined: &Defined, generation: u64) -> impl Iterator<Item = SectionKey> + '_ {
    maintained_keys(defined, generation, i64::MIN).filter(|(_, projection, ..)| matches!(projection.kind, Kind::Text { .. }))
        .flat_map(|(_, projection, _, key)| statistics_names(&key, &projection))
}

/// The names under which builds hold and record the statistics of one text index, this build's first.
fn statistics_names(key: &SectionKey, projection: &Projection) -> Vec<SectionKey> {
    std::iter::once(key.identity).chain(projection.other_identities())
        .map(|identity| SectionKey { identity, ..key.clone() }).collect()
}

/// The name under which a record carries the statistics of one text index: that of the build that wrote it. A record is of
/// one build, so an index that it carries under two names leaves the second for nobody, and its replay refuses it.
pub(crate) fn recorded_name<T>(key: &SectionKey, projection: &Projection, recorded: &BTreeMap<SectionKey, T>) -> Option<SectionKey> {
    statistics_names(key, projection).into_iter().find(|name| recorded.contains_key(name))
}

/// The refusal of a record that carries text statistics which no index of this build took. `unnamed` holds the table and
/// generation of each written text index that found none of its names in the record.
///
/// Statistics under a name that no known build gave are those of a build with another analyzer, whose record is whole. One
/// that is `consumed` in part, or names nothing that it writes, is no record of any build.
pub(crate) fn unread_statistics<T>(
    recorded: &BTreeMap<SectionKey, T>, consumed: &BTreeSet<SectionKey>, unnamed: &BTreeSet<(TableRef, u64)>,
) -> Anomaly {
    let foreign = recorded.keys().filter(|name| !consumed.contains(*name))
        .find(|name| unnamed.contains(&(name.table.clone(), name.generation)));
    match foreign {
        Some(name) => Anomaly::from_code(rtdb_value::errors::BEHIND_SCHEMA,
            "The log holds text statistics of a build with a text analyzer that this build does not know. \
             Open the database with that build or a later one; this build opens it once that build has published a root over these records")
            .with_context("table", name.table.to_string().into()),
        None => crate::errors::invalid_record(),
    }
}

/// Forgets what is held of one text index under every name but `name`, under which a record moves its statistics. The others
/// miss that record, and a build that reads by one of them has to count the rows again.
pub(crate) fn keep_only_name(
    meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection, name: &SectionKey,
) {
    for other in statistics_names(key, projection) {
        if other != *name { meta.begin_text_statistics(&other); }
    }
}

/// Forgets what is held of a text index under this build's name where another name counts one of its places too, and the
/// record does not go on with this build's name ([`author_forgot`]).
///
/// A build ends every other name that it knows when it moves the numbers of an index. So two names at one place come from a
/// root of an older build that did not know this one: it counted its own writes and left this name behind.
pub(crate) fn forget_name_left_behind(meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection) {
    if name_left_behind(meta, key, projection) { meta.begin_text_statistics(key); }
}

/// Whether [`forget_name_left_behind`] forgets the name, so that the next writer counts the rows of each place.
pub(crate) fn name_left_behind(meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, projection: &Projection) -> bool {
    statistics_names(key, projection).iter().skip(1).any(|other| meta.counts_text_place_under_both(other, key))
}

/// Whether the author of a record forgot this build's name `key`. Then the record moves and corrects nothing under it.
pub(crate) fn author_forgot(key: &SectionKey, only_seeds: bool, evidence: Option<&TextEraseCorrections>) -> bool {
    let corrects = evidence.is_some_and(|evidence| evidence.source_transitions().keys().any(|(corrected, _)| corrected == key));
    forgets(true, Said { moves: !only_seeds, corrects })
}

/// The places whose text statistics `evidence` corrects and `meta` does not hold.
pub(crate) fn unheld_corrections<'a>(
    meta: &'a rtdb_fold_persisted::history::DbHead, evidence: &'a TextEraseCorrections,
) -> impl Iterator<Item = &'a (SectionKey, Vec<u8>)> {
    evidence.source_transitions().keys()
        .filter(move |(key, place)| meta.text_epochs(key, place).is_none() && !meta.holds_text_partials(key, place))
}

/// The text indexes that a cut maintains, each by all its names, this build's first.
#[derive(Clone, Default)]
pub(crate) struct TextIndexes {
    /// The tables of the typed indexes.
    tables: BTreeSet<TableRef>,
    typed: Vec<Vec<SectionKey>>,
    sql: Vec<Vec<SectionKey>>,
}

impl TextIndexes {
    fn add_typed_indexes(&mut self, definitions: &BTreeMap<TableName, Defined>, meta: &rtdb_fold_persisted::history::DbHead, time: i64) {
        for (name, defined) in definitions {
            let table = name.table_ref();
            let generation = meta.table(&table).map_or(0, |definition| definition.generation);
            self.typed.extend(index_targets(defined, generation, time)
                .filter(|target| matches!(target.projection.kind, Kind::Text { .. }))
                .map(|target| statistics_names(&target.key, &target.projection)));
            self.tables.insert(table);
        }
    }

    fn add_sql_indexes(&mut self, meta: &rtdb_fold_persisted::history::DbHead, time: i64) {
        for (table, definition) in meta.tables(meta.head().basis) {
            let targets = match rtdb_fold_persisted::index::sql::maintained_targets(table, definition, time) {
                Ok(targets) => targets,
                Err(_) => Vec::new(),
            };
            self.sql.extend(targets.iter()
                .filter(|target| matches!(target.projection.kind, Kind::SqlText { .. }))
                .map(|target| statistics_names(&target.key, &target.projection)));
        }
    }

    pub(crate) fn of(
        definitions: &BTreeMap<TableName, Defined>, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
    ) -> Self {
        let mut indexes = Self::default();
        indexes.add_typed_indexes(definitions, meta, time);
        indexes.add_sql_indexes(meta, time);
        indexes
    }

    fn typed_names(&self, key: &SectionKey) -> Option<&[SectionKey]> {
        self.typed.iter().find(|names| names.contains(key)).map(Vec::as_slice)
    }

    fn other_name_counts(own: Option<&Vec<SectionKey>>, meta: &rtdb_fold_persisted::history::DbHead) -> bool {
        own.is_some_and(|names| names.iter().skip(1).any(|other| meta.counts_text_place_under_both(other, other)))
    }

    /// Which name `key` is, for a correction of numbers that `meta` does not hold, and what is to be done with it.
    fn unheld(&self, meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey) -> Correction {
        let own = self.typed.iter().chain(&self.sql).find(|names| names.first() == Some(key));
        let known_or_dropped = self.tables.contains(&key.table) || meta.table(&key.table).is_none_or(|definition| definition.dropped);
        let name = match derive_step::classify_unheld_name(own.is_some(), self.typed_names(key).is_some(), known_or_dropped) {
            UnheldNameKind::Own => Unheld::Own,
            UnheldNameKind::Other => Unheld::Other,
            UnheldNameKind::Undeclared => Unheld::Undeclared,
            UnheldNameKind::Unexplained => Unheld::Unexplained,
        };
        unheld_correction(name, Self::other_name_counts(own, meta))
    }

    fn forgotten_for_correction(
        &self, meta: &rtdb_fold_persisted::history::DbHead, key: &SectionKey, place: &[u8], correction: Correction,
    ) -> Option<Vec<SectionKey>> {
        match (correction, self.typed_names(key)) {
            (Correction::Refuse, _) => None,
            (Correction::LeaveOut, _) => Some(Vec::new()),
            (Correction::Forget, Some(names)) => Some(names.iter().filter(|name| *name != key).cloned().collect()),
            (Correction::Forget, None) => Some(meta.text_checkpoints_at(&key.table, place).map(|(held, _)| held)
                .filter(|held| self.typed_names(held).is_none()).cloned().collect()),
        }
    }

    pub(crate) fn foldable(
        &self, meta: &mut rtdb_fold_persisted::history::DbHead, evidence: &TextEraseCorrections,
    ) -> Result<TextEraseCorrections> {
        let unheld: BTreeSet<_> = unheld_corrections(meta, evidence).cloned().collect();
        // Each is judged by what the record found, before anything is forgotten.
        let judged: Vec<_> = unheld.iter().map(|(key, place)| (key, place, self.unheld(meta, key))).collect();
        let mut foreign = BTreeSet::new();
        for (key, place, correction) in judged {
            let Some(forgotten) = self.forgotten_for_correction(meta, key, place, correction) else { continue };
            for name in &forgotten { meta.begin_text_statistics(name); }
            // The record can correct a forgotten name too, and that has nothing to correct any more.
            foreign.extend(forgotten);
            foreign.insert(key.clone());
        }
        if foreign.is_empty() { return Ok(evidence.clone()); }
        let unheld: BTreeSet<_> = unheld_corrections(meta, evidence).cloned().collect();
        evidence.without(|key, place| foreign.contains(key) && unheld.contains(&(key.clone(), place.to_vec())))
    }
}

/// The part of the `evidence` of the record that `write` replays which `meta` can fold ([`TextIndexes::foldable`]).
pub(crate) fn foldable_corrections(
    write: &StagedWrite, histories: &dyn RowHistories, meta: &mut rtdb_fold_persisted::history::DbHead,
    evidence: &TextEraseCorrections,
) -> Result<TextEraseCorrections> {
    if unheld_corrections(meta, evidence).next().is_none() { return Ok(evidence.clone()); }
    TextIndexes::of(&definitions(write, histories)?, meta, write.tx_key().system_time.0).foldable(meta, evidence)
}

/// The name of the typed index that `write` maintains under `key`.
pub(crate) fn index_name(
    write: &StagedWrite, histories: &dyn RowHistories, key: &SectionKey, time: i64,
) -> Result<Option<String>> {
    Ok(definitions(write, histories)?.values().filter(|defined| defined.def.table.table_ref() == key.table)
        .flat_map(|defined| maintained_keys(defined, key.generation, time))
        .find(|(.., maintained)| maintained == key).map(|(name, ..)| name.to_owned()))
}

/// Forgets the statistics of every text projection a definition of `write` begins to maintain, before a row of the same
/// write folds into them ([`rtdb_fold_persisted::history::DbHead::begin_text_statistics`]), and those of every one that the
/// registry of `write` no longer declares.
fn forget_dropped_text_statistics(
    previous: &BTreeMap<TableName, Defined>, definitions: &BTreeMap<TableName, Defined>,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
) {
    for (name, defined) in previous {
        let table = name.table_ref();
        let held = base.meta.table(&table).map_or(0, |definition| definition.generation);
        let generation = meta.table(&table).map_or(0, |definition| definition.generation);
        let next = definitions.get(name);
        if derive_step::table_definition_unchanged(next == Some(defined), generation, held) { continue; }
        let kept: BTreeSet<_> = next.into_iter().flat_map(|next| declared_text_names(next, generation)).collect();
        for key in declared_text_names(defined, held).filter(|key| !kept.contains(key)) { meta.begin_text_statistics(&key); }
    }
}

fn begin_text_statistics(
    write: &StagedWrite, definitions: &BTreeMap<TableName, Defined>, histories: &dyn RowHistories, time: i64,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    let registry = cells::definitions();
    if write.tables().get(&registry).and_then(|written| written.batch()).is_none() { return Ok(()); }
    let previous = registry_definitions(histories.catalog_rows(&registry)?.into_iter().filter_map(|events| events.first()))?;
    forget_dropped_text_statistics(&previous, definitions, base, meta);
    for (name, next) in definitions {
        let generation = meta.table(&name.table_ref()).map_or(0, |definition| definition.generation);
        for key in begun_text_sections(previous.get(name), next, generation, time) { meta.begin_text_statistics(&key); }
    }
    Ok(())
}

/// The typed tables for which a definition of `write` begins to maintain a text projection.
pub(crate) fn begun_text_tables(
    write: &StagedWrite, histories: &dyn RowHistories, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
) -> Result<Vec<Defined>> {
    let registry = cells::definitions();
    if write.tables().get(&registry).and_then(|written| written.batch()).is_none() { return Ok(Vec::new()); }
    let previous = registry_definitions(histories.catalog_rows(&registry)?.into_iter().filter_map(|events| events.first()))?;
    Ok(definitions(write, histories)?.into_iter().filter(|(name, next)| {
        let generation = meta.table(&name.table_ref()).map_or(0, |definition| definition.generation);
        let begun = begun_text_sections(previous.get(name), next, generation, time);
        derive_step::begun_text_table_eligible(next.def.valid_time(), begun.is_empty())
    }).map(|(_, next)| next).collect())
}

fn collect_uncounted_history(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent],
    targets: &[IndexTarget<'_, ColumnDef>], visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot,
    meta: &rtdb_fold_persisted::history::DbHead, at: TimedCut,
    uncounted: &mut crate::index_derive::UncountedRows, room: &mut rtdb_log::segment_log::RecordRoom,
) -> Result<()> {
    let column = visibility.map(|held| held.column.as_str());
    let position = at.basis.position();
    let labels = history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect::<BTreeMap<_, _>>();
    let held = asserted(defined, table, generation, history, snapshot.lineage_erasures())?;
    let mut entries = Vec::new();
    for target in targets {
        for version in &held {
            signed(target, (position, at.system_time.0), &version.image, Sign::Plus, &version.remaining, true, &mut entries);
        }
        for (place, sources) in text_source_deltas(position, at.system_time.0, &entries, &labels, snapshot, &target.key)? {
            if !crate::index_derive::counts_held(meta, &target.key, &place, column) {
                crate::index_derive::add_uncounted(uncounted, &target.key, place, sources, room)?;
            }
        }
        entries.clear();
    }
    Ok(())
}

/// The counts that later writes record of the rows that the table of `defined` has now, for each place and text index
/// without counts ([`crate::index_derive::uncounted_rows`]).
pub(crate) fn uncounted_rows(
    defined: &Defined, histories: &dyn RowHistories, base: &HeadState, meta: &rtdb_fold_persisted::history::DbHead, time: i64,
    room: &mut rtdb_log::segment_log::RecordRoom,
) -> Result<crate::index_derive::UncountedRows> {
    let (snapshot, table, at) = (base.snapshot(), defined.def.table.table_ref(), base.cut());
    let mut uncounted = crate::index_derive::UncountedRows::new();
    if !snapshot.contains_table(&table) { return Ok(uncounted); }
    let generation = meta.table(&table).map_or(0, |definition| definition.generation);
    let visibility = meta.visibility(&table).cloned();
    let targets: Vec<_> = index_targets(defined, generation, time).filter(|target| matches!(target.projection.kind, Kind::Text { .. })).collect();
    for history in histories.catalog_rows(&table)? {
        collect_uncounted_history(defined, &table, generation, history, &targets, visibility.as_ref(), snapshot, meta, at, &mut uncounted, room)?;
    }
    Ok(uncounted)
}

pub(crate) fn epoch_place_range(place: &[u8]) -> rtdb_value::index_key::KeyRange {
    rtdb_value::index_key::prefix_range(rtdb_value::place::row_key(place, &[]))
}

fn place_corpus(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = impl AsRef<[StoredEvent]>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&ScopeTagColumn>,
) -> Result<PlaceEpochs> {
    let sources = place_sources(defined, target, place, at, histories, erasures, snapshot, visibility)?;
    PlaceEpochs::from_sources(at, visibility.map(|held| held.column.as_str()), sources)
}

fn place_sources(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, place: &[u8], at: TimedCut,
    histories: impl IntoIterator<Item = impl AsRef<[StoredEvent]>>, erasures: &LineageErasures, snapshot: &Snapshot,
    visibility: Option<&ScopeTagColumn>,
) -> Result<SourceDeltas> {
    let position = at.basis.position();
    let mut sources = SourceDeltas::new();
    let mut entries = Vec::new();
    for history in histories {
        let history = history.as_ref();
        let labels = history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)).collect::<BTreeMap<_, _>>();
        for held in asserted(defined, &target.key.table, target.key.generation, history, erasures)? {
            signed(target, (position, at.system_time.0), &held.image, Sign::Plus, &held.remaining, true, &mut entries);
        }
        let mut places = text_source_deltas(position, at.system_time.0, &entries, &labels, snapshot, &target.key)?;
        entries.clear();
        if let Some(rows) = places.remove(place) {
            sources.extend(rows);
        }
    }
    Ok(sources)
}

pub(crate) fn statistics_label(event: &StoredEvent, visibility: Option<&ScopeTagColumn>, snapshot: &Snapshot) -> Option<(VersionId, TextLabel)> {
    let StoredOperation::Put(cells) = &event.operation else { return None };
    let label = visibility.and_then(|visibility| visibility.label(cells))
        .map(|label| snapshot.lineage_keys().text_statistics_label(label));
    Some((version_of(event), label))
}

pub(crate) type LabelDeltas = BTreeMap<Vec<u8>, BTreeMap<TextLabel, PartitionDelta>>;

fn text_source_deltas(
    at: u64, time: i64, entries: &[SignedEntry], labels: &BTreeMap<VersionId, TextLabel>,
    snapshot: &Snapshot, key: &SectionKey,
) -> Result<BTreeMap<Vec<u8>, SourceDeltas>> {
    let mut versions = BTreeMap::<VersionId, Vec<_>>::new();
    for entry in entries {
        versions.entry(entry.version).or_default().push(entry);
    }
    let mut places = BTreeMap::<_, SourceDeltas>::new();
    for (version, entries) in versions {
        let label = labels.get(&version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        for (place, mut delta) in signed_corpus_delta(at, time, entries)? {
            key_terms(&mut delta.corpus, snapshot, key, &place);
            places.entry(place).or_default().insert(version, (*label, delta));
        }
    }
    Ok(places)
}

pub(crate) fn labelled_corpus_deltas<'a>(
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>, labels: &BTreeMap<VersionId, TextLabel>,
) -> Result<LabelDeltas> {
    let mut partitions = BTreeMap::<_, Vec<_>>::new();
    for entry in entries {
        let label = labels.get(&entry.version).ok_or_else(|| Anomaly::from_code(
            crate::errors::STORED_ROW, "A text section entry has no source version for visibility",
        ))?;
        partitions.entry(*label).or_default().push(entry);
    }
    let mut places = LabelDeltas::new();
    for (label, entries) in partitions {
        for (place, corpus) in signed_corpus_delta(at, time, entries)? {
            places.entry(place).or_default().insert(label, corpus);
        }
    }
    Ok(places)
}

pub(crate) fn key_terms(corpus: &mut rtdb_text_epochs::epochs::CorpusDelta, snapshot: &Snapshot, key: &SectionKey, place: &[u8]) {
    corpus.frequencies = std::mem::take(&mut corpus.frequencies).into_iter().map(|(term, count)| {
        (snapshot.lineage_keys().text_statistics_term(&key.identity, place, &term).to_vec(), count)
    }).collect();
}

pub(crate) enum TextPublication<'a> {
    Author {
        writes: &'a mut TextWriteProjections,
        sql: &'a mut SqlTextWriteProjections,
        erases: &'a mut TextEraseSources,
        /// What the record gives to waiting rows of SQL tables.
        due: &'a mut crate::index_derive::DueRoom,
    },
    Replay(&'a TextWriteUpdates),
    Derived,
}

fn retiring_places_of(publication: &TextPublication<'_>) -> BTreeSet<(TableRef, Vec<u8>)> {
    match publication {
        TextPublication::Author { erases, .. } => erases.keys().map(|(key, place)| (key.table.clone(), place.clone())).collect(),
        TextPublication::Replay(_) | TextPublication::Derived => BTreeSet::new(),
    }
}

fn table_index_targets<'d>(
    defined: &'d Defined, table: &TableRef, generation: u64, time: i64, routers: &'d [CommittedRouter],
) -> Result<Vec<IndexTarget<'d, ColumnDef>>> {
    let mut indexes: Vec<_> = index_targets(defined, generation, time).collect();
    for router in routers.iter().filter(|router| {
        derive_step::router_matches_table_generation(router.key.generation, generation, router.key.table == *table)
    }) {
        indexes.extend(router_target(defined, router, time)?);
    }
    Ok(indexes)
}

#[allow(clippy::too_many_arguments)]
fn derive_table_batch(
    defined: &Defined, table: &TableRef, generation: u64, at: u64, time: i64,
    batch: &rtdb_fold_persisted::live::IndexBatch, histories: &dyn RowHistories,
    snapshot: &Snapshot, visibility: Option<&ScopeTagColumn>, epoch_eligible: bool, track_expiry: bool,
    indexes: &[IndexTarget<'_, ColumnDef>], delta: &mut IndexDelta,
    automatic_expiries: &mut Option<ExpiryChanges<'_>>,
) -> Result<BTreeMap<VersionId, TextLabel>> {
    let erasures = snapshot.lineage_erasures();
    let occupancy = occupancy::key(table.clone());
    delta.entry(occupancy.clone()).or_default();
    let derives_images = !indexes.is_empty() || track_expiry;
    for target in indexes { delta.entry(target.key.clone()).or_default(); }
    let mut rows: BTreeMap<Iid, Vec<Asserted<Image>>> = BTreeMap::new();
    let mut stood: BTreeMap<Iid, RowEnds> = BTreeMap::new();
    let mut labels = BTreeMap::new();
    let mut occupied = Vec::new();
    let view = batch.view();
    if !batch.is_empty() {
        for row in 0..batch.len() {
            let event = view.borrow_event(row)?;
            let header = event.header();
            if header.op == EventOp::Put {
                occupied.push(columnar_occupancy(defined, &event, Some(at))?);
            }
            if !derives_images { continue; }
            let held = load_row_held(&mut rows, &mut stood, &mut labels, defined, table, generation, header.iid, histories, snapshot, visibility, epoch_eligible, track_expiry, erasures)?;
            let put = derive_put_image(defined, &event, epoch_eligible, visibility, snapshot, &mut labels)?;
            let span = event_derive_span(&header);
            rtdb_index::derive::derive_event(held, span, put, Some((at, time)), indexes, delta);
        }
    }
    delta.entry(occupancy).or_default().extend(occupied);
    record_row_expiries(table, &rows, &mut stood, track_expiry, automatic_expiries)?;
    Ok(labels)
}

#[allow(clippy::too_many_arguments)]
fn load_row_held<'r>(
    rows: &'r mut BTreeMap<Iid, Vec<Asserted<Image>>>, stood: &mut BTreeMap<Iid, RowEnds>,
    labels: &mut BTreeMap<VersionId, TextLabel>, defined: &Defined, table: &TableRef, generation: u64,
    iid: Iid, histories: &dyn RowHistories, snapshot: &Snapshot, visibility: Option<&ScopeTagColumn>,
    epoch_eligible: bool, track_expiry: bool, erasures: &LineageErasures,
) -> Result<&'r mut Vec<Asserted<Image>>> {
    match rows.entry(iid) {
        std::collections::btree_map::Entry::Occupied(entry) => Ok(entry.into_mut()),
        std::collections::btree_map::Entry::Vacant(entry) => {
            let history = histories.believed(table, iid, Timestamp::MIN)?;
            if epoch_eligible {
                labels.extend(history.iter().filter_map(|event| statistics_label(event, visibility, snapshot)));
            }
            let held = asserted(defined, table, generation, history, erasures)?;
            if track_expiry { stood.insert(iid, RowEnds::of(&held)); }
            Ok(entry.insert(held))
        }
    }
}

fn derive_put_image(
    defined: &Defined, event: &EventRef<'_>, epoch_eligible: bool, visibility: Option<&ScopeTagColumn>,
    snapshot: &Snapshot, labels: &mut BTreeMap<VersionId, TextLabel>,
) -> Result<Option<Image>> {
    if event.header().op != EventOp::Put { return Ok(None); }
    let image = columnar_image(defined, event)?;
    if epoch_eligible {
        let label = visibility.and_then(|vis| cells::event_scope_label(event, &vis.column))
            .map(|label| snapshot.lineage_keys().text_statistics_label(label));
        labels.insert(image.version, label);
    }
    Ok(Some(image))
}

fn event_derive_span(header: &rtdb_value::time::EventHeader) -> (i64, i64) {
    match header.op {
        EventOp::Erase => (i64::MIN, i64::MAX),
        _ => (header.valid_time.lower().0, header.valid_time.upper().0),
    }
}

fn record_row_expiries(
    table: &TableRef, rows: &BTreeMap<Iid, Vec<Asserted<Image>>>, stood: &mut BTreeMap<Iid, RowEnds>,
    track_expiry: bool, automatic_expiries: &mut Option<ExpiryChanges<'_>>,
) -> Result<()> {
    if track_expiry && let Some(changes) = automatic_expiries {
        for (iid, held) in rows {
            let before = stood.remove(iid).ok_or_else(crate::errors::invalid_record)?;
            changes.move_row(table, *iid, &before, &RowEnds::of(held));
        }
    }
    Ok(())
}

fn replay_only_seeds(
    recorded: &BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>, key: &SectionKey,
) -> bool {
    recorded.get(key).is_none_or(|places| places.values().all(|edit| matches!(edit, TextWriteEdit::Seed { .. })))
}

fn replay_publishable_places<'p>(
    meta: &rtdb_fold_persisted::history::DbHead, target_key: &SectionKey, name: &SectionKey,
    places: &'p BTreeMap<Vec<u8>, TextWriteEdit>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<Vec<(&'p Vec<u8>, &'p TextWriteEdit)>> {
    let mut out = Vec::new();
    for (place, edit) in places {
        let action = derive_step::replay_text_edit_action(
            text_erase.is_some_and(|evidence| evidence.covers(name, place)),
            name == target_key,
            matches!(edit, TextWriteEdit::Advance(_)),
            meta.text_epochs(name, place).is_some(),
        );
        match action {
            ReplayTextAction::RefuseConflict => return Err(crate::errors::invalid_record()),
            ReplayTextAction::SkipOtherBuildUncounted => continue,
            ReplayTextAction::Publish => out.push((place, edit)),
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn seed_text_edit(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, place: &[u8],
    changes: SourceDeltas, histories: &dyn RowHistories, base: &HeadState,
    visibility: Option<&ScopeTagColumn>,
) -> Result<TextWriteEdit> {
    let snapshot = base.snapshot();
    let previous = if snapshot.contains_table(table) { histories.place_rows(table, place)? } else { Vec::new() };
    let baseline = base.cut();
    let sources = place_sources(defined, target, place, baseline, previous, snapshot.lineage_erasures(), snapshot, visibility)?;
    Ok(TextWriteEdit::Seed { baseline, sources, changes })
}

fn author_text_written(
    meta: &rtdb_fold_persisted::history::DbHead, table: &TableRef, key: &SectionKey, place: &[u8],
    visibility_column: Option<&str>, text_publication: &TextPublication<'_>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Written {
    let held = typed_held(meta.current_text_checkpoint(key, place, visibility_column));
    let joins = matches!(text_publication, TextPublication::Author { erases, .. } if erases.contains_key(&(key.clone(), place.to_vec())));
    let retiring = retiring_places.contains(&(table.clone(), place.to_vec()))
        || text_erase.is_some_and(|evidence| evidence.has_sources() && evidence.covers_place(table, place));
    Written { held, shared: meta.holds_text_partials(key, place), joins, retiring }
}

fn record_author_text_write(
    text_publication: &mut TextPublication<'_>, key: &SectionKey, place: &[u8], edit: &TextWriteEdit,
) {
    if let TextPublication::Author { writes, .. } = text_publication {
        writes.entry(key.clone()).or_default().insert(place.to_vec(), edit.clone());
    }
}

#[allow(clippy::too_many_arguments)]
fn derive_table_text_epochs(
    defined: &Defined, table: &TableRef, indexes: &[IndexTarget<'_, ColumnDef>], at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
    consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let text_targets: Vec<_> = indexes.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. })).collect();
    if replay.is_some() {
        derive_replay_text_epochs(&text_targets, meta, visibility, replay, text_erase, consumed, unnamed)
    } else {
        derive_author_text_epochs(
            defined, table, indexes, at, time, delta, labels, base, meta, visibility,
            retiring_places, text_erase, text_publication, histories,
        )
    }
}

fn derive_replay_text_epochs(
    text_targets: &[&IndexTarget<'_, ColumnDef>],
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let visibility_column = visibility.map(|held| held.column.as_str());
    for target in text_targets {
        if let Some(recorded) = replay {
            let only_seeds = replay_only_seeds(recorded, &target.key);
            if author_forgot(&target.key, only_seeds, text_erase) { forget_name_left_behind(meta, &target.key, &target.projection); }
            let name = recorded_name(&target.key, &target.projection, recorded);
            if name.is_none() { unnamed.insert((target.key.table.clone(), target.key.generation)); }
            if let Some(name) = name && let Some(places) = recorded.get(&name) {
                keep_only_name(meta, &target.key, &target.projection, &name);
                for (place, edit) in replay_publishable_places(meta, &target.key, &name, places, text_erase)? {
                    publish_text_edit(meta, &name, place, visibility_column, edit.clone())?;
                }
                consumed.insert(name);
            }
            continue;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn derive_author_text_epochs(
    defined: &Defined, table: &TableRef, indexes: &[IndexTarget<'_, ColumnDef>], at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<()> {
    for target in indexes.iter().filter(|target| matches!(target.projection.kind, Kind::Text { .. })) {
        author_text_target(
            defined, table, target, at, time, delta, labels, base, meta, visibility,
            retiring_places, text_erase, text_publication, histories,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn author_text_non_join_edit(
    step: PlaceStep, defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>,
    at: u64, place: &[u8], changes: SourceDeltas, histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
) -> Result<Option<TextWriteEdit>> {
    match step {
        PlaceStep::Partial => { meta.fold_text_partial(&target.key, place, rtdb_value::coord::Version(at), &changes)?; Ok(None) }
        PlaceStep::Advance | PlaceStep::Reconcile => Ok(Some(TextWriteEdit::Advance(changes))),
        PlaceStep::Count => seed_text_edit(defined, table, target, place, changes, histories, base, visibility).map(Some),
        PlaceStep::Leave | PlaceStep::Join => Ok(None),
    }
}

fn keep_authored_text_name(
    text_publication: &TextPublication<'_>, meta: &mut rtdb_fold_persisted::history::DbHead,
    target: &IndexTarget<'_, ColumnDef>,
) {
    if let TextPublication::Author { writes, .. } = text_publication && writes.contains_key(&target.key) {
        keep_only_name(meta, &target.key, &target.projection, &target.key);
    }
}

#[allow(clippy::too_many_arguments)]
fn author_text_target(
    defined: &Defined, table: &TableRef, target: &IndexTarget<'_, ColumnDef>, at: u64, time: i64,
    delta: &IndexDelta, labels: &BTreeMap<VersionId, TextLabel>, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead, visibility: Option<&ScopeTagColumn>,
    retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    mut text_publication: &mut TextPublication<'_>, histories: &dyn RowHistories,
) -> Result<()> {
    let (snapshot, visibility_column) = (base.snapshot(), visibility.map(|held| held.column.as_str()));
    if author_forgot(&target.key, true, text_erase) { forget_name_left_behind(meta, &target.key, &target.projection); }
    let entries = delta.get(&target.key).ok_or_else(crate::errors::invalid_record)?;
    for (place, changes) in text_source_deltas(at, time, entries, &labels, snapshot, &target.key)? {
        if text_erase.is_some_and(|evidence| evidence.covers(&target.key, &place)) { continue; }
        let written = author_text_written(meta, table, &target.key, &place, visibility_column, text_publication, retiring_places, text_erase);
        let edit = match text_place_step::step(written) {
            PlaceStep::Leave => continue,
            PlaceStep::Join => { crate::index_derive::join_erase(&mut text_publication, &target.key, &place, changes); continue; }
            step => match author_text_non_join_edit(step, defined, table, target, at, &place, changes, histories, base, meta, visibility)? {
                Some(edit) => edit,
                None => continue,
            },
        };
        record_author_text_write(text_publication, &target.key, &place, &edit);
        publish_text_edit(meta, &target.key, &place, visibility_column, edit)?;
    }
    keep_authored_text_name(text_publication, meta, target);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn derive_one_typed_table(
    table: &TableRef, definitions: &BTreeMap<TableName, Defined>, write: &StagedWrite, at: u64, time: i64,
    histories: &dyn RowHistories, base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    routers: &[CommittedRouter], retiring_places: &BTreeSet<(TableRef, Vec<u8>)>,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    text_publication: &mut TextPublication<'_>, automatic_expiries: &mut Option<ExpiryChanges<'_>>,
    delta: &mut IndexDelta, consumed: &mut BTreeSet<SectionKey>, unnamed: &mut BTreeSet<(TableRef, u64)>,
) -> Result<()> {
    let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(()); };
    let Some(defined) = definitions.get(&name) else { return Ok(()); };
    let Some(batch) = write.tables().get(table).and_then(|written| written.batch()) else { return Ok(()); };
    let generation = meta.table(table).map_or(0, |definition| definition.generation);
    let epoch_eligible = !defined.def.valid_time();
    let visibility = meta.visibility(table).cloned();
    let track_expiry = derive_step::expiry_tracking_enabled(defined.def.expires, automatic_expiries.is_some());
    let indexes = table_index_targets(defined, table, generation, time, routers)?;
    let labels = derive_table_batch(
        defined, table, generation, at, time, batch, histories, base.snapshot(), visibility.as_ref(),
        epoch_eligible, track_expiry, &indexes, delta, automatic_expiries,
    )?;
    if epoch_eligible {
        derive_table_text_epochs(
            defined, table, &indexes, at, time, delta, &labels, base, meta, visibility.as_ref(),
            retiring_places, replay, text_erase, text_publication, histories, consumed, unnamed,
        )?;
    }
    Ok(())
}

fn finish_empty_typed_write(
    write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState,
    meta: &mut rtdb_fold_persisted::history::DbHead,
    replay: Option<&BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>>,
    automatic_expiries: Option<ExpiryChanges<'_>>,
) -> Result<()> {
    if !derive_step::empty_typed_replay_valid(replay.is_some(), replay.is_none_or(BTreeMap::is_empty)) {
        return Err(crate::errors::invalid_record());
    }
    if let Some(expiries) = automatic_expiries && expiries.erases_typed_rows() {
        expiries.end_unwritten_rows(&definitions(write, histories)?, histories, base, meta)?;
    }
    Ok(())
}

fn replay_projections<'a>(publication: &TextPublication<'a>) -> Option<&'a BTreeMap<SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>>> {
    match publication {
        TextPublication::Replay(updates) => Some(updates.projections()),
        TextPublication::Author { .. } | TextPublication::Derived => None,
    }
}

/// The signed entries `write`, committed at position `at`, derives for every index of every typed table it writes,
/// keyed by section under each table's generation (`generation`). Each table's events apply in their order over the
/// versions `histories` holds at the write's basis.
pub(crate) fn derive_write(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    routers: &[CommittedRouter],
    text_erase: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
    mut text_publication: TextPublication<'_>,
    mut automatic_expiries: Option<ExpiryChanges<'_>>,
) -> Result<IndexDelta> {
    let typed: Vec<&TableRef> = write.tables().keys().filter(|table| TableName::new(&table.schema, &table.table).is_some()).collect();
    let mut delta = IndexDelta::new();
    let replay = replay_projections(&text_publication);
    if typed.is_empty() {
        finish_empty_typed_write(write, histories, base, meta, replay, automatic_expiries)?;
        return Ok(delta);
    }
    let retiring_places = retiring_places_of(&text_publication);
    let definitions = definitions(write, histories)?;
    let time = write.tx_key().system_time.0;
    begin_text_statistics(write, &definitions, histories, time, base, meta)?;
    let (mut consumed, mut unnamed) = (BTreeSet::new(), BTreeSet::new());
    for table in typed {
        derive_one_typed_table(
            table, &definitions, write, at, time, histories, base, meta, routers, &retiring_places,
            replay, text_erase, &mut text_publication, &mut automatic_expiries, &mut delta, &mut consumed, &mut unnamed,
        )?;
    }
    if let Some(recorded) = replay && recorded.len() != consumed.len() {
        return Err(unread_statistics(recorded, &consumed, &unnamed));
    }
    if let Some(expiries) = automatic_expiries { expiries.end_unwritten_rows(&definitions, histories, base, meta)?; }
    Ok(delta)
}

/// The changes of the expiry deadlines that a decision derives, beside the versions that its own effects erase
/// ([`rtdb_typed::erase::row_ends`]).
pub(crate) struct ExpiryChanges<'a> {
    changes: &'a mut BTreeMap<ExpiryDeadline, bool>,
    /// By row, and without the rows whose changes are derived already.
    erased: BTreeMap<TableRef, BTreeMap<Iid, Vec<VersionName>>>,
}

impl<'a> ExpiryChanges<'a> {
    pub(crate) fn beside(
        changes: &'a mut BTreeMap<ExpiryDeadline, bool>, masked: &[(&TableRef, Iid, &[EraseMark])],
    ) -> Self {
        let mut erased: BTreeMap<TableRef, BTreeMap<Iid, Vec<VersionName>>> = BTreeMap::new();
        for (table, iid, versions) in masked {
            erased.entry((*table).clone()).or_default().entry(*iid).or_default().extend(versions.iter().map(|mark| {
                VersionName { time: mark.time.0, version: mark.version, ordinal: mark.ordinal }
            }));
        }
        Self { changes, erased }
    }

    fn erases_typed_rows(&self) -> bool {
        self.erased.keys().any(|table| TableName::new(&table.schema, &table.table).is_some())
    }

    fn move_row(&mut self, table: &TableRef, iid: Iid, before: &RowEnds, after: &RowEnds) {
        let erased = self.erased.get_mut(table).and_then(|rows| rows.remove(&iid)).unwrap_or_default();
        let Some(row_key) = before.row_key.as_ref().or(after.row_key.as_ref()) else { return };
        for change in row_ends::end_changes(&before.ends, &after.ends, &erased) {
            let row = RowAddress { table: table.clone(), row_key: row_key.clone() };
            self.changes.insert(ExpiryDeadline::row(row, change.at), change.armed);
        }
    }

    /// Moves the rows that lose versions and of which the record writes none. No table of the staged write names them.
    fn end_unwritten_rows(
        mut self, definitions: &BTreeMap<TableName, Defined>, histories: &dyn RowHistories, base: &HeadState,
        meta: &rtdb_fold_persisted::history::DbHead,
    ) -> Result<()> {
        let left: Vec<(TableRef, Iid)> = self.erased.iter().filter(|(table, _)| {
            TableName::new(&table.schema, &table.table).and_then(|name| definitions.get(&name)).is_some_and(|defined| defined.def.expires)
        }).flat_map(|(table, rows)| rows.keys().map(|iid| (table.clone(), *iid))).collect();
        // A decision learns of each history it did not read before it decides again, so that one more round reads them all.
        // The record erases versions of each of these rows, so a cell that no reader decodes keeps none of them. Where that
        // cell is the end itself the index goes on naming the row, and the review of the erase finds it there.
        let asked = left.iter().map(|(table, iid)| histories.standing(table, *iid, Timestamp::MIN)).collect::<Vec<_>>();
        for ((table, iid), history) in left.iter().zip(asked) {
            let history = history?;
            let Some(defined) = TableName::new(&table.schema, &table.table).and_then(|name| definitions.get(&name)) else { continue };
            let generation = meta.table(table).map_or(0, |definition| definition.generation);
            let stood = RowEnds::of(&asserted(defined, table, generation, history, base.snapshot().lineage_erasures())?);
            self.move_row(table, *iid, &stood, &stood);
        }
        Ok(())
    }
}

/// The ends of the versions of one row that stand, and the row's key where one has an end.
struct RowEnds {
    row_key: Option<Vec<u8>>,
    ends: Vec<Ending>,
}

impl RowEnds {
    fn of(held: &[Asserted<Image>]) -> Self {
        let mut of = Self { row_key: None, ends: Vec::new() };
        for Asserted { image: Image { row, version }, .. } in held {
            let Some(at) = row.expires else { continue };
            of.row_key.get_or_insert_with(|| row.key());
            of.ends.push(Ending { name: VersionName { time: version.system_from, version: version.version, ordinal: version.ordinal }, at });
        }
        of
    }
}

/// The candidate changes of `write`, decided at `at` over the read set `histories` at its basis `base` (SHARD-v2 R40): for every
/// typed table it writes, the image of each version of a written row that was asserted at the basis and the image each put
/// writes, all at `at`; and every table it defines or drops, changed as a whole. With the write's index delta, they are what a
/// reservation's footprint is judged against ([`rtdb_typed::reservation::Check::defer_with_occupancy`]), as the embedded owner judges the
/// effects of its own decision. A version an erase hid at the basis is no image, as every read takes it.
fn record_wholesale_definition_changes(
    write: &StagedWrite, at_version: rtdb_value::coord::Version, histories: &dyn RowHistories,
    changes: &mut BTreeMap<TableName, rtdb_typed::submit::TableChanges>,
) -> Result<()> {
    let registry = cells::definitions();
    let Some(batch) = write.tables().get(&registry).and_then(|written| written.batch()) else { return Ok(()); };
    for row in 0..batch.len() {
        let event = batch.view().borrow_event(row)?;
        let header = event.header();
        let definition = if header.op == EventOp::Put {
            Some(cells::decode_definition_bytes(cells::event_binary(&event, cells::DEFINITION_CELL))?)
        } else {
            histories.believed(&registry, header.iid, header.valid_time.lower())?.iter().find_map(|prior| match &prior.operation {
                StoredOperation::Put(stored) => Some(cells::decode_definition(stored)),
                _ => None,
            }).transpose()?
        };
        if let Some(defined) = definition {
            changes.entry(defined.def.table.clone()).or_default().wholesale = Some(at_version);
        }
    }
    Ok(())
}

fn collect_table_candidate_images(
    defined: &Defined, table: &TableRef, generation: u64, batch: &rtdb_fold_persisted::live::IndexBatch,
    at_version: rtdb_value::coord::Version, histories: &dyn RowHistories, erasures: &LineageErasures,
    change: &mut rtdb_typed::submit::TableChanges,
) -> Result<()> {
    let mut seen = BTreeSet::new();
    let view = batch.view();
    for row in 0..batch.len() {
        let event = view.borrow_event(row)?;
        let header = event.header();
        if seen.insert(header.iid) {
            let history = histories.believed(table, header.iid, Timestamp::MIN)?;
            for prior in asserted(defined, table, generation, history, erasures)? {
                change.images.push((at_version, prior.image.row));
            }
        }
        if header.op == EventOp::Put {
            change.images.push((at_version, columnar_image(defined, &event)?.row));
        }
    }
    Ok(())
}

pub fn candidate_changes(
    write: &StagedWrite, at: u64, histories: &dyn RowHistories, base: &HeadState,
) -> Result<BTreeMap<TableName, rtdb_typed::submit::TableChanges>> {
    let at_version = rtdb_value::coord::Version(at);
    let mut changes: BTreeMap<TableName, rtdb_typed::submit::TableChanges> = BTreeMap::new();
    record_wholesale_definition_changes(write, at_version, histories, &mut changes)?;
    let definitions = definitions(write, histories)?;
    let erasures = base.snapshot().lineage_erasures();
    for (table, written) in write.tables() {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        let Some(defined) = definitions.get(&name) else { continue };
        let Some(batch) = written.batch() else { continue };
        let generation = base.meta.table(table).map_or(0, |definition| definition.generation);
        let change = changes.entry(name).or_default();
        collect_table_candidate_images(defined, table, generation, batch, at_version, histories, erasures, change)?;
    }
    Ok(changes)
}

/// A typed index moves whatever counts it holds by the changes of single rows.
pub(crate) fn typed_held(held: Option<&PlaceEpochs>) -> Held {
    if held.is_some() { Held::Rows } else { Held::Nothing }
}

fn publish_text_edit(
    meta: &mut rtdb_fold_persisted::history::DbHead, key: &SectionKey,
    place: &[u8], visibility: Option<&str>, edit: TextWriteEdit,
) -> Result<()> {
    let floor = meta.floor_version();
    let current = meta.current_text_checkpoint(key, place, visibility);
    match edit {
        TextWriteEdit::Advance(changes) => {
            if !current.is_some_and(|epochs| fits(text_place_step::Edit::Advance, typed_held(Some(epochs)))) {
                return Err(crate::errors::invalid_record());
            }
            meta.advance_text_epochs(key, place, changes)?;
        }
        TextWriteEdit::Seed { baseline, sources, changes } => {
            if !fits(text_place_step::Edit::Count, typed_held(current)) { return Err(crate::errors::invalid_record()); }
            let baseline = PlaceEpochs::from_sources(baseline, visibility, sources)?;
            let baseline = match meta.text_epochs(key, place).filter(|epochs| epochs.matches_visibility(visibility)) {
                Some(previous) => previous.with_restored_successor(baseline),
                None => baseline,
            };
            let next = baseline.apply_sources(meta.head(), changes, floor)?;
            meta.install_text_epochs(key.clone(), place.to_vec(), next);
        }
    }
    Ok(())
}

/// A masked payload is absent from both the replacement corpus and its retained epoch history.
/// Rebuild at the erase cut from the same before-image and staged writes on writer and replay.
pub(crate) fn republish_erased_corpora(
    write: &StagedWrite, effects: &[crate::record_effect::Effect], histories: &dyn RowHistories,
    base: &HeadState, meta: &mut rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> Result<()> {
    let (places, held) = collect_erased_places(effects, meta, corrected);
    if places.is_empty() { return Ok(()); }
    let snapshot = base.snapshot();
    let cut = meta.head();
    let erasures = erased_lineage_overlay(write, effects, snapshot, cut)?;
    let definitions = definitions(write, histories)?;
    republish_erased_places(&places, &held, &definitions, write, snapshot, histories, &erasures, cut, meta)
}

fn collect_erased_places<'e>(
    effects: &'e [crate::record_effect::Effect], meta: &mut rtdb_fold_persisted::history::DbHead,
    corrected: Option<&rtdb_fold_persisted::sections::TextEraseCorrections>,
) -> (BTreeSet<(&'e TableRef, Vec<u8>)>, BTreeSet<(&'e TableRef, Vec<u8>)>) {
    let mut places = BTreeSet::new();
    let mut held = BTreeSet::new();
    for effect in effects.iter().filter(|effect| effect.is_erase()) {
        if let Some((table, place)) = crate::text_erase::erased_epoch_place(effect) {
            if corrected.is_some_and(|evidence| evidence.covers_place(table, &place)) { continue; }
            if meta.holds_text_place_partials(table, &place) { continue; }
            if meta.text_checkpoints_at(table, &place).next().is_some() { held.insert((table, place.clone())); }
            meta.clear_text_place_epochs(table, &place);
            places.insert((table, place));
        }
    }
    (places, held)
}

fn erased_lineage_overlay(
    write: &StagedWrite, effects: &[crate::record_effect::Effect], snapshot: &Snapshot, cut: TimedCut,
) -> Result<LineageErasures> {
    use crate::record_effect::Effect;
    let mut erasures = snapshot.lineage_erasures().as_ref().clone();
    for (table, iid, ordinal) in write.erases()? {
        erasures.erase_through(&table, iid, EraseMark { time: cut.system_time, version: cut.basis.position(), ordinal });
    }
    for effect in effects {
        if let Effect::EraseVersions { table, iid, versions, .. } = effect {
            for version in versions {
                erasures.erase_version(table, *iid, *version, (cut.system_time, cut.basis.position()));
            }
        }
    }
    Ok(erasures)
}

fn republish_place_targets<'d>(
    table: &TableRef, definitions: &'d BTreeMap<TableName, Defined>, meta: &rtdb_fold_persisted::history::DbHead, cut: TimedCut,
) -> Option<(&'d Defined, Vec<IndexTarget<'d, ColumnDef>>)> {
    let name = TableName::new(&table.schema, &table.table)?;
    let defined = definitions.get(&name)?;
    if defined.def.valid_time() { return None; }
    let generation = meta.table(table).map_or(0, |definition| definition.generation);
    let targets: Vec<_> = index_targets(defined, generation, cut.system_time.0)
        .filter(|target| matches!(target.projection.kind, Kind::Text { .. })).collect();
    (!targets.is_empty()).then_some((defined, targets))
}

#[allow(clippy::too_many_arguments)]
fn republish_erased_places(
    places: &BTreeSet<(&TableRef, Vec<u8>)>, held: &BTreeSet<(&TableRef, Vec<u8>)>,
    definitions: &BTreeMap<TableName, Defined>, write: &StagedWrite, snapshot: &Snapshot,
    histories: &dyn RowHistories, erasures: &LineageErasures, cut: TimedCut,
    meta: &mut rtdb_fold_persisted::history::DbHead,
) -> Result<()> {
    for (table, place) in places {
        let Some((defined, targets)) = republish_place_targets(table, definitions, meta, cut) else { continue };
        let visibility = meta.visibility(table).cloned();
        let rows = place_after_erase(table, &place, write, snapshot, histories)?;
        if meta.placed() && rows.is_empty() && !held.contains(&(table, place.clone())) { continue; }
        for target in targets {
            let epoch = place_corpus(defined, &target, &place, cut, rows.values().cloned(), &erasures, snapshot, visibility.as_ref())?;
            meta.install_text_epochs(target.key, place.clone(), epoch);
        }
    }
    Ok(())
}

fn load_base_place_rows<'a>(
    table: &TableRef, place: &[u8], snapshot: &Snapshot, histories: &'a dyn RowHistories,
) -> Result<BTreeMap<Iid, std::borrow::Cow<'a, [StoredEvent]>>> {
    let mut rows = BTreeMap::new();
    if snapshot.contains_table(table) {
        for history in histories.place_rows(table, place)? {
            if let Some(first) = history.first() {
                rows.insert(first.iid, std::borrow::Cow::Borrowed(history));
            }
        }
    }
    Ok(rows)
}

fn is_put_at_place(event: &StoredEvent, place: &[u8]) -> bool {
    matches!(&event.operation, StoredOperation::Put(cells)
        if matches!(cells.get(ID), Some(Stored::Binary(key))
            if rtdb_value::place::split_key(key).is_some_and(|(here, _)| here == place)))
}

fn place_after_erase<'a>(
    table: &TableRef, place: &[u8], write: &StagedWrite, snapshot: &Snapshot, histories: &'a dyn RowHistories,
) -> Result<BTreeMap<Iid, std::borrow::Cow<'a, [StoredEvent]>>> {
    let mut rows = load_base_place_rows(table, place, snapshot, histories)?;
    if let Some(batch) = write.tables().get(table).and_then(|written| written.batch()) {
        for ordinal in 0..batch.len() {
            let event = batch.view().read_event(ordinal)?;
            if derive_step::place_after_erase_takes_event(is_put_at_place(&event, place), rows.contains_key(&event.iid)) {
                rows.entry(event.iid).or_default().to_mut().push(event);
            }
        }
    }
    for history in rows.values_mut() {
        let order = |event: &StoredEvent| std::cmp::Reverse(event.header().precedence());
        if !history.is_sorted_by_key(order) { history.to_mut().sort_unstable_by_key(order); }
    }
    Ok(rows)
}

fn live_event_refs(live: &rtdb_fold_persisted::live::LiveTable) -> impl Iterator<Item = Result<EventRef<'_>>> {
    live.batches().flat_map(|batch| (0..batch.len()).map(move |row| batch.view().borrow_event(row)))
}

/// The newest retained put of each registry row defines the typed table at this cut.
pub fn registry_definitions<'a>(events: impl IntoIterator<Item = &'a StoredEvent>) -> Result<BTreeMap<TableName, Defined>> {
    registry_from_events(events.into_iter().map(Ok), |event| event.header(), |event| {
        let StoredOperation::Put(stored) = &event.operation else { return Err(crate::errors::invalid_record()) };
        cells::decode_definition(stored)
    })
}

/// The typed registry read directly from the fork's retained pages.
pub fn registry_live_definitions(live: &rtdb_fold_persisted::live::LiveTable) -> Result<BTreeMap<TableName, Defined>> {
    registry_from_pages(live_event_refs(live))
}

fn registry_from_pages<'a>(events: impl Iterator<Item = Result<EventRef<'a>>>) -> Result<BTreeMap<TableName, Defined>> {
    registry_from_events(events, EventRef::header, |event| {
        cells::decode_definition_bytes(cells::event_binary(event, cells::DEFINITION_CELL))
    })
}

fn registry_from_events<E>(
    events: impl Iterator<Item = Result<E>>,
    header: impl Fn(&E) -> rtdb_value::time::EventHeader,
    decode: impl Fn(&E) -> Result<Defined>,
) -> Result<BTreeMap<TableName, Defined>> {
    let mut newest: BTreeMap<Iid, E> = BTreeMap::new();
    for event in events {
        let event = event?;
        let candidate = header(&event);
        let existing = newest.get(&candidate.iid);
        if derive_step::event_replaces_newest(existing.is_some(), existing.is_some_and(|held| header(held).precedence() < candidate.precedence())) {
            newest.insert(candidate.iid, event);
        }
    }
    let mut definitions = BTreeMap::new();
    for event in newest.into_values().filter(|event| header(event).op == EventOp::Put) {
        let defined = decode(&event)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}

/// Reads only the place and erasure identity of a stored put. The physical version coordinates are preserved by
/// compaction and fork births, while apply supplies the just-assigned version explicitly.
fn occupancy_posting(event: &StoredEvent, applied_at: Option<u64>) -> Result<Option<SignedEntry>> {
    use rtdb_typed::model::{PLACE, UNITS};

    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let invalid = || Anomaly::from_code(crate::errors::STORED_ROW, "A typed put has malformed place or attachment metadata");
    let Some(Stored::Binary(place)) = stored.get(PLACE) else { return Err(invalid()); };
    let units = match stored.get(UNITS) {
        None => Vec::new(),
        Some(Stored::List(units)) => units.iter().map(|unit| match unit.as_ref() {
            Stored::Binary(unit) => Ok(KeyId::of(unit)),
            _ => Err(invalid()),
        }).collect::<Result<Vec<_>>>()?,
        Some(_) => return Err(invalid()),
    };
    let at = applied_at.or_else(|| cells::written_position(stored))
        .or_else(|| event.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
        .ok_or_else(invalid)?;
    Ok(Some(occupancy::posting(place, version_of(event), at, event.valid_time.lower().0, units)))
}

/// The entries of one segment's rows alone (`events`, each committed at its own position and system time, applied in
/// commit order), as a filtered fork's birth file holds them: every put asserts its version and every later event of
/// its row retracts what it leaves with no visible valid time.
#[cfg(test)]
fn derive_rows(defined: &Defined, generation: u64, cut_time: Timestamp, events: Vec<StoredEvent>) -> Result<IndexDelta> {
    let indexes: Vec<_> = index_targets(defined, generation, cut_time.0).collect();
    derive_events(&indexes, &events, |_| Ok(true), |event| retained_image(defined, generation, event))
}

/// A filtered birth materializes the inherited sections from the exact retained events it copies.
pub fn derive_fork_rows(
    defined: &Defined, generation: u64, cut_time: Timestamp, live: &rtdb_fold_persisted::live::LiveTable,
) -> Result<IndexDelta> {
    derive_fork_events(defined, generation, cut_time, live_event_refs(live))
}

fn columnar_occupancy(defined: &Defined, event: &EventRef<'_>, at: Option<u64>) -> Result<SignedEntry> {
    let invalid = || Anomaly::from_code(crate::errors::STORED_ROW, "A typed put has malformed place or attachment metadata");
    let header = event.header();
    let place = cells::event_binary(event, rtdb_typed::model::PLACE).ok_or_else(invalid)?;
    let units = cells::event_units(event, &defined.def.table)?.map(|unit| unit.map(KeyId::of)).collect::<Result<Vec<_>>>()?;
    let at = at.or_else(|| cells::event_written_position(event))
        .or_else(|| header.position.and_then(|position| u64::try_from(position.transaction.0).ok()))
        .ok_or_else(invalid)?;
    Ok(occupancy::posting(place, header.version().into(), at, header.valid_time.lower().0, units))
}

fn derive_fork_events<'a>(
    defined: &Defined, generation: u64, cut_time: Timestamp, events: impl Iterator<Item = Result<EventRef<'a>>>,
) -> Result<IndexDelta> {
    let events = events.collect::<Result<Vec<_>>>()?;
    let indexes: Vec<_> = index_targets(defined, generation, cut_time.0).collect();
    let postings = events.iter().filter(|event| event.header().op == EventOp::Put)
        .map(|event| columnar_occupancy(defined, event, None)).collect::<Result<Vec<_>>>()?;
    let mut sections = derive_events(&indexes, &events, |_| Ok(true), |event| {
        let in_generation = !rtdb_fold_persisted::census::predates_generation(generation, cells::event_written_position(event));
        if event.header().op == EventOp::Put && in_generation { columnar_image(defined, event).map(Some) } else { Ok(None) }
    })?;
    sections.insert(occupancy::key(defined.def.table.table_ref()), postings);
    Ok(sections)
}

fn occupancy_section(events: &[StoredEvent]) -> Result<Section> {
    let postings = events.iter().filter_map(|event| occupancy_posting(event, None).transpose()).collect::<Result<Vec<_>>>()?;
    Ok(Section::new(postings))
}

/// Reconstruct both signs of each retained commit from the same derivation as apply.
/// The caller supplies complete changed-row histories and reports wholesale
/// invalidations before deriving them. Visibility is applied to an entry's
/// source version even when an invisible replacement caused its retraction.
/// A bounded aggregate observes every signed prefix in its range, including
/// prefixes outside the answer's validity and expiry clocks, and passes no window.
fn witness_event_position_valid(event: &StoredEvent, after_pos: u64) -> bool {
    let (has_pos, nonneg, at) = match event.position {
        Some(pos) => match u64::try_from(pos.transaction.0) {
            Ok(at) => (true, true, at),
            Err(_) => (true, false, 0),
        },
        None => (false, false, 0),
    };
    derive_step::witness_event_after_valid(has_pos, nonneg, at, after_pos)
}

fn collect_witness_target_commits(
    defined: &Defined, target: &IndexTarget<'_, ColumnDef>, delta: &IndexDelta,
    admitted: &BTreeSet<VersionId>, window: Option<ValidSlice>, live_at: Timestamp,
    commits: &mut BTreeMap<u64, IndexDelta>,
) {
    let sliced = carries_valid_slices(&target.projection);
    let current_text = matches!(target.projection.kind, Kind::Text { .. }) && !defined.def.valid_time();
    for entry in delta.get(&target.key).into_iter().flatten().filter(|entry| admitted.contains(&entry.version)) {
        if sliced && let Some(window) = window && witness_entry_slice_excluded(entry, current_text, window, live_at) {
            continue;
        }
        commits.entry(entry.at).or_default().entry(target.key.clone()).or_default().push(entry.clone());
    }
}

fn witness_entry_slice_excluded(entry: &SignedEntry, current_text: bool, window: ValidSlice, live_at: Timestamp) -> bool {
    let valid_at_commit = |slice: ValidSlice| {
        if current_text { slice.from <= entry.time && entry.time < slice.to }
        else { slice.from < window.to && window.from < slice.to }
    };
    let (has_expiry, expiry) = match entry.payload.last_chunk::<8>() {
        Some(bytes) => (true, i64::from_be_bytes(*bytes)),
        None => (false, 0),
    };
    !ValidSlice::split(&entry.key).is_some_and(|(_, slice)| valid_at_commit(slice))
        || derive_step::witness_entry_expired(has_expiry, expiry, live_at.0)
}

fn witness_section_window(
    valid: Option<rtdb_typed::filter::ValidSelect>, moving_valid_time: bool,
) -> Option<ValidSlice> {
    valid.map(|valid| if moving_valid_time { rtdb_typed::filter::ValidSelect::All } else { valid }.section_window())
}

fn witness_index_targets<'d>(
    defined: &'d Defined, generation: u64, after: TimedCut,
    footprint: &rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>,
) -> Vec<IndexTarget<'d, ColumnDef>> {
    let sections: BTreeSet<_> = footprint.sections().collect();
    index_targets(defined, generation, after.system_time.0).filter(|target| sections.contains(&target.key)).collect()
}

fn check_witness_committed_positions(events: &[&StoredEvent], after: TimedCut) -> Result<()> {
    if events.iter().filter(|event| crate::record_effect::event_after(event, after))
        .any(|event| !witness_event_position_valid(event, after.basis.position()))
    {
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn witness_admitted_versions(events: &[&StoredEvent], access: RowAccess<'_>, label_column: Option<&str>) -> BTreeSet<VersionId> {
    events.iter().filter_map(|event| {
        let StoredOperation::Put(stored) = &event.operation else { return None };
        access.admits_cell(label_column.and_then(|column| stored.get(column))).then(|| version_of(event))
    }).collect()
}

pub fn witness_commits(
    defined: &Defined, generation: u64, events: Vec<impl std::borrow::Borrow<StoredEvent>>, after: TimedCut,
    valid: Option<rtdb_typed::filter::ValidSelect>, access: RowAccess<'_>, label_column: Option<&str>, footprint: &rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>,
) -> Result<BTreeMap<u64, IndexDelta>> {
    let events = events.iter().map(std::borrow::Borrow::borrow).collect::<Vec<_>>();
    let time = footprint.total_time();
    let live_at = time.map_or(after.system_time, |time| time.frame.live_at);
    let window = witness_section_window(valid, time.is_some_and(|time| time.frame.moving_valid_time));
    let committed = |event: &StoredEvent| crate::record_effect::event_after(event, after);
    check_witness_committed_positions(&events, after)?;
    let indexes = witness_index_targets(defined, generation, after, footprint);
    let admitted = witness_admitted_versions(&events, access, label_column);
    let delta = derive_events(&indexes, events.iter().copied(), |event| Ok(committed(event)), |event| retained_image(defined, generation, event))?;
    let mut commits = BTreeMap::<u64, IndexDelta>::new();
    for target in indexes {
        let target_live_at = footprint.live_at(&target.key).map_or(live_at, |t| t);
        collect_witness_target_commits(defined, &target, &delta, &admitted, window, target_live_at, &mut commits);
    }
    Ok(commits)
}

/// The retained put as the typed projection reads it, excluding rows from an earlier table generation.
fn retained_image(defined: &Defined, generation: u64, event: &StoredEvent) -> Result<Option<Image>> {
    match &event.operation {
        StoredOperation::Put(stored)
            if derive_step::retained_put_in_generation(true, rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored))) =>
        {
            image(defined, event, stored).map(Some)
        }
        _ => Ok(None),
    }
}

/// The typed store's [`SectionDerivation`] over the tables `definitions` defines at the read: what derives a file's
/// section of one of their indexes again where its stored one is missing or damaged, or where a staged
/// generation has none yet.
pub struct TypedDerivation {
    pub cut_time: Timestamp,
    pub definitions: BTreeMap<TableName, Defined>,
}

impl SectionDerivation for TypedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if occupancy::is_occupancy(key) { return occupancy_section(file); }
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.definitions.get(&name).ok_or_else(missing)?;
        let target = index_targets(defined, key.generation, self.cut_time.0).find(|held| held.key == *key).ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

/// The generation models are held with the definition at the cut for repair and backfill.
pub struct RoutedDerivation {
    pub base: TypedDerivation,
    pub routers: Vec<CommittedRouter>,
}

impl SectionDerivation for RoutedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let Some(router) = self.routers.iter().find(|router| router.key == *key) else {
            return self.base.derive(key, file, histories);
        };
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.base.definitions.get(&name).ok_or_else(missing)?;
        let target = router_target(defined, router, self.base.cut_time.0)?.ok_or_else(missing)?;
        derive_file(&target, file, histories, |event| retained_image(defined, key.generation, event))
    }
}

/// Re-derives a file from the projection that owns the section key at the supplied cut.
struct DatabaseDerivation {
    typed: RoutedDerivation,
    sql: SqlDerivation,
}

impl SectionDerivation for DatabaseDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if self.sql.maintains(key) {
            return self.sql.derive(key, file, histories);
        }
        if let Some(router) = self.typed.routers.iter().find(|router| router.key == *key)
            && let Some((target, class)) = self.sql.router_target(router)?
        {
            return rtdb_fold_persisted::index::sql::derive_target(&target, class, file, histories);
        }
        self.typed.derive(key, file, histories)
    }
}

/// The bytes one read of the definition registry may hold.
const REGISTRY_READ_BYTES: u64 = 64 << 20;

/// The typed store's [`Projections`]: at a head, the definitions the registry holds, and the key of every index they
/// maintain under each table's generation there.
pub struct TypedProjections;

#[async_trait::async_trait]
impl Projections for TypedProjections {
    async fn detached_stages(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<BTreeSet<[u8; 32]>> {
        use rtdb_fold_persisted::persisted::{ReadKey, read_with_limit};

        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(BTreeSet::new()) };
        let registry = cells::definitions();
        let id = cells::definition_id(&name);
        let iid = rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry));
        let cut = head.cut();
        let reads = read_with_limit(head, storage, &BTreeSet::from([ReadKey::Point { table: registry.clone(), iid }]), cut, REGISTRY_READ_BYTES).await?;
        let events = reads.point(&registry, iid)?;
        let current = registry_definitions(events)?.remove(&name);
        let mut history = Vec::new();
        for event in events {
            if let StoredOperation::Put(stored) = &event.operation {
                history.push(cells::decode_definition(stored)?);
            }
        }
        Ok(detached_stage_identities(current.as_ref(), &history, cut.system_time))
    }

    async fn maintained(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<Maintained> {
        let stage_time = maintenance_stage_time(&head.meta)?;
        self.maintained_for(head, storage, head.cut(), stage_time, Some(table)).await
    }
}

fn maintenance_stage_time(head: &rtdb_fold_persisted::history::DbHead) -> Result<Timestamp> {
    use crate::system_time::{TimeReq, assign, time_refusal};

    let predecessor = head.head().system_time.max(head.last_restore_commit().unwrap_or(Timestamp::MIN));
    let lower = head.witnessed_lo().unwrap_or(Timestamp::MIN);
    assign(None, Some(predecessor.0), TimeReq::Observed(lower.0)).map(Timestamp).map_err(time_refusal)
}

fn detached_stage_identities(
    current: Option<&Defined>, history: &[Defined], now: Timestamp,
) -> BTreeSet<[u8; 32]> {
    use rtdb_typed::index_projection::staged_projections;

    let mut protected = BTreeSet::new();
    if let Some(current) = current {
        // The ordered decision must remove the lease before its files can retire.
        for stage in &current.staged {
            protected.extend(staged_projections(&current.def, stage).map(|p| p.identity()));
        }
    }

    let mut candidates = BTreeSet::new();
    for defined in history {
        protected.extend(section_keys(&defined.def, 0).map(|(.., key)| key.identity));
        for stage in defined.staged.iter().filter(|stage| !rtdb_index::lifecycle::stage_live_at(now.0, stage.expires_at_micros)) {
            candidates.extend(staged_projections(&defined.def, stage).map(|p| p.identity()));
        }
    }
    candidates.difference(&protected).copied().collect()
}

impl TypedProjections {
    async fn check_backfill_maintained(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef, identity: [u8; 32], generation: u64,
    ) -> Result<()> {
        let cut = head.cut();
        let maintained = self.maintained_for(head, storage, cut, cut.system_time, Some(table)).await?;
        if !maintained.keys.iter().any(|key| key.identity == identity && key.generation == generation) {
            return Err(section_publication_moved());
        }
        Ok(())
    }

    async fn retiring_identities(
        head: &HeadState, table: &TableRef, retired: &BTreeSet<rtdb_value::object::ObjectName>,
    ) -> Result<BTreeSet<[u8; 32]>> {
        if retired.is_empty() { return Ok(BTreeSet::new()); }
        let tries = head.catalog().tries(table).await?;
        Ok(tries.files().iter().flat_map(|file| file.descriptor.index_objects())
            .filter_map(|(identity, name)| retired.contains(&name).then_some(identity)).collect())
    }

    fn retired_publication_files(record: &rtdb_catalog::PublishRecord) -> BTreeSet<rtdb_value::object::ObjectName> {
        use rtdb_catalog::Retirement;
        record.retirements().iter().filter_map(|retirement| match retirement {
            Retirement::File(name) => Some(*name),
            Retirement::Version { .. } => None,
        }).collect()
    }

    /// A retirement planned at a catalog root must still be safe at the writer's ordering point.
    pub async fn check_section_publication(
        &self, head: &HeadState, storage: &Arc<BufferPool>, record: &rtdb_catalog::PublishRecord,
    ) -> Result<()> {
        let retired = Self::retired_publication_files(record);
        let backfill = record.index_backfill();
        let added: BTreeSet<_> = record.wire().outputs.iter().flat_map(|file| file.index_objects())
            .map(|(identity, _)| identity).collect();
        if !derive_step::section_publication_needs_check(retired.is_empty(), added.is_empty(), backfill.is_some()) { return Ok(()); }
        let Ok(table) = head.catalog().published_table(record) else { return Ok(()) };
        if let Some((identity, generation)) = backfill {
            self.check_backfill_maintained(head, storage, table, identity, generation).await?;
        }
        let retiring = Self::retiring_identities(head, table, &retired).await?;
        if derive_step::section_publication_needs_detached_check(retiring.is_empty(), added.is_empty()) {
            let mut detached = self.detached_stages(head, storage, table).await?;
            detached.extend(rtdb_fold_persisted::index::sql::detached_ordered(&head.meta, table, head.cut())?);
            if !derive_step::section_publication_detached_valid(retiring.is_subset(&detached), added.is_disjoint(&detached)) {
                return Err(section_publication_moved());
            }
        }
        Ok(())
    }

    async fn read_maintained_registry_and_routers(
        head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_value::coord::TimedCut, table: Option<&TableRef>,
    ) -> Result<(BTreeMap<TableName, Defined>, Vec<CommittedRouter>)> {
        use crate::record_effect::whole_table;
        use rtdb_fold_persisted::persisted::ReadKey;
        let registry = cells::definitions();
        let router_tables = [router_generations_table(), router_models_table()];
        let point = table.and_then(|table| TableName::new(&table.schema, &table.table)).map(|table| {
            let id = cells::definition_id(&table);
            rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry))
        });
        let plan = derive_step::registry_read_plan(table.is_some(), point.is_some());
        let mut keys = BTreeSet::new();
        match (plan, point) {
            (RegistryReadPlan::WholeTable, _) => { keys.insert(whole_table(&registry)); }
            (RegistryReadPlan::Point, Some(iid)) => { keys.insert(ReadKey::Point { table: registry.clone(), iid }); }
            _ => {}
        }
        let routed = head.snapshot().contains_table(&router_tables[0]);
        if routed { keys.extend(router_tables.iter().map(whole_table)); }
        let reads = rtdb_fold_persisted::persisted::read_with_limit(head, storage, &keys, cut, REGISTRY_READ_BYTES).await?;
        let definitions = match (plan, point) {
            (RegistryReadPlan::Point, Some(iid)) => registry_definitions(reads.point(&registry, iid)?)?,
            (RegistryReadPlan::WholeTable, _) => registry_definitions(reads.range(&registry, &[], &[])?.iter().flat_map(|(_, events)| events))?,
            _ => BTreeMap::new(),
        };
        let routers = if routed {
            committed_routers(&reads.catalog_rows(&router_tables[0])?, &reads.catalog_rows(&router_tables[1])?, head.snapshot())?
        } else { Vec::new() };
        Ok((definitions, routers))
    }

    fn router_section_key(
        head: &HeadState, cut: rtdb_value::coord::TimedCut, lease_time: Timestamp,
        definitions: &BTreeMap<TableName, Defined>, router: &CommittedRouter,
    ) -> Result<Option<SectionKey>> {
        let scope = &router.generation.id().scope;
        let Some(name) = TableName::new(&scope.table.schema, &scope.table.table) else { return Ok(None); };
        let Some(defined) = definitions.get(&name) else { return Ok(None); };
        let gen_matches = head.meta.definition_at_version(&scope.table, cut.basis.version())
            .is_some_and(|def| def.generation == scope.table_generation);
        Ok((gen_matches && router_target(defined, router, lease_time.0)?.is_some()).then(|| router.key.clone()))
    }

    fn collect_maintained_section_keys(
        head: &HeadState, cut: rtdb_value::coord::TimedCut, lease_time: Timestamp,
        definitions: &BTreeMap<TableName, Defined>, routers: &[CommittedRouter], sql: &SqlDerivation,
        table: Option<&TableRef>,
    ) -> Result<Vec<SectionKey>> {
        let mut keys: Vec<_> = definitions.values().flat_map(|defined| {
            let table = defined.def.table.table_ref();
            let generation = head.meta.definition_at_version(&table, cut.basis.version()).map_or(0, |definition| definition.generation);
            std::iter::once(occupancy::key(table))
                .chain(maintained_keys(defined, generation, lease_time.0).map(|(.., key)| key)).collect::<Vec<_>>()
        }).collect();
        for router in routers {
            if let Some(key) = Self::router_section_key(head, cut, lease_time, definitions, router)? { keys.push(key); }
            if sql.router_target(router)?.is_some() { keys.push(router.key.clone()); }
        }
        keys.extend(sql.keys().cloned());
        keys.retain(|key| table.is_none_or(|table| &key.table == table));
        Ok(keys)
    }

    async fn maintained_for(
        &self, head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_value::coord::TimedCut,
        lease_time: Timestamp, table: Option<&TableRef>,
    ) -> Result<Maintained> {
        let (definitions, routers) = Self::read_maintained_registry_and_routers(head, storage, cut, table).await?;
        let time = cut.system_time;
        // The SQL declarations resolve here beside the typed definitions, at the same cut: one resolution path.
        let declarations = rtdb_fold_persisted::index::declarations_at(&head.meta, cut.basis.version());
        let sql = SqlDerivation::at(&head.meta, head.snapshot(), cut.basis.version(), lease_time, table)?;
        let keys = Self::collect_maintained_section_keys(head, cut, lease_time, &definitions, &routers, &sql, table)?;
        let typed = RoutedDerivation { base: TypedDerivation { cut_time: time, definitions }, routers };
        Ok(Maintained { keys, derivation: Box::new(DatabaseDerivation { typed, sql }), declarations })
    }
}

fn section_publication_moved() -> Anomaly {
    Anomaly::publication_moved(
        rtdb_value::error::PublicationMoveCause::Root,
        "Index section publication no longer matches the ordered table definition",
    )
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::index::derive::derive_event;
    use rtdb_index::derive::entry_row;
    use rtdb_text_epochs::epochs::CorpusDelta;
    use rtdb_index::ranked_sections::RankedSectionsAtPlace;
    use rtdb_index::section::{EraseMask, IndexRead, Section};
    use rtdb_typed::{index_projection::{projection, section_key}, query::Staged, text::{ScoredText, TextRead}};
    use rtdb_value::{position::TxId, time::{EventPosition, Interval}, timestamp::Timestamp};

    use super::*;
    use rtdb_typed::{seek::ordered_prefix, model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, TableDef, ValidTime, Value}};

    fn rank_text<'r>(
        text: &TextRead<'_>, partitions: &[(&BTreeSet<Vec<u8>>, IndexRead<'_>)],
        staged: &Staged, additions: impl Iterator<Item = &'r Row>,
    ) -> ScoredText<'r> {
        let sources: Vec<_> = partitions.iter().enumerate().flat_map(|(partition, (places, sections))| {
            places.iter().map(move |place| (partition, RankedSectionsAtPlace { place, sections: *sections }))
        }).collect();
        let corpus = text.combine_statistics(
            sources.iter().map(|(_, source)| text.statistics(source, staged)), additions, "part",
        );
        let mut hits = Vec::new();
        for (partition, source) in sources {
            hits.extend(text.score(&source, &corpus, staged, partition).unwrap());
        }
        text.finish(corpus, hits)
    }

    fn test_page(events: &[StoredEvent]) -> Arc<rtdb_fold_persisted::live::IndexBatch> {
        use rtdb_budget::memory::MemoryBudget;
        use rtdb_fold_persisted::live::IndexBatch;
        IndexBatch::copy_events(events, &Default::default(), &MemoryBudget::new(1 << 24)).unwrap()
    }

    fn parts() -> Defined {
        Defined::fresh(TableDef {
            table: TableName::new("app", "parts").unwrap(),
            columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
            domain: None,
            rewind_exempt: false,
        })
    }

    /// An erase of versions writes no row, and its record is the only one that can take their ends out of the deadline index.
    #[test]
    fn an_erase_gives_up_the_ends_that_no_version_left_has() {
        let table = TableRef::new("app", "parts");
        let iid = Iid([1; 16]);
        let name = |version| VersionName { time: 10, version, ordinal: 0 };
        let mark = |version| EraseMark { time: Timestamp(10), version, ordinal: 0 };
        let ends = |held: &[(u64, i64)]| RowEnds {
            row_key: (!held.is_empty()).then(|| b"home/a".to_vec()),
            ends: held.iter().map(|&(version, at)| Ending { name: name(version), at }).collect(),
        };
        let changed = |erased: &[u64], before: &[(u64, i64)], after: &[(u64, i64)]| {
            let marks: Vec<_> = erased.iter().map(|&version| mark(version)).collect();
            let mut changes = BTreeMap::new();
            ExpiryChanges::beside(&mut changes, &[(&table, iid, marks.as_slice())]).move_row(&table, iid, &ends(before), &ends(after));
            changes.into_iter().map(|(deadline, armed)| (deadline.at_micros, armed)).collect::<Vec<_>>()
        };
        assert_eq!(changed(&[1], &[(1, 50)], &[(1, 50)]), [(50, false)], "the last version of the row");
        assert!(changed(&[1], &[(1, 50), (2, 50)], &[(1, 50), (2, 50)]).is_empty(), "another version has the same end");
        assert_eq!(changed(&[1], &[(1, 50), (2, 60)], &[(2, 60), (3, 70)]), [(50, false), (70, true)], "beside a change of the row");
    }

    #[test]
    fn maintenance_stage_time_uses_the_folded_witness_and_the_ordered_successor() -> Result<()> {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_index::lifecycle::stage_live_at;
        use rtdb_value::coord::{Cut, TimedCut};

        let db = [1; 16];
        let head = DbHead::genesis(db).advance(TimedCut { basis: Cut::new(db, 1), system_time: Timestamp(98) })?;
        let before = head.witnessed(Timestamp(98));
        let elapsed = before.witnessed(Timestamp(100)).witnessed(Timestamp(97));
        assert_eq!(maintenance_stage_time(&before)?, Timestamp(99));
        assert!(stage_live_at(maintenance_stage_time(&before)?.0, 100));
        assert_eq!(maintenance_stage_time(&elapsed)?, Timestamp(100));
        assert!(!stage_live_at(maintenance_stage_time(&elapsed)?.0, 100));

        let at_deadline = before.advance(TimedCut { basis: Cut::new(db, 2), system_time: Timestamp(99) })?;
        assert_eq!(maintenance_stage_time(&at_deadline)?, Timestamp(100));
        let exhausted = at_deadline.advance(TimedCut { basis: Cut::new(db, 3), system_time: Timestamp(i64::MAX - 1) })?;
        assert_eq!(maintenance_stage_time(&exhausted).unwrap_err().code, crate::errors::TIME_OVERFLOW);
        Ok(())
    }

    #[test]
    fn only_a_detached_stage_without_a_retained_active_definition_can_retire() {
        let active = parts();
        let mut unattached = active.clone();
        let index = unattached.def.indexes.pop().unwrap();
        let mut held = unattached.clone();
        held.staged.push(rtdb_typed::model::StagedIndex {
            index, added_columns: Vec::new(), target_expires: false, owner: b"first".to_vec(),
            expires_at_micros: 10, seed: None,
        });
        let history = std::slice::from_ref(&held);
        let (_, _, key) = section_keys(&active.def, 0).next().unwrap();
        assert!(detached_stage_identities(Some(&unattached), history, Timestamp(9)).is_empty());
        assert!(detached_stage_identities(Some(&held), history, Timestamp(10)).is_empty());
        assert_eq!(detached_stage_identities(Some(&unattached), history, Timestamp(10)), [key.identity].into());
        let mut renewed = held.clone();
        renewed.staged[0].expires_at_micros = 20;
        assert!(detached_stage_identities(Some(&renewed), history, Timestamp(10)).is_empty());
        assert!(detached_stage_identities(Some(&unattached), &[held, active], Timestamp(10)).is_empty());
    }

    fn row(id: &[u8], part: &[u8]) -> Row {
        Row {
            id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: [("part".to_owned(), Value::Binary(part.to_vec()))].into(),
        }
    }

    fn event(iid: u8, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), origin: None, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(at * 10), commit_position: 0, valid_time: Interval::ALL, operation,
            recency: None,
        }
    }

    fn put(iid: u8, at: i64, version: &Row) -> StoredEvent {
        let mut stored = cells::cells(version).unwrap();
        stored.insert(ID.to_owned(), Stored::Binary(version.key()));
        event(iid, at, StoredOperation::Put(stored))
    }

    /// (Unrun.) The build of a vector index names the row that it cannot hold, and goes on once the row was put right.
    #[test]
    fn the_build_of_a_vector_index_stops_at_the_row_of_a_zero_vector() {
        use rtdb_typed::model::F32;
        let table = TableName::new("app", "docs").unwrap();
        let defined = Defined::fresh(TableDef {
            table: table.clone(),
            columns: vec![ColumnDef { name: "vector".to_owned(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_vector".to_owned(), kind: IndexKind::Vector {
                column: "vector".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default(),
            } }],
            valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        });
        let derivation = TypedDerivation { cut_time: Timestamp(100), definitions: [(table, defined.clone())].into() };
        let (_, _, key) = section_keys(&defined.def, 0).next().unwrap();
        let vector = |id: &[u8], components: Option<[f32; 2]>| Row {
            columns: components.map(|components| ("vector".to_owned(), Value::Vector(components.map(F32).to_vec()))).into_iter().collect(),
            ..row(id, b"")
        };
        let good = put(1, 1, &vector(b"a", Some([1.0, 0.0])));
        let zero = put(2, 2, &vector(b"b", Some([0.0, -0.0])));
        let none = put(3, 3, &vector(b"c", None));
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> =
            [&good, &zero, &none].into_iter().map(|event| (event.iid, vec![event.clone()])).collect();
        let file = [good.clone(), zero.clone(), none.clone()];
        let error = derivation.derive(&key, &file, &histories).unwrap_err();
        assert_eq!(error.code.name, rtdb_value::errors::VECTOR_ZERO_NORM.name);
        assert!(derivation.derive(&key, &[good], &histories).is_ok(), "only the rows of the file are to blame");
        assert!(derivation.derive(&key, &[none], &histories).is_ok(), "a row without a vector is no answer of a search");
        assert!(derivation.derive(&key, &[zero.clone()], &histories).is_err());
        histories.insert(zero.iid, vec![put(2, 4, &vector(b"b", Some([0.0, 1.0]))), zero]);
        assert!(derivation.derive(&key, &file, &histories).is_ok(), "a later version put the row right");
    }

    fn hits(sections: &[Section], cut: u64, part: &[u8]) -> Vec<Vec<u8>> {
        let mask = EraseMask::default();
        let range = ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap();
        IndexRead::new(sections, cut, &mask).scan(&range).into_iter()
            .map(|entry| entry_row(&entry.key, 1).unwrap()).collect()
    }

    #[test]
    fn retained_occupancy_keeps_the_same_start_at_apply_and_rebuild() {
        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let mut stored = put(1, 1, &row(b"prior", b"p"));
        stored.valid_time = Interval::from_micros(17, 25).unwrap();
        let batch = test_page(std::slice::from_ref(&stored));
        let view = batch.view();
        let event = view.borrow_event(0).unwrap();
        let applied = columnar_occupancy(&defined, &event, Some(1)).unwrap();
        assert_eq!(occupancy::valid_from(&applied).unwrap(), 17);
        assert_eq!(occupancy_section(&[stored]).unwrap().entries(), &[applied]);
    }

    #[test]
    fn retained_occupancy_materializes_the_filtered_fork_including_deleted_places() {
        let defined = parts();
        let key = occupancy::key(defined.def.table.table_ref());
        let mut ancestor = row(b"prior", b"p");
        ancestor.place = b"inherited".to_vec();
        let batch = test_page(&[put(1, 1, &ancestor), event(1, 2, StoredOperation::DELETE)]);
        let events = (0..batch.len()).map(|row| batch.view().borrow_event(row));
        let inherited = derive_fork_events(&defined, 0, Timestamp(20), events).unwrap().remove(&key).unwrap();
        let mut child = row(b"next", b"p");
        child.place = b"own".to_vec();
        let sections = [Section::new(inherited), occupancy_section(&[put(2, 4, &child)]).unwrap()];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 4, &mask);
        let places = occupancy::extents(&read, &occupancy::after(None), 0).map(|extent| extent.unwrap().place).collect::<Vec<_>>();
        assert_eq!(places, [b"inherited".to_vec(), b"own".to_vec()]);
    }

    #[test]
    fn a_row_s_versions_assert_their_entries_and_each_retracts_the_one_it_ends() {
        let defined = parts();
        let (first, second) = (row(b"r", b"a"), row(b"r", b"b"));
        let events = vec![put(1, 2, &second), put(1, 1, &first), put(2, 3, &row(b"s", b"a")), event(2, 4, StoredOperation::DELETE)];
        let derived = derive_rows(&defined, 0, Timestamp(10), events).unwrap();
        let (key, entries) = derived.into_iter().next().unwrap();
        assert_eq!(key, section_key(&defined.def, "by_part", 0).unwrap());
        let sections = [Section::new(entries)];
        assert_eq!(hits(&sections, 1, b"a"), [first.key()]);
        assert!(hits(&sections, 2, b"a").is_empty(), "the second version retracts the first's entry");
        assert_eq!(hits(&sections, 2, b"b"), [second.key()]);
        assert_eq!(hits(&sections, 3, b"a"), [row(b"s", b"a").key()]);
        assert!(hits(&sections, 4, b"a").is_empty(), "a delete retracts the entry of the version it ends");
    }

    #[test]
    fn a_file_s_section_derived_again_from_its_rows_and_their_histories_equals_the_one_written_at_apply() {
        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let (first, second, other) = (row(b"r", b"a"), row(b"r", b"b"), row(b"s", b"a"));
        let older = vec![put(1, 1, &first), put(2, 3, &other)];
        let newer = vec![put(1, 2, &second), event(2, 4, StoredOperation::DELETE)];
        let written = derive_rows(&defined, 0, Timestamp(10), [older.clone(), newer.clone()].concat()).unwrap().remove(&key).unwrap();
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
        for event in [older.clone(), newer.clone()].concat() { histories.entry(event.iid).or_default().insert(0, event); }
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) };
        let parts = [derivation.derive(&key, &older, &histories).unwrap(), derivation.derive(&key, &newer, &histories).unwrap()];
        assert_eq!(Section::new(parts.iter().flat_map(|part| part.entries().to_vec()).collect()), Section::new(written.clone()));
        assert!(parts[1].entries().iter().any(|entry| entry.sign == rtdb_index::section::Sign::Minus),
            "the newer file retracts the versions its events end, though they lie in the older file");
        for cut in 1..=4 {
            assert_eq!(hits(&parts, cut, b"a"), hits(&[Section::new(written.clone())], cut, b"a"));
        }
        let shortened = Section::new(parts[0].entries().iter()
            .filter(|entry| entry.version != version_of(&older[1])).cloned().collect());
        let readable = Section::decode(&shortened.encode()).unwrap();
        assert!(hits(&[readable, parts[1].clone()], 3, b"a").is_empty());
        assert_eq!(hits(&parts, 3, b"a"), [other.key()]);
        let mut missing = histories.clone();
        missing.remove(&older[1].iid);
        assert!(derivation.derive(&key, &older, &missing).is_err());
        let unknown = SectionKey { identity: [9; 32], ..key };
        assert!(derivation.derive(&unknown, &older, &histories).is_err(), "a key naming no index of the table derives nothing");
    }

    #[test]
    fn file_repair_preserves_slices_retracted_from_a_version_in_another_file() {
        use rtdb_index::section::ScanDirection;
        use rtdb_value::time::TemporalBounds;

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let mut older = put(1, 1, &row(b"r", b"a"));
        older.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut newer = put(1, 2, &row(b"r", b"b"));
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let histories = BTreeMap::from([(older.iid, vec![newer.clone(), older.clone()])]);
        let derivation = TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) };
        let sections = [
            derivation.derive(&key, std::slice::from_ref(&older), &histories).unwrap(),
            derivation.derive(&key, std::slice::from_ref(&newer), &histories).unwrap(),
        ];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 2, &mask);
        let range = rtdb_value::index_key::prefix_range(rtdb_value::index_key::ordered_place(b"home"));
        let versions = |system_from, valid_from| {
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system_from, system_from + 1).unwrap(),
                valid_time: Interval::from_micros(valid_from, valid_from + 1).unwrap(),
            };
            read.entries_bitemporal(&range, ScanDirection::Forward, bounds, 20)
                .map(|entry| entry.version).collect::<Vec<_>>()
        };
        assert_eq!(versions(10, 15), [version_of(&older)]);
        assert_eq!(versions(20, 15), [version_of(&newer)]);
        assert_eq!(versions(20, 5), [version_of(&older)]);
        assert_eq!(versions(20, 25), [version_of(&older)]);
    }

    #[test]
    fn the_ordered_and_text_projections_are_maintained_with_distinct_keys() {
        let mut defined = parts();
        defined.def.indexes.push(IndexDef {
            name: "by_text".to_owned(),
            kind: IndexKind::Text { column: "part".to_owned(), analyzer: Default::default(), filter_fields: Vec::new() },
        });
        assert_eq!(section_keys(&defined.def, 7).map(|(name, ..)| name).collect::<Vec<_>>(), ["by_part", "by_text"]);
        assert_ne!(section_key(&defined.def, "by_text", 7), section_key(&defined.def, "by_part", 7));
        assert_eq!(section_key(&defined.def, "by_part", 7).unwrap().generation, 7);
    }

    #[test]
    fn total_retractions_preserve_the_valid_fragments_and_respect_expiry_and_erase() {
        use rtdb_typed::filter::ValidSelect;
        use rtdb_index::total;

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        defined.def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Total { group_by: vec!["part".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, };
        let mut original = row(b"a", b"one");
        original.columns.insert("amount".into(), Value::Int64(7));
        let mut overwrite = original.clone();
        overwrite.columns.insert("amount".into(), Value::Int64(11));
        overwrite.expires = Some(25);
        let mut before = put(1, 1, &original);
        before.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut after = put(1, 2, &overwrite);
        after.valid_time = Interval::from_micros(10, 20).unwrap();
        let erased = EraseMask::new([version_of(&before)]);
        let mask = EraseMask::default();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![before, after]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let ranges = [ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()];
        let total = |cut, valid: ValidSelect, now, mask| {
            total::answer(&IndexRead::new(&sections, cut, mask), &ranges, valid.section_window(), now, 1, total::Overflow::Refuse).unwrap()
        };
        assert_eq!(total(1, ValidSelect::All, 10, &mask), total::Total { count: 1, sums: vec![7] });
        assert_eq!(total(2, ValidSelect::All, 20, &mask), total::Total { count: 3, sums: vec![25] });
        assert_eq!(total(2, ValidSelect::At(15), 20, &mask), total::Total { count: 1, sums: vec![11] });
        assert_eq!(total(2, ValidSelect::All, 25, &mask), total::Total { count: 2, sums: vec![14] });
        assert_eq!(total(2, ValidSelect::All, 20, &erased), total::Total { count: 1, sums: vec![11] });
    }

    #[test]
    fn typed_text_replays_the_ordered_source_transition_under_an_ahead_erase_mask() -> Result<()> {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_value::{coord::{Cut, Version}, schema::Framed};

        struct Histories { definition: StoredEvent, previous: Option<StoredEvent> }

        impl RowHistories for Histories {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { Ok(self.previous.as_slice()) }

            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { Ok(self.previous.as_slice()) }

            fn shown(&self, _: &ShownRead) -> Result<&Shown> { panic!("a replay reads no labels") }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> {
                panic!("an already seeded place has no bootstrap read")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                Ok(vec![std::slice::from_ref(&self.definition)])
            }

        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let base = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let image = |text| {
            let mut row = row(b"a", b"");
            row.columns.insert("part".into(), Value::Utf8(text));
            row
        };
        let mut buf = TransactionBuffer::new(
            base.snapshot().clone(),
            rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(now.basis.position() as i64), system_time: now.system_time },
            memory,
        )?;
        let StoredOperation::Put(stored) = put(1, 3, &image("one two three four".into())).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let event_now = write.tables()[&table].batch().unwrap().view().read_event(0)?;
        let mut previous = put(1, 1, &image("zero".into()));
        previous.iid = event_now.iid;
        let checkpoint = place_corpus(
            &defined, &target, b"home", before, [vec![previous.clone()]], base.snapshot().lineage_erasures(), base.snapshot(), None,
        )?;
        let mut base_meta = (**base.meta).clone();
        base_meta.install_text_epochs(key.clone(), b"home".to_vec(), checkpoint);
        let base = base.with_meta(Arc::new(base_meta));
        let definition = event(2, 1, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let histories = Histories { definition: definition.clone(), previous: Some(previous.clone()) };
        let mut captured = TextWriteProjections::new();
        let mut sql = SqlTextWriteProjections::new();
        let mut retiring = TextEraseSources::new();
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &histories, &base, &mut decided, &[], None, TextPublication::Author {
            writes: &mut captured, sql: &mut sql, erases: &mut retiring, due: &mut crate::index_derive::DueRoom::beside(&[]),
        }, None)?;
        let encoded = Framed::encode(&TextWriteUpdates::new(now, captured, sql)?)?;
        let evidence = encoded.decode()?;

        let mut masks = LineageErasures::default();
        masks.erase_version(&table, previous.iid, EraseMark { time: previous.system_from, version: previous.header().version().transaction_version().0, ordinal: previous.header().ordinal() }, (Timestamp(40), 0));
        let masked = base.with_lineage_erasures(Arc::new(masks));
        let mut replayed = masked.meta.advance(now)?;
        let missing = Histories { definition, previous: None };
        derive_write(&write, 3, &missing, &masked, &mut replayed, &[], None, TextPublication::Replay(&evidence), None)?;
        let stats = |head: &rtdb_fold_persisted::history::DbHead| {
            head.text_epochs(&key, b"home").unwrap().statistics(Version(3), &[]).unwrap()
        };
        assert_eq!(stats(&decided), stats(&replayed));
        let (_, updated) = stats(&replayed);
        assert_eq!((updated.documents, updated.length), (1, 4));
        Ok(())
    }

    /// SHARD-v2 R57 §3.1, the double count (#2): an owner that holds a partial of a place, and no set, folds a write's deltas
    /// into its partial and never seeds a set from its own rows: `place_rows` is never read. GUESSED fixtures (unrun): the
    /// partial is installed directly, as a receiver of moved rows holds one after a delete of a moved row.
    #[test]
    fn a_shared_place_s_write_folds_into_the_owner_s_partial_and_recounts_nothing() -> Result<()> {
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_value::coord::{Cut, Version};

        struct Histories { definition: StoredEvent }

        impl RowHistories for Histories {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn shown(&self, _: &ShownRead) -> Result<&Shown> { panic!("a put takes no row whole") }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> {
                panic!("an owner of a shared place never recounts its rows")
            }

            fn catalog_rows(&self, _: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                Ok(vec![std::slice::from_ref(&self.definition)])
            }

        }

        let cut = |at, clock| TimedCut { basis: Cut::new([1; 16], at), system_time: Timestamp(clock) };
        let before = cut(2, 20);
        let now = cut(3, 30);
        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let target = index_targets(&defined, 0, now.system_time.0).next().unwrap();
        let key = target.key.clone();
        let table = key.table.clone();
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut genesis = rtdb_fold_persisted::history::DbHead::genesis([1; 16]).advance(before)?;
        // The receiver's partial after a delete of a moved row the giver still counts: one document below zero.
        let moved = rtdb_index::projection::VersionId { iid: [9; 16], system_from: 1, version: 0, ordinal: 1 };
        let retracted = (None, PartitionDelta {
            corpus: CorpusDelta { documents: -1, length: -2, frequencies: BTreeMap::new() }, ..PartitionDelta::default()
        });
        genesis.fold_text_partial(&key, b"home", Version(2), &BTreeMap::from([(moved, retracted)]))?;
        let base = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), genesis, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let mut image = row(b"a", b"");
        image.columns.insert("part".into(), Value::Utf8("one two".into()));
        let mut buf = TransactionBuffer::new(
            base.snapshot().clone(),
            rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(now.basis.position() as i64), system_time: now.system_time },
            memory,
        )?;
        let StoredOperation::Put(stored) = put(1, 3, &image).operation else { unreachable!() };
        buf.put_byte_key(table.clone(), stored, Interval::ALL)?;
        let write = buf.stage()?;
        let definition = event(2, 1, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
            (cells::DEFINITION_CELL.into(), cells::encode_definition(&defined)?),
        ])));
        let mut decided = base.meta.advance(now)?;
        derive_write(&write, 3, &Histories { definition }, &base, &mut decided, &[], None, TextPublication::Derived, None)?;
        // Guessed fixture (unrun): the owner's share is read only as the sum of its partials, never one partial on its own.
        assert!(decided.holds_text_partials(&key, b"home"), "the owner keeps the place as partials");
        let sum = decided.text_partial_sum(&key, b"home")?;
        assert_eq!(sum.values().map(|delta| delta.corpus.documents).sum::<i128>(), 0, "the new row's +1 folds into the partial beside the moved row's -1");
        assert!(decided.text_epochs(&key, b"home").is_none(), "no set is seeded from the owner's rows");
        Ok(())
    }

    #[test]
    fn text_epoch_rebuild_excludes_the_erased_version_and_its_terms() {
        use rtdb_value::{coord::{Cut, Version}, timestamp::Timestamp};

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text {
            column: "part".into(), analyzer: Default::default(), filter_fields: Vec::new(),
        };
        let row_with = |id: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let erased = put(1, 1, &row_with(b"first", "private"));
        let kept = put(2, 2, &row_with(b"second", "public"));
        let target = index_targets(&defined, 0, 10).next().unwrap();
        let store = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &store,
            rtdb_fold_persisted::catalog::PageCache::new(budget), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let snapshot = head.snapshot();
        let terms = [b"private".as_slice(), b"public".as_slice()].map(|term| {
            snapshot.lineage_keys().text_statistics_term(&target.key.identity, b"home", term)
        });
        let mut masks = LineageErasures::default();
        masks.erase_version(&target.key.table, erased.iid, rtdb_fold_core::erasure::EraseMark {
            time: erased.system_from, version: erased.header().version().transaction_version().0, ordinal: erased.header().ordinal(),
        }, (Timestamp(30), 3));
        let histories = [vec![erased], vec![kept]];
        let rebuilt = place_corpus(&defined, &target, b"home", TimedCut {
            basis: Cut::new([1; 16], 3), system_time: Timestamp(30),
        }, histories, &masks, snapshot, None).unwrap();
        assert!(rebuilt.select(Version(2), 0, Some([None]), &terms, 1).unwrap().is_none());
        let selection = rebuilt.select(Version(3), 0, Some([None]), &terms, 1).unwrap().unwrap();
        assert_eq!(selection.statistics.documents, 1);
        assert_eq!(selection.rare, vec![rtdb_text_epochs::epochs::RareTerm::Exact; 2]);
    }

    #[test]
    fn text_retractions_respect_valid_slices_expiry_and_erase_masks() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::try_from("english_stop".to_owned()).unwrap();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() };
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("The foxes run".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("Owls wait".to_owned()));
        update.expires = Some(25);
        let older = put(1, 1, &original);
        let mut newer = put(1, 2, &update);
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![newer, older.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let places = [b"home".to_vec()].into();
        let staged = Staged::default();
        let hits = |cut, valid, now, query, mask: &EraseMask| {
            let text = TextRead::new(analyzer, query, &ValidSelect::At(valid), now).unwrap();
            rank_text(&text, &[(&places, IndexRead::new(&sections, cut, mask))], &staged, staged.additions(now)).into_ordered()
        };
        let unmasked = EraseMask::default();
        assert!(matches!(hits(1, 15, 20, "FOX", &unmasked)[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&older)));
        assert!(hits(2, 15, 20, "fox", &unmasked).is_empty());
        assert_eq!(hits(2, 5, 20, "fox", &unmasked).len(), 1);
        assert_eq!(hits(2, 15, 24, "owl", &unmasked).len(), 1);
        assert!(hits(2, 15, 25, "owl", &unmasked).is_empty());
        assert!(hits(2, 5, 25, "fox", &EraseMask::new([version_of(&older)])).is_empty());
    }

    #[test]
    fn text_slice_sections_match_primary_winners_through_repair_and_compaction() {
        use rtdb_index::section::{Sign, ValidSlice};
        use rtdb_value::index_key::{ordered_place, prefix_range};
        use rtdb_typed::model::TextAnalyzer;

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer: TextAnalyzer::default(), filter_fields: Vec::new() };
        defined.def.valid_mode = (true).into();
        defined.def.expires = true;
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("fox".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("owl".to_owned()));
        update.expires = Some(40);
        let mut older = put(1, 1, &original);
        older.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut newer = put(1, 2, &update);
        newer.system_from = older.system_from;
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let mut trim = event(1, 3, StoredOperation::DELETE);
        trim.valid_time = Interval::from_micros(5, 15).unwrap();

        let history = vec![trim, newer, older];
        let (first, replacement) = (version_of(&history[2]), version_of(&history[1]));
        let targets = index_targets(&defined, 0, 30).collect::<Vec<_>>();
        let mut held = Vec::new();
        let mut applied = IndexDelta::new();
        for event in history.iter().rev() {
            let source = version_of(event);
            let put = retained_image(&defined, 0, event).unwrap();
            derive_event(&mut held, event, put, Some((source.version, source.system_from)), &targets, &mut applied);
        }
        let applied = Section::new(applied.remove(&key).unwrap());
        let retained = derive_rows(&defined, 0, Timestamp(30), history.clone()).unwrap().remove(&key).unwrap();
        assert_eq!(applied.encode(), Section::new(retained).encode());
        let histories = BTreeMap::from([(history[0].iid, history.clone())]);
        let derivation = TypedDerivation { cut_time: Timestamp(30), definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) };
        let repaired = history.iter().map(|event| {
            derivation.derive(&key, std::slice::from_ref(event), &histories).unwrap()
        }).collect::<Vec<_>>();
        let repaired_bytes = Section::new(repaired.iter().flat_map(|run| run.entries().iter().cloned()).collect()).encode();
        assert_eq!(applied.encode(), repaired_bytes);

        let mask = EraseMask::default();
        let first_only = BTreeSet::from([first]);
        let window = ValidSlice { from: 0, to: 30 };
        let mut prefix = ordered_place(b"home");
        prefix.push(rtdb_index::projection::TEXT_DOCUMENT);
        let range = prefix_range(prefix);
        let selected = |sections: &[Section], cut, now, admitted: Option<&BTreeSet<VersionId>>| {
            let read = IndexRead::new(sections, cut, &mask).with_admitted_versions(admitted);
            let mut slices = read.scan_valid_slices(&range, window, now).map(|entry| {
                let (_, slice) = ValidSlice::split(&entry.key).unwrap();
                (slice.from, slice.to, entry.version)
            }).collect::<Vec<_>>();
            slices.sort_unstable();
            slices
        };
        let after_trim = vec![(0, 5, first), (15, 20, replacement), (20, 30, first)];
        for (cut, now, admitted, expected) in [
            (0, 39, None, Vec::new()),
            (1, 39, None, vec![(0, 30, first)]),
            (2, 39, None, vec![(0, 10, first), (10, 20, replacement), (20, 30, first)]),
            (2, 40, None, vec![(0, 10, first), (20, 30, first)]),
            (2, 39, Some(&first_only), vec![(0, 10, first), (20, 30, first)]),
            (3, 39, None, after_trim.clone()),
        ] {
            assert_eq!(selected(std::slice::from_ref(&applied), cut, now, admitted), expected);
            assert_eq!(selected(&repaired, cut, now, admitted), expected);
        }
        let merged = Section::merge(repaired.iter().cloned(), 30).unwrap();
        assert!(merged.entries().iter().all(|entry| entry.sign == Sign::Plus));
        assert_eq!(selected(std::slice::from_ref(&merged), 3, 39, None), after_trim);
    }

    #[test]
    fn repaired_rankings_share_the_split_source_across_gaps_and_hidden_replacements() {
        use rtdb_typed::{
            filter::{Predicate, ValidSelect}, model::{F32, TextAnalyzer},
            query::{Answer, Nearness, Projection, Query, Shape, SpatialArea, SpatialProbe}, workspace::Workspace,
        };

        let mut defined = parts();
        defined.def.valid_mode = true.into();
        defined.def.expires = true;
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.columns.extend([
            ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None },
            ColumnDef { name: "p".into(), ty: ColumnType::Point, nullable: true, backfill: None },
        ]);
        let analyzer = TextAnalyzer::default();
        defined.def.indexes = vec![
            IndexDef { name: "text".into(), kind: IndexKind::Text { column: "part".into(), analyzer, filter_fields: vec![] } },
            IndexDef { name: "cos".into(), kind: IndexKind::Vector {
                column: "v".into(), filter_fields: vec![], recall: None, model: None,
                router: rtdb_index::projection::RouterScheme::LearnedPerPlace,
            } },
            IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "p".into(), partition_fields: vec![] } },
        ];
        let sample = |id: &[u8], x, lon, expires| {
            let mut row = row(id, b"");
            row.columns.insert("part".into(), Value::Utf8("fox".into()));
            row.columns.insert("v".into(), Value::Vector(vec![F32(x), F32(1.0)]));
            row.columns.insert("p".into(), Value::Point { lon: F64(lon), lat: F64(0.0) });
            row.expires = expires;
            row
        };
        let old = sample(b"a", -1.0, 0.0, None);
        let peer = sample(b"b", 0.0, 179.99, None);
        let new = sample(b"a", 1.0, -179.99, Some(60));
        let mut history = vec![put(1, 1, &old), event(1, 2, StoredOperation::DELETE),
            event(1, 3, StoredOperation::DELETE), put(1, 4, &new)];
        for (event, (lo, hi)) in history.iter_mut().zip([(0, 50), (10, 15), (30, 35), (5, 40)]) {
            event.valid_time = Interval::from_micros(lo, hi).unwrap();
        }
        let other = put(2, 1, &peer);
        let (first, last, second) = (version_of(&history[0]), version_of(&history[3]), version_of(&other));
        history.reverse();
        let histories = BTreeMap::from([(other.iid, vec![other.clone()]), (history[0].iid, history)]);
        let derivation = TypedDerivation { cut_time: Timestamp(50), definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) };
        let repair = |name| {
            let key = section_key(&defined.def, name, 0).unwrap();
            histories.values().flatten().map(|event| {
                derivation.derive(&key, std::slice::from_ref(event), &histories).unwrap()
            }).collect::<Vec<_>>()
        };
        let (text, vectors, points) = (repair("text"), repair("cos"), repair("geo"));
        let places = BTreeSet::from([b"home".to_vec()]);
        let restricted = BTreeSet::from([first, second]);
        let clear = EraseMask::default();
        let erased = EraseMask::new([last]);
        for (at, instant, now, mask, admission, winner) in [
            (3, 20, 50, &clear, None, Some(first)),
            (4, 4, 50, &clear, None, Some(first)),
            (4, 5, 50, &clear, None, Some(last)),
            (4, 20, 50, &clear, None, Some(last)),
            (4, 39, 50, &clear, None, Some(last)),
            (4, 40, 50, &clear, None, Some(first)),
            (4, 20, 60, &clear, None, None),
            (4, 20, 50, &clear, Some(&restricted), None),
            (4, 20, 50, &erased, None, None),
        ] {
            let valid = ValidSelect::At(instant);
            let staged = Staged::default();
            let read = TextRead::new(analyzer, "fox", &valid, now).unwrap();
            let hits = rank_text(&read, &[(&places, IndexRead::new(&text, at, mask).with_admitted_versions(admission))],
                &staged, staged.additions(now)).into_ordered();
            let expected = winner.into_iter().chain([second]).collect::<Vec<_>>();
            assert_eq!(hits.iter().map(|hit| match hit.document {
                rtdb_typed::text::Document::Stored { version, .. } => version,
                _ => unreachable!(),
            }).collect::<Vec<_>>(), expected);
            assert!(hits.iter().all(|hit| hit.score == hits[0].score));

            let query = |shape| Query {
                predicate: Predicate { table: defined.def.table.clone(), places: places.clone(), families: Default::default(), valid, filter: None },
                shape, staged: Staged::default(), section_after: None,
            };
            let nearest = query(Shape::Vector {
                index: "cos".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact),
                project: Projection::All, limit: 1, after: None, within: None,
            });
            let cut = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], at), system_time: Timestamp(now) };
            let (plan, mut rank) = nearest.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
            let source = RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&vectors, at, mask).with_admitted_versions(admission) };
            let mut budget = Workspace::unlimited();
            for candidate in plan.score(&source) {
                let version = candidate.unwrap().version;
                let row = if version == first { &old } else if version == last { &new } else { &peer };
                rank.add(row, &(), None, &mut budget).unwrap();
            }
            let Answer::Nearest { page, .. } = rank.finish().unwrap() else { unreachable!() };
            let best = if winner == Some(last) { &new } else { &peer };
            assert_eq!(page.rows[0].0.0.id, best.id);
            assert_eq!(page.resume.is_some(), winner.is_some());

            let region = query(Shape::Spatial {
                index: "geo".into(), project: Projection::All, limit: 1, after: None,
                area: SpatialArea::Within { west: F64(179.9), east: F64(-179.9), south: F64(-0.1), north: F64(0.1) },
            });
            let mut probe = SpatialProbe::new(&defined.def, &region).unwrap();
            probe.cover();
            let sections = IndexRead::new(&points, at, mask).with_admitted_versions(admission);
            let found: BTreeSet<_> = probe.ranges(b"home").flat_map(|range| probe.entries(&sections, &range, now))
                .map(|entry| entry.version).collect();
            assert!(found.contains(&second));
            assert_eq!(found.contains(&last), winner == Some(last));
            assert!(probe.row_score(&old).unwrap().is_none());
        }
    }

    #[test]
    fn text_combines_partition_statistics_before_ranking_any_postings() {
        use rtdb_typed::{filter::{Column, Compare, Filter, ValidSelect}, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        let fields = vec!["part".to_owned()];
        let uncovered = IndexDef {
            name: "by_part".to_owned(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() },
        };
        let covered = IndexDef {
            name: uncovered.name.clone(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: fields.clone() },
        };
        assert_ne!(projection(&defined.def, &uncovered, &[]).unwrap().identity(), projection(&defined.def, &covered, &[]).unwrap().identity());
        defined.def.indexes[0] = covered;
        let doc = |iid, id: &[u8], place: &[u8], text: &str| {
            let mut document = row(id, b"");
            document.place = place.to_vec();
            document.columns.insert("part".to_owned(), Value::Utf8(text.to_owned()));
            put(iid, 1, &document)
        };
        let left = doc(1, b"a", b"left", "fox");
        let right = doc(2, b"b", b"right", "fox owl");
        let corpus = doc(3, b"c", b"right", "owl owl owl");
        let derive = |events| {
            let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
            Section::new(entries)
        };
        let left_sections = [derive(vec![left.clone()])];
        let right_sections = [derive(vec![right.clone(), corpus.clone(), event(3, 2, StoredOperation::DELETE)])];
        let joined = [left_sections[0].clone(), right_sections[0].clone()];
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let left_places = [b"left".to_vec()].into();
        let right_places = [b"right".to_vec()].into();
        let both_places = [b"left".to_vec(), b"right".to_vec()].into();
        let staged = Staged::default();
        let mask = EraseMask::default();
        for cut in [1, 2] {
            use rtdb_index::ranked_sections::RankedSectionsAtPlace;

            let left_source = RankedSectionsAtPlace { place: b"left", sections: IndexRead::new(&left_sections, cut, &mask) };
            let right_source = RankedSectionsAtPlace { place: b"right", sections: IndexRead::new(&right_sections, cut, &mask) };
            let left_statistics = text.statistics(&left_source, &staged);
            let right_statistics = text.statistics(&right_source, &staged);
            assert_eq!(left_statistics.documents, 1);
            assert_eq!(right_statistics.documents, if cut == 1 { 2 } else { 1 });
            assert_eq!(right_statistics.frequencies, [1]);
            let statistics = text.combine_statistics([left_statistics, right_statistics], staged.additions(10), "part");
            let mut scored = text.score(&left_source, &statistics, &staged, 0).unwrap();
            scored.extend(text.score(&right_source, &statistics, &staged, 1).unwrap());
            let hits = text.finish(statistics, scored).into_ordered();
            let single = rank_text(&text, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).into_ordered();
            assert!(matches!(hits[0].document, Document::Stored { version, partition: 0, .. } if version == version_of(&left)));
            assert!(matches!(hits[1].document, Document::Stored { version, partition: 1, .. } if version == version_of(&right)));
            assert_eq!(hits.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>(),
                single.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>());
            let (n, avg) = if cut == 1 { (3.0_f64, 2.0) } else { (2.0, 1.5) };
            let expected = (1.0 + (n - 2.0 + 0.5) / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / avg));
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
            let filter = Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Utf8("fox".into()) };
            let filtered = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap().with_filter(&fields, Some(&filter));
            let filtered = rank_text(&filtered, &[(&both_places, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10)).into_ordered();
            assert_eq!(filtered.len(), 1);
            assert!(matches!(filtered[0].document, Document::Stored { version, .. } if version == version_of(&left)));
            assert_eq!(filtered[0].score, hits[0].score);
        }
        let admitted = [version_of(&right)].into();
        for valid in [ValidSelect::All, ValidSelect::At(0)] {
            let text = TextRead::new(analyzer, "fox", &valid, 10).unwrap();
            let hits = rank_text(&text, &[
                (&left_places, IndexRead::new(&left_sections, 1, &mask)),
                (&right_places, IndexRead::new(&right_sections, 1, &mask).with_admitted_versions(Some(&admitted))),
            ], &staged, staged.additions(10)).into_ordered();
            let expected = (1.0_f64 + 0.5 / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 1.5));
            assert_eq!(hits.len(), 2);
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn learned_router_sections_share_signed_replay_and_repair_at_one_place() {
        use rtdb_index::{generation::{RouterGeneration, RouterScope, router_section_identity}, router::RouterModel};
        use rtdb_value::coord::Version;
        use rtdb_typed::model::F32;

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace };
        let projection = section_key(&defined.def, "by_part", 0).unwrap();
        let scope = RouterScope {
            table: projection.table.clone(), projection: projection.identity, table_generation: 0, place: b"home".to_vec(),
        };
        let training: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let model = RouterModel::train(2, &training.iter().map(|point| point.as_slice()).collect::<Vec<_>>()).unwrap().unwrap();
        let key = SectionKey { identity: router_section_identity(Iid([4; 16])), ..projection };
        let router = CommittedRouter { generation: RouterGeneration::staged(scope, Version(8)), model, calibration: None, calibrated_in: None, lifecycle_time: Timestamp(8), key: key.clone() };
        let vector = |id, place: &[u8], side| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(side)]));
            row
        };
        let old = put(1, 1, &vector(b"a", b"home", -40.0));
        let new = put(1, 2, &vector(b"a", b"home", 40.0));
        let elsewhere = put(2, 1, &vector(b"b", b"annex", 50.0));
        let target = router_target(&defined, &router, 10).unwrap().unwrap();
        let events = vec![new.clone(), old.clone(), elsewhere.clone()];
        let signed = derive_events(&[target], &events, |_| Ok(true), |event| retained_image(&defined, 0, event)).unwrap();
        assert_eq!(signed[&key].len(), 3);
        assert!(signed[&key].iter().any(|entry| entry.version == version_of(&old) && entry.sign == Sign::Minus));
        assert!(signed[&key].iter().all(|entry| entry.key.starts_with(&rtdb_index::projection::vector_generation_prefix(b"home", 8))));
        let histories = BTreeMap::from([(old.iid, vec![new, old]), (elsewhere.iid, vec![elsewhere])]);
        let derivation = RoutedDerivation { base: TypedDerivation { cut_time: Timestamp(10), definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) }, routers: vec![router] };
        assert_eq!(derivation.derive(&key, &events, &histories).unwrap(), Section::new(signed[&key].clone()));
    }

    #[test]
    fn vector_entries_apply_the_covered_filter_at_each_cut_before_hydration() {
        use rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::F32, query::{Projection, Query, Shape, Staged}};

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: vec!["part".into()], recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace };
        let row_with_vector = |id, part| {
            let mut row = row(id, part);
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(0.0)]));
            row
        };
        let first = put(1, 1, &row_with_vector(b"first", b"match"));
        let moved = put(1, 2, &row_with_vector(b"first", b"other"));
        let second = put(2, 1, &row_with_vector(b"second", b"match"));
        let entries = derive_rows(&defined, 0, Timestamp(10), vec![first.clone(), moved, second.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let query = Query {
            predicate: Predicate {
                table: defined.def.table.clone(), places: [b"home".to_vec()].into(),
                families: Default::default(), valid: ValidSelect::All,
                filter: Some(Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(b"match".to_vec()) }),
            },
            shape: Shape::Vector { index: "by_part".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 0, after: None, within: None },
            staged: Staged::default(),
            section_after: None,
        };
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let (plan, _) = query.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
        let versions = |at, mask: &EraseMask| {
            let source = rtdb_index::ranked_sections::RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&sections, at, mask) };
            let statistics = plan.statistics(&source).unwrap();
            let versions = plan.score(&source).map(|entry| entry.unwrap().version).collect::<Vec<_>>();
            assert_eq!(statistics.covered_candidates, versions.len());
            versions
        };
        let mut mask = EraseMask::default();
        assert_eq!(versions(1, &mask), [version_of(&first), version_of(&second)]);
        assert_eq!(versions(2, &mask), [version_of(&second)]);
        mask.extend([version_of(&second)]);
        assert!(versions(2, &mask).is_empty());
    }

    #[test]
    fn a_staged_ordered_section_backfills_the_version_from_the_written_basis() {
        use rtdb_format::SystemColumn;
        use rtdb_typed::model::{StagedIndex, WRITTEN_COLUMN};
        use rtdb_value::coord::Cut as Basis;

        let mut staged = parts();
        let index = IndexDef { name: "by_written".into(), kind: IndexKind::Ordered { columns: vec![WRITTEN_COLUMN.into()] } };
        staged.staged.push(StagedIndex {
            index: index.clone(), added_columns: vec![], target_expires: false,
            owner: b"builder".to_vec(), expires_at_micros: 50, seed: None,
        });
        let identity = projection(&staged.def, &index, &[]).unwrap().identity();
        let key = SectionKey { table: staged.def.table.table_ref(), identity, generation: 0 };
        let mut retained = put(1, 4, &row(b"old", b"part"));
        let StoredOperation::Put(stored) = &mut retained.operation else { unreachable!() };
        stored.insert(SystemColumn::WrittenBasis.name().into(), Stored::Binary(Basis::new([1; 16], 3).to_bytes().to_vec()));

        let repaired = TypedDerivation { cut_time: Timestamp(45), definitions: [(staged.def.table.clone(), staged)].into() };
        let history = BTreeMap::from([(retained.iid, vec![retained.clone()])]);
        let sections = [repaired.derive(&key, std::slice::from_ref(&retained), &history).unwrap()];
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 4, &mask);
        let written = ordered_prefix(b"home", &[Value::Int64(3)]).unwrap();
        let versions: Vec<_> = read.scan(&written).into_iter().map(|entry| entry.version).collect();
        assert_eq!(versions, [version_of(&retained)]);
        assert!(read.scan(&ordered_prefix(b"home", &[Value::Int64(4)]).unwrap()).is_empty());
    }

    #[test]
    fn a_staged_vector_keeps_its_identity_and_backfilled_entries_at_activation() {
        use rtdb_typed::model::{F32, StagedIndex};

        let mut staged = parts();
        staged.def.indexes.clear();
        let index = IndexDef {
            name: "by_embedding".into(),
            kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace },
        };
        let column = ColumnDef {
            name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false,
            backfill: Some(Value::Vector(vec![F32(1.0), F32(0.0)])),
        };
        staged.staged.push(StagedIndex { index: index.clone(), added_columns: vec![column.clone()], target_expires: false, owner: vec![1], expires_at_micros: 11, seed: None });
        let mut active = staged.clone();
        active.staged.clear();
        active.added.insert(column.name.clone(), 2);
        active.def.columns.push(column);
        active.def.indexes.push(index.clone());
        let before = put(1, 1, &row(b"old", b"part"));
        let staged_entries = derive_rows(&staged, 0, Timestamp(10), vec![before.clone()]).unwrap();
        assert_eq!(staged_entries.values().flatten().count(), 1);
        assert_eq!(staged_entries, derive_rows(&active, 0, Timestamp(10), vec![before]).unwrap());
        let identity = projection(&active.def, &index, &[]).unwrap().identity();

        let mut recall_changed = index.clone();
        if let IndexKind::Vector { recall, .. } = &mut recall_changed.kind { *recall = Some(F64(0.8)); }
        assert_eq!(projection(&active.def, &recall_changed, &[]).unwrap().identity(), identity);
        let mut model_changed = index.clone();
        if let IndexKind::Vector { model, .. } = &mut model_changed.kind { *model = Some("embedding/v2".into()); }
        assert_ne!(projection(&active.def, &model_changed, &[]).unwrap().identity(), identity);
        let embedding = active.def.columns.last_mut().unwrap();
        embedding.ty = ColumnType::Vector { dims: 3 };
        assert_ne!(projection(&active.def, &index, &[]).unwrap().identity(), identity);
    }

    #[test]
    fn text_statistics_include_staged_nonhits_and_exclude_retractions_and_other_places() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let document = |id: &[u8], place: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let events = vec![
            put(1, 1, &document(b"a", b"home", "fox")),
            put(2, 1, &document(b"b", b"home", "fox fox")),
            put(3, 1, &document(b"c", b"outside", "fox")),
        ];
        let entries = derive_rows(&defined, 0, Timestamp(10), events).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let mask = EraseMask::default();
        let added = document(b"d", b"annex", "owl owl owl");
        let staged = Staged::new(vec![added.clone()], vec![(b"home".to_vec(), b"b".to_vec())]).unwrap();
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let home = [b"home".to_vec()].into();
        let annex = [b"annex".to_vec()].into();
        let hits = rank_text(&text, &[
            (&home, IndexRead::new(&sections, 1, &mask)),
            (&annex, IndexRead::new(&sections, 1, &mask)),
        ], &staged, staged.additions(10)).into_ordered();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id.as_slice(), b"a");
        let score = 2.0_f64.ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0));
        assert!((hits[0].score.0 - score).abs() < 1e-12);

        let committed = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 1, &document(b"a", b"home", "fox")), put(4, 1, &added)])
            .unwrap().into_values().next().unwrap();
        let committed = [Section::new(committed)];
        let no_edits = Staged::default();
        let materialized = rank_text(&text, &[
            (&home, IndexRead::new(&committed, 1, &mask)),
            (&annex, IndexRead::new(&committed, 1, &mask)),
        ], &no_edits, no_edits.additions(10)).into_ordered();
        assert_eq!(hits.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>(),
            materialized.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>());
    }

    #[test]
    fn an_empty_text_result_witnesses_later_exact_and_previously_unseen_pattern_terms() {
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};
        use rtdb_index_witness::footprint::{Effect, Use};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let places = [b"home".to_vec()].into();
        let edits = Staged::default();
        let mask = EraseMask::default();
        for (query, token) in [("fox", "fox"), ("fo*", "foxes"), ("boar~1", "boat"), ("NOT blocked", "")] {
            let probe = TextRead::new(analyzer, query, &ValidSelect::All, 10).unwrap();
            let ranges = probe.ranges(&places);
            let ranked = rank_text(&probe, &[(&places, IndexRead::new(&[], 1, &mask))], &edits, edits.additions(10));
            assert!(ranked.candidates().is_empty());
            let footprint = ranked.rank(None).footprint(std::iter::once((&key, ranges)), None);

            let mut added = row(b"a", b"");
            added.columns.insert("part".into(), Value::Utf8(token.into()));
            let writes = derive_rows(&defined, 0, Timestamp(10), vec![put(1, 2, &added)]).unwrap();
            for use_as in [Use::Live, Use::Unchanged] {
                assert_eq!(
                    footprint.matcher(use_as).commit(&writes, |_, _| true),
                    Effect::Recheck,
                    "{query} should depend on {token:?}",
                );
            }
        }
    }

    #[test]
    fn a_rank_correction_or_label_grant_can_enter_an_empty_prefix_and_leave_again() {
        use rtdb_index_witness::{footprint::{Effect, Use}, witness::DerivedFootprint};

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
        let section = section_key(&defined.def, "by_part", 0).unwrap();
        let boundary = |part: &[u8]| ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap().0;
        let footprint = DerivedFootprint::ranges(section, vec![(boundary(b"a"), boundary(b"c"))]);
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let labels = BTreeSet::from([b"open".to_vec()]);
        let image = |version, part: &[u8], label: &[u8]| {
            let mut item = row(b"same", part);
            item.columns.insert("label".into(), Value::Binary(label.to_vec()));
            put(1, version, &item)
        };
        for (part, label) in [(b"c", b"open"), (b"b", b"shut")] {
            let changes = witness_commits(
                &defined, 0, vec![image(3, part, label), image(2, b"b", b"open"), image(1, part, label)],
                at, None, RowAccess::Labels(&labels), Some("label"), &footprint,
            ).unwrap();
            let mut matcher = footprint.matcher(Use::Live);
            assert_eq!(matcher.commit(&changes[&2], |_, _| true), Effect::Recheck);
            assert_eq!(matcher.commit(&changes[&3], |_, _| true), Effect::Recheck);
        }
    }

    #[test]
    fn ordered_witnesses_match_committed_valid_slices_at_the_selected_instant() {
        use rtdb_typed::filter::ValidSelect;
        use rtdb_index_witness::witness::DerivedFootprint;
        use rtdb_index_witness::footprint::{Effect, Use};

        let mut defined = parts();
        defined.def.valid_mode = (true).into();
        let row = row(b"a", b"one");
        let mut outside = put(1, 2, &row);
        outside.valid_time = Interval::from_micros(20, 30).unwrap();
        let mut inside = put(1, 3, &row);
        inside.valid_time = Interval::from_micros(0, 10).unwrap();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let prefixes = witness_commits(
            &defined, 0, vec![outside.clone(), inside.clone()], at, None, RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(prefixes.keys().copied().collect::<Vec<_>>(), [2, 3]);
        let writes = witness_commits(
            &defined, 0, vec![outside, inside], at, Some(ValidSelect::At(5)), RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [3]);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit(&writes[&3], |_, _| true), Effect::Recheck);
        }
    }

    /// The row expires at 15 and is withdrawn by commit 2, after the cut at 10.
    #[test]
    fn a_text_witness_ignores_the_withdrawal_of_a_row_expired_when_it_was_read() {
        use rtdb_index_witness::witness::DerivedFootprint;
        use rtdb_typed::{filter::ValidSelect, model::TextAnalyzer};

        let mut defined = parts();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer: TextAnalyzer::default(), filter_fields: Vec::new() };
        defined.def.expires = true;
        let mut document = row(b"a", b"");
        document.columns.insert("part".to_owned(), Value::Utf8("fox".to_owned()));
        document.expires = Some(15);
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let commits = |footprint: &DerivedFootprint<_>| {
            let mut withdrawn = event(1, 2, StoredOperation::DELETE);
            withdrawn.system_from = Timestamp(12);
            witness_commits(&defined, 0, vec![withdrawn, put(1, 1, &document)], at, Some(ValidSelect::All), RowAccess::All, None, footprint)
                .unwrap().into_keys().collect::<Vec<_>>()
        };
        let footprint = DerivedFootprint::ranges(key, vec![rtdb_value::index_key::prefix_range(rtdb_value::index_key::ordered_place(b"home"))]);
        assert_eq!(commits(&footprint), [2]);
        assert_eq!(commits(&footprint.clone().with_live_at(Timestamp(14))), [2]);
        assert!(commits(&footprint.with_live_at(Timestamp(15))).is_empty());
    }

    #[test]
    fn a_typed_witness_includes_the_next_commit_at_its_system_time() {
        use rtdb_index_witness::witness::DerivedFootprint;

        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let mut next = put(2, 2, &row(b"b", b"one"));
        let earlier = put(1, 1, &row(b"a", b"one"));
        next.system_from = earlier.system_from;
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: earlier.system_from };

        let writes = witness_commits(&defined, 0, vec![earlier, next], at, None, RowAccess::All, None, &footprint).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [2]);
    }

    #[test]
    fn a_tied_registry_delete_supersedes_the_put_by_version() {
        let defined = parts();
        let mut row = rtdb_value::ordered::StructFields::new();
        row.insert(cells::DEFINITION_CELL.to_owned(), cells::encode_definition(&defined).unwrap());
        let mut earlier = event(1, 1, StoredOperation::Put(row));
        earlier.position.as_mut().unwrap().ordinal = 2;
        let mut later = event(1, 2, StoredOperation::DELETE);
        later.system_from = earlier.system_from;

        let batch = test_page(&[earlier, later]);
        assert!(registry_from_pages((0..batch.len()).map(|row| batch.view().borrow_event(row))).unwrap().is_empty());
    }

    #[test]
    fn the_registry_s_newest_put_of_each_row_is_its_definition() {
        let defined = parts();
        let stored = cells::encode_definition(&defined).unwrap();
        let mut registry_row = rtdb_value::ordered::StructFields::new();
        registry_row.insert(cells::DEFINITION_CELL.to_owned(), stored);
        let events = vec![event(9, 1, StoredOperation::Put(registry_row)), event(8, 1, StoredOperation::DELETE)];
        let batch = test_page(&events);
        let definitions = registry_from_pages((0..batch.len()).map(|row| batch.view().borrow_event(row))).unwrap();
        assert_eq!(definitions.get(&defined.def.table), Some(&defined));
        assert_eq!(definitions.len(), 1);
    }
}
