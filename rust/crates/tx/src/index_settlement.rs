//! Shared index settlement composing typed and SQL index derivation at one predecessor.
//!
//! Both typed tables ([`crate::typed::derive`]) and SQL side indexes ([`crate::index_derive`])
//! derive signed section deltas and text-statistics epoch transitions against the same
//! predecessor `HeadState`, `DbHead`, `RowHistories`, and committed router snapshot.

use std::collections::BTreeMap;

use rtdb_fold_persisted::{
    head::HeadState,
    history::DbHead,
    live::StagedWrite,
    meta::BranchTable,
    index::sql,
    sections::{SqlTextWriteEdit, TextEraseCorrections, TextWriteEdit, TextWriteUpdates},
};
use rtdb_index::{router::CommittedRouter, section::{IndexDelta, SectionKey}};
use crate::record_codec::{RecordRoom, record_excess};
use rtdb_text_epochs::epochs::SourceDeltas;
use rtdb_schema::model::TableName;
use rtdb_storage_encoding::schema::Framed;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::id::TableRef};

use crate::{
    index_derive::{self, UncountedRows}, record_effect::Effect, typed::derive::{self as typed_derive, RowHistories, TextPublication},
};
use rtdb_fold_persisted::router_rows::committed_routers;
use rtdb_index::generation::{router_generations_table, router_models_table};

#[path = "index_settlement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_settlement_step;
#[path = "index_settlement_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_settlement_w43_step;
use index_settlement_step::{CountFailure, RouterRead};

/// The stored rows from which the SQL text indexes of `table` count `place` at `time`.
pub(crate) fn needs_epoch_rows(
    meta: &DbHead,
    definition: &BranchTable,
    table: &TableRef,
    place: &[u8],
    time: i64,
    text_erase: Option<&TextEraseCorrections>,
    text_writes: Option<&TextWriteUpdates>,
) -> Result<index_derive::EpochRows> {
    index_derive::needs_epoch_rows(meta, definition, table, place, time, text_erase, text_writes)
}

/// The committed vector routers that the index entries of `write` need.
fn write_routers(write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState, meta: &DbHead) -> Result<Vec<CommittedRouter>> {
    let (generations, models) = (router_generations_table(), router_models_table());
    let snapshot = base.snapshot();
    if !reads_routers(write, snapshot.contains_table(&generations), meta) { return Ok(Vec::new()); }
    committed_routers(&histories.catalog_rows(&generations)?, &histories.catalog_rows(&models)?, snapshot)
}

fn reads_routers(write: &StagedWrite, stored: bool, meta: &DbHead) -> bool {
    let typed = write.tables().keys().any(|table| TableName::new(&table.schema, &table.table).is_some());
    match index_settlement_step::router_read(stored, typed) {
        RouterRead::Skip => false,
        RouterRead::Load => true,
        RouterRead::IfSqlRoutes => routes_sql(write, meta),
    }
}

/// Whether `write` reaches a vector index that SQL declares.
fn routes_sql(write: &StagedWrite, meta: &DbHead) -> bool {
    let time = write.tx_key().system_time.0;
    write.tables().iter().any(|(table, written)| {
        let vector = meta.table(table).and_then(|definition| {
            index_settlement_step::changes_indexes(written.batch().is_some(), definition.dropped).then(|| {
                definition.maintained_sql_indexes(time)
                    .any(|declaration| declaration.kind == rtdb_format_keys::vector_index_spec::VECTOR_KIND)
            })
        });
        index_settlement_w43_step::needs_routers(vector)
    })
}

/// Derives SQL and typed signed index entries together at one predecessor, loading committed
/// vector routers once and advancing or replaying text-statistics epochs in the same cut.
#[allow(clippy::too_many_arguments)]
pub(crate) fn settle_write(
    write: &StagedWrite,
    at: u64,
    histories: &dyn RowHistories,
    base: &HeadState,
    meta: &mut DbHead,
    text_erase: Option<&TextEraseCorrections>,
    mut text_publication: TextPublication<'_>,
    automatic_expiries: Option<typed_derive::ExpiryChanges<'_>>,
) -> Result<IndexDelta> {
    let snapshot = base.snapshot();
    let routers = write_routers(write, histories, base, meta)?;

    let mut delta = index_derive::derive_write(
        write,
        at,
        histories,
        snapshot,
        meta,
        &routers,
        text_erase,
        &mut text_publication,
    )?;
    let typed_delta = typed_derive::derive_write(
        write,
        at,
        histories,
        base,
        meta,
        &routers,
        text_erase,
        text_publication,
        automatic_expiries,
    )?;
    delta.extend(typed_delta);
    Ok(delta)
}

/// Republishes or clears text-statistics epochs for both typed and SQL erased rows at one predecessor.
pub(crate) fn republish_erased_corpora(
    write: &StagedWrite,
    effects: &[Effect],
    histories: &dyn RowHistories,
    base: &HeadState,
    meta: &mut DbHead,
    corrected: Option<&TextEraseCorrections>,
) -> Result<()> {
    typed_derive::republish_erased_corpora(write, effects, histories, base, meta, corrected)?;
    for effect in effects.iter().filter(|effect| effect.is_erase()) {
        let placed = crate::text_erase::erased_epoch_place(effect).is_some();
        if let Some(table) = index_settlement_step::cleared_table(placed, effect.written_table()) {
            index_derive::clear_erased_epochs(table, effect, base.snapshot(), histories, meta, corrected)?;
        }
    }
    Ok(())
}

/// The index of `updates` without statistics for which the most rows are counted, and how many.
fn most_counted(updates: &TextWriteUpdates) -> Option<(&SectionKey, usize)> {
    let typed = updates.projections().iter().map(|(key, places)| (key, places.values().map(|edit| match edit {
        TextWriteEdit::Seed { sources, .. } => sources.len(),
        TextWriteEdit::Advance(_) => 0,
    }).sum::<usize>()));
    let sql = updates.sql_projections().iter().map(|(key, places)| (key, places.values().map(|edit| match edit {
        SqlTextWriteEdit::Initialize(sources) => sources.len(),
        SqlTextWriteEdit::Advance(_) => 0,
    }).sum::<usize>()));
    let (key, rows) = typed.chain(sql).reduce(index_settlement_step::larger_count)?;
    Some((key, index_settlement_step::waiting_rows(rows)?))
}

fn count_failure(error: Anomaly) -> CountFailure<Anomaly> {
    index_settlement_step::count_failure(error.code == rtdb_log::errors::RECORD_TOO_LARGE, error)
}

/// Refuses a write that records the counts of every row of a text index without statistics, where these counts alone fit no log
/// record. Only an author asks. The refusal names the index, because a caller would otherwise repeat a write that never fits.
pub(crate) fn require_counts_fit(
    updates: &TextWriteUpdates, write: &StagedWrite, histories: &dyn RowHistories, meta: &DbHead,
) -> Result<()> {
    let Some((key, rows)) = most_counted(updates) else { return Ok(()) };
    match crate::record_codec::require_record_fits(Framed::encode(updates)?.bytes()).map_err(count_failure) {
        Ok(()) => Ok(()),
        Err(CountFailure::Other(error)) => Err(error),
        Err(CountFailure::TooLarge(refused)) =>
            Err(uncountable_write(refused, &counted_index(write, histories, meta, key)?, &key.table, rows)),
    }
}

fn uncountable_write(mut refused: Anomaly, name: &str, table: &TableRef, rows: usize) -> Anomaly {
    let limit = refused.message.take().unwrap_or_default();
    refused.message = Some(format!(
        "Nothing was written. The text index {name} of {table} has no counts here. A fork and a restored database begin without them, so the first write \
        has to record the counts of all {rows} row versions, and they fit no log record ({limit}). No setting raises that. Drop the index, and the \
        table takes writes again. Reads go on as they are. A smaller write helps only where most of these rows are its own"));
    refused.with_context("index", name.into()).with_context("table", table.to_string().into())
}

/// What the first write after a definition may bring itself, beside the counts of the rows that were there: its rows and
/// their counts, as stored in its record.
pub(crate) const FIRST_WRITE_BYTES: usize = 1024 * 1024;

/// What a record that counts waiting rows keeps for all that it holds beside its rows and their counts.
const BESIDE_COUNTS: usize = 256 * 1024;

/// Whether a record that counts waiting rows leaves [`BESIDE_COUNTS`] beside its rows and `updates`. The rows count twice,
/// because the record can hold the request too.
pub(crate) fn leaves_room(write: &StagedWrite, updates: &TextWriteUpdates) -> Result<bool> {
    let rows = write.tables().values().filter_map(|written| written.batch())
        .fold(0_usize, |bytes, batch| index_settlement_step::grown(bytes, batch.arrow().get_array_memory_size()));
    let counts = Framed::encode(updates)?.bytes().len();
    Ok(index_settlement_step::fits_record(rows, counts, BESIDE_COUNTS, RecordRoom::STORED))
}

/// Refuses a SQL row that begins at a later valid time and whose own counts would then fit no record beside
/// [`FIRST_WRITE_BYTES`]. A row that stands is counted in the record that writes it, which measures it. Only an author asks.
pub(crate) fn require_later_counts_fit(write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState, meta: &DbHead) -> Result<()> {
    let largest = index_derive::largest_later_counts(write, base.snapshot(), meta, meta.head().basis.position())?;
    let Some((key, bytes)) = largest else { return Ok(()) };
    let Some(room) = index_settlement_step::exceeded_room(bytes, RecordRoom::STORED, FIRST_WRITE_BYTES) else { return Ok(()) };
    let name = counted_index(write, histories, meta, &key)?;
    Err(Anomaly::from_code(rtdb_log::errors::RECORD_TOO_LARGE, format!(
        "Nothing was written. A row of {} begins at a later time, and a write has to record its counts for the text index {name} then. They \
        take {bytes} bytes of one log record, where {room} bytes are left for them. No setting raises that. Shorten the text of the row", key.table))
        .with_context("index", name.into()).with_context("table", key.table.to_string().into()))
}

/// Refuses a definition that begins a text index over rows whose counts no later write could record.
///
/// The first write to a place without counts records those of every row there. No row is added before that write, so what is
/// judged here is what it has to record, and [`FIRST_WRITE_BYTES`] is left for the write itself. The record of a SQL definition
/// counts the rows that stand now, and is judged all the same: after a fork or a restore one write counts them all, with those
/// that have begun by then.
/// Text indexes of the table that were defined earlier and hold no counts yet are judged with it, because one write counts them
/// all. Only an author asks.
pub(crate) fn require_definitions_countable(
    defines: &[(TableRef, BranchTable)], write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState, meta: &DbHead,
) -> Result<()> {
    for (table, definition) in defines {
        require_sql_definition_countable(table, definition, write, histories, base, meta)?;
    }
    let (cut, time, baseline) = (meta.head(), write.tx_key().system_time.0, base.cut());
    for defined in typed_derive::begun_text_tables(write, histories, meta, time)? {
        let mut room = RecordRoom::whole();
        let counted = typed_derive::uncounted_rows(&defined, histories, base, meta, time, &mut room);
        require_countable(&defined.def.table.table_ref(), counted, write, histories, meta, |rows| TextWriteUpdates::new(cut,
            edits(rows, |sources| TextWriteEdit::Seed { baseline, sources, changes: SourceDeltas::new() }), BTreeMap::new()))?;
    }
    Ok(())
}

fn require_sql_definition_countable(
    table: &TableRef, definition: &BranchTable, write: &StagedWrite, histories: &dyn RowHistories, base: &HeadState, meta: &DbHead,
) -> Result<()> {
    let (cut, time) = (meta.head(), write.tx_key().system_time.0);
    let begun = sql::begun_text_sections(base.meta.table(table), definition, time);
    if begun.is_empty() { return Ok(()); }
    let mut room = RecordRoom::whole();
    let counted = index_derive::uncounted_rows(table, &begun, histories, base.snapshot(), meta, cut.basis.position(), time, &mut room);
    require_countable(table, counted, write, histories, meta, |rows| TextWriteUpdates::new(cut, BTreeMap::new(),
        edits(rows, SqlTextWriteEdit::Initialize)))
}

fn edits<E>(rows: UncountedRows, edit: impl Fn(SourceDeltas) -> E) -> BTreeMap<SectionKey, BTreeMap<Vec<u8>, E>> {
    rows.into_iter().map(|(key, places)| (key, places.into_iter().map(|(place, sources)| (place, edit(sources))).collect())).collect()
}

fn require_countable(
    table: &TableRef, counted: Result<UncountedRows>, write: &StagedWrite, histories: &dyn RowHistories, meta: &DbHead,
    record: impl FnOnce(UncountedRows) -> Result<TextWriteUpdates>,
) -> Result<()> {
    let rows = counted.map_err(|error| uncounted_refusal(table, error))?;
    let Some((key, count)) = rows.iter().map(|(key, places)| (key.clone(), places.values().map(SourceDeltas::len).sum::<usize>()))
        .reduce(index_settlement_step::larger_count) else { return Ok(()) };
    let Some(excess) = record_excess(Framed::encode(&record(rows)?)?.bytes(), FIRST_WRITE_BYTES)? else { return Ok(()) };
    let name = counted_index(write, histories, meta, &key)?;
    Err(uncountable_definition(table, &format!("{count} row versions in the text index {name}"), &format!("{} bytes", excess.bytes), excess.room)
        .with_context("index", name.into()))
}

fn uncounted_refusal(table: &TableRef, error: Anomaly) -> Anomaly {
    match count_failure(error) {
        CountFailure::Other(error) => error,
        CountFailure::TooLarge(_) =>
            uncountable_definition(table, "the rows", &format!("more than {} bytes", RecordRoom::BYTES), RecordRoom::BYTES),
    }
}

fn uncountable_definition(table: &TableRef, of: &str, found: &str, room: usize) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::RECORD_TOO_LARGE, format!(
        "Nothing was defined. The first write after this definition has to record the counts of {of} that {table} already has, and they take \
        {found} of one log record, where {room} bytes are left for them. No setting raises that. Define the text index while the table \
        is empty or smaller")).with_context("table", table.to_string().into())
}

/// The declared name of the index maintained under `key`, or its identity where no declaration names it.
fn counted_index(write: &StagedWrite, histories: &dyn RowHistories, meta: &DbHead, key: &SectionKey) -> Result<String> {
    let time = write.tx_key().system_time.0;
    if let Some(name) = declared_index(meta, key, time)? { return Ok(name); }
    Ok(typed_derive::index_name(write, histories, key, time)?
        .unwrap_or_else(|| key.identity.iter().map(|byte| format!("{byte:02x}")).collect()))
}

/// The SQL declaration that maintains `key`.
fn declared_index(meta: &DbHead, key: &SectionKey, time: i64) -> Result<Option<String>> {
    let Some(definition) = meta.table(&key.table) else { return Ok(None) };
    for declaration in index_derive::search_indexes(definition, time) {
        if sql::targets(declaration, definition.generation)?.iter().any(|target| target.key == *key) {
            return Ok(Some(declaration.name.clone()));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::Arc};

    use rtdb_fold_persisted::{
        catalog::PageCache,
        live::TransactionBuffer,
        sections::{SqlTextWriteProjections, TextEraseSources, TextWriteProjections},
    };
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_index::projection::VersionId;
    use rtdb_text_epochs::epochs::SourceErase;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_schema_vocab::index_declaration::IndexDeclaration;
    use rtdb_typed_index::index_projection::index_targets;
    use rtdb_schema::model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime, Value};
    use rtdb_storage_encoding::{coord::{Cut, SpaceId, TimedCut}, id::Iid, position::{TransactionKey, TxId}, schema::Schema};
    use {rtdb_storage_encoding::{
        id::TableRef,
        ordered::StructFields,
        value::Value as Stored,
}, rtdb_value::{
        time::Interval,
        timestamp::Timestamp,
}};

    use super::*;
    use crate::typed::{cells, derive::TextIndexes};

    #[test]
    fn settle_write_composes_typed_and_sql_index_derivation_at_one_predecessor() -> Result<()> {
        struct PredecessorHistories {
            registry: TableRef,
            definition: StoredEvent,
        }

        impl RowHistories for PredecessorHistories {
            fn believed(&self, _: &TableRef, _: Iid, _: Timestamp) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> { Ok(&[]) }

            fn shown(&self, _: &rtdb_fold_persisted::persisted::ShownRead) -> Result<&rtdb_fold_persisted::persisted::Shown> {
                panic!("a put takes no row whole")
            }

            fn place_rows(&self, _: &TableRef, _: &[u8]) -> Result<Vec<&[StoredEvent]>> {
                Ok(Vec::new())
            }

            fn catalog_rows(&self, table: &TableRef) -> Result<Vec<&[StoredEvent]>> {
                if *table == self.registry {
                    Ok(vec![std::slice::from_ref(&self.definition)])
                } else {
                    Ok(Vec::new())
                }
            }
        }

        let before = TimedCut { basis: Cut::new([1; 16], 2), system_time: Timestamp(20) };
        let now = TimedCut { basis: Cut::new([1; 16], 3), system_time: Timestamp(30) };

        let typed_name = TableName::new("app", "notes").unwrap();
        let typed_table = typed_name.table_ref();
        let defined = Defined::fresh(TableDef {
            table: typed_name,
            columns: vec![ColumnDef {
                name: "body".into(),
                ty: ColumnType::Utf8,
                nullable: false,
                backfill: None,
            }],
            indexes: vec![IndexDef {
                name: "by_body".into(),
                kind: IndexKind::Text {
                    column: "body".into(),
                    analyzer: Default::default(),
                    filter_fields: Vec::new(),
                },
            }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        });
        let typed_target = index_targets(&defined, 0, now.system_time.0).next().unwrap();

        let sql_table = TableRef::new("public", "docs");
        let sql_decl = IndexDeclaration {
            table: sql_table.clone(),
            name: "docs_body".into(),
            kind: rtdb_schema_vocab::index_declaration::SEARCH_KIND,
            columns: vec!["body".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: b"\x01\x01\x06simple".to_vec(),
        };
        let sql_target = sql::targets(&sql_decl, 1)?.into_iter().next().unwrap();

        let mut base_meta = DbHead::genesis([1; 16]).advance(before)?;
        base_meta = base_meta.define(
            sql_table.clone(),
            BranchTable {
                side_indexes: BTreeMap::from([(sql_decl.name.clone(), sql_decl)]),
                generation: 1,
                ..BranchTable::default()
            },
            Timestamp::MIN,
        )?;
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let base = HeadState::empty(
            SpaceId([3; 32]),
            base_meta,
            &store,
            PageCache::new(Arc::clone(&memory)),
            rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );

        let tx_key = TransactionKey { tx_id: TxId(3), system_time: now.system_time };
        let mut buffer = TransactionBuffer::new(base.snapshot().clone(), tx_key, memory)?;
        let typed_row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"n1".to_vec() },
            units: Default::default(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: BTreeMap::from([("body".into(), Value::Utf8("alpha beta".into()))]),
        };
        let mut typed_cells = cells::cells(&typed_row)?;
        typed_cells.insert("_id".into(), Stored::Binary(typed_row.key()));
        buffer.put_byte_key(typed_table, typed_cells, Interval::ALL)?;

        let sql_cells = StructFields::from([
            ("_id".into(), Stored::I64(1)),
            ("body".into(), Stored::Utf8("gamma delta".into())),
            (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Stored::Binary(now.basis.to_bytes().to_vec())),
        ]);
        buffer.put(sql_table, sql_cells, Interval::ALL)?;
        let write = buffer.stage()?;

        let definition = StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid: Iid([2; 16]),
            system_from: before.system_time,
            commit_position: 1,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([(
                cells::DEFINITION_CELL.into(),
                cells::encode_definition(&defined)?,
            )])),
            recency: None,
        };
        let histories = PredecessorHistories { registry: cells::definitions(), definition };

        let mut typed_writes = TextWriteProjections::new();
        let mut sql_writes = SqlTextWriteProjections::new();
        let mut erases = TextEraseSources::new();
        let mut meta = base.meta.advance(now)?;
        let delta = settle_write(
            &write,
            now.basis.position(),
            &histories,
            &base,
            &mut meta,
            None,
            TextPublication::Author {
                writes: &mut typed_writes, sql: &mut sql_writes, erases: &mut erases, due: &mut index_derive::DueRoom::beside(&[]),
            },
            None,
        )?;

        assert!(delta.get(&typed_target.key).is_some_and(|entries| !entries.is_empty()));
        assert!(delta.get(&sql_target.key).is_some_and(|entries| !entries.is_empty()));
        assert!(typed_writes.contains_key(&typed_target.key));
        assert!(sql_writes.contains_key(&sql_target.key));
        assert!(meta.text_epochs(&typed_target.key, b"home").is_some());
        assert!(meta.text_epochs(&sql_target.key, b"").is_some());

        // The same record as a build with another analyzer wrote it.
        let (typed_edits, sql_edits) = (&typed_writes[&typed_target.key], &sql_writes[&sql_target.key]);
        let replay = |typed: Vec<(SectionKey, BTreeMap<Vec<u8>, TextWriteEdit>)>, sql: Vec<SectionKey>| -> Result<DbHead> {
            let sql = sql.into_iter().map(|name| (name, sql_edits.clone())).collect();
            let updates = TextWriteUpdates::new(now, typed.into_iter().collect(), sql)?;
            let mut meta = base.meta.advance(now)?;
            settle_write(&write, now.basis.position(), &histories, &base, &mut meta, None, TextPublication::Replay(&updates), None)?;
            Ok(meta)
        };
        let typed_name = |identity| SectionKey { identity, ..typed_target.key.clone() };
        let sql_name = |identity| SectionKey { identity, ..sql_target.key.clone() };
        let typed_other = typed_name(typed_target.projection.other_identities()[0]);
        let sql_other = sql_name(sql_target.projection.other_identities()[0]);
        let replayed = replay(vec![(typed_other.clone(), typed_edits.clone())], vec![sql_other.clone()])?;
        for (own, other, place) in [(&typed_target.key, &typed_other, &b"home"[..]), (&sql_target.key, &sql_other, &b""[..])] {
            let documents = |head: &DbHead, name: &SectionKey| head.text_epochs(name, place)
                .and_then(|epochs| epochs.statistics(now.basis.version(), &[])).map(|(_, statistics)| statistics.documents);
            assert_eq!(documents(&replayed, other), Some(1), "the numbers count for the name they were recorded under");
            assert_eq!(documents(&replayed, own), None, "this build has counted nothing yet");
        }

        // A name of no known build is of a build that this one does not know, and the refusal says who opens the database.
        let own = || (typed_target.key.clone(), typed_edits.clone());
        assert!(replay(vec![own()], vec![sql_target.key.clone()]).is_ok());
        for (unknown, table) in [
            (replay(vec![(typed_name([9; 32]), typed_edits.clone())], vec![sql_other.clone()]), &typed_target.key.table),
            (replay(vec![own()], vec![sql_name([9; 32])]), &sql_target.key.table),
        ] {
            let refused = unknown.unwrap_err();
            assert_eq!(refused.code, rtdb_value::errors::BEHIND_SCHEMA);
            assert_eq!(refused.context.get("table").and_then(|table| table.as_str()), Some(table.to_string().as_str()));
        }
        // One index under two names, and own numbers that do not continue what is held, are no record of any build.
        for invalid in [
            replay(vec![own(), (typed_other.clone(), typed_edits.clone())], vec![sql_other.clone()]),
            replay(vec![own()], vec![sql_target.key.clone(), sql_other.clone()]),
            replay(vec![own(), (typed_name([9; 32]), typed_edits.clone())], vec![sql_other.clone()]),
        ] {
            assert_eq!(invalid.unwrap_err().code, crate::errors::INVALID_RESOLVED_TRANSACTION);
        }
        let TextWriteEdit::Seed { changes, .. } = &typed_edits[&b"home"[..]] else { panic!("a place without a checkpoint is seeded") };
        let advance = BTreeMap::from([(b"home".to_vec(), TextWriteEdit::Advance(changes.clone()))]);
        assert!(replay(vec![(typed_target.key.clone(), advance.clone())], vec![sql_target.key.clone()]).is_err());

        // Another build counted the place at an erase. This one holds nothing for either name, and never a part.
        let unseen = replay(vec![(typed_other.clone(), advance)], vec![sql_target.key.clone()])?;
        assert!([&typed_target.key, &typed_other].iter().all(|name| unseen.text_epochs(name, b"home").is_none()));

        // Counts that fit no record are refused by the name of their index. A change of held counts asks nothing here.
        let fits = |typed, sql| require_counts_fit(&TextWriteUpdates::new(now, typed, sql).unwrap(), &write, &histories, &base.meta);
        assert!(fits(typed_writes.clone(), sql_writes.clone()).is_ok());
        let mut many = changes.clone();
        let (_, counts) = many.values_mut().next().expect("the put row has counts");
        counts.corpus.frequencies.extend((0..160_000u32).map(|term| (<sha2::Sha256 as sha2::Digest>::digest(term.to_be_bytes()).to_vec(), 1)));
        let seed = TextWriteEdit::Seed { baseline: before, sources: many.clone(), changes: changes.clone() };
        let typed = BTreeMap::from([(typed_target.key.clone(), BTreeMap::from([(b"home".to_vec(), seed)]))]);
        let sql = BTreeMap::from([(sql_target.key.clone(), BTreeMap::from([(Vec::new(), SqlTextWriteEdit::Initialize(many))]))]);
        for (refused, name) in [
            (fits(typed, SqlTextWriteProjections::new()), "by_body"), (fits(TextWriteProjections::new(), sql), "docs_body"),
        ] {
            let refused = refused.unwrap_err();
            assert_eq!(refused.code, rtdb_log::errors::RECORD_TOO_LARGE);
            assert_eq!(refused.context.get("index").and_then(|index| index.as_str()), Some(name));
        }

        // A root of an older build counts a place under its own name and left the numbers of this build behind.
        let mut left_behind = base.meta.advance(now)?;
        for (own, other, place) in [(&typed_target.key, &typed_other, &b"home"[..]), (&sql_target.key, &sql_other, &b""[..])] {
            for name in [own, other] {
                left_behind.install_text_epochs(name.clone(), place.to_vec(), meta.text_epochs(own, place).unwrap().clone());
            }
        }
        let mut both = left_behind.clone();
        let (mut typed_again, mut sql_again) = (TextWriteProjections::new(), SqlTextWriteProjections::new());
        settle_write(&write, now.basis.position(), &histories, &base, &mut left_behind, None, TextPublication::Author {
            writes: &mut typed_again, sql: &mut sql_again, erases: &mut TextEraseSources::new(), due: &mut index_derive::DueRoom::beside(&[]),
        }, None)?;
        assert_eq!((&typed_again, &sql_again), (&typed_writes, &sql_writes), "each place is counted from its rows again");
        assert!(left_behind.text_epochs(&typed_other, b"home").is_none() && left_behind.text_epochs(&sql_other, b"").is_none());

        // A lineage mask of another build corrects numbers that this one never saw.
        let definitions = BTreeMap::from([(defined.def.table.clone(), defined.clone())]);
        let mut held = meta.admit_schemas(
            SchemaAdmitted::from_single(TextEraseCorrections::NAME, TextEraseCorrections::ID), &rtdb_fold_persisted::catalog::roots::base_inventory(),
        )?;
        let indexes = TextIndexes::of(&definitions, &held, now.system_time.0);
        let mask = TimedCut { basis: Cut::new([1; 16], now.basis.position() + 1), system_time: now.system_time };
        let corrects = |name: &SectionKey, place: &[u8]| {
            let at = (name.clone(), place.to_vec());
            let version = VersionId { iid: [1; 16], system_from: before.system_time.0, version: before.basis.position(), ordinal: 0 };
            TextEraseCorrections::from_transitions(mask, BTreeMap::from([(at.clone(), BTreeMap::new())]),
                BTreeMap::from([(at, SourceErase { retired: [version].into(), changes: BTreeMap::new() })]))
        };
        let foreign = corrects(&typed_other, b"home")?;
        let erases = [([9; 16], 7)];
        assert!(held.with_corrected_lineage_mask(mask.basis.version(), &erases, foreign.clone()).is_err());
        for own in [corrects(&typed_target.key, b"elsewhere")?, corrects(&sql_target.key, b"elsewhere")?] {
            assert_eq!(indexes.foldable(&mut held, &own)?, own, "this build's own numbers are never left out");
        }
        // A build that does not know this build's name holds it beside its own, and its erase corrects both. This build ended its
        // own name at the first write of the other.
        let mut ended = replayed.clone();
        for (own, other, place) in [(&typed_target.key, &typed_other, &b"home"[..]), (&sql_target.key, &sql_other, &b""[..])] {
            assert!(!indexes.foldable(&mut ended, &corrects(own, place)?)?.has_sources());
            assert!(ended.text_epochs(other, place).is_some(), "the numbers that count here stay");
        }
        // Here the root of that build holds both names, and its record goes on with this build's.
        let corrected = corrects(&typed_target.key, b"home")?;
        settle_write(&write, now.basis.position(), &histories, &base, &mut both, Some(&corrected), TextPublication::Derived, None)?;
        assert!(both.text_epochs(&typed_target.key, b"home").is_some());
        let left = indexes.foldable(&mut held, &foreign)?;
        assert!(!left.has_sources() && held.text_epochs(&typed_target.key, b"home").is_none());
        let masked = held.with_corrected_lineage_mask(mask.basis.version(), &erases, left)?;
        assert_eq!(masked.applied_erase_mask([9; 16]), Some(7));

        // The index is not declared any more, so no name tells what is held of it.
        let mut dropped = meta.clone();
        let left = TextIndexes::default().foldable(&mut dropped, &foreign)?;
        assert!(!left.has_sources() && dropped.text_epochs(&typed_target.key, b"home").is_none());
        Ok(())
    }
}
