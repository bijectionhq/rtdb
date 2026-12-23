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
use rtdb_index::section::{IndexDelta, SectionKey};
use rtdb_row_deadlines::ExpiryDeadline;
use rtdb_typed::model::TableName;
use rtdb_value::{error::Result, id::TableRef, schema::Framed};

use crate::{
    index_derive,
    record_effect::Effect,
    typed::{
        derive::{self as typed_derive, RowHistories, TextPublication},
        routers::{committed_routers, router_generations_table, router_models_table},
    },
};

/// Whether an SQL text index on `table` at `place` requires full-table rows to seed or reconcile
/// due text-statistics epoch partitions at `time`.
pub(crate) fn needs_epoch_rows(
    meta: &DbHead,
    definition: &BranchTable,
    table: &TableRef,
    place: &[u8],
    time: i64,
    text_erase: Option<&TextEraseCorrections>,
    text_writes: Option<&TextWriteUpdates>,
) -> Result<bool> {
    index_derive::needs_epoch_rows(meta, definition, table, place, time, text_erase, text_writes)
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
    automatic_expiries: Option<&mut BTreeMap<ExpiryDeadline, bool>>,
) -> Result<IndexDelta> {
    let snapshot = base.snapshot();
    let has_typed = write
        .tables()
        .keys()
        .any(|table| TableName::new(&table.schema, &table.table).is_some());
    let router_tables = [router_generations_table(), router_models_table()];
    let sql_routes = || {
        write.tables().iter().any(|(table, written)| {
            written.batch().is_some()
                && meta.table(table).is_some_and(|definition| {
                    !definition.dropped
                        && definition
                            .maintained_sql_indexes(write.tx_key().system_time.0)
                            .any(|declaration| declaration.kind == rtdb_format::vector_index_spec::VECTOR_KIND)
                })
        })
    };
    let routers = if snapshot.contains_table(&router_tables[0]) && (has_typed || sql_routes()) {
        committed_routers(
            &histories.catalog_rows(&router_tables[0])?,
            &histories.catalog_rows(&router_tables[1])?,
            snapshot,
        )?
    } else {
        Vec::new()
    };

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
        if crate::text_erase::erased_epoch_place(effect).is_none()
            && let Some(table) = effect.written_table()
        {
            index_derive::clear_erased_epochs(table, effect, base.snapshot(), histories, meta, corrected)?;
        }
    }
    Ok(())
}

/// Refuses a write that records the counts of every row of a text index without statistics, where these counts alone fit no log
/// record. Only an author asks. The refusal names the index, because a caller would otherwise repeat a write that never fits.
pub(crate) fn require_counts_fit(
    updates: &TextWriteUpdates, write: &StagedWrite, histories: &dyn RowHistories, meta: &DbHead,
) -> Result<()> {
    let typed = updates.projections().iter().map(|(key, places)| (key, places.values().map(|edit| match edit {
        TextWriteEdit::Seed { sources, .. } => sources.len(),
        TextWriteEdit::Advance(_) => 0,
    }).sum::<usize>()));
    let sql = updates.sql_projections().iter().map(|(key, places)| (key, places.values().map(|edit| match edit {
        SqlTextWriteEdit::Initialize(sources) => sources.len(),
        SqlTextWriteEdit::Advance(_) => 0,
    }).sum::<usize>()));
    let Some((key, rows)) = typed.chain(sql).max_by_key(|(_, rows)| *rows).filter(|(_, rows)| *rows > 0) else { return Ok(()) };
    let Err(mut refused) = rtdb_log::segment_log::require_record_fits(Framed::encode(updates)?.bytes()) else { return Ok(()) };
    if refused.code != rtdb_log::errors::RECORD_TOO_LARGE { return Err(refused); }
    let name = counted_index(write, histories, meta, key)?;
    let limit = refused.message.take().unwrap_or_default();
    refused.message = Some(format!(
        "Nothing was written. The text index {name} of {} has no counts yet, so this write has to record those of all {rows} row versions, and they \
        fit no log record ({limit}). No setting raises that, and each later write is refused too. Drop the index to write again", key.table));
    Err(refused.with_context("index", name.into()).with_context("table", key.table.to_string().into()))
}

/// The declared name of the index maintained under `key`, or its identity where no declaration names it.
fn counted_index(write: &StagedWrite, histories: &dyn RowHistories, meta: &DbHead, key: &SectionKey) -> Result<String> {
    let time = write.tx_key().system_time.0;
    if let Some(definition) = meta.table(&key.table) {
        for declaration in definition.maintained_sql_indexes(time).filter(|declaration| declaration.kind == sql::SEARCH_KIND) {
            if sql::targets(declaration, definition.generation)?.iter().any(|target| target.key == *key) {
                return Ok(declaration.name.clone());
            }
        }
    }
    Ok(typed_derive::index_name(write, histories, key, time)?
        .unwrap_or_else(|| key.identity.iter().map(|byte| format!("{byte:02x}")).collect()))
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
    use rtdb_format::{
        derived::IndexDeclaration,
        event::{StoredEvent, StoredOperation},
    };
    use rtdb_typed::{
        index_projection::index_targets,
        model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, ValidTime, Value},
    };
    use rtdb_value::{
        coord::{Cut, SpaceId, TimedCut},
        id::{Iid, TableRef},
        ordered::StructFields,
        position::{TransactionKey, TxId},
        schema::Schema,
        time::Interval,
        timestamp::Timestamp,
        value::Value as Stored,
    };

    use super::*;
    use crate::typed::{cells, derive::TextIndexes};

    #[test]
    fn settle_write_composes_typed_and_sql_index_derivation_at_one_predecessor() -> Result<()> {
        struct PredecessorHistories {
            registry: TableRef,
            definition: StoredEvent,
        }

        impl RowHistories for PredecessorHistories {
            fn history(&self, _: &TableRef, _: Iid) -> Result<&[StoredEvent]> {
                Ok(&[])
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
            place_by: None,
            domain: None,
        });
        let typed_target = index_targets(&defined, 0, now.system_time.0).next().unwrap();

        let sql_table = TableRef::new("public", "docs");
        let sql_decl = IndexDeclaration {
            table: sql_table.clone(),
            name: "docs_body".into(),
            kind: sql::SEARCH_KIND,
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
            id: b"n1".to_vec(),
            place: b"home".to_vec(),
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
        ]);
        buffer.put(sql_table, sql_cells, Interval::ALL)?;
        let write = buffer.stage()?;

        let definition = StoredEvent {
            admission: None,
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
            TextPublication::Author { writes: &mut typed_writes, sql: &mut sql_writes, erases: &mut erases },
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

        // A name of no build, one index under two names, and own numbers that do not continue what is held stay refused.
        let own = || (typed_target.key.clone(), typed_edits.clone());
        assert!(replay(vec![own()], vec![sql_target.key.clone()]).is_ok());
        assert!(replay(vec![(typed_name([9; 32]), typed_edits.clone())], vec![sql_other.clone()]).is_err());
        assert!(replay(vec![own()], vec![sql_name([9; 32])]).is_err());
        assert!(replay(vec![own(), (typed_other.clone(), typed_edits.clone())], vec![sql_other.clone()]).is_err());
        assert!(replay(vec![own()], vec![sql_target.key.clone(), sql_other.clone()]).is_err());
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
        let (mut typed_again, mut sql_again) = (TextWriteProjections::new(), SqlTextWriteProjections::new());
        settle_write(&write, now.basis.position(), &histories, &base, &mut left_behind, None, TextPublication::Author {
            writes: &mut typed_again, sql: &mut sql_again, erases: &mut TextEraseSources::new(),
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
