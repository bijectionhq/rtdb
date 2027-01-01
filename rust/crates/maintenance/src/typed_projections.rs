//! The index sections that the definitions of a database maintain, and how maintenance derives them again.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::{
    head::HeadState,
    index::{self, Maintained, Projections, SectionDerivation, sql::SqlDerivation},
    persisted::{ReadKey, ReadSet, read_with_limit},
    router_rows, typed_definition,
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::{
    generation::{router_generations_table, router_models_table}, occupancy, router::CommittedRouter, section::{Section, SectionKey},
};
use rtdb_tx_derive::typed::derive::{RoutedDerivation, TypedDerivation, registry_definitions};
use rtdb_typed_index::index_projection::{maintained_keys, router_target, section_keys};
use rtdb_schema::model::{Defined, TableName};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod typed_projections_step;
use typed_projections_step::RegistryReadPlan;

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
            return index::sql::derive_target(&target, class, file, histories);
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
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(BTreeSet::new()) };
        let registry = typed_definition::definitions();
        let id = typed_definition::definition_id(&name);
        let iid = rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry));
        let cut = head.cut();
        let reads = read_with_limit(head, storage, &BTreeSet::from([ReadKey::Point { table: registry.clone(), iid }]), cut, REGISTRY_READ_BYTES).await?;
        let events = reads.point(&registry, iid)?;
        let current = registry_definitions(events)?.remove(&name);
        let mut history = Vec::new();
        for event in events {
            if let StoredOperation::Put(stored) = &event.operation {
                history.push(typed_definition::decode_definition(stored)?);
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
    use rtdb_tx_contract::system_time::{TimeReq, assign, time_refusal};

    let predecessor = head.head().system_time.max(head.last_restore_commit().unwrap_or(Timestamp::MIN));
    let lower = head.witnessed_lo().unwrap_or(Timestamp::MIN);
    assign(None, Some(predecessor.0), TimeReq::Observed(lower.0)).map(Timestamp).map_err(time_refusal)
}

fn detached_stage_identities(
    current: Option<&Defined>, history: &[Defined], _now: Timestamp,
) -> BTreeSet<[u8; 32]> {
    // The ordered decision must remove the lease before its files can retire.
    let mut protected: BTreeSet<_> = current.into_iter().flat_map(staged_identities).collect();
    let mut candidates = BTreeSet::new();
    for defined in history {
        protected.extend(section_keys(&defined.def, 0).map(|(.., key)| key.identity));
        candidates.extend(staged_identities(defined));
    }
    candidates.difference(&protected).copied().collect()
}

/// The identities of the indexes that `defined` stages.
fn staged_identities(defined: &Defined) -> impl Iterator<Item = [u8; 32]> {
    use rtdb_typed_index::index_projection::staged_projections;

    defined.staged.iter().flat_map(|stage| staged_projections(&defined.def, stage).map(|p| p.identity()))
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
        head: &HeadState, table: &TableRef, retired: &BTreeSet<rtdb_storage_encoding::object::ObjectName>,
    ) -> Result<BTreeSet<[u8; 32]>> {
        if retired.is_empty() { return Ok(BTreeSet::new()); }
        let tries = head.catalog().tries(table).await?;
        Ok(tries.files().iter().flat_map(|file| file.descriptor.index_objects())
            .filter_map(|(identity, name)| retired.contains(&name).then_some(identity)).collect())
    }

    fn retired_publication_files(record: &rtdb_catalog::PublishRecord) -> BTreeSet<rtdb_storage_encoding::object::ObjectName> {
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
        if !typed_projections_step::section_publication_needs_check(retired.is_empty(), added.is_empty(), backfill.is_some()) { return Ok(()); }
        let Ok(table) = head.catalog().published_table(record) else { return Ok(()) };
        if let Some((identity, generation)) = backfill {
            self.check_backfill_maintained(head, storage, table, identity, generation).await?;
        }
        let retiring = Self::retiring_identities(head, table, &retired).await?;
        self.check_detached(head, storage, table, &retiring, &added).await
    }

    /// Only stages that are detached at the cut of `head` are retired, and none of them is added.
    async fn check_detached(
        &self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef, retiring: &BTreeSet<[u8; 32]>, added: &BTreeSet<[u8; 32]>,
    ) -> Result<()> {
        if typed_projections_step::section_publication_needs_detached_check(retiring.is_empty(), added.is_empty()) {
            let mut detached = self.detached_stages(head, storage, table).await?;
            detached.extend(index::sql::detached_ordered(&head.meta, table, head.cut())?);
            if !typed_projections_step::section_publication_detached_valid(retiring.is_subset(&detached), added.is_disjoint(&detached)) {
                return Err(section_publication_moved());
            }
        }
        Ok(())
    }

    async fn read_maintained_registry_and_routers(
        head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_storage_encoding::coord::TimedCut, table: Option<&TableRef>,
    ) -> Result<(BTreeMap<TableName, Defined>, Vec<CommittedRouter>)> {
        let registry = typed_definition::definitions();
        let router_tables = [router_generations_table(), router_models_table()];
        let point = table.and_then(|table| TableName::new(&table.schema, &table.table)).map(|table| {
            let id = typed_definition::definition_id(&table);
            rtdb_columnar::EntityIdRef::Binary(&id).iid_in(&head.snapshot().lineage_keys().table(&registry))
        });
        let plan = typed_projections_step::registry_read_plan(table.is_some(), point.is_some());
        let mut keys: BTreeSet<_> = registry_key(plan, point, &registry).into_iter().collect();
        let routed = head.snapshot().contains_table(&router_tables[0]);
        if routed { keys.extend(router_tables.iter().map(whole_table)); }
        let reads = read_with_limit(head, storage, &keys, cut, REGISTRY_READ_BYTES).await?;
        let definitions = read_definitions(&reads, plan, point, &registry)?;
        let routers = if routed {
            router_rows::routers_read(&reads, head.snapshot())?
        } else { Vec::new() };
        Ok((definitions, routers))
    }

    fn router_section_key(
        head: &HeadState, cut: rtdb_storage_encoding::coord::TimedCut, lease_time: Timestamp,
        definitions: &BTreeMap<TableName, Defined>, router: &CommittedRouter,
    ) -> Result<Option<SectionKey>> {
        let scope = &router.generation.id().scope;
        let defined = TableName::new(&scope.table.schema, &scope.table.table).and_then(|name| definitions.get(&name));
        let Some(defined) = defined else { return Ok(None); };
        let gen_matches = head.meta.definition_at_version(&scope.table, cut.basis.version())
            .is_some_and(|def| def.generation == scope.table_generation);
        Ok((gen_matches && router_target(defined, router, lease_time.0)?.is_some()).then(|| router.key.clone()))
    }

    fn collect_maintained_section_keys(
        head: &HeadState, cut: rtdb_storage_encoding::coord::TimedCut, lease_time: Timestamp,
        definitions: &BTreeMap<TableName, Defined>, routers: &[CommittedRouter], sql: &SqlDerivation,
        table: Option<&TableRef>,
    ) -> Result<Vec<SectionKey>> {
        let mut keys: Vec<_> = definitions.values().flat_map(|defined| definition_keys(head, cut, lease_time, defined)).collect();
        for router in routers {
            keys.extend(Self::router_section_key(head, cut, lease_time, definitions, router)?);
            keys.extend(sql.router_target(router)?.map(|_| router.key.clone()));
        }
        keys.extend(sql.keys().cloned());
        keys.retain(|key| table.is_none_or(|table| &key.table == table));
        Ok(keys)
    }

    async fn maintained_for(
        &self, head: &HeadState, storage: &Arc<BufferPool>, cut: rtdb_storage_encoding::coord::TimedCut,
        lease_time: Timestamp, table: Option<&TableRef>,
    ) -> Result<Maintained> {
        let (definitions, routers) = Self::read_maintained_registry_and_routers(head, storage, cut, table).await?;
        let time = cut.system_time;
        // The SQL declarations resolve here beside the typed definitions, at the same cut: one resolution path.
        let declarations = rtdb_fold_persisted::index::declarations_at(&head.meta, cut.basis.version());
        let sql = SqlDerivation::at(&head.meta, head.snapshot(), cut.basis.version(), lease_time, table)?;
        let keys = Self::collect_maintained_section_keys(head, cut, lease_time, &definitions, &routers, &sql, table)?;
        let typed = RoutedDerivation { base: TypedDerivation { cut_time: time, definitions: Arc::new(definitions) }, routers };
        Ok(Maintained { keys, derivation: Box::new(DatabaseDerivation { typed, sql }), declarations })
    }
}

fn section_publication_moved() -> Anomaly {
    Anomaly::publication_moved(
        rtdb_value::error::PublicationMoveCause::Root,
        "Index section publication no longer matches the ordered table definition",
    )
}

/// The occupancy key and the typed keys that `defined` maintains under the generation of its table at `cut`.
fn definition_keys(
    head: &HeadState, cut: rtdb_storage_encoding::coord::TimedCut, lease_time: Timestamp, defined: &Defined,
) -> Vec<SectionKey> {
    let table = defined.def.table.table_ref();
    let generation = head.meta.definition_at_version(&table, cut.basis.version()).map_or(0, |definition| definition.generation);
    std::iter::once(occupancy::key(table))
        .chain(maintained_keys(defined, generation, lease_time.0).map(|(.., key)| key)).collect()
}

/// The read of the registry that `plan` asks for, at `point` where it names one definition.
fn registry_key(plan: RegistryReadPlan, point: Option<Iid>, registry: &TableRef) -> Option<ReadKey> {
    match plan {
        RegistryReadPlan::WholeTable => Some(whole_table(registry)),
        RegistryReadPlan::Point => point.map(|iid| ReadKey::Point { table: registry.clone(), iid }),
        RegistryReadPlan::Skip => None,
    }
}

/// The definitions in what `reads` holds of the registry under [`registry_key`], and none without a key.
fn read_definitions(
    reads: &ReadSet, plan: RegistryReadPlan, point: Option<Iid>, registry: &TableRef,
) -> Result<BTreeMap<TableName, Defined>> {
    match (plan, point) {
        (RegistryReadPlan::Point, Some(iid)) => registry_definitions(reads.point(registry, iid)?),
        (RegistryReadPlan::WholeTable, _) => registry_definitions(reads.range(registry, &[], &[])?.iter().flat_map(|(_, events)| events)),
        (RegistryReadPlan::Point, None) | (RegistryReadPlan::Skip, _) => Ok(BTreeMap::new()),
    }
}

/// The read of every row of `table`.
fn whole_table(table: &TableRef) -> ReadKey {
    ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }
}

#[cfg(test)]
mod tests {
    use rtdb_schema::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef};

    use super::*;

    fn parts() -> Defined {
        Defined::fresh(TableDef {
            table: TableName::new("app", "parts").unwrap(),
            columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_mode: false.into(),
            expires: false,
            primary_key: vec!["_id".into()], partition_by: None,
        })
    }

    #[test]
    fn maintenance_stage_time_uses_the_folded_witness_and_the_ordered_successor() -> Result<()> {
        use rtdb_fold_persisted::history::DbHead;
        use rtdb_storage_encoding::coord::{Cut, TimedCut};

        let db = [1; 16];
        let head = DbHead::genesis(db).advance(TimedCut { basis: Cut::new(db, 1), system_time: Timestamp(98) })?;
        let before = head.witnessed(Timestamp(98));
        let elapsed = before.witnessed(Timestamp(100)).witnessed(Timestamp(97));
        assert_eq!(maintenance_stage_time(&before)?, Timestamp(99));
        assert_eq!(maintenance_stage_time(&elapsed)?, Timestamp(100));

        let at_deadline = before.advance(TimedCut { basis: Cut::new(db, 2), system_time: Timestamp(99) })?;
        assert_eq!(maintenance_stage_time(&at_deadline)?, Timestamp(100));
        let exhausted = at_deadline.advance(TimedCut { basis: Cut::new(db, 3), system_time: Timestamp(i64::MAX - 1) })?;
        assert_eq!(maintenance_stage_time(&exhausted).unwrap_err().code, rtdb_tx_contract::errors::TIME_OVERFLOW);
        Ok(())
    }

    #[test]
    fn only_a_detached_stage_without_a_retained_active_definition_can_retire() {
        let active = parts();
        let mut unattached = active.clone();
        let index = unattached.def.indexes.pop().unwrap();
        let mut held = unattached.clone();
        held.staged.push(rtdb_schema::model::StagedIndex {
            index, added_columns: Vec::new(), target_expires: false, definition_digest: [1; 32],
            ordinal: 0, declared_position: 3, declared_at_micros: 10, seed: None,
        });
        let history = std::slice::from_ref(&held);
        let (_, _, key) = section_keys(&active.def, 0).next().unwrap();
        assert!(detached_stage_identities(Some(&held), history, Timestamp(10)).is_empty());
        assert_eq!(detached_stage_identities(Some(&unattached), history, Timestamp(10)), [key.identity].into());
        let mut renewed = held.clone();
        renewed.staged[0].declared_at_micros = 20;
        assert!(detached_stage_identities(Some(&renewed), history, Timestamp(10)).is_empty());
        assert!(detached_stage_identities(Some(&unattached), &[held, active], Timestamp(10)).is_empty());
    }
}
