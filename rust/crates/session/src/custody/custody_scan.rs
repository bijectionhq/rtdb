use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_cell::database_handle::read_files::ReadBudget;
use rtdb_format::protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN};
use rtdb_format::CUSTODY_GROUP_COLUMN;
use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::custody_reads::{CustodyReadKeys, ProtectedRows};
use rtdb_plan::QualifiedTable;
use rtdb_query::{CellOpener, OpenRow, Opened, QueryContext};
use rtdb_value::{error::{Anomaly, Result}, ordered::StructFields, value::Value};

use crate::feeds::ChangePage;

/// The plaintext one query, or one change page, may open from custody-sealed rows before it refuses `Overloaded`.
const CUSTODY_OPEN_BYTES: u64 = 64 << 20;

/// The query and change-page admission for rows opened through the placed custody read.
#[derive(Clone)]
pub struct CustodyScan {
    rows: ProtectedRows,
    bytes: u64,
}

impl CustodyScan {
    pub fn at(head: &CapturedHead, keys: CustodyReadKeys) -> Option<Self> {
        keys.at(head).map(|rows| Self { rows, bytes: CUSTODY_OPEN_BYTES })
    }

    #[cfg(test)]
    pub(crate) fn with_bytes(self, bytes: u64) -> Self { Self { bytes, ..self } }

    /// `context` with every scan of `database` opening its sealed rows, charged to one admission per call.
    pub fn install(&self, database: impl Into<String>, context: Arc<QueryContext>) -> Result<Arc<QueryContext>> {
        let opener = VaultOpener { database: database.into(), scan: self.clone(), admission: Mutex::new(self.admission()?) };
        Ok(context.with_cell_opener(Arc::new(opener)))
    }

    /// Opens each change image of `page` that is sealed; an image whose group is revoked is withheld.
    pub async fn open_changes(&self, page: &mut ChangePage) -> Result<()> {
        let admission = Mutex::new(self.admission()?);
        for row in page.groups.iter_mut().flat_map(|group| group.rows.iter_mut()) {
            for image in [&mut row.before, &mut row.after] {
                let Some(fields) = image.as_deref() else { continue };
                let Some(sealed) = Sealed::of(|column: &str| fields.get(column))? else { continue };
                *image = match self.open(sealed, &admission).await? {
                    None => None,
                    Some(opened) => {
                        let mut fields = fields.clone();
                        for column in [CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN] {
                            fields.remove(column);
                        }
                        for (column, value) in opened.iter() { fields.insert(column.clone(), value.clone()); }
                        Some(Arc::new(fields))
                    }
                };
            }
        }
        Ok(())
    }

    fn admission(&self) -> Result<ReadBudget> { ReadBudget::new(self.bytes) }

    async fn open(&self, sealed: Sealed, admission: &Mutex<ReadBudget>) -> Result<Option<StructFields<Value>>> {
        self.rows.open(sealed.group, sealed.binding, &sealed.envelope, |bytes| {
            admission.lock().charge(u64::try_from(bytes).unwrap_or(u64::MAX))
        }).await
    }
}

struct Sealed {
    group: CustodyGroupId,
    binding: [u8; 32],
    envelope: Vec<u8>,
}

impl Sealed {
    /// `None` for an unprotected row, whose group cell is absent or null.
    fn of<'a>(cell: impl Fn(&str) -> Option<&'a Value>) -> Result<Option<Self>> {
        let binary = |column: &str| match cell(column) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Ok(Some(bytes.as_slice())),
            Some(_) => Err(malformed()),
        };
        let Some(group) = binary(CUSTODY_GROUP_COLUMN)? else { return Ok(None) };
        let (Some(binding), Some(envelope)) = (binary(CUSTODY_BINDING_COLUMN)?, binary(CUSTODY_PAYLOAD_COLUMN)?) else {
            return Err(malformed());
        };
        Ok(Some(Self {
            group: group.try_into().map_err(|_| malformed())?,
            binding: binding.try_into().map_err(|_| malformed())?,
            envelope: envelope.to_vec(),
        }))
    }
}

/// Opens the rows of one database's scans for one query, charging what it decrypts to that query's admission.
struct VaultOpener {
    database: String,
    scan: CustodyScan,
    admission: Mutex<ReadBudget>,
}

#[async_trait]
impl CellOpener for VaultOpener {
    fn governs(&self, table: &QualifiedTable) -> Option<Vec<String>> {
        (table.database == self.database)
            .then(|| [CUSTODY_GROUP_COLUMN, CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN].map(String::from).to_vec())
    }

    async fn open(&self, row: OpenRow<'_>, mut cells: Vec<Value>) -> Result<Opened> {
        let cell = |column: &str| row.columns.iter().position(|name| name == column).and_then(|index| cells.get(index));
        let Some(sealed) = Sealed::of(cell)? else { return Ok(Opened::Cells(cells)) };
        let Some(opened) = self.scan.open(sealed, &self.admission).await? else { return Ok(Opened::Erased) };
        for (name, value) in row.columns.iter().zip(cells.iter_mut()) {
            if let Some(clear) = opened.get(name) { *value = clear.clone(); }
        }
        Ok(Opened::Cells(cells))
    }
}

fn malformed() -> Anomaly {
    Anomaly::fault("rtdb/custody-cells", "A protected row's custody cells are malformed")
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use rtdb_unit_store::crypt::CustodyVault;
    use rtdb_fold_persisted::meta::FoldMeta;
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_fold_persisted::head::HeadState;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryOptions};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_tx::transact::TransactState;
    use {rtdb_budget::memory::MemoryBudget, rtdb_keys::claims::ClaimSealer, rtdb_value::timestamp::Timestamp};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use {rtdb_unit_store::crypt::KeyRetirement, rtdb_budget::kernel::KeyName as ServiceGeneration};
    use rtdb_reclaim::erase::clip::CondemnedKey;
    use rtdb_testkit::local_key_service::LocalKeyService;
    use sha2::{Digest, Sha256};
    use rtdb_tx::transact::{Cell, CustodyPlacement, Op, Row, Transact, Window, prepare_custody as prepare};
    use {rtdb_value::id::{EntityId, TableRef}, rtdb_budget::kernel::DatabaseId};
    use uuid::Uuid;
    use crate::cut::{self, Reads};

    fn condemn(generation: ServiceGeneration) -> CondemnedKey {
        use {
            rtdb_reclaim::{EdgeSet, Edges, Position, SourcePosition, SourceWatermarks, State, grant, install, release_allocation},
            rtdb_budget::kernel::{Name, Src},
        };
        struct Empty(std::collections::BTreeMap<Src, SourcePosition>);
        impl SourceWatermarks for Empty {
            fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> { None }
        }
        impl Edges for Empty {
            fn catalog(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
            fn replica(&self, _: std::ops::RangeInclusive<Position>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
            fn source(&self, _: &Src, _: std::ops::RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
            fn source_heads(&self) -> Option<&std::collections::BTreeMap<Src, SourcePosition>> { Some(&self.0) }
        }
        let producer = DatabaseId([99; 32]);
        let name = Name::Key(generation);
        let initial = install(&State::new(generation.domain), 1).unwrap();
        let allocated = initial.allocate_key(initial.require_installed(1).unwrap(), producer, generation.domain, generation.generation)
            .unwrap();
        let released = release_allocation(&allocated, producer, &name).unwrap();
        let (committed, grants) = grant(released.require_installed(1).unwrap(), &Empty(Default::default()), &[name]);
        CondemnedKey::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
    }

    async fn apply_test_transaction(
        state: &mut rtdb_tx::transact::TransactState,
        storage: &Arc<BufferPool>,
        request: &rtdb_tx::transact::Transact,
        now: Timestamp,
        claims: &rtdb_keys::claims::ClaimSealer,
    ) -> Result<(rtdb_tx::transact::Receipt, bool)> {
        use rtdb_tx::transact::{Lookup, Resolved, TransactionRecord, read_until};
    use rtdb_tx::transaction_api::{ROW_CUSTODY, TRANSACT_REQUIRES};

        let head = state.head();
        let position = head.cut().basis.position() + 1;
        let mut admission = rtdb_fold_persisted::table_catalog::Admission::read(state.memory())?;
        let keys = state.read_keys(request, None);
        let (decision, _) = read_until(head, storage, &mut admission, keys, |reads| {
            Ok(match state.resolve(request, reads, position, now, &[ROW_CUSTODY, TRANSACT_REQUIRES], claims)? {
                Resolved::NeedReads(more) => Lookup::NeedReads(more),
                decision => Lookup::Found(decision),
            })
        }).await?;
        match decision {
            Resolved::Answered(receipt) => Ok((receipt, false)),
            Resolved::Decided(append, _) => {
                let bytes = append.record().encode()?;
                let receipt = state.apply(position, TransactionRecord::decode(&bytes)?)?
                    .expect("an appended fixture transaction returns a receipt");
                Ok((receipt, true))
            }
            Resolved::NeedReads(_) => unreachable!("read_until returns a completed decision"),
        }
    }

    #[tokio::test]
    async fn placement_preparation_commits_the_exact_binary_carrier_and_link() {
        let group = [5; 16];
        let vault = CustodyVault::new(Uuid::from_bytes([4; 16]), Arc::new(LocalKeyService::default()));
        vault.create(group).await.unwrap();
        let carrier = b"independently sealed destination";
        let link = b"independently sealed link";
        let mut request = Transact {
            key: vec![1; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::PlaceCustodyRow {
                table: TableRef::new("public", "documents"),
                row: Row {
                    id: EntityId::Integer(1), valid: None, custody_group: Some(group), custody_payload: None,
                    cells: StructFields::from([
                        ("carrier".into(), Cell::Value(Value::Binary(carrier.to_vec()))),
                        ("link".into(), Cell::Value(Value::Binary(link.to_vec()))),
                    ]),
                    protected_columns: vec!["carrier".into(), "link".into()],
                },
                placement: CustodyPlacement {
                    placement_id: [6; 16], reservation: Some([7; 32]), derived: None, carrier_column: "carrier".into(),
                    link_column: Some("link".into()), commitments: None,
                },
            }],
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
        };
        let logical = request.logical_sha256().unwrap();
        prepare(&mut request, &vault).await.unwrap();
        assert_eq!(request.custody_request_digest, Some(logical));
        let Op::PlaceCustodyRow { row, placement, .. } = &request.ops[0] else { unreachable!() };
        let commitments = placement.commitments.unwrap();
        assert_eq!(commitments.carrier_sha256, <[u8; 32]>::from(Sha256::digest(carrier)));
        assert_eq!(commitments.link_sha256, Some(Sha256::digest(link).into()));
        assert!(row.cells.is_empty());
        let payload = CustodyReadKeys::from(vault).open_inherited(group, row.custody_payload.as_ref().unwrap()).await.unwrap();
        assert_eq!(payload.get("carrier"), Some(&Value::Binary(carrier.to_vec())));
        assert_eq!(payload.get("link"), Some(&Value::Binary(link.to_vec())));
    }

    #[tokio::test]
    async fn prepare_leaves_request_unsealed_when_a_later_row_is_erased() {
        let database_id = [11; 16];
        let live_group = [12; 16];
        let erased_group = [13; 16];
        let table = TableRef::new("public", "documents");
        let (keys, retirement) = LocalKeyService::default().with_retirement();
        let vault = CustodyVault::new(Uuid::from_bytes(database_id), keys);
        vault.create(live_group).await.unwrap();
        vault.create(erased_group).await.unwrap();
        let grant = condemn(vault.generation(erased_group));
        let (_, other_retirement) = LocalKeyService::default().with_retirement();
        assert!(vault.destroy(erased_group, &other_retirement, &grant).await.is_err());
        assert!(!vault.destroyed(erased_group).await.unwrap());
        vault.destroy(erased_group, &retirement, &grant).await.unwrap();

        let row = |id: i64, group: [u8; 16], text: &str| Row {
            id: EntityId::Integer(id), valid: None,
            cells: StructFields::from([("private".into(), Cell::Value(Value::Utf8(text.into())))]),
            custody_group: Some(group), protected_columns: vec!["private".into()], custody_payload: None,
        };
        let mut request = Transact {
            key: vec![1; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::Put {
                table, if_absent: false,
                rows: vec![row(1, live_group, "first"), row(2, erased_group, "second")],
            }],
            otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None, anchor: Default::default(),
        };
        let expected_digest = request.logical_sha256().unwrap();

        prepare(&mut request, &vault).await.unwrap();

        assert_eq!(request.custody_request_digest, Some(expected_digest));
        let [Op::Put { rows, .. }] = request.ops.as_slice() else { panic!("expected put"); };
        assert_eq!(rows.len(), 2);
        for (row, expected) in rows.iter().zip(["first", "second"]) {
            assert!(row.custody_payload.is_none());
            assert!(matches!(row.cells.get("private"), Some(Cell::Value(Value::Utf8(text))) if text == expected));
        }
    }

    const DATABASE_ID: [u8; 16] = [21; 16];
    const GROUP: [u8; 16] = [22; 16];

    fn documents() -> TableRef { TableRef::new("public", "documents") }

    fn request(key: u8, ops: Vec<Op>) -> Transact {
        Transact {
            key: vec![key; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), ops,
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }

    async fn commit(state: &mut TransactState, storage: &Arc<BufferPool>, request: Transact) {
        let claims = ClaimSealer::new(DATABASE_ID, [3; 32]);
        let (_, appended) = apply_test_transaction(state, storage, &request, Timestamp(10), &claims).await.unwrap();
        assert!(appended, "the request was answered without appending");
    }

    /// A head holding one public row and one row sealed under `GROUP`, and the vault that sealed it.
    async fn sealed() -> (HeadState, CustodyVault, Arc<BufferPool>, KeyRetirement<CondemnedKey>) {
        let (keys, retirement) = LocalKeyService::default().with_retirement();
        let vault = CustodyVault::new(Uuid::from_bytes(DATABASE_ID), keys);
        vault.create(GROUP).await.unwrap();
        let store: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let head = HeadState::empty(
            rtdb_columnar::object_keys::legacy_database_id(Uuid::from_bytes(DATABASE_ID)), FoldMeta::new(DATABASE_ID), &store,
            rtdb_fold_persisted::pages::PageCache::new(MemoryBudget::new(1 << 20)), Default::default(), rtdb_testkit::keys::lineage_keys(),
        );
        let storage = Arc::new(BufferPool::new(store, 1 << 20, &rtdb_testkit::TestHostClock));
        let mut state = TransactState::new(head, MemoryBudget::new(1 << 27));
        commit(&mut state, &storage, request(1, vec![Op::CreateCustodyGroup { group: GROUP }])).await;
        let row = |id: i64, group: Option<[u8; 16]>, text: &str| Row {
            id: EntityId::Integer(id), valid: None,
            cells: StructFields::from([("private".into(), Cell::Value(Value::Utf8(text.into())))]),
            custody_group: group, protected_columns: group.map(|_| vec!["private".into()]).unwrap_or_default(),
            custody_payload: None,
        };
        let mut put = request(2, vec![Op::Put {
            table: documents(), if_absent: false, rows: vec![row(1, None, "public"), row(2, Some(GROUP), "secret")],
        }]);
        prepare(&mut put, &vault).await.unwrap();
        commit(&mut state, &storage, put).await;
        (state.head().clone(), vault, storage, retirement)
    }

    async fn rows(head: &HeadState, scan: Option<&CustodyScan>) -> Result<Vec<Vec<Value>>> {
        let memory = MemoryBudget::new(1 << 24);
        let snapshot = cut::read(&head.clone().into(), head.cut(), &Reads::Tables(vec![documents()]), &memory).await?;
        let storage = Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let catalog = CatalogSnapshot::new(
            "xtdb", BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![snapshot.into_engine_read()], storage, rtdb_query::open_source))]), false,
        )?;
        let prepared = rtdb_sql::prepare_in("SELECT _id, private FROM documents ORDER BY _id", &catalog, &Default::default(), &memory)?;
        let context = QueryContext::new(
            catalog, Arc::clone(&memory), head.cut().system_time, "UTC", QueryOptions::default(), &CancellationToken::new(),
        )?;
        let context = match scan {
            Some(scan) => scan.install("xtdb", context)?,
            None => context,
        };
        let mut cursor = PreparedQuery::from_prepared(prepared, &memory)?.execute(context, Vec::new()).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.batch();
            for row in 0..batch.num_rows() {
                rows.push(batch.schema_ref().fields().iter().zip(batch.columns())
                    .map(|(field, array)| rtdb_columnar::read_value(field, array.as_ref(), row))
                    .collect::<Result<Vec<_>>>()?);
            }
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn a_custody_group_scan_reads_the_sealed_cells_as_plaintext() {
        let (head, vault, _, _) = sealed().await;
        let scan = CustodyScan::at(&head.clone().into(), vault.into()).unwrap();
        assert_eq!(rows(&head, Some(&scan)).await.unwrap(), [
            vec![Value::I64(1), Value::Utf8("public".into())],
            vec![Value::I64(2), Value::Utf8("secret".into())],
        ]);
    }

    #[tokio::test]
    async fn once_its_group_is_revoked_and_destroyed_a_sealed_row_reads_as_absent() {
        let (head, vault, storage, retirement) = sealed().await;
        let mut state = TransactState::new(head, MemoryBudget::new(1 << 27));
        let inventory_sha256 = state.head().meta.custody_inventory(GROUP).unwrap().sha256;
        commit(&mut state, &storage, request(3, vec![Op::RevokeCustodyGroup { group: GROUP, inventory_sha256 }])).await;
        let head = state.head().clone();
        vault.destroy(GROUP, &retirement, &condemn(vault.generation(GROUP))).await.unwrap();
        let scan = CustodyScan::at(&head.clone().into(), vault.into()).unwrap();
        assert_eq!(rows(&head, Some(&scan)).await.unwrap(), [vec![Value::I64(1), Value::Utf8("public".into())]]);
    }

    #[tokio::test]
    async fn a_revoked_group_reads_absent_via_sql_without_opening_its_envelope() {
        let (head, _vault, storage, _) = sealed().await;
        let mut state = TransactState::new(head, MemoryBudget::new(1 << 27));
        let inventory_sha256 = state.head().meta.custody_inventory(GROUP).unwrap().sha256;
        commit(&mut state, &storage, request(3, vec![Op::RevokeCustodyGroup { group: GROUP, inventory_sha256 }])).await;
        assert_eq!(rows(state.head(), None).await.unwrap(), [vec![Value::I64(1), Value::Utf8("public".into())]]);
    }

    #[tokio::test]
    async fn a_change_feed_read_without_opening_omits_a_revoked_groups_rows() {
        use crate::{feeds::{ChangeImages, ChangeOrder, ChangeSource, Changes, change_page}};
        let (head, _vault, storage, _) = sealed().await;
        let mut state = TransactState::new(head, MemoryBudget::new(1 << 27));
        let inventory_sha256 = state.head().meta.custody_inventory(GROUP).unwrap().sha256;
        commit(&mut state, &storage, request(3, vec![Op::RevokeCustodyGroup { group: GROUP, inventory_sha256 }])).await;
        let memory = MemoryBudget::new(1 << 24);
        let files = rtdb_cell::database_handle::read_files::DatabaseFiles::from(storage);
        let captured = rtdb_cell::database_handle::read_capture::CapturedHead::from(state.head().clone());
        let source = ChangeSource { head: &captured, storage: &files, memory: &memory, floor: 0, generation: None };
        let request = Changes {
            tables: BTreeSet::from([documents()]), after: None, until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::After, limit: 16, wait: std::time::Duration::ZERO,
        };
        let page = change_page(source, &request).await.unwrap();
        let ids: Vec<_> = page.groups.iter().flat_map(|group| &group.rows).map(|row| row.id.clone()).collect();
        assert_eq!(ids, [EntityId::Integer(1)]);
    }

    #[tokio::test]
    async fn a_sealed_row_whose_key_is_destroyed_with_its_group_live_refuses_unit_unreadable() {
        let (head, vault, _, retirement) = sealed().await;
        vault.destroy(GROUP, &retirement, &condemn(vault.generation(GROUP))).await.unwrap();
        let scan = CustodyScan::at(&head.clone().into(), vault.into()).unwrap();
        assert_eq!(rows(&head, Some(&scan)).await.unwrap_err().code, rtdb_fold_persisted::meta::UNIT_UNREADABLE);
    }

    #[tokio::test]
    async fn a_scan_opening_more_than_its_admission_refuses_overloaded() {
        let (head, vault, _, _) = sealed().await;
        let scan = CustodyScan::at(&head.clone().into(), vault.into()).unwrap().with_bytes(1);
        let refusal = rows(&head, Some(&scan)).await.unwrap_err();
        assert!(refusal.overload_cause().is_some(), "{refusal:?}");
    }
}
