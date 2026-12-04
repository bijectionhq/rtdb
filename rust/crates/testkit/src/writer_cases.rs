#[macro_export]
macro_rules! writer_case_helpers {
    () => {
        pub(super) const NINTH: Uuid = Uuid::from_u128(0x823456789abcdef0123456789abcdef0);

        /// The names of the units in `cell`'s store.
        pub(super) async fn unit_names(cell: &Cell) -> std::collections::BTreeSet<String> {
            let raw: Arc<dyn rtdb_keys::storage::ObjectStore> = cell.store.clone();
            raw.list(None).await.unwrap().into_iter()
                .filter(|object| rtdb_keys::is_unit(&object.key))
                .map(|object| object.key.as_str().to_owned()).collect()
        }

        /// The units `cell`'s store holds that `before` did not, opened through the domain's keyrings.
        pub(super) async fn opened_since(cell: &Cell, before: &std::collections::BTreeSet<String>) -> Vec<(String, bytes::Bytes)> {
            let raw: Arc<dyn rtdb_keys::storage::ObjectStore> = cell.store.clone();
            let units = rtdb_keys::storage::unit_store::UnitStore::new(Arc::clone(&raw), Arc::clone(&cell.keyrings));
            let mut opened = Vec::new();
            for name in unit_names(cell).await.difference(before) {
                let key = rtdb_types::store::ObjectKey::new(name.clone()).unwrap();
                opened.push((name.clone(), units.read_object(&key, ObjectRead::Whole).await.unwrap()));
            }
            opened
        }

        pub(super) fn erase(key: u8, id: i64) -> Transact {
            request(key, Op::Erase { table: table(), ids: vec![EntityId::Integer(id)], permit_digest: None })
        }

        /// How many `docs` rows `writer`'s head reads, resolved through the same reads a transaction makes.
        pub(super) async fn visible_docs(writer: &MultiDatabase) -> u64 {
            visible_docs_at(writer, writer.head().cut()).await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut`.
        pub(super) async fn visible_docs_at(writer: &MultiDatabase, cut: rtdb_fold::meta::Cut) -> u64 {
            present_at(writer, cut, "text").await
        }

        /// How many adapter rows `writer`'s head reads now: those carrying the adapter's value cell.
        pub(super) async fn visible_adapter_rows(writer: &MultiDatabase) -> u64 {
            present_at(writer, writer.head().cut(), rtdb_tx::transact::ADAPTER_VALUE_CELL).await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut` with `column` present.
        pub(super) async fn present_at(writer: &MultiDatabase, cut: rtdb_fold::meta::Cut, column: &str) -> u64 {
            use rtdb_fold::table_catalog::{Limits, UnpublishedBudget};
            use rtdb_fold::persisted::{CountRange, ReadKey};
            let head = writer.head();
            let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec![column.into()], valid_at: None } };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold::persisted::prefetch(&head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), cut, &mut admission)
                .await.unwrap();
            reads.count(&key).expect("the count was prefetched")
        }

        /// A fork of `parent` at system time `time`, pinned and opened as `CHILD`'s writer.
        pub(super) async fn capped_fork(cell: &Cell, parent: &mut MultiDatabase, time: Timestamp) -> MultiDatabase {
            capped_fork_as(cell, parent, time, CHILD).await
        }

        pub(super) async fn capped_fork_as(cell: &Cell, parent: &mut MultiDatabase, time: Timestamp, child: Uuid) -> MultiDatabase {
            let point = parent.forks().fork_point(time).await.unwrap();
            assert_eq!(point.cap, Some(time), "a time below the head caps the fork");
            assert_eq!(parent.forks().fork(rtdb_types::lineage::LineageDbId(child), point.at).await.unwrap(), (point.at, point.root));
            cell.capped_child(child, DATABASE, point.at, point.root, time).await;
            cell.writer(child, 1).await
        }

        /// Runs once every compaction `writer`'s root offers.
        pub(super) async fn compact_all(cell: &Cell, db_id: Uuid, writer: &mut MultiDatabase) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.job_builder();
            let cancellation = tokio_util::sync::CancellationToken::new();
            for request in cell.storage.compaction_requests(db_id, writer.flush_read().job_root().unwrap()).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
                }
            }
        }

        /// Flushes `writer` past what its jobs replace: a write, every compaction its root offers, then two more cuts so that no
        /// retained root names what they replaced.
        pub(super) async fn drain(cell: &Cell, db_id: Uuid, writer: &mut MultiDatabase, key: u8) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.job_builder();
            let cancellation = tokio_util::sync::CancellationToken::new();
            writer.writes().transact(&put(key, i64::from(key), "drain")).await.unwrap();
            writer.flush_writer().flush().await.unwrap();
            let root = writer.flush_read().job_root().unwrap();
            for request in cell.storage.compaction_requests(db_id, root).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
                }
            }
            for key in [key + 1, key + 2] {
                writer.writes().transact(&put(key, i64::from(key), "drain")).await.unwrap();
                writer.flush_writer().flush().await.unwrap();
            }
        }

        /// `lost`'s `End` naming `successor` as its declared-loss successor, as a checked head reads it.
        pub(super) fn lost_to(lost: Uuid, successor: Uuid) -> rtdb_types::lost_end::LostEnd {
            let named = rtdb_types::log_address::successor_ref(logkeeper_contract::PoolId::new("pool").unwrap(), successor);
            let head = logkeeper_contract::Head::End {
                end: logkeeper_contract::Lsn(1), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
                cause: logkeeper_contract::EndCause::Lost { successor: Some(named) }, last_masking: logkeeper_contract::Lsn(0),
            };
            rtdb_types::lost_end::LostEnd::checked(lost, &head).unwrap()
        }

        pub(super) fn table() -> TableRef {
            TableRef::new("public", "docs")
        }

        pub(super) fn request(key: u8, op: Op) -> Transact {
            Transact {
                custody_request_digest: None,
                request_memory: None,
                key: vec![key; 16],
                require: vec![],
                window: Window::default(),
                guards: vec![],
                ops: vec![op],
                otherwise: vec![],
                requires: vec![],
            }
        }

        pub(super) fn put(key: u8, id: i64, text: &str) -> Transact {
            request(
                key,
                Op::Put {
                    table: table(),
                    rows: vec![Row {
                        id: EntityId::Integer(id),
                        valid: None,
                        custody_group: None,
                        protected_columns: Vec::new(),
                        custody_payload: None,
                        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
                    }],
                    if_absent: false,
                },
            )
        }


        pub(super) const SUBJECT: &str = "x-erasure-subject-5f1c9a0e";
        pub(super) const SUBJECT_VALUE: &str = "x-erasure-value-b7e2049d";

        pub(super) fn holds_subject(bytes: &[u8]) -> bool {
            [SUBJECT.as_bytes(), SUBJECT_VALUE.as_bytes()].iter()
                .any(|needle| bytes.windows(needle.len()).any(|window| window == *needle))
        }

        pub(super) fn put_subject(key: u8, flush: usize) -> Transact {
            let mut transact = put(key, i64::from(key) + 1_000, "kept");
            let Op::Put { rows, .. } = &mut transact.ops[0] else { unreachable!() };
            rows.push(Row {
                id: EntityId::String(SUBJECT.into()),
                valid: None,
                custody_group: None,
                protected_columns: Vec::new(),
                custody_payload: None,
                cells: StructFields::from([("text".into(), rtdb_tx::transact::Cell::Value(Value::Utf8(format!("{SUBJECT_VALUE}-{flush}"))))]),
            });
            transact
        }





        pub(super) fn adapter_erase(key: u8, reach: rtdb_types::adapter_erase::EraseReach) -> rtdb_types::adapter_erase::EraseRows {
            rtdb_types::adapter_erase::EraseRows {
                table: table(),
                key: vec![key; 16],
                permit_digest: [7; 32],
                selector: rtdb_types::adapter_erase::EraseSelector::Keys(vec![rtdb_types::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]),
                reach,
            }
        }

        pub(super) fn erasable(key: u8) -> Transact {
            request(key, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Erasable })
        }

        /// Writes `key` into `table()` as an adapter submission under retry key `retry`: an adapter key is a Binary id, which
        /// no native `Op::Put` names.
        pub(super) async fn put_adapter_key(writer: &mut MultiDatabase, retry: u8, key: &'static [u8]) {
            use rtdb_types::adapter;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let submit = adapter::Submit {
                database_id: adapter::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested: Timestamp(writer.head().cut().system_time.0.max(0) + 1),
                guards: vec![],
                ops: vec![adapter::Op::Put {
                    key: adapter::Key { table: table(), bytes: bytes::Bytes::from_static(key) },
                    value: bytes::Bytes::from_static(b"kept"),
                }],
                alternative: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap();
        }

        /// Claims `writer`'s store writer and writes each of `keys` through it, one store append each.
        pub(super) async fn put_store_keys(writer: &mut MultiDatabase, keys: &[&[u8]]) {
            use rtdb_fold::store_writer::StoreWriterFence;
            use rtdb_tx::transact::{Guard, StoreAppend, StoreWrite};
            let database_id = writer.database_id();
            let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
            let claim = [3; 16];
            let generation = writer.writes().transact(&Transact::claim_store_writer(database_id, fence, claim)).await.unwrap().basis.position();
            for (n, key) in keys.iter().enumerate() {
                let append = StoreAppend {
                    writes: vec![StoreWrite { key: key.to_vec(), value: Some(b"kept".to_vec()), key_stamp: None, value_stamp: None }],
                    bounds: vec![], derives: vec![], window: Window::default(), alternative: None,
                };
                let store = Transact {
                    guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
                    ..request(100 + u8::try_from(n).unwrap(), Op::Store(append))
                };
                let receipt = writer.writes().transact(&store).await.unwrap();
                assert!(matches!(receipt.outcome, rtdb_tx::transact::Outcome::Then), "{receipt:?}");
            }
        }

        /// The store keys `db`'s head lists across the whole key space.
        pub(super) async fn store_keys_listed(db: &MultiDatabase) -> Vec<Vec<u8>> {
            use rtdb_fold::meta::{store_rows::StoreReads as _, store_rows::store_table};
            use rtdb_fold::table_catalog::{Limits, UnpublishedBudget};
            let head = db.head();
            let key = rtdb_fold::persisted::ReadKey::Range { table: store_table(), lo: Vec::new(), hi: Vec::new() };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold::persisted::prefetch(&head, &db.buffers(), &std::collections::BTreeSet::from([key]), head.cut(), &mut admission).await.unwrap();
            reads.range(&store_table(), &[], &[]).unwrap().iter().map(|(key, _)| key.clone()).collect()
        }
    };
}

#[macro_export]
macro_rules! erased_family_fixture {
    () => {
        /// A parent with rows 1 and 2, forked at its root into `CHILD`, which writes its own version of row 1 before the
        /// parent erases row 1. Returns the cell and both writers.
        async fn erased_in_a_family() -> (Cell, MultiDatabase, MultiDatabase) {
            let cell = Cell::new();
            cell.at(1_000);
            cell.create(DATABASE).await;
            let mut parent = cell.writer(DATABASE, 1).await;
            parent.writes().transact(&put(1, 1, "inherited")).await.unwrap();
            parent.writes().transact(&put(2, 2, "kept")).await.unwrap();
            let (at, root) = parent.forks().retained_root(None).await.unwrap();
            parent.forks().fork(rtdb_types::lineage::LineageDbId(CHILD), at).await.unwrap();
            cell.child(DATABASE, at, root).await;
            let mut child = cell.writer(CHILD, 1).await;
            cell.at(2_000);
            child.writes().transact(&put(3, 1, "the child's own, before the erase")).await.unwrap();
            child.forks().retained_root(None).await.unwrap();
            cell.at(3_000);
            parent.writes().transact(&erase(4, 1)).await.unwrap();
            parent.forks().retained_root(None).await.unwrap();
            (cell, parent, child)
        }
    };
}
