#[macro_export]
macro_rules! writer_case_helpers {
    () => {
        pub(super) const NINTH: Uuid = Uuid::from_u128(0x823456789abcdef0123456789abcdef0);

        /// The names of the units in `cell`'s store.
        pub(super) async fn unit_names(cell: &Cell) -> std::collections::BTreeSet<String> {
            let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
            raw.list(None).await.unwrap().into_iter()
                .filter(|object| rtdb_unit_store::unit_name::is_unit(&object.key))
                .map(|object| object.key.as_str().to_owned()).collect()
        }

        /// The units `cell`'s store holds that `before` did not, opened through the domain's keyrings.
        pub(super) async fn opened_since(cell: &Cell, before: &std::collections::BTreeSet<String>) -> Vec<(String, bytes::Bytes)> {
            let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
            let units = rtdb_unit_store::unit_store::UnitStore::new(Arc::clone(&raw), Arc::clone(&cell.keyrings));
            let mut opened = Vec::new();
            for name in unit_names(cell).await.difference(before) {
                let key = rtdb_store::key::ObjectKey::new(name.clone()).unwrap();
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
        pub(super) async fn visible_docs_at(writer: &MultiDatabase, cut: rtdb_value::coord::TimedCut) -> u64 {
            present_at(writer, cut, "text").await
        }

        /// How many adapter rows `writer`'s head reads now: those carrying the adapter's value cell.
        pub(super) async fn visible_adapter_rows(writer: &MultiDatabase) -> u64 {
            present_at(writer, writer.head().cut(), rtdb_tx::adapter_request::VALUE_CELL).await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut` with `column` present.
        pub(super) async fn present_at(writer: &MultiDatabase, cut: rtdb_value::coord::TimedCut, column: &str) -> u64 {
            use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
            use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
            let head = writer.head();
            let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec![column.into()], valid_at: None } };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), cut, &mut admission)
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
            assert_eq!(parent.forks().fork(rtdb_value::lineage::LineageDbId(child), point.at).await.unwrap(), (point.at, point.root));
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
            writer.apply_transaction(&put(key, i64::from(key), "drain")).await.unwrap();
            writer.flush_writer().flush().await.unwrap();
            let root = writer.flush_read().job_root().unwrap();
            for request in cell.storage.compaction_requests(db_id, root).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
                }
            }
            for key in [key + 1, key + 2] {
                writer.apply_transaction(&put(key, i64::from(key), "drain")).await.unwrap();
                writer.flush_writer().flush().await.unwrap();
            }
        }

        /// `lost`'s `End` naming `successor` as its declared-loss successor, as a checked head reads it.
        pub(super) fn lost_to(lost: Uuid, successor: Uuid) -> rtdb_log::lost_end::LostEnd {
            let named = rtdb_log::log_address::successor_ref(logkeeper_contract::PoolId::new("pool").unwrap(), successor);
            let head = logkeeper_contract::Head::End {
                end: logkeeper_contract::Lsn(1), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
                cause: logkeeper_contract::EndCause::Lost { successor: Some(named) }, last_masking: logkeeper_contract::Lsn(0),
            };
            rtdb_log::lost_end::LostEnd::checked(lost, &head).unwrap()
        }

        pub(super) fn table() -> TableRef {
            TableRef::new("public", "docs")
        }

        pub(super) fn request(key: u8, op: Op) -> Transact {
            Transact {
                custody_request_digest: None,
                request_memory: None, anchor: Default::default(),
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





        pub(super) fn adapter_erase(key: u8, reach: rtdb_tx::adapter_erase::EraseReach) -> rtdb_tx::adapter_erase::EraseRows {
            rtdb_tx::adapter_erase::EraseRows {
                table: table(),
                key: vec![key; 16],
                permit_digest: [7; 32],
                selector: rtdb_tx::adapter_erase::EraseSelector::Keys(vec![rtdb_tx::adapter_erase::EraseKey::Bytes(b"subject".to_vec())]),
                reach,
                expected_head: None,
            }
        }

        pub(super) fn erasable(key: u8) -> Transact {
            request(key, Op::Declare { table: table(), change: rtdb_tx::transact::Declaration::Erasable })
        }

        /// Writes `key` into `table()` as an adapter submission under retry key `retry`: an adapter key is a Binary id, which
        /// no native `Op::Put` names.
        pub(super) async fn put_adapter_key(writer: &mut MultiDatabase, retry: u8, key: &'static [u8]) {
            use rtdb_tx::adapter_request as adapter;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let submit = adapter::Submit {
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested: Timestamp(writer.head().cut().system_time.0.max(0) + 1),
                guards: vec![],
                ops: vec![adapter::Op::Put {
                    key: adapter::Key { table: table(), bytes: bytes::Bytes::from_static(key) },
                    value: bytes::Bytes::from_static(b"kept"),
                }],
                alternative: None,
                anchor: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap();
        }

        /// Claims `writer`'s store writer and writes each of `keys` through it, one store append each.
        pub(super) async fn put_store_keys(writer: &mut MultiDatabase, keys: &[&[u8]]) {
            use rtdb_store::writer::StoreWriterFence;
            use rtdb_store::append::StoreWrite;
            use rtdb_tx::transact::{Guard, StoreAppend};
            let database_id = writer.database_id();
            let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
            let claim = [3; 16];
            let generation = writer.apply_transaction(&Transact::claim_store_writer(database_id, fence, claim)).await.unwrap().basis.position();
            for (n, key) in keys.iter().enumerate() {
                let append = StoreAppend {
                    writes: vec![StoreWrite { key: key.to_vec(), value: Some(b"kept".to_vec()), key_stamp: None, value_stamp: None }],
                    bounds: vec![], derives: vec![], window: Window::default(), alternative: None,
                };
                let store = Transact {
                    guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
                    ..request(100 + u8::try_from(n).unwrap(), Op::Store(append))
                };
                let receipt = writer.apply_transaction(&store).await.unwrap();
                assert!(matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then), "{receipt:?}");
            }
        }

        /// The store keys `db`'s head lists across the whole key space.
        pub(super) async fn store_keys_listed(db: &MultiDatabase) -> Vec<Vec<u8>> {
            use rtdb_fold_persisted::meta::{store_rows::StoreReads as _, store_rows::store_table};
            use rtdb_fold_persisted::table_catalog::{Limits, UnpublishedBudget};
            let head = db.head();
            let key = rtdb_fold_persisted::persisted::ReadKey::Range { table: store_table(), lo: Vec::new(), hi: Vec::new() };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold_persisted::persisted::prefetch(&head, &db.buffers(), &std::collections::BTreeSet::from([key]), head.cut(), &mut admission).await.unwrap();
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
            parent.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
            parent.apply_transaction(&put(2, 2, "kept")).await.unwrap();
            let (at, root) = parent.forks().retained_root(None).await.unwrap();
            parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
            cell.child(DATABASE, at, root).await;
            let mut child = cell.writer(CHILD, 1).await;
            cell.at(2_000);
            child.apply_transaction(&put(3, 1, "the child's own, before the erase")).await.unwrap();
            child.forks().retained_root(None).await.unwrap();
            cell.at(3_000);
            parent.apply_transaction(&erase(4, 1)).await.unwrap();
            parent.forks().retained_root(None).await.unwrap();
            (cell, parent, child)
        }
    };
}

#[macro_export]
macro_rules! byte_submission_fixture {
    () => {
        const PRINCIPAL: [u8; 32] = [4; 32];

        fn bytes_table() -> TableRef {
            TableRef::new("public", "bytes")
        }

        fn key(bytes: &'static [u8]) -> Key {
            Key { table: bytes_table(), bytes: Bytes::from_static(bytes) }
        }

        /// A submission of `ops` under `guards`, requested just after the writer's head, with the clock moved there.
        fn submission(cell: &Cell, writer: &MultiDatabase, retry: u8, guards: Vec<Guard>, ops: Vec<adapter::Op>) -> adapter::Submit {
            let requested = writer.head().cut().system_time.0.max(0) + 1;
            cell.reach(requested);
            adapter::Submit {
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested: Timestamp(requested),
                guards,
                ops,
                alternative: None,
                anchor: None,
            }
        }

        fn put_value(bytes: &'static [u8], value: &'static [u8]) -> adapter::Op {
            adapter::Op::Put { key: key(bytes), value: Bytes::from_static(value) }
        }

        async fn writer_with_history(cell: &Cell) -> (MultiDatabase, u64) {
            let mut writer = cell.writer(DATABASE, 1).await;
            writer.apply_transaction(&put(1, 1, "history")).await.unwrap();
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            (writer, epoch)
        }

        async fn submit(writer: &mut MultiDatabase, epoch: u64, submit: adapter::Submit) -> Receipt {
            writer.writes().adapter_submit(epoch, PRINCIPAL, submit).await.unwrap()
        }
    };
}

#[macro_export]
macro_rules! suspended_writer_fixture {
    () => {
        /// A writer with an erasable table holding an adapter key, then suspended at its head as a wake under a standing
        /// suspension opens it: the fence, and the admission.
        async fn suspended_writer(cell: &Cell) -> (MultiDatabase, u64) {
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            put_adapter_key(&mut writer, 1, b"subject").await;
            writer.apply_transaction(&erasable(2)).await.unwrap();
            writer.apply_transaction(&put(3, 3, "before")).await.unwrap();
            let fence = writer.head().cut().basis.position();
            writer.seat_lifecycle().admit_writes(WriterAdmission::Suspended {
                scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
                fence: Some(TerminalCut { position: fence, time_micros: None }),
                retired_through: 0,
            });
            (writer, fence)
        }
    };
}

#[macro_export]
macro_rules! replay_source_fixture {
    () => {
        fn binding(owner: [u8; 16]) -> SourceBinding {
            SourceBinding {
                owner, kind: "xtdb.kafka.proto.KafkaSourceConfig".into(), settings: vec![1],
                credential: CredentialRef::new("lineage/source/1").unwrap(), rewound: false, bound_at: 0, snapshot_until: None,
            }
        }

        fn at(partition: i32, next: i64) -> SourceCursor { SourceCursor::Partitions([(partition, next)].into()) }

        fn doc_of(offset: i64, id: EntityId, column: &str, text: &str) -> IngestRow {
            doc_at(SourcePosition::Offset { partition: 0, offset }, id, column, text)
        }

        fn doc_at(position: SourcePosition, id: EntityId, column: &str, text: &str) -> IngestRow {
            IngestRow {
                position,
                write: SourceWrite::Put {
                    table: table(), id, doc: StructFields::from([(column.into(), Value::Utf8(text.into()))]),
                    valid_from: Timestamp(0), valid_to: None,
                },
            }
        }

        /// A writer of `DATABASE` with its source bound from upstream's start; returns it with the binding's record position.
        async fn bound() -> (Cell, MultiDatabase, u64) {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let binding = binding(writer.database_id());
            let receipt = writer.source_ingest().bind_source(b"bind", binding, None).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&writer.head().meta).expect("the bound source runs").1.bound_at;
            (cell, writer, bound_at)
        }

        /// `DATABASE` bound and fed `rows` through `end`, then erased by `erase`, then forked into `CHILD`, whose source is bound
        /// to the same upstream at `cursor`. Returns the cell, the child and its binding's position.
        async fn replaying_child(rows: Vec<IngestRow>, end: SourceCursor, erase: impl AsyncFnOnce(&mut MultiDatabase), cursor: Option<SourceCursor>)
            -> (Cell, MultiDatabase, u64)
        {
            replaying_child_until(rows, end, erase, cursor, None).await
        }

        /// [`replaying_child`], with the child's binding in snapshot phase below `snapshot_until`.
        async fn replaying_child_until(
            rows: Vec<IngestRow>, end: SourceCursor, erase: impl AsyncFnOnce(&mut MultiDatabase), cursor: Option<SourceCursor>,
            snapshot_until: Option<SourceCursor>,
        ) -> (Cell, MultiDatabase, u64) {
            let (cell, mut parent, bound_at) = bound().await;
            parent.source_ingest().ingest(IngestBatch { bound_at, rows, end }).await.unwrap();
            erase(&mut parent).await;
            let (at, root) = parent.forks().retained_root(None).await.unwrap();
            parent.forks().fork(rtdb_value::lineage::LineageDbId(CHILD), at).await.unwrap();
            cell.child(DATABASE, at, root).await;
            let mut child = cell.writer(CHILD, 1).await;
            let binding = SourceBinding { snapshot_until, ..binding(child.database_id()) };
            let receipt = child.source_ingest().bind_source(b"child", binding, cursor).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&child.head().meta).expect("the child runs its own binding").1.bound_at;
            (cell, child, bound_at)
        }
    };
}
