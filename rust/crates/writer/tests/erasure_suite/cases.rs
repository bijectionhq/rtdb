//! The erasure unit tests' writer case helpers and erased-family fixture, defined in the test module's scope.

macro_rules! writer_case_helpers {
    () => {
        pub(crate) const NINTH: Uuid = Uuid::from_u128(0x823456789abcdef0123456789abcdef0);

        /// The names of the units in `cell`'s store.
        pub(crate) async fn unit_names(cell: &Cell) -> std::collections::BTreeSet<String> {
            let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
            raw.list(None).await.unwrap().into_iter()
                .filter(|object| rtdb_unit_store::unit_name::is_unit(&object.key))
                .map(|object| object.key.as_str().to_owned()).collect()
        }

        /// The units `cell`'s store holds that `before` did not, opened through the domain's keyrings.
        pub(crate) async fn opened_since(cell: &Cell, before: &std::collections::BTreeSet<String>) -> Vec<(String, bytes::Bytes)> {
            let raw: Arc<dyn rtdb_unit_store::ObjectStore> = cell.store.clone();
            let units = rtdb_unit_store::unit_store::UnitStore::open(
                Arc::clone(&raw),
                Arc::clone(&cell.keyrings),
                rtdb_unit_store::unit_store::PlaintextTier::Off,
            ).unwrap();
            let mut opened = Vec::new();
            for name in unit_names(cell).await.difference(before) {
                let key = rtdb_blob::key::ObjectKey::new(name.clone()).unwrap();
                opened.push((name.clone(), units.read_object(&key, ObjectRead::Whole).await.unwrap()));
            }
            opened
        }

        pub(crate) fn erase(key: u8, id: i64) -> GuardedWrite {
            request(key, RowEffect::Erase { table: table(), ids: vec![EntityId::Integer(id)], permit_digest: None })
        }

        /// How many `docs` rows `writer`'s head reads, resolved through the same reads a transaction makes.
        pub(crate) async fn visible_docs(writer: &WriterHandle) -> u64 {
            let cut = writer.applied_head().await.unwrap().cut();
            visible_docs_at(writer, cut).await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut`.
        pub(crate) async fn visible_docs_at(writer: &WriterHandle, cut: rtdb_value::coord::TimedCut) -> u64 {
            present_at(writer, cut, "text").await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut` with `column` present.
        pub(crate) async fn present_at(writer: &WriterHandle, cut: rtdb_value::coord::TimedCut, column: &str) -> u64 {
            use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
            use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
            let head = writer.applied_head().await.unwrap();
            let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec![column.into()], valid_at: None } };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), cut, &mut admission)
                .await.unwrap();
            reads.count(&key).expect("the count was prefetched")
        }

        /// A fork of `parent` at system time `time`, pinned and opened as `CHILD`'s writer.
        pub(crate) async fn capped_fork(cell: &Cell, parent: &WriterHandle, time: Timestamp) -> WriterHandle {
            capped_fork_as(cell, parent, time, CHILD).await
        }

        pub(crate) async fn capped_fork_as(cell: &Cell, parent: &WriterHandle, time: Timestamp, child: Uuid) -> WriterHandle {
            let point = parent.fork_point(time).await.unwrap();
            assert_eq!(point.cap, Some(time), "a time below the head caps the fork");
            assert_eq!(parent.fork_at(rtdb_value::coord::DatabaseId::from(child), point.at).await.unwrap(), (point.at, point.root));
            cell.capped_child(child, DATABASE, point.at, point.root, time).await;
            cell.writer(child, 1).await
        }

        /// Runs once every compaction `writer`'s root offers.
        pub(crate) async fn compact_all(cell: &Cell, db_id: Uuid, writer: &WriterHandle) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.jobs();
            let cancellation = tokio_util::sync::CancellationToken::new();
            for request in cell.storage.jobs().compaction_requests(db_id, writer.job_root().await.unwrap()).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.accept_job(request, JobReply::Built(built)).await.unwrap();
                }
            }
        }

        /// Flushes `writer` past what its jobs replace: a write, every compaction its root offers, then two more cuts so that no
        /// retained root names what they replaced.
        pub(crate) async fn drain(cell: &Cell, db_id: Uuid, writer: &WriterHandle, key: u8) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.jobs();
            let cancellation = tokio_util::sync::CancellationToken::new();
            writer.transact(put(key, i64::from(key), "drain")).await.unwrap();
            writer.flush().await.unwrap();
            let root = writer.job_root().await.unwrap();
            for request in cell.storage.jobs().compaction_requests(db_id, root).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.accept_job(request, JobReply::Built(built)).await.unwrap();
                }
            }
            for key in [key + 1, key + 2] {
                writer.transact(put(key, i64::from(key), "drain")).await.unwrap();
                writer.flush().await.unwrap();
            }
        }

        /// `lost`'s `End` naming `successor` as its declared-loss successor, as a checked head reads it.
        pub(crate) fn lost_to(lost: Uuid, successor: Uuid) -> rtdb_log::lost_end::LostEnd {
            lost_to_at(lost, successor, logkeeper_contract::Lsn(1))
        }

        pub(crate) fn lost_to_at(lost: Uuid, successor: Uuid, end: logkeeper_contract::Lsn) -> rtdb_log::lost_end::LostEnd {
            let named = rtdb_log::log_address::successor_ref(logkeeper_contract::PoolId::new("pool").unwrap(), successor);
            let head = logkeeper_contract::Head::End {
                end, root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
                cause: logkeeper_contract::EndCause::Lost { successor: Some(named) }, last_masking: logkeeper_contract::Lsn(0),
            };
            rtdb_log::lost_end::LostEnd::checked(lost, &head).unwrap()
        }

        pub(crate) fn table() -> TableRef {
            TableRef::new("public", "docs")
        }

        pub(crate) fn request(key: u8, op: impl Into<Effects>) -> GuardedWrite {
            GuardedWrite {
                adapter: None,
                request_digest: None,
                request_memory: None, anchor: Default::default(),
                key: vec![key; 16],
                require: vec![],
                window: Window::default(),
                guards: vec![],
                then: op.into(), otherwise: Effects::default(),
                requires: vec![],
            }
        }

        pub(crate) fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
            request(
                key,
                RowEffect::Put {
                    table: table(),
                    rows: vec![Row {
                        id: EntityId::Integer(id),
                        valid: None,
                        cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
                    }],
                    if_absent: false,
                },
            )
        }


        pub(crate) const SUBJECT: &str = "x-erasure-subject-5f1c9a0e";
        pub(crate) const SUBJECT_VALUE: &str = "x-erasure-value-b7e2049d";

        pub(crate) fn holds_subject(bytes: &[u8]) -> bool {
            [SUBJECT.as_bytes(), SUBJECT_VALUE.as_bytes()].iter()
                .any(|needle| bytes.windows(needle.len()).any(|window| window == *needle))
        }

        pub(crate) fn put_subject(key: u8, flush: usize) -> GuardedWrite {
            let mut transact = put(key, i64::from(key) + 1_000, "kept");
            let RowEffect::Put { rows, .. } = &mut transact.then.rows[0] else { unreachable!() };
            rows.push(Row {
                id: EntityId::String(SUBJECT.into()),
                valid: None,
                cells: StructFields::from([("text".into(), rtdb_tx::transact::Cell::Value(Value::Utf8(format!("{SUBJECT_VALUE}-{flush}"))))]),
            });
            transact
        }

        pub(crate) fn erasable(key: u8) -> GuardedWrite {
            request(key, CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Erasable })
        }
    };
}

macro_rules! erased_family_fixture {
    () => {
        /// A parent with rows 1 and 2, forked at its root into `CHILD`, which writes its own version of row 1 before the
        /// parent erases row 1. Returns the cell and both writers.
        async fn erased_in_a_family() -> (Cell, WriterHandle, WriterHandle) {
            let cell = Cell::new();
            cell.at(1_000);
            cell.create(DATABASE).await;
            let parent = cell.writer(DATABASE, 1).await;
            parent.transact(put(1, 1, "inherited")).await.unwrap();
            parent.transact(put(2, 2, "kept")).await.unwrap();
            let (at, root) = parent.retained_root(None).await.unwrap();
            parent.fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
            cell.child(DATABASE, at, root).await;
            let child = cell.writer(CHILD, 1).await;
            cell.at(2_000);
            child.transact(put(3, 1, "the child's own, before the erase")).await.unwrap();
            child.retained_root(None).await.unwrap();
            cell.at(3_000);
            parent.transact(erase(4, 1)).await.unwrap();
            parent.retained_root(None).await.unwrap();
            (cell, parent, child)
        }
    };
}

macro_rules! replay_source_fixture {
    () => {
        fn kafka_upstream() -> rtdb_source_state::UpstreamId {
            rtdb_source_state::UpstreamId::kafka("cluster-a", "orders").unwrap()
        }

        fn pg_upstream() -> rtdb_source_state::UpstreamId {
            rtdb_source_state::UpstreamId::postgres("sys-1", "app").unwrap()
        }

        fn bind_req(
            owner: [u8; 16],
            kind: rtdb_source_state::SourceKindId,
            cursor: Option<rtdb_source_state::Cursor>,
            frontier: Option<rtdb_source_state::Frontier>,
            from_start: bool,
        ) -> rtdb_writer::BindSourceRequest {
            let upstream = cursor
                .as_ref()
                .map(|c| c.upstream.clone())
                .or_else(|| frontier.as_ref().map(|f| f.upstream.clone()));
            rtdb_writer::BindSourceRequest {
                owner,
                kind,
                settings: vec![1],
                credential: rtdb_source_state::CredentialRef::new("lineage/source/1").unwrap(),
                decode_env: rtdb_source_state::DecodeEnvironment::default(),
                mapper: rtdb_source_state::MapperSpec::mirror(vec![]),
                refusal_policy: rtdb_source_state::RefusalPolicy::Halt,
                cursor,
                frontier,
                upstream,
                from_start,
            }
        }

        fn binding(owner: [u8; 16]) -> rtdb_writer::BindSourceRequest {
            bind_req(owner, rtdb_source_state::SourceKindId::Kafka, None, None, true)
        }

        fn at(partition: i32, through: i64) -> rtdb_source_state::Cursor {
            rtdb_source_state::Cursor::new(
                kafka_upstream(),
                [(
                    rtdb_source_state::Lane::Partition(partition),
                    rtdb_source_state::LaneCursor::Through(
                        rtdb_source_state::Mark::kafka_offset(through).unwrap(),
                    ),
                )]
                .into(),
            )
        }

        fn kafka_frontier(high_water: Option<i64>) -> rtdb_source_state::Frontier {
            let lanes = match high_water {
                Some(hw) => [(
                    rtdb_source_state::Lane::Partition(0),
                    rtdb_source_state::LaneFrontier {
                        accepted_start: rtdb_source_state::Mark::kafka_offset(0).unwrap(),
                        high_water: rtdb_source_state::Mark::kafka_offset(hw).unwrap(),
                    },
                )]
                .into(),
                None => Default::default(),
            };
            rtdb_source_state::Frontier::new(kafka_upstream(), lanes)
        }

        fn kafka_ff(through: Option<i64>) -> Option<rtdb_source_state::FrontierFixed> {
            Some(rtdb_source_state::FrontierFixed::new(kafka_upstream(), kafka_frontier(through)).unwrap())
        }

        fn doc_of(offset: i64, id: EntityId, column: &str, text: &str) -> IngestRow {
            doc_at(
                rtdb_source_state::Position::new(
                    kafka_upstream(),
                    rtdb_source_state::Lane::Partition(0),
                    rtdb_source_state::Mark::kafka_offset(offset).unwrap(),
                ),
                id,
                column,
                text,
            )
        }

        fn doc_at(position: rtdb_source_state::Position, id: EntityId, column: &str, text: &str) -> IngestRow {
            IngestRow {
                position,
                write: SourceWrite::Put {
                    table: table(),
                    id,
                    doc: StructFields::from([(column.into(), Value::Utf8(text.into()))]),
                    valid_from: Timestamp(0),
                    valid_to: None,
                },
            }
        }

        /// A writer of `DATABASE` with its source bound from upstream's start; returns it with the binding's record position.
        async fn bound() -> (Cell, WriterHandle, u64) {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let writer = cell.writer(DATABASE, 1).await;
            let req = binding(writer.database_id());
            let receipt = writer.bind_source(b"bind".to_vec(), req).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&writer.applied_head().await.unwrap().meta)
                .expect("the bound source runs")
                .1
                .bound_at;
            (cell, writer, bound_at)
        }

        /// `DATABASE` bound and fed `rows` through `end`, then erased by `erase`, then forked into `CHILD`, whose source is bound
        /// to the same upstream at `cursor`. Returns the cell, the child and its binding's position.
        async fn replaying_child(
            rows: Vec<IngestRow>,
            end: rtdb_source_state::Cursor,
            erase: impl AsyncFnOnce(&WriterHandle),
            cursor: Option<rtdb_source_state::Cursor>,
        ) -> (Cell, WriterHandle, u64) {
            replaying_child_with_frontier(rows, end, erase, cursor, None).await
        }

        /// [`replaying_child`], with the child's binding holding an explicit `frontier` when bound at `cursor`.
        async fn replaying_child_with_frontier(
            rows: Vec<IngestRow>,
            end: rtdb_source_state::Cursor,
            erase: impl AsyncFnOnce(&WriterHandle),
            cursor: Option<rtdb_source_state::Cursor>,
            frontier: Option<rtdb_source_state::Frontier>,
        ) -> (Cell, WriterHandle, u64) {
            use rtdb_tx::ingest::IngestPort as _;
            let (cell, parent, bound_at) = bound().await;
            let parent_ff = rtdb_source_state::FrontierFixed::new(
                end.upstream.clone(),
                rtdb_source_state::Frontier::new(end.upstream.clone(), Default::default()),
            )
            .unwrap();
            parent
                .ingest(IngestBatch {
                    bound_at,
                    frontier_fixed: Some(parent_ff),
                    rows,
                    quarantine: Vec::new(),
                    end,
                })
                .await
                .unwrap();
            erase(&parent).await;
            let (at, root) = parent.retained_root(None).await.unwrap();
            parent
                .fork_at(rtdb_value::coord::DatabaseId::from(CHILD), at)
                .await
                .unwrap();
            cell.child(DATABASE, at, root).await;
            let child = cell.writer(CHILD, 1).await;
            let from_start = cursor.is_none() && frontier.is_none();
            let req = bind_req(
                child.database_id(),
                rtdb_source_state::SourceKindId::Kafka,
                cursor,
                frontier,
                from_start,
            );
            let receipt = child.bind_source(b"child".to_vec(), req).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&child.applied_head().await.unwrap().meta)
                .expect("the child runs its own binding")
                .1
                .bound_at;
            (cell, child, bound_at)
        }
    };
}

pub(crate) use {writer_case_helpers, erased_family_fixture};
