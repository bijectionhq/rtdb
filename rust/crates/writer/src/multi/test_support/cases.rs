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

        pub(super) fn erase(key: u8, id: i64) -> GuardedWrite {
            request(key, RowEffect::Erase { table: table(), ids: vec![EntityId::Integer(id)], permit_digest: None })
        }

        /// How many `docs` rows `writer`'s head reads, resolved through the same reads a transaction makes.
        pub(super) async fn visible_docs(writer: &WriterCore) -> u64 {
            visible_docs_at(writer, writer.head().cut()).await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut`.
        pub(super) async fn visible_docs_at(writer: &WriterCore, cut: rtdb_value::coord::TimedCut) -> u64 {
            present_at(writer, cut, "text").await
        }

        /// How many `docs` rows `writer`'s head reads as of `cut` with `column` present.
        pub(super) async fn present_at(writer: &WriterCore, cut: rtdb_value::coord::TimedCut, column: &str) -> u64 {
            use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
            use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
            let head = writer.head();
            let key = ReadKey::Count { table: table(), range: CountRange::Present { columns: vec![column.into()], valid_at: None } };
            let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
            let reads = rtdb_fold_persisted::persisted::prefetch(&head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), cut, &mut admission)
                .await.unwrap();
            reads.count(&key).expect("the count was prefetched")
        }

        /// A fork of `parent` at system time `time`, pinned and opened as `CHILD`'s writer.
        pub(super) async fn capped_fork(cell: &Cell, parent: &mut WriterCore, time: Timestamp) -> WriterCore {
            capped_fork_as(cell, parent, time, CHILD).await
        }

        pub(super) async fn capped_fork_as(cell: &Cell, parent: &mut WriterCore, time: Timestamp, child: Uuid) -> WriterCore {
            let point = parent.forks().fork_point(time).await.unwrap();
            assert_eq!(point.cap, Some(time), "a time below the head caps the fork");
            assert_eq!(parent.forks().fork(rtdb_value::coord::DatabaseId::from(child), point.at).await.unwrap(), (point.at, point.root));
            cell.capped_child(child, DATABASE, point.at, point.root, time).await;
            cell.writer(child, 1).await
        }

        /// Runs once every compaction `writer`'s root offers.
        pub(super) async fn compact_all(cell: &Cell, db_id: Uuid, writer: &mut WriterCore) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.jobs();
            let cancellation = tokio_util::sync::CancellationToken::new();
            for request in cell.storage.jobs().compaction_requests(db_id, writer.flush_read().job_root().unwrap()).await.unwrap() {
                if let Some(built) = worker.build(&request, &cancellation).await.unwrap() {
                    writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap();
                }
            }
        }

        /// Flushes `writer` past what its jobs replace: a write, every compaction its root offers, then two more cuts so that no
        /// retained root names what they replaced.
        pub(super) async fn drain(cell: &Cell, db_id: Uuid, writer: &mut WriterCore, key: u8) {
            use rtdb_maintenance::jobs::{JobBuilder, JobReply};
            let worker = cell.storage.jobs();
            let cancellation = tokio_util::sync::CancellationToken::new();
            writer.apply_transaction(&put(key, i64::from(key), "drain")).await.unwrap();
            writer.flush_writer().flush().await.unwrap();
            let root = writer.flush_read().job_root().unwrap();
            for request in cell.storage.jobs().compaction_requests(db_id, root).await.unwrap() {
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
            lost_to_at(lost, successor, logkeeper_contract::Lsn(1))
        }

        pub(super) fn lost_to_at(lost: Uuid, successor: Uuid, end: logkeeper_contract::Lsn) -> rtdb_log::lost_end::LostEnd {
            let named = rtdb_log::log_address::successor_ref(logkeeper_contract::PoolId::new("pool").unwrap(), successor);
            let head = logkeeper_contract::Head::End {
                end, root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
                cause: logkeeper_contract::EndCause::Lost { successor: Some(named) }, last_masking: logkeeper_contract::Lsn(0),
            };
            rtdb_log::lost_end::LostEnd::checked(lost, &head).unwrap()
        }

        pub(super) fn table() -> TableRef {
            TableRef::new("public", "docs")
        }

        pub(super) fn request(key: u8, op: impl Into<Effects>) -> GuardedWrite {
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

        pub(super) fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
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


        pub(super) const SUBJECT: &str = "x-erasure-subject-5f1c9a0e";
        pub(super) const SUBJECT_VALUE: &str = "x-erasure-value-b7e2049d";

        pub(super) fn holds_subject(bytes: &[u8]) -> bool {
            [SUBJECT.as_bytes(), SUBJECT_VALUE.as_bytes()].iter()
                .any(|needle| bytes.windows(needle.len()).any(|window| window == *needle))
        }

        pub(super) fn put_subject(key: u8, flush: usize) -> GuardedWrite {
            let mut transact = put(key, i64::from(key) + 1_000, "kept");
            let RowEffect::Put { rows, .. } = &mut transact.then.rows[0] else { unreachable!() };
            rows.push(Row {
                id: EntityId::String(SUBJECT.into()),
                valid: None,
                cells: StructFields::from([("text".into(), rtdb_tx::transact::Cell::Value(Value::Utf8(format!("{SUBJECT_VALUE}-{flush}"))))]),
            });
            transact
        }

        /// The typed table adapter submissions write to.
        pub(super) fn adapter_table() -> rtdb_tx::typed::model::TableName {
            rtdb_tx::typed::model::TableName::new("app", "rows").unwrap()
        }

        /// The place every adapter row of these cases lives at.
        pub(super) const ADAPTER_PLACE: &[u8] = b"home";

        /// The adapter table: a nullable `Binary` value, and a nullable `Int64` counter under the column the census counts.
        pub(super) fn adapter_definition() -> rtdb_tx::typed::model::TableDef {
            use rtdb_tx::typed::model::{ColumnDef, ColumnType, TableDef};
            let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
            TableDef {
                table: adapter_table(),
                columns: vec![column("value", ColumnType::Binary), column(rtdb_format::census::COUNTER_FIELD, ColumnType::Int64)],
                indexes: Vec::new(),
                valid_time: false,
                expires: false,
            }
        }

        /// The storage key of the adapter row `id` at [`ADAPTER_PLACE`]: its entity id in the typed table's storage.
        pub(super) fn adapter_key(id: &[u8]) -> Vec<u8> {
            rtdb_format::place::row_key(ADAPTER_PLACE, id)
        }

        /// A put of the adapter row `id` holding `value`, carrying `units`.
        pub(super) fn adapter_put(id: &[u8], value: &[u8], units: &[&[u8]]) -> rtdb_tx::adapter_request::Mutation {
            use rtdb_tx::adapter_request as adapter;
            adapter::Mutation::Put {
                table: adapter_table(),
                row: adapter::PutRow {
                    id: id.to_vec(),
                    place: ADAPTER_PLACE.to_vec(),
                    units: units.iter().map(|unit| unit.to_vec()).collect(),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: [("value".to_owned(), adapter::Term::Value(rtdb_tx::typed::model::Value::Binary(value.to_vec())))].into(),
                },
            }
        }

        pub(super) fn erasable(key: u8) -> GuardedWrite {
            request(key, CatalogEffect::Declare { table: table(), change: rtdb_tx::transact::Declaration::Erasable })
        }

        /// Writes the adapter row `key` under retry key `retry`, defining the adapter table in the same submission: an
        /// adapter row is keyed by its place and its binary id, which no native `RowEffect::Put` names.
        pub(super) async fn put_adapter_key(writer: &mut WriterCore, retry: u8, key: &'static [u8]) {
            use rtdb_tx::adapter_request as adapter;
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let submit = adapter::Submit {
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                guards: vec![],
                ops: vec![adapter::Mutation::Define(adapter_definition()), adapter_put(key, b"kept", &[])],
                alternative: None,
                within: None,
            };
            let receipt = writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap();
            assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })), "{receipt:?}");
        }
    };
}

macro_rules! erased_family_fixture {
    () => {
        /// A parent with rows 1 and 2, forked at its root into `CHILD`, which writes its own version of row 1 before the
        /// parent erases row 1. Returns the cell and both writers.
        async fn erased_in_a_family() -> (Cell, WriterCore, WriterCore) {
            let cell = Cell::new();
            cell.at(1_000);
            cell.create(DATABASE).await;
            let mut parent = cell.writer(DATABASE, 1).await;
            parent.apply_transaction(&put(1, 1, "inherited")).await.unwrap();
            parent.apply_transaction(&put(2, 2, "kept")).await.unwrap();
            let (at, root) = parent.forks().retained_root(None).await.unwrap();
            parent.forks().fork(rtdb_value::coord::DatabaseId::from(CHILD), at).await.unwrap();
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

macro_rules! typed_submission_fixture {
    () => {
        const PRINCIPAL: [u8; 32] = [4; 32];

        /// The retry key the adapter table's definition is submitted under, apart from every test's own.
        const DEFINE_RETRY: u8 = 0xd0;

        /// A submission of `ops` under `guards`, with the cell clock moved just after the writer's head.
        fn submission(cell: &Cell, writer: &WriterCore, retry: u8, guards: Vec<Guard>, ops: Vec<adapter::Mutation>) -> adapter::Submit {
            let next = writer.head().cut().system_time.0.max(0) + 1;
            cell.reach(next);
            adapter::Submit {
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                guards,
                ops,
                alternative: None,
                within: None,
            }
        }

        fn define() -> adapter::Mutation {
            adapter::Mutation::Define(adapter_definition())
        }

        fn put_value(id: &[u8], value: &[u8]) -> adapter::Mutation {
            adapter_put(id, value, &[])
        }

        /// A put of `id` whose version carries the erasure unit `unit`.
        fn put_unit(id: &[u8], value: &[u8], unit: &[u8]) -> adapter::Mutation {
            adapter_put(id, value, &[unit])
        }

        fn delete(id: &[u8]) -> adapter::Mutation {
            adapter::Mutation::Delete { table: adapter_table(), place: ADAPTER_PLACE.to_vec(), id: id.to_vec() }
        }

        /// A bounded add of `delta` to the counter column of the adapter row `id`.
        fn add(id: &[u8], delta: i64, min: i64, max: i64, overflow: adapter::Overflow) -> adapter::Mutation {
            adapter::Mutation::Add(adapter::BoundedAdd {
                table: adapter_table(),
                place: ADAPTER_PLACE.to_vec(),
                id: id.to_vec(),
                column: rtdb_format::census::COUNTER_FIELD.to_owned(),
                delta,
                min,
                max,
                overflow,
            })
        }

        /// Erases every version that carries `unit`.
        fn erase_unit(unit: &[u8]) -> adapter::Mutation {
            adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.to_vec()].into(), permit: [7; 32], hold: None })
        }

        /// The adapter rows at [`ADAPTER_PLACE`] that `filter` selects.
        fn at_place(filter: Option<rtdb_tx::typed::filter::Filter>) -> rtdb_tx::typed::filter::Predicate {
            rtdb_tx::typed::filter::Predicate {
                table: adapter_table(),
                places: [ADAPTER_PLACE.to_vec()].into(),
                families: Default::default(),
                valid: rtdb_tx::typed::filter::ValidSelect::All,
                filter,
            }
        }

        /// No visible version of the adapter row `id`.
        fn absent(id: &[u8]) -> Guard {
            use rtdb_tx::typed::filter::{Column, Compare, Filter};
            let filter = Filter::Compare { column: Column::Id, op: Compare::Eq, value: rtdb_tx::typed::model::Value::Id(id.to_vec()) };
            Guard::Absent { predicate: at_place(Some(filter)) }
        }

        /// The adapter rows whose id lies in `[lo, hi)`.
        fn ids_between(lo: &[u8], hi: &[u8]) -> rtdb_tx::typed::filter::Predicate {
            use rtdb_tx::typed::filter::{Column, Compare, Filter};
            let bound = |op, id: &[u8]| Filter::Compare { column: Column::Id, op, value: rtdb_tx::typed::model::Value::Id(id.to_vec()) };
            at_place(Some(Filter::And(vec![bound(Compare::Ge, lo), bound(Compare::Lt, hi)])))
        }

        /// The row-deadline address of the adapter row `id`: its typed table and storage key.
        fn deadline_key(id: &[u8]) -> Key {
            Key { table: adapter_table().table_ref(), bytes: Bytes::from(adapter_key(id)) }
        }

        /// Defines the adapter table on `writer`'s database; returns the writer's adapter epoch.
        async fn define_rows(cell: &Cell, writer: &mut WriterCore) -> u64 {
            let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
            let definition = submission(cell, writer, DEFINE_RETRY, vec![], vec![define()]);
            let defined = submit(writer, epoch, definition).await;
            assert!(matches!(defined.adapter, Some(Evidence::Applied { .. })), "{defined:?}");
            epoch
        }

        async fn writer_with_history(cell: &Cell) -> (WriterCore, u64) {
            let mut writer = cell.writer(DATABASE, 1).await;
            writer.apply_transaction(&put(1, 1, "history")).await.unwrap();
            let epoch = define_rows(cell, &mut writer).await;
            (writer, epoch)
        }

        async fn submit(writer: &mut WriterCore, epoch: u64, submit: adapter::Submit) -> Receipt {
            writer.writes().adapter_submit(epoch, PRINCIPAL, submit).await.unwrap()
        }
    };
}

macro_rules! suspended_writer_fixture {
    () => {
        /// A writer whose typed adapter table (erasable, as every typed table is) holds the adapter row `subject`, then
        /// suspended at its head as a wake under a standing suspension opens it: the fence, and the admission.
        async fn suspended_writer(cell: &Cell) -> (WriterCore, u64) {
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            put_adapter_key(&mut writer, 1, b"subject").await;
            writer.apply_transaction(&put(3, 3, "before")).await.unwrap();
            let fence = writer.head().cut().basis.position();
            drop(writer);
            let writer = cell.writer_with_grant(
                DATABASE,
                1,
                crate::SeatGrant::from_admission(WriterAdmission::Suspended {
                    scope: ScopeRef { database_id: Db(DATABASE), writer_epoch: 1 },
                    fence: Some(TerminalCut { position: fence, time_micros: None }),
                    retired_through: 0,
                }),
            ).await;
            (writer, fence)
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
        async fn bound() -> (Cell, WriterCore, u64) {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut writer = cell.writer(DATABASE, 1).await;
            let req = binding(writer.database_id());
            let receipt = writer.source_ingest().bind_source(b"bind", req).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&writer.head().meta)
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
            erase: impl AsyncFnOnce(&mut WriterCore),
            cursor: Option<rtdb_source_state::Cursor>,
        ) -> (Cell, WriterCore, u64) {
            replaying_child_with_frontier(rows, end, erase, cursor, None).await
        }

        /// [`replaying_child`], with the child's binding holding an explicit `frontier` when bound at `cursor`.
        async fn replaying_child_with_frontier(
            rows: Vec<IngestRow>,
            end: rtdb_source_state::Cursor,
            erase: impl AsyncFnOnce(&mut WriterCore),
            cursor: Option<rtdb_source_state::Cursor>,
            frontier: Option<rtdb_source_state::Frontier>,
        ) -> (Cell, WriterCore, u64) {
            let (cell, mut parent, bound_at) = bound().await;
            let parent_ff = rtdb_source_state::FrontierFixed::new(
                end.upstream.clone(),
                rtdb_source_state::Frontier::new(end.upstream.clone(), Default::default()),
            )
            .unwrap();
            parent
                .source_ingest()
                .ingest(IngestBatch {
                    bound_at,
                    frontier_fixed: Some(parent_ff),
                    rows,
                    quarantine: Vec::new(),
                    end,
                })
                .await
                .unwrap();
            erase(&mut parent).await;
            let (at, root) = parent.forks().retained_root(None).await.unwrap();
            parent
                .forks()
                .fork(rtdb_value::coord::DatabaseId::from(CHILD), at)
                .await
                .unwrap();
            cell.child(DATABASE, at, root).await;
            let mut child = cell.writer(CHILD, 1).await;
            let from_start = cursor.is_none() && frontier.is_none();
            let req = bind_req(
                child.database_id(),
                rtdb_source_state::SourceKindId::Kafka,
                cursor,
                frontier,
                from_start,
            );
            let receipt = child.source_ingest().bind_source(b"child", req).await.unwrap();
            assert_eq!(receipt.outcome, Outcome::Then);
            let bound_at = SourceStart::running(&child.head().meta)
                .expect("the child runs its own binding")
                .1
                .bound_at;
            (cell, child, bound_at)
        }
    };
}

pub(crate) use {writer_case_helpers, erased_family_fixture, typed_submission_fixture, suspended_writer_fixture, replay_source_fixture};
