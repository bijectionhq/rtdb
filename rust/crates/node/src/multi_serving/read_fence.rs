//! Read fences on `MultiServing` (F8).
//!
//! A linearizable read must not be served from a state another writer has
//! overtaken. The journal decides, through the engine's fence
//! (`MultiDatabase::confirm_linearizable`):
//!
//! - **the writer** confirms its epoch and serves only at its own last
//!   committed LSN. A successor's seal fences the writer at the same LSN too;
//! - **a follower** reads through `head()` first, so `applied >= head()`; if the
//!   head cannot be read it refuses rather than pin the basis it has.
//!
//! The fence enters through `WritePipeline`, between commit groups, so it runs
//! under the same seal as every write.
//!
//! The old `hold_active_call` and `hold_transaction_custody` need no hook: a
//! call or transaction is admitted to the pipeline, which commits under the
//! writer's epoch, so a deposed holder's work fails at the journal and
//! `shutdown_writer` drains what was admitted before it releases the writer
//! role. `confirm_hosted` and `AppliedReadFloor` served only the deleted owned
//! wire.

use super::*;

impl MultiServing {
    /// Refuses unless this node's state covers every commit now. See the module.
    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map_err(not_held)
    }

    /// The head covering every commit now, and its key generation.
    pub(super) async fn linearizable_head(&self) -> Result<(HeadState, u64)> {
        self.writes.confirmed_head().await.map_err(not_held)
    }
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(AnomalyKind::NoWriter) {
        Anomaly::new(AnomalyCategory::Unavailable, crate::NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

impl MultiFollower {
    /// The selector a follower reads at: `Linearizable` waits for the follower
    /// to apply the journal's head and then reads the latest cut.
    pub(super) async fn confirmed(&self, at: At) -> Result<At> {
        if at != At::Linearizable {
            return Ok(at);
        }
        self.serving.confirm_linearizable().await?;
        Ok(At::Latest)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use rtdb_crypt::LocalKms;
    use rtdb_db::MultiOptions;
    use rtdb_store::MemoryStore;
    use rtdb_stream_journal::{Journal as _, StreamJournal};
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_types::{EntityId, StructFields, TableRef, Value};
    use rtdb_stream_journal::testing::{self, Cluster, Options};
    use uuid::Uuid;

    use super::*;
    use crate::serving::ServingDriver;

    const HOLDER: &str = "urn:logkeeper:client:holder";
    const SUCCESSOR: &str = "urn:logkeeper:client:successor";
    const SUBSCRIBER: &str = "urn:logkeeper:client:subscriber";
    const LEASE: i64 = 100;
    const DRIFT: i64 = 1;

    fn put(key: u8, id: i64) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None,
            key: vec![key; 16],
            require: vec![],
            window: Window::default(),
            guards: vec![],
            requires: vec![],
            ops: vec![Op::Put {
                table: TableRef::new("public", "notes"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    custody_group: None,
                    protected_columns: Vec::new(),
                    custody_payload: None,
                    cells: StructFields::from([(
                        "title".into(),
                        Cell::Value(Value::Utf8(format!("note {id}"))),
                    )]),
                }],
                if_absent: false,
            }],
            otherwise: vec![],
        }
    }

    fn live(node: u8) -> BTreeSet<IpAddr> {
        BTreeSet::from([IpAddr::from([127, 0, 0, node])])
    }

    fn linearizable() -> QuerySource {
        QuerySource { at: At::Linearizable, reads: crate::serving::cut::Reads::Unknown }
    }

    /// One database on a Logkeeper cluster, opened by several nodes. Each node
    /// has its own clock, so a node that has stopped can be left behind in time.
    struct Nodes {
        cluster: Cluster,
        stream: rtdb_stream_journal::StreamId,
        store: Arc<MemoryStore>,
        kms: Arc<LocalKms>,
        memory: Arc<MemoryBudget>,
        buffers: Arc<BufferPool>,
        database: Uuid,
    }

    impl Nodes {
        async fn start() -> Self {
            let cluster = Cluster::in_memory(Options::new([HOLDER, SUCCESSOR, SUBSCRIBER]))
                .await
                .unwrap();
            let stream = StreamJournal::for_cluster(&cluster, HOLDER)
                .unwrap()
                .create(testing::genesis(&cluster, 1))
                .await
                .unwrap();
            let store = Arc::new(MemoryStore::default());
            Self {
                cluster,
                stream,
                buffers: Arc::new(BufferPool::new(store.clone(), 1 << 20)),
                store,
                kms: Arc::new(LocalKms::new(|| 10)),
                memory: MemoryBudget::new(64 << 20),
                database: Uuid::from_u128(7),
            }
        }

        fn database(&self, principal: &str, node: u8, clock: &Arc<AtomicI64>) -> MultiDatabase {
            let journal = StreamJournal::for_cluster(&self.cluster, principal).unwrap();
            let clock = Arc::clone(clock);
            MultiDatabase::new(
                MultiOptions {
                    database: self.database,
                    stream: self.stream,
                    node: IpAddr::from([127, 0, 0, node]),
                    lease_micros: LEASE,
                    drift_micros: DRIFT,
                    limits: rtdb_index::catalog::Limits { unannounced_bytes: 16 << 20, l0_files_per_table: 64 },
                    fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits::default(),
                    flush_max_age: Duration::from_secs(60),
                    cache_bytes: 1 << 20,
                    memory: Arc::clone(&self.memory),
                    buffers: Arc::clone(&self.buffers),
                },
                Arc::new(journal),
                self.store.clone(),
                self.kms.clone(),
                Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))),
            )
            .unwrap()
        }

        fn serving(&self, database: MultiDatabase) -> Arc<MultiServing> {
            Arc::new(MultiServing::new(database, Arc::clone(&self.memory), Arc::clone(&self.buffers)))
        }

        /// The first holder, on a clock that stays at 10, holding epoch 1.
        async fn holder(&self) -> Arc<MultiServing> {
            let database = self.database(HOLDER, 1, &clock(10));
            database.create().await.unwrap();
            let holder = self.serving(database);
            assert_eq!(
                holder.tick(&live(1)).await.unwrap(),
                Role::Writer(rtdb_stream_journal::Epoch(1))
            );
            holder
        }

        /// A successor on a later clock, which has waited out the holder's
        /// lease and sealed the stream. The holder's clock has not moved, so
        /// it still believes its lease holds.
        async fn successor(&self) -> Arc<MultiServing> {
            let successor = self.serving(self.database(SUCCESSOR, 2, &clock(300)));
        within(async {
            loop {
                match successor.tick(&live(2)).await {
                    Ok(role) => {
                        assert!(matches!(role, Role::Writer(_)));
                        break;
                    }
                    Err(error) if error.code == "rtdb/journal-unavailable" => {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                    Err(error) => panic!("the successor could not seal: {error:?}"),
                }
            }
        }).await;
            successor
        }

        fn partition(&self, principal: &str) {
            for keeper in self.cluster.keepers() {
                self.cluster.partition(principal, keeper);
            }
        }
    }

    fn clock(at: i64) -> Arc<AtomicI64> {
        Arc::new(AtomicI64::new(at))
    }

    async fn within<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(30), future)
            .await
            .expect("the fence never hangs")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_deposed_holder_refuses_a_linearizable_read_instead_of_serving_it_stale() {
        let mut nodes = Nodes::start().await;
        let cancellation = CancellationToken::new();
        let holder = nodes.holder().await;
        let first = holder
            .transact(put(1, 1), &cancellation)
            .await
            .unwrap()
            .basis;
        let view = within(holder.query(linearizable(), false, Timestamp(1000), &cancellation))
            .await
            .unwrap();
        assert_eq!(
            view.cut.basis, first,
            "a linearizable read is served while the holder holds"
        );

        let successor = nodes.successor().await;
        let second = successor
            .transact(put(2, 2), &cancellation)
            .await
            .unwrap()
            .basis;
        assert!(
            holder.is_writer().await,
            "the holder's own clock still grants it the lease"
        );
        let refusal = within(holder.query(linearizable(), false, Timestamp(1000), &cancellation))
            .await
            .err()
            .unwrap();
        assert_eq!(
            refusal.code,
            crate::NOT_HELD,
            "the deposed holder does not answer from its stale state"
        );
        let store = rtdb_index::store::StoreRead {
            range: KeyRange {
                start: Vec::new(),
                end: None,
            },
            after: None,
            limit: 1,
            projection: rtdb_index::store::Projection::Keys,
            filter: None,
            reverse: false,
        };
        assert_eq!(
            within(holder.read_store(store, At::Linearizable, Timestamp(1000), &cancellation))
                .await
                .err()
                .unwrap()
                .code,
            crate::NOT_HELD,
            "the byte store is fenced the same way"
        );

        let view = within(successor.query(linearizable(), false, Timestamp(1000), &cancellation))
            .await
            .unwrap();
        assert_eq!(
            view.cut.basis, second,
            "the new holder serves its own commit"
        );
        nodes.cluster.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_partitioned_holder_cannot_commit_once_another_member_takes_over() {
        let mut nodes = Nodes::start().await;
        let cancellation = CancellationToken::new();
        let holder = nodes.holder().await;
        holder.transact(put(1, 1), &cancellation).await.unwrap();

        nodes.partition(HOLDER);
        assert!(
            within(holder.transact(put(98, 98), &cancellation))
                .await
                .is_err(),
            "a partitioned holder commits nothing"
        );
        nodes.cluster.heal();

        let successor = nodes.successor().await;
        let second = successor
            .transact(put(2, 2), &cancellation)
            .await
            .unwrap()
            .basis;
        let refused = within(holder.transact(put(99, 99), &cancellation)).await;
        assert!(
            refused.is_err(),
            "a deposed holder's write does not commit: {refused:?}"
        );

        let view = within(successor.query(linearizable(), false, Timestamp(1000), &cancellation))
            .await
            .unwrap();
        assert_eq!(
            view.cut.basis, second,
            "the deposed holder's writes are visible nowhere"
        );
        nodes.cluster.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_linearizable_subscriber_refuses_to_pin_a_basis_after_its_stream_is_sealed() {
        let mut nodes = Nodes::start().await;
        let cancellation = CancellationToken::new();
        let holder = nodes.holder().await;
        let first = holder
            .transact(put(1, 1), &cancellation)
            .await
            .unwrap()
            .basis;
        let subscriber = nodes.serving(nodes.database(SUBSCRIBER, 3, &clock(300)));
        let reader = subscriber.assign_follower().await.unwrap();
        let (view, _) =
            within(reader.query(linearizable(), Timestamp(1000), false, &cancellation))
                .await
                .unwrap();
        assert_eq!(view.cut.basis, first);

        // A successor seals the stream and commits past what the subscriber applied.
        let successor = nodes.successor().await;
        let second = successor
            .transact(put(2, 2), &cancellation)
            .await
            .unwrap()
            .basis;
        let (stale, _) = within(reader.query(QuerySource { at: At::Latest, ..linearizable() }, Timestamp(1000), false, &cancellation))
            .await
            .unwrap();
        assert_eq!(
            stale.cut.basis, first,
            "a latest read serves what the subscriber applied"
        );

        nodes.partition(SUBSCRIBER);
        let refusal = within(reader.query(linearizable(), Timestamp(1000), false, &cancellation))
            .await
            .err()
            .unwrap();
        assert_eq!(
            refusal.category,
            AnomalyCategory::Unavailable,
            "a subscriber that cannot read the head refuses to pin its basis"
        );
        nodes.cluster.heal();

        let (fresh, _) =
            within(reader.query(linearizable(), Timestamp(1000), false, &cancellation))
                .await
                .unwrap();
        assert_eq!(
            fresh.cut.basis, second,
            "it applies the journal's head before it pins a basis"
        );
        nodes.cluster.shutdown().await.unwrap();
    }
}
