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
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_types::{EntityId, StructFields, TableRef, Value};
    use uuid::Uuid;

    use super::*;
    use crate::multi_serving::cell::TestCell;
    use crate::serving::ServingDriver;

    const DATABASE: Uuid = Uuid::from_u128(7);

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
                    cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8(format!("note {id}"))))]),
                }],
                if_absent: false,
            }],
            otherwise: vec![],
        }
    }

    fn linearizable() -> QuerySource {
        QuerySource { at: At::Linearizable, reads: crate::serving::cut::Reads::Unknown }
    }

    /// One database whose holder at epoch 1 is deposed by a successor claiming epoch 2.
    struct Tenures {
        cell: TestCell,
        log: rtdb_stream_journal::LogHandle,
    }

    impl Tenures {
        async fn start() -> Self {
            let cell = TestCell::new(Arc::new(|| Timestamp(10)));
            let log = cell.log(DATABASE).await;
            Self { cell, log }
        }

        fn serving(&self, database: MultiDatabase) -> Arc<MultiServing> {
            Arc::new(MultiServing::new(database, Arc::clone(&self.cell.memory), Arc::clone(&self.cell.buffers)))
        }

        async fn holder(&self, epoch: u64) -> Arc<MultiServing> {
            self.serving(self.cell.writer(DATABASE, &self.log, epoch).await)
        }

        async fn subscriber(&self) -> Arc<MultiServing> {
            self.serving(self.cell.reader(DATABASE, &self.log).await)
        }
    }

    async fn within<T>(future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(30), future).await.expect("the fence never hangs")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_deposed_holder_refuses_a_linearizable_read_instead_of_serving_it_stale() {
        let tenures = Tenures::start().await;
        let cancellation = CancellationToken::new();
        let holder = tenures.holder(1).await;
        let first = holder.transact(put(1, 1), &cancellation).await.unwrap().basis;
        let view = within(holder.query(linearizable(), false, Timestamp(1000), &cancellation)).await.unwrap();
        assert_eq!(view.cut.basis, first, "a linearizable read is served while the holder holds");

        let successor = tenures.holder(2).await;
        let second = successor.transact(put(2, 2), &cancellation).await.unwrap().basis;
        let refusal = within(holder.query(linearizable(), false, Timestamp(1000), &cancellation)).await.err().unwrap();
        assert_eq!(refusal.code, crate::NOT_HELD, "the deposed holder does not answer from its stale state");
        let store = rtdb_index::store::StoreRead {
            range: KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_index::store::Projection::Keys, filter: None, reverse: false,
        };
        assert_eq!(
            within(holder.read_store(store, At::Linearizable, Timestamp(1000), &cancellation)).await.err().unwrap().code,
            crate::NOT_HELD,
            "the byte store is fenced the same way"
        );

        let view = within(successor.query(linearizable(), false, Timestamp(1000), &cancellation)).await.unwrap();
        assert_eq!(view.cut.basis, second, "the new holder serves its own commit");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_deposed_holder_cannot_commit_once_another_member_takes_over() {
        let tenures = Tenures::start().await;
        let cancellation = CancellationToken::new();
        let holder = tenures.holder(1).await;
        holder.transact(put(1, 1), &cancellation).await.unwrap();

        let successor = tenures.holder(2).await;
        let second = successor.transact(put(2, 2), &cancellation).await.unwrap().basis;
        let refused = within(holder.transact(put(99, 99), &cancellation)).await;
        assert!(refused.is_err(), "a deposed holder's write does not commit: {refused:?}");

        let view = within(successor.query(linearizable(), false, Timestamp(1000), &cancellation)).await.unwrap();
        assert_eq!(view.cut.basis, second, "the deposed holder's writes are visible nowhere");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_linearizable_subscriber_applies_the_head_before_it_pins_a_basis() {
        let tenures = Tenures::start().await;
        let cancellation = CancellationToken::new();
        let holder = tenures.holder(1).await;
        let first = holder.transact(put(1, 1), &cancellation).await.unwrap().basis;
        let subscriber = tenures.subscriber().await;
        let reader = subscriber.assign_follower().await.unwrap();
        let (view, _) = within(reader.query(linearizable(), Timestamp(1000), false, &cancellation)).await.unwrap();
        assert_eq!(view.cut.basis, first);

        let successor = tenures.holder(2).await;
        let second = successor.transact(put(2, 2), &cancellation).await.unwrap().basis;
        let (fresh, _) = within(reader.query(linearizable(), Timestamp(1000), false, &cancellation)).await.unwrap();
        assert_eq!(fresh.cut.basis, second, "it applies the journal's head before it pins a basis");
    }
}
