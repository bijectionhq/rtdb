use std::collections::BTreeMap;

use rtdb_history::row_deadline::{Edit, Slots};
use rtdb_lineage::lineage_secrets::write_birth;
use rtdb_log::PoolLog;
use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{id::{EntityId, TableRef}, value::Value};

use super::*;
use crate::test_support::hosted_cell::HostedCell;

struct TestPool(PoolLog);

#[async_trait::async_trait]
impl PoolLogs for TestPool {
    async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

fn write(key: u8, op: RowEffect) -> GuardedWrite {
    GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None,
        anchor: Default::default(), key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
        require: vec![], window: Window::default(), guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
    }
}

fn armed(db: Uuid, row_key: &[u8]) -> ArmedRowDeadline {
    ArmedRowDeadline {
        db: Db(db), due_at: 0,
        timer: RowDeadlineTimer {
            target: rtdb_row_deadlines::DueTarget::Unsharded, table: TableRef::new("public", "docs"),
            row_key: row_key.to_vec(), role: "owner".into(), at_micros: 10, event_id: Uuid::from_u128(u128::from(row_key[0])),
        },
    }
}

/// A parent with rows `a` and `b`, its fork, and both rows' deadlines in the slots of each.
struct Family {
    cell: HostedCell,
    access: HeadAccess,
    reader: SealedChangesReader,
    pool: String,
    parent: Uuid,
    child: Uuid,
    parent_writer: rtdb_writer::WriterHandle,
}

impl Family {
    async fn new() -> Self {
        let (parent, child) = (Uuid::from_u128(42), Uuid::from_u128(45));
        let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
        cell.create(parent).await;
        write_birth(cell.store(), parent, parent).await.unwrap();
        let parent_writer = cell.writer(parent, 1).await;
        parent_writer.transact(write(1, RowEffect::Put {
            table: TableRef::new("public", "docs"),
            rows: [b"a", b"b"].map(|id| Row {
                id: EntityId::Binary(id.to_vec()), valid: None,
                cells: [("text".into(), TxCell::Value(Value::Utf8("kept".into())))].into(),
            }).into(),
            if_absent: false,
        })).await.unwrap();
        let (at, root) = parent_writer.retained_root(None).await.unwrap();
        parent_writer.fork_at(DatabaseId::from(child), at).await.unwrap();
        write_birth(cell.store(), child, parent).await.unwrap();
        cell.logs().bear_fork(
            child, parent, at, root, rtdb_fold_persisted::durable_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
        ).await.unwrap();

        let logs = cell.logs().observer_pool();
        let pool = logs.scope.pool.name.as_str().to_owned();
        let access = HeadAccess::new(DueStore::in_memory(), Arc::new(TestPool(logs.clone())), None, Cell::new("cell"));
        let reader = SealedChangesReader::new(CutViews::new(
            Pool::new(&pool), logs, cell.storage().clone(), MemoryBudget::new(64 << 20), 1 << 20, 1,
        ));
        let family = Self { cell, access, reader, pool, parent, child, parent_writer };
        family.arm(child).await;
        family.arm(parent).await;
        family
    }

    async fn arm(&self, db: Uuid) {
        let log = self.cell.logs().observer(db);
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new(&self.pool);
        let index = RowDeadlineIndex::new(self.access.registers.directory().shared().objects(), &memory, &pool, Db(db));
        let rows = [armed(db, b"a"), armed(db, b"b")].map(|deadline| {
            let mut slots = Slots::default();
            slots.edit("owner", Edit::Set { at_micros: 10 }, || deadline.timer.event_id).unwrap();
            (deadline.row(), slots)
        });
        let roots = index.stage_rows(Default::default(), BTreeMap::from(rows)).await.unwrap();
        log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();
    }

    async fn standing(&self, listed: Vec<ArmedRowDeadline>) -> (Vec<(Uuid, Vec<u8>, [u8; 16])>, BTreeSet<Db>) {
        let page = self.access.clear_deadlines(&self.reader, &self.pool, listed).await.unwrap().split().0;
        let rows = page.deadlines.into_iter().map(|(due, lineage)| (due.db.0, due.timer.row_key, lineage)).collect();
        (rows, page.unjudged)
    }
}

#[tokio::test]
async fn a_fork_stops_listing_a_row_its_ancestor_erased_before_it_commits_the_mask() {
    let family = Family::new().await;
    let (parent, child) = (family.parent, family.child);
    let founder = parent.into_bytes();
    let listed = || vec![armed(child, b"b"), armed(child, b"a")];
    assert_eq!(family.standing(listed()).await, (vec![(child, b"b".to_vec(), founder), (child, b"a".to_vec(), founder)], BTreeSet::new()),
        "a page keeps its order");

    family.parent_writer.transact(write(2, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Binary(b"b".to_vec())], permit_digest: None,
    })).await.unwrap();
    family.cell.past_lease();
    assert_eq!(family.standing(listed()).await, (vec![(child, b"a".to_vec(), founder)], BTreeSet::new()),
        "the fork's own slots still hold the erased row");
}

#[tokio::test]
async fn a_queued_deadline_leaves_only_while_its_slot_holds_the_event() {
    let family = Family::new().await;
    let parent = family.parent;
    let stale = {
        let mut deadline = armed(parent, b"a");
        deadline.timer.event_id = Uuid::from_u128(999);
        deadline
    };
    let unknown = Uuid::from_u128(77);
    let (rows, unjudged) = family.standing(vec![stale, armed(parent, b"z"), armed(parent, b"b"), armed(unknown, b"a")]).await;
    assert_eq!(rows, vec![(parent, b"b".to_vec(), parent.into_bytes())]);
    assert_eq!(unjudged, BTreeSet::from([Db(unknown)]), "a database with no head here is named, and none of its deadlines is listed");
}
