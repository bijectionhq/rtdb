use std::collections::BTreeMap;

use rtdb_history::row_deadline::{Edit, Slots};
use rtdb_lineage::lineage_secrets::write_birth;
use rtdb_log::PoolLog;
use rtdb_row_deadlines::RowDeadlineTimer;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term},
};
use rtdb_value::place::{row_key, split_key};

use super::*;
use crate::test_support::hosted_cell::HostedCell;

struct TestPool(PoolLog);

#[async_trait::async_trait]
impl PoolLogs for TestPool {
    async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

fn table() -> TableName { TableName::new("app", "docs").unwrap() }

/// The unit that the row `id` alone carries.
fn unit(id: &[u8]) -> Vec<u8> { [b"unit/".as_slice(), id].concat() }

fn deadline(id: &[u8]) -> RowDeadlineTimer {
    RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded, table: table().table_ref(),
        row_key: row_key(b"home", id), role: "owner".into(), at_micros: 10, event_id: Uuid::from_u128(u128::from(id[0])),
    }
}

/// What a pool lists of `deadline`. The secrets of memory media are the same in every store.
async fn listed_as(db: Uuid, deadline: &RowDeadlineTimer) -> ArmedRowDeadline {
    let names = rtdb_row_deadlines::DeadlineStore::in_memory().timer_names("cell", Db(db)).await.unwrap();
    ArmedRowDeadline { db: Db(db), due_at: 0, timer: names.timer(deadline) }
}

async fn armed(db: Uuid, id: &[u8]) -> ArmedRowDeadline { listed_as(db, &deadline(id)).await }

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
        let logs = cell.logs().observer_pool();
        let pool = logs.scope.pool.name.as_str().to_owned();
        let access = HeadAccess::new(DueStore::in_memory(), Arc::new(TestPool(logs.clone())), None, Cell::new("cell"));
        let reader = SealedChangesReader::new(CutViews::new(
            Pool::new(&pool), logs, cell.storage().clone(), MemoryBudget::new(64 << 20), 1 << 20, 1,
        ));
        let family = Self { cell, access, reader, pool, parent, child, parent_writer };
        let define = Mutation::Define(TableDef {
            table: table(),
            columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
        });
        let rows = [b"a", b"b"].map(|id| Mutation::Put { table: table(), row: PutRow {
            id: id.to_vec(), place: b"home".to_vec(), units: [unit(id)].into(), bound_debits: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("text".into(), Term::Value(Value::Utf8("kept".into())))].into(),
        } });
        family.submit(1, std::iter::once(define).chain(rows).collect()).await;
        family.fork(child).await;
        family.arm(parent).await;
        family
    }

    async fn submit(&self, key: u8, ops: Vec<Mutation>) {
        let epoch = self.parent_writer.adapter_writer().await.unwrap().epoch;
        let (receipt, _) = self.parent_writer.adapter_submit(epoch, [4; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*self.parent.as_bytes())).bytes(),
            within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(), guards: vec![],
            alternative: None, ops,
        }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "submit {key}: {receipt:?}");
    }

    async fn erase(&self, id: &[u8]) {
        self.cell.pass_writes();
        self.submit(2, vec![Mutation::Erase(EraseUnits { units: [unit(id)].into(), permit: [7; 32], hold: None, requested_at: None })]).await;
    }

    async fn fork(&self, child: Uuid) {
        let (at, root) = self.parent_writer.retained_root(None).await.unwrap();
        write_birth(self.cell.store(), child, self.parent).await.unwrap();
        self.cell.logs().bear_fork(
            child, self.parent, at, root, rtdb_fold_persisted::durable_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW,
        ).await.unwrap();
        self.arm(child).await;
    }

    /// The pool reads of a node that follows databases, shared with the judgement.
    fn follow(&self) -> Arc<crate::pool_reads::PoolReads> {
        let logs = self.cell.logs().observer_pool();
        let reads = Arc::new(crate::pool_reads::PoolReads::new(crate::pool_reads::PoolReadsParts {
            cell: Cell::new("cell"), registers: DueStore::in_memory(), views: self.reader.views.clone(), max_followed: 2,
        }));
        assert_eq!(reads.pool().as_str(), logs.scope.pool.name.as_str());
        self.access.install_pool_reads(&reads);
        reads
    }

    async fn arm(&self, db: Uuid) {
        let log = self.cell.logs().observer(db);
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(self.access.registers.deadlines(), &memory, "cell", Db(db));
        let rows = [deadline(b"a"), deadline(b"b")].map(|deadline| {
            let mut slots = Slots::default();
            slots.edit("owner", Edit::Set { at_micros: 10 }, || deadline.event_id).unwrap();
            (RowAddress { table: deadline.table, row_key: deadline.row_key }, slots)
        });
        let roots = index.stage_rows(Default::default(), BTreeMap::from(rows)).await.unwrap();
        log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();
    }

    /// The listed rows that stand, by database, row id and fork family.
    async fn standing(&self, listed: Vec<ArmedRowDeadline>) -> (Vec<(Uuid, Vec<u8>, [u8; 16])>, BTreeSet<Db>) {
        let page = self.access.clear_deadlines(&self.reader, &self.pool, listed, |_| true).await.unwrap().split().0;
        let rows = page.deadlines.into_iter().map(|(due, named, lineage)| (due.db.0, split_key(&named.row.row_key).unwrap().1.to_vec(), lineage)).collect();
        (rows, page.unjudged)
    }
}

#[tokio::test]
async fn a_fork_stops_listing_a_row_its_ancestor_erased_before_it_commits_the_mask() {
    let family = Family::new().await;
    let (parent, child) = (family.parent, family.child);
    let founder = parent.into_bytes();
    let listed = async || vec![armed(child, b"b").await, armed(child, b"a").await];
    assert_eq!(family.standing(listed().await).await, (vec![(child, b"b".to_vec(), founder), (child, b"a".to_vec(), founder)], BTreeSet::new()),
        "a page keeps its order");

    family.erase(b"b").await;
    family.cell.past_lease();
    assert_eq!(family.standing(listed().await).await, (vec![(child, b"a".to_vec(), founder)], BTreeSet::new()),
        "the fork's own slots still hold the erased row");
}

#[tokio::test]
async fn pages_share_one_followed_fork_and_still_see_a_later_erase() {
    let family = Family::new().await;
    let reads = family.follow();
    let (parent, child) = (family.parent, family.child);
    let founder = parent.into_bytes();
    let listed = async || vec![armed(child, b"a").await, armed(child, b"b").await];
    let (first, second) = tokio::join!(family.standing(listed().await), family.standing(listed().await));
    assert_eq!(first, second);
    assert_eq!(first.0.len(), 2);
    assert_eq!(reads.active_followers(), 1);

    family.erase(b"b").await;
    family.cell.past_lease();
    assert_eq!(family.standing(listed().await).await, (vec![(child, b"a".to_vec(), founder)], BTreeSet::new()),
        "the followed replica reads under the mask in force");
    assert_eq!(reads.active_followers(), 1);
}

#[tokio::test]
async fn a_page_opens_a_bounded_number_of_forks_and_names_the_rest() {
    let family = Family::new().await;
    let forks: Vec<Uuid> = (0..=FORK_OPENS_PER_PAGE as u128).map(|at| Uuid::from_u128(1_000 + at)).collect();
    for &fork in &forks { family.fork(fork).await; }
    let listed = async |forks: &[Uuid]| {
        let mut listed = Vec::new();
        for &fork in forks { listed.push(armed(fork, b"a").await); }
        listed
    };
    let page = family.access.clear_deadlines(&family.reader, &family.pool, listed(&forks).await, |_| true).await.unwrap().split().0;
    assert_eq!(page.deadlines.len(), FORK_OPENS_PER_PAGE);
    assert_eq!(page.beyond, BTreeSet::from([Db(forks[FORK_OPENS_PER_PAGE])]));
    assert_eq!(page.within_bound().unwrap_err().code, rtdb_cell_records::errors::DEADLINE_PAGE_FORKS);
    let fewer = family.access.clear_deadlines(&family.reader, &family.pool, listed(&forks[1..]).await, |_| true).await.unwrap().split().0;
    assert_eq!(fewer.within_bound().unwrap().deadlines.len(), FORK_OPENS_PER_PAGE, "a smaller limit is served");
}

#[tokio::test]
async fn a_queued_deadline_leaves_only_while_its_slot_holds_the_event() {
    let family = Family::new().await;
    let parent = family.parent;
    let stale = {
        let mut deadline = deadline(b"a");
        deadline.event_id = Uuid::from_u128(999);
        listed_as(parent, &deadline).await
    };
    let unknown = Uuid::from_u128(77);
    let (rows, unjudged) = family.standing(vec![
        stale, armed(parent, b"z").await, armed(parent, b"b").await, armed(unknown, b"a").await,
    ]).await;
    assert_eq!(rows, vec![(parent, b"b".to_vec(), parent.into_bytes())]);
    assert_eq!(unjudged, BTreeSet::from([Db(unknown)]), "a database with no head here is named, and none of its deadlines is listed");
}
