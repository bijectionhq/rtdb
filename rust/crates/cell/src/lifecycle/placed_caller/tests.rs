use std::time::Duration;

use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_records::records::{Cell, ControlRecords, ForkSource, HistoryPolicy, LifecycleOutcome, NamedRecord, ReceiptRecord};
use rtdb_crypto::signed::Signed;
use rtdb_domain::names::RootId;
use rtdb_history::lineage::BirthStatement;
use rtdb_store::register::RegisterStore;
use rtdb_trust::{
    access::{ASSIGNMENT_ROOT, Access, AssignmentRoot},
    capability::{Coverage, LabelCoverage, Leaf, PoolCeiling, PoolSigner, RootRef},
    rights::{Right, RightSet},
};
use rtdb_value::{coord::TerminalCut, key_range::KeyRange, timestamp::Timestamp};
use uuid::Uuid;

use super::*;
use crate::lifecycle::desk::{ActDispatcher, CallerScope, FounderProvision, LifecycleAct, LifecycleRead, LifecycleReadAnswer, LifecycleRequest};

struct Births;

#[async_trait::async_trait]
impl ActDispatcher for Births {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _: &DispatchBudget) -> Result<LifecycleOutcome> {
        let LifecycleAct::Create { db, .. } = act else { panic!("unexpected act {act:?}") };
        Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: vec![1] })
    }

    async fn read(&self, _: &Pool, read: LifecycleRead, _: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        panic!("unexpected read {read:?}")
    }
    async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
    async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
}

pub(in crate::lifecycle) struct Fixture {
    pub(in crate::lifecycle) desk: LifecycleDesk,
    pub(in crate::lifecycle) pool: Pool,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    grant_roots: GrantRoots,
    proof_clock: Arc<CapabilityProofClock>,
    signer: PoolSigner,
}

const DATABASE: Db = Db(Uuid::from_u128(42));
pub(in crate::lifecycle) const HOLDER: [u8; 32] = [8; 32];

impl Fixture {
    pub(in crate::lifecycle) async fn new() -> Self {
        let store = RegisterStore::in_memory();
        let signer = PoolSigner::new(1, &[19; 32]);
        let grant_roots = GrantRoots::new(store.space().clone(), Cell::new("c1"));
        grant_roots.install_test_epoch().await.unwrap();
        grant_roots.genesis(&AssignmentRoot::new(signer.slot().key().clone())).await.unwrap();
        let effects = rtdb_effects::system::effects();
        let monotonic = effects.monotonic().clone();
        Self {
            desk: LifecycleDesk::new(
                &effects, Cell::new("c1"), ControlRecords::on(store), HistoryPolicy::default(), 60_000, Arc::new(Births),
                Duration::from_secs(60),
            ),
            pool: Pool::new("p1"), wall: effects.wall().clone(), proof_clock: Arc::new(CapabilityProofClock::new(monotonic.clone())),
            monotonic, grant_roots, signer,
        }
    }

    pub(in crate::lifecycle) fn realm(&self) -> CellName { CellName::try_from("c1".to_owned()).unwrap() }

    pub(in crate::lifecycle) fn actor(&self, key_digest: [u8; 32]) -> TenantSelector { TenantSelector::CapabilityKey { cell: self.realm(), key_digest } }

    pub(in crate::lifecycle) fn proof(&self, holder: [u8; 32], coverage: Coverage, access: Access, lives_micros: i64) -> CallerProof {
        let leaf = Leaf {
            pool_ceiling: PoolCeiling::CellWide, cell: self.realm(),
            root: RootRef::Operator(RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap()), root_version: 1,
            parent_digest: [0; 32], subject_key: holder, rights: RightSet::only(Right::Read), access: Some(access), coverage,
            expires_at: Timestamp(self.wall.now().as_micros() + lives_micros),
        };
        let chain = Chain::single_leaf(self.realm(), leaf.root.clone(), 1, Signed::sign(&leaf, &self.signer).unwrap()).unwrap();
        CallerProof { actor: self.actor(holder), subject_key: holder, signed_chain: chain.encode_cbor() }
    }

    fn order(&self, holder: [u8; 32]) -> ReceiptKey {
        ReceiptKey {
            issued_at_millis: self.wall.now().as_millis(), key: "order".into(),
            principal: actor::lifecycle_principal(holder, &self.actor(holder)),
        }
    }

    async fn judge(&self, order: PlacedOrder<'_>, key: &ReceiptKey, audience: &TenantSelectors, proof: &CallerProof) -> Result<PoolCeiling> {
        self.desk.require_placed_caller(order, key, audience, proof, self.judge_of(&self.pool)).await
    }

    pub(in crate::lifecycle) fn judge_of<'a>(&'a self, pool: &'a Pool) -> ChainJudge<'a> {
        ChainJudge {
            pool, wall: self.wall.as_ref(), monotonic: &self.monotonic, grant_roots: &self.grant_roots,
            proof_clock: &self.proof_clock,
        }
    }

    pub(in crate::lifecycle) fn audience(&self) -> TenantSelectors { TenantSelectors::provision(self.actor(HOLDER), None).unwrap() }
}

pub(in crate::lifecycle) fn over(database: Db, birth_key: &[u8]) -> Coverage {
    Coverage::Database { id: database.0.into_bytes(), birth_key: birth_key.to_vec(), labels: LabelCoverage::All }
}

#[tokio::test]
async fn a_node_orders_a_birth_only_as_the_holder_of_a_live_chain_that_admits_it() {
    let fixture = Fixture::new().await;
    let (audience, order) = (fixture.audience(), fixture.order(HOLDER));
    let name = DatabaseName::parse("orders").unwrap();
    let create = PlacedOrder::Create { database: DATABASE, feed_key: &[], name: &name };
    let live = fixture.proof(HOLDER, Coverage::Cell, Access::RECOVER, 60_000_000);
    assert_eq!(fixture.judge(create, &order, &audience, &live).await.unwrap(), PoolCeiling::CellWide);

    // The receipt of another caller, another caller's name on this chain, and an audience without the caller.
    let other = [9; 32];
    assert!(fixture.judge(create, &fixture.order(other), &audience, &live).await.is_err());
    let renamed = CallerProof { actor: fixture.actor(other), ..live.clone() };
    assert!(fixture.judge(create, &fixture.order(other), &audience, &renamed).await.is_err());
    let foreign = TenantSelectors::provision(fixture.actor(other), None).unwrap();
    assert!(fixture.judge(create, &order, &foreign, &live).await.is_err());

    let refused = [
        fixture.proof(HOLDER, Coverage::Cell, Access::RECOVER, -1),
        fixture.proof(HOLDER, Coverage::Cell, Access::RECOVER, 2 * rtdb_trust::capability::MAX_LEAF_MICROS),
        fixture.proof(HOLDER, Coverage::Cell, Access::READ, 60_000_000),
        fixture.proof(HOLDER, over(Db(Uuid::from_u128(43)), &[7]), Access::RECOVER, 60_000_000),
        CallerProof { signed_chain: Vec::new(), ..live.clone() },
        CallerProof { subject_key: other, ..live },
    ];
    for proof in &refused {
        assert!(fixture.judge(create, &order, &audience, proof).await.is_err());
    }
}

#[tokio::test]
async fn a_revoked_caller_orders_nothing() {
    let fixture = Fixture::new().await;
    let (audience, order) = (fixture.audience(), fixture.order(HOLDER));
    let name = DatabaseName::parse("orders").unwrap();
    let create = PlacedOrder::Create { database: DATABASE, feed_key: &[], name: &name };
    let live = fixture.proof(HOLDER, Coverage::Cell, Access::RECOVER, 60_000_000);
    let realm = CellName::try_from(fixture.desk.cell().as_str().to_owned()).unwrap();
    let digest = actor::terminal_revocation(&fixture.actor(HOLDER).actor_key(&realm).unwrap());
    fixture.desk.records().revoke_principal(fixture.desk.cell(), digest).await.unwrap();
    assert!(fixture.judge(create, &order, &audience, &live).await.is_err());
}

#[tokio::test]
async fn a_chain_attaches_only_the_callers_own_fork_of_a_database_it_covers_and_hears_of_no_other_child() {
    let fixture = Fixture::new().await;
    let (audience, order) = (fixture.audience(), fixture.order(HOLDER));
    let (parent, child) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
    let birth = |fork_source| NamedRecord {
        feed_key: vec![7], fork_source, fork_reservation_pool: Some(fixture.pool.clone()),
        ..NamedRecord::new(Uuid::from_u128(77).to_string(), BirthStatement::new([0x5a; 32]).unwrap())
    };
    let records = fixture.desk.records();
    let attach = PlacedOrder::Attach { child, name: None };
    let own = fixture.proof(HOLDER, over(parent, &[7]), Access::RECOVER, 60_000_000);
    let foreign = fixture.proof(HOLDER, over(Db(Uuid::from_u128(3)), &[7]), Access::RECOVER, 60_000_000);
    let wide = fixture.proof(HOLDER, Coverage::Cell, Access::RECOVER, 60_000_000);
    let elsewhere = fixture.proof(HOLDER, Coverage::KeyRanges {
        ranges: vec![KeyRange::bounded(vec![1], vec![2]).unwrap()],
    }, Access::RECOVER, 60_000_000);
    let hears_of_no_child = async || {
        for proof in [&own, &foreign, &wide, &elsewhere] {
            let refused = fixture.judge(attach, &order, &audience, proof).await.unwrap_err();
            assert_eq!(refused.code, rtdb_cell_records::errors::FORK_RESERVATION_MISSING);
        }
    };
    hears_of_no_child().await;
    let source = ForkSource { parent, cut: TerminalCut { position: 7, time_micros: None } };
    records.create_named(fixture.desk.cell(), child, &birth(Some(source))).await.unwrap();
    // The child is there, and another reservation forked it.
    hears_of_no_child().await;
    records.begin_receipt(&fixture.pool, &order, &ReceiptRecord {
        request_fingerprint: [1; 32], planned: Some(child), fork_expires_at: None, drop_plan: None, loss_plan: None,
        brought_by: None, ordered_again: false, outcome: None, issued_at_millis: order.issued_at_millis,
    }).await.unwrap().unwrap();
    for proof in [&own, &wide] {
        fixture.judge(attach, &order, &audience, proof).await.unwrap();
    }
    // The caller's own child, under a grant that does not cover the parent.
    let uncovered = fixture.judge(attach, &order, &audience, &foreign).await.unwrap_err();
    assert_eq!(uncovered.code, not_admitted().code);
}

#[tokio::test]
async fn the_receipt_of_a_placed_order_names_the_node_that_first_brought_it() {
    let fixture = Fixture::new().await;
    let order = fixture.order(HOLDER);
    let caller = CallerScope::Control { principal: order.principal.clone() };
    let placed = |node: &str| fixture.desk.admit_placed(&caller, &order, order.issued_at_millis, LifecycleRequest::Create {
        founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: true },
        name: DatabaseName::parse("orders").unwrap(), pool: fixture.pool.clone(), history_window: None, planned: DATABASE,
        lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, statement: BirthStatement::new([0x5a; 32]).unwrap(),
        census: rtdb_value::census::CensusRegister::ungrouped(), custody_edep: None, audience: fixture.audience(),
        ceilings: Default::default(),
    }, NodeId::new(node));
    let first = placed("node-1").await.unwrap();
    assert_eq!(placed("node-2").await.unwrap(), first);
    let receipt = fixture.desk.records().receipts().read(&fixture.desk.records().receipt_key(&fixture.pool, &order).unwrap()).await.unwrap().unwrap();
    assert_eq!(receipt.value.brought_by, Some(NodeId::new("node-1")));
}
