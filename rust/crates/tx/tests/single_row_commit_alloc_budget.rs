//! Deterministic per-op heap-allocation budget gate for single-row commits
//! (`read_keys` + `prefetch` -> `dispatch_request` -> `TransactState::apply`).

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::{catalog::PageCache, history::DbHead, persisted::prefetch};
use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
use rtdb_tx::{
    decide::{DecisionContext, Dispatched, WriteContext, dispatch_request, read_keys},
    request::Request,
    system_time::TimeReq,
    transact::{
        Cell as RowCell, Effects, Frame, GrantedTime, GuardedWrite, HeadState, Row, RowEffect,
        TransactState, Window,
    },
    transaction_api::settlement::Outcome,
};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{
    coord::{SpaceId, Version},
    error::{Anomaly, Result},
    id::{EntityId, TableRef},
    ordered::StructFields,
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
    value::Value,
};

struct CountingAlloc;

static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

fn snap() -> (u64, u64) {
    (ALLOC_COUNT.load(Ordering::SeqCst), ALLOC_BYTES.load(Ordering::SeqCst))
}

fn delta(a: (u64, u64), b: (u64, u64)) -> (u64, u64) {
    (b.0.saturating_sub(a.0), b.1.saturating_sub(a.1))
}

struct NoClaims;
impl ClaimVerifier for NoClaims {
    fn verify(&self, _claim: &Claim) -> Result<ClaimEvidence> {
        Err(Anomaly::from_code(
            rtdb_value::error::Code::new(
                "test/no-claim",
                rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict),
            ),
            "no claim",
        ))
    }
}

fn put_doc(seq: u64, id: i64) -> GuardedWrite {
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&seq.to_le_bytes());
    bytes[15] = 1;
    GuardedWrite {
        key: RetryIdentity::perpetual(bytes).unwrap(),
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        then: Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "items"),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: StructFields::from([("v".into(), RowCell::Value(Value::Utf8("commit".into())))]),
            }],
            if_absent: false,
        }]),
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None,
        client_admission_tag: None,
        write_admission: None,
        anchor: Default::default(),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn single_row_commit_stays_within_allocation_budgets() {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(64 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(
        SpaceId([3; 32]),
        DbHead::genesis([1; 16]),
        &store,
        PageCache::new(Arc::clone(&memory)),
        rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let claims = NoClaims;

    // Warm up table creation and caches.
    for i in 1..=5u64 {
        let req = Request::Write(Box::new(put_doc(i, i as i64)));
        let now = Timestamp(100 + i as i64);
        let frame = Frame::at(Version(i))
            .granted(GrantedTime { predecessor: state.cut().predecessor_time(), request: TimeReq::Observed(now.0), lead: None })
            .with_census_moment(now);
        let mut ctx = DecisionContext::for_write(frame, now, WriteContext::new(&[], &claims, None));
        ctx.write.adapter_receipt_retention = state.adapter_receipt_retention();
        ctx.write.legal_erasure_bound = state.legal_erasure_bound();
        let head = state.head();
        let keys = read_keys(head, &req, None).unwrap();
        let mut admission = Admission::read(&memory).unwrap();
        let reads = prefetch(head, &buffers, &keys, head.cut(), &mut admission).await.unwrap();
        let Dispatched::Decided(prepared, _) =
            dispatch_request(head, &memory, &reads, &req, ctx, state.record_facts()).unwrap()
        else {
            panic!("warmup write must decide");
        };
        let receipt = state.apply(i, prepared.into_record()).unwrap().unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
    }

    const OPS: u64 = 30;
    let mut read_tot = (0u64, 0u64);
    let mut decide_tot = (0u64, 0u64);
    let mut apply_tot = (0u64, 0u64);

    for step in 0..OPS {
        let seq = 10 + step;
        let req = Request::Write(Box::new(put_doc(seq, seq as i64)));
        let now = Timestamp(1000 + seq as i64);
        let frame = Frame::at(Version(seq))
            .granted(GrantedTime { predecessor: state.cut().predecessor_time(), request: TimeReq::Observed(now.0), lead: None })
            .with_census_moment(now);
        let mut ctx = DecisionContext::for_write(frame, now, WriteContext::new(&[], &claims, None));
        ctx.write.adapter_receipt_retention = state.adapter_receipt_retention();
        ctx.write.legal_erasure_bound = state.legal_erasure_bound();

        let t0 = snap();
        let head = state.head();
        let keys = read_keys(head, &req, None).unwrap();
        let mut admission = Admission::read(&memory).unwrap();
        let reads = prefetch(head, &buffers, &keys, head.cut(), &mut admission).await.unwrap();
        let t1 = snap();
        let Dispatched::Decided(prepared, _staged) =
            dispatch_request(head, &memory, &reads, &req, ctx, state.record_facts()).unwrap()
        else {
            panic!("write must decide");
        };
        let t2 = snap();
        let record = prepared.into_record();
        let receipt = state.apply(seq, record).unwrap().unwrap();
        let t3 = snap();
        assert_eq!(receipt.outcome, Outcome::Then);

        let dr = delta(t0, t1);
        let dd = delta(t1, t2);
        let da = delta(t2, t3);
        read_tot = (read_tot.0 + dr.0, read_tot.1 + dr.1);
        decide_tot = (decide_tot.0 + dd.0, decide_tot.1 + dd.1);
        apply_tot = (apply_tot.0 + da.0, apply_tot.1 + da.1);
    }

    let (ra, rb) = (read_tot.0 / OPS, read_tot.1 / OPS);
    let (da, db) = (decide_tot.0 / OPS, decide_tot.1 / OPS);
    let (aa, ab) = (apply_tot.0 / OPS, apply_tot.1 / OPS);
    let (ta, tb) = (
        (read_tot.0 + decide_tot.0 + apply_tot.0) / OPS,
        (read_tot.1 + decide_tot.1 + apply_tot.1) / OPS,
    );
    eprintln!("SINGLE_ROW_COMMIT_BREAKDOWN (per op over {OPS} ops):");
    eprintln!("  read+prefetch: {ra:6} allocs, {rb:7} B");
    eprintln!("  decide:        {da:6} allocs, {db:7} B");
    eprintln!("  apply:         {aa:6} allocs, {ab:7} B");
    eprintln!("  TOTAL:         {ta:6} allocs, {tb:7} B");

    assert!(ra <= 45 && rb <= 8 * 1024, "read+prefetch regressed: {ra} allocs, {rb} B");
    assert!(da <= 1_400 && db <= 128 * 1024, "decide regressed: {da} allocs, {db} B");
    assert!(aa <= 1_680 && ab <= 156 * 1024, "apply regressed: {aa} allocs, {ab} B");
    assert!(ta <= 3_100 && tb <= 288 * 1024, "total commit regressed: {ta} allocs, {tb} B");
}
