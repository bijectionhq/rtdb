use std::sync::Arc;

use rtdb_budget::{
    allocation::AllocationScope,
    credit::{DEFAULT_CREDIT_CHUNK_BYTES, FundedVec, try_push},
    memory::MemoryBudget,
};

#[test]
fn scope_retains_ancestor_charges_and_rejects_growth_without_leaking() {
    let parent = MemoryBudget::new(8192);
    let child = parent.scope();
    {
        let scope = AllocationScope::new(&child).unwrap();
        assert_eq!(child.used_bytes(), 0);
        scope.reserve(512).unwrap();
        let retained = child.used_bytes();
        assert_eq!(retained, 512);
        assert_eq!(parent.used_bytes(), retained);
        assert_eq!(scope.reserve(8192).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
        assert_eq!(scope.reserve(usize::MAX).unwrap_err().code.name, "rtdb.expr/allocation-size");
        assert_eq!(child.used_bytes(), retained);
        assert_eq!(parent.used_bytes(), retained);
    }
    assert_eq!(child.used_bytes(), 0);
    assert_eq!(parent.used_bytes(), 0);
}

#[test]
fn child_ceiling_checks_local_and_ancestor_capacity() {
    let parent = MemoryBudget::new(8192);
    let child = parent.scope_with_limit(512);
    let inherited = parent.reserve(8000).unwrap();
    assert_eq!(child.limit_bytes(), 512);
    assert_eq!(child.reserve(193).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(child.used_bytes(), 0);
    drop(inherited);
    let retained = child.reserve(512).unwrap();
    assert_eq!(child.reserve(1).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(parent.used_bytes(), 512);
    drop(child);
    assert_eq!(parent.used_bytes(), 512);
    drop(retained);
    assert_eq!(parent.used_bytes(), 0);
    assert_eq!(parent.scope_with_limit(usize::MAX).limit_bytes(), 8192);
}

#[test]
fn shared_scope_releases_only_after_its_last_caller_drops() {
    let memory = MemoryBudget::new(128 * 1024);
    let scope = Arc::new(AllocationScope::new(&memory).unwrap());
    let held = Arc::clone(&scope);
    std::thread::scope(|threads| {
        for _ in 0..8 {
            let scope = Arc::clone(&scope);
            threads.spawn(move || scope.reserve(32).unwrap());
        }
    });
    let retained = memory.used_bytes();
    assert!(retained >= 256);
    assert!(retained - 256 < DEFAULT_CREDIT_CHUNK_BYTES);
    assert!(retained <= memory.limit_bytes());
    drop(scope);
    assert_eq!(memory.used_bytes(), retained);
    drop(held);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn scope_construction_charges_nothing_until_allocation() {
    let parent = MemoryBudget::new(0);
    let child = parent.scope();
    let scope = AllocationScope::new(&child).unwrap();
    assert_eq!(parent.used_bytes(), 0);
    assert_eq!(child.used_bytes(), 0);
    assert_eq!(scope.reserve(1).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(parent.used_bytes(), 0);
}

#[test]
fn scratch_scope_charges_on_demand_and_releases_before_its_parent() {
    let memory = MemoryBudget::new(8192);
    let parent = AllocationScope::with_chunk(&memory, 0);
    parent.reserve(123).unwrap();
    let parent_bytes = memory.used_bytes();
    assert_eq!(parent_bytes, 123);
    let block = memory.reserve(memory.limit_bytes() - parent_bytes).unwrap();
    let scratch = parent.scratch();
    assert_eq!(memory.used_bytes(), memory.limit_bytes());
    assert!(matches!(scratch.reserve(1), Err(error) if error.code.name == "rtdb/memory-budget-exceeded"));
    drop(block);
    scratch.reserve(1).unwrap();
    assert_eq!(memory.used_bytes(), parent_bytes + 1);
    drop(scratch);
    assert_eq!(memory.used_bytes(), parent_bytes);
    drop(parent);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn scope_reset_releases_direct_charges_and_keeps_live_allocator_charges() {
    let memory = MemoryBudget::new(128 * 1024);
    let scope = AllocationScope::with_chunk(&memory, 4096);
    scope.reserve(300).unwrap();
    let mut vec: FundedVec<u64> = FundedVec::new_in(scope.allocator());
    for i in 0..16u64 {
        try_push(&mut vec, i).unwrap();
    }
    let vec_bytes = vec.capacity() * std::mem::size_of::<u64>();
    scope.reset().unwrap();
    assert_eq!(memory.used_bytes(), vec_bytes);
    drop(vec);
    drop(scope);
    assert_eq!(memory.used_bytes(), 0);
}
