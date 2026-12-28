use std::sync::{Arc, Barrier, atomic::{AtomicUsize, Ordering}};
use {rtdb_value::error::{BusyKind, Kind}, rtdb_budget::memory::MemoryBudget};

#[test]
fn shrinking_a_lease_releases_every_ancestor_without_changing_peaks() {
    let root = MemoryBudget::new(100);
    let child = root.scope();
    let leaf = child.scope();
    let mut reservation = leaf.reserve(80).unwrap();
    assert_eq!(Arc::get_mut(&mut reservation).unwrap().settle_to(101).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(reservation.bytes(), 80);
    for budget in [&root, &child, &leaf] {
        assert_eq!(budget.used_bytes(), 80);
        assert_eq!(budget.peak_bytes(), 80);
    }
    Arc::get_mut(&mut reservation).unwrap().settle_to(50).unwrap();
    assert_eq!(reservation.bytes(), 50);
    for budget in [&root, &child, &leaf] {
        assert_eq!(budget.used_bytes(), 50);
        assert_eq!(budget.peak_bytes(), 80);
    }
    let retained = Arc::clone(&reservation);
    assert!(Arc::get_mut(&mut reservation).is_none());
    drop(reservation);
    drop(leaf);
    assert_eq!(root.used_bytes(), 50);
    drop(retained);
    assert_eq!(root.used_bytes(), 0);
    assert_eq!(child.used_bytes(), 0);
}

#[test]
fn shrinking_to_zero_retains_the_budget_identity_until_the_lease_drops() {
    let root = MemoryBudget::new(20);
    let child = root.scope();
    let mut reservation = child.reserve(20).unwrap();
    Arc::get_mut(&mut reservation).unwrap().settle_to(0).unwrap();
    Arc::get_mut(&mut reservation).unwrap().settle_to(0).unwrap();
    assert!(Arc::ptr_eq(reservation.budget(), &child));
    assert_eq!(root.used_bytes(), 0);
    assert_eq!(child.used_bytes(), 0);
    assert_eq!(root.peak_bytes(), 20);
    let replacement = root.reserve(20).unwrap();
    drop(reservation);
    assert_eq!(root.used_bytes(), 20);
    drop(replacement);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn growing_a_lease_charges_only_its_delta_through_every_ancestor() {
    let root = MemoryBudget::new(100);
    let child = root.scope();
    let leaf = child.scope();
    let mut reservation = leaf.reserve(80).unwrap();
    Arc::get_mut(&mut reservation).unwrap().cover(100).unwrap();
    Arc::get_mut(&mut reservation).unwrap().cover(100).unwrap();
    assert_eq!(reservation.bytes(), 100);
    assert!(Arc::ptr_eq(reservation.budget(), &leaf));
    for budget in [&root, &child, &leaf] {
        assert_eq!(budget.used_bytes(), 100);
        assert_eq!(budget.peak_bytes(), 100);
    }
    let alias = Arc::clone(&reservation);
    assert!(Arc::get_mut(&mut reservation).is_none());
    drop(alias);
    Arc::get_mut(&mut reservation).unwrap().settle_to(0).unwrap();
    Arc::get_mut(&mut reservation).unwrap().cover(25).unwrap();
    for budget in [&root, &child, &leaf] {
        assert_eq!(budget.used_bytes(), 25);
        assert_eq!(budget.peak_bytes(), 100);
    }
    drop(reservation);
    for budget in [&root, &child, &leaf] { assert_eq!(budget.used_bytes(), 0); }
}

#[test]
fn denied_growth_preserves_lease_and_ancestor_counts_until_capacity_returns() {
    let root = MemoryBudget::new(100);
    let child = root.scope();
    let leaf = child.scope();
    let sibling = root.scope();
    let competing = sibling.reserve(60).unwrap();
    let mut reservation = leaf.reserve(30).unwrap();
    assert_eq!(Arc::get_mut(&mut reservation).unwrap().cover(41).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    Arc::get_mut(&mut reservation).unwrap().cover(29).unwrap();
    assert_eq!(reservation.bytes(), 30);
    assert_eq!(root.used_bytes(), 90);
    assert_eq!(sibling.used_bytes(), 60);
    for budget in [&child, &leaf] { assert_eq!(budget.used_bytes(), 30); }
    drop(competing);
    Arc::get_mut(&mut reservation).unwrap().cover(100).unwrap();
    drop(reservation);
    for budget in [&root, &child, &leaf, &sibling] { assert_eq!(budget.used_bytes(), 0); }
}

#[test]
fn a_middle_refusal_refunds_every_prior_counter_and_keeps_the_other_tenant() {
    use rtdb_budget::fair::FairMemoryPool;
    use rtdb_storage_encoding::coord::DatabaseId;

    let root = MemoryBudget::new(16);
    let pool = FairMemoryPool::new(Arc::clone(&root));
    let tenant = pool.tenant_budget(DatabaseId::from_log_number(1));
    let sibling = pool.tenant_budget(DatabaseId::from_log_number(2));
    let narrow = tenant.scope_with_limit(6);
    let leaf = narrow.scope();
    let competing = sibling.reserve(8).unwrap();
    let mut held = leaf.reserve(4).unwrap();
    assert!(Arc::get_mut(&mut held).unwrap().extend(3).is_err());
    assert_eq!(held.bytes(), 4);
    assert_eq!((root.used_bytes(), root.peak_bytes(), root.refused_count()), (12, 15, 0));
    assert_eq!((tenant.used_bytes(), tenant.peak_bytes(), tenant.refused_count()), (4, 7, 0));
    assert_eq!((narrow.used_bytes(), narrow.peak_bytes(), narrow.refused_count()), (4, 4, 1));
    assert_eq!((leaf.used_bytes(), leaf.peak_bytes(), leaf.refused_count()), (4, 4, 0));
    assert_eq!(sibling.used_bytes(), 8);
    let rest = tenant.reserve(4).unwrap();
    assert_eq!(root.used_bytes(), 16);
    drop((rest, held));
    assert_eq!((root.used_bytes(), tenant.used_bytes()), (8, 0));
    drop(competing);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn growing_a_lease_rejects_aggregate_overflow_without_releasing_its_original_bytes() {
    let root = MemoryBudget::new(usize::MAX);
    let child = root.scope();
    let mut reservation = child.reserve(usize::MAX - 8).unwrap();
    let competing = root.reserve(6).unwrap();
    assert_eq!(Arc::get_mut(&mut reservation).unwrap().cover(usize::MAX).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(reservation.bytes(), usize::MAX - 8);
    assert_eq!(root.used_bytes(), usize::MAX - 2);
    assert_eq!(child.used_bytes(), usize::MAX - 8);
    drop(competing);
    Arc::get_mut(&mut reservation).unwrap().cover(usize::MAX).unwrap();
    drop(reservation);
    assert_eq!(root.used_bytes(), 0);
    assert_eq!(child.used_bytes(), 0);
}

#[test]
fn competing_exclusive_lease_growth_cannot_overdraw_a_shared_ancestor() {
    let root = MemoryBudget::new(160);
    let start = Arc::new(std::sync::Barrier::new(8));
    let leases = (0..8).map(|_| root.scope().reserve(10).unwrap()).collect::<Vec<_>>();
    let workers = leases.into_iter().map(|mut lease| {
        let start = Arc::clone(&start);
        std::thread::spawn(move || {
            start.wait();
            let result = Arc::get_mut(&mut lease).unwrap().cover(30);
            (lease, result)
        })
    }).collect::<Vec<_>>();
    let results = workers.into_iter().map(|worker| worker.join().unwrap()).collect::<Vec<_>>();
    assert_eq!(results.iter().filter(|(_, result)| result.is_ok()).count(), 4);
    assert_eq!(root.used_bytes(), 160);
    assert_eq!(root.peak_bytes(), 160);
    for (lease, result) in &results {
        assert_eq!(lease.bytes(), if result.is_ok() { 30 } else { 10 });
        assert_eq!(lease.budget().used_bytes(), lease.bytes());
        if let Err(error) = result { assert_eq!(error.code.name, "rtdb/memory-budget-exceeded"); }
    }
    drop(results);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn reservation_control_count_follows_nested_and_sibling_owners_without_changing_them() {
    let root = MemoryBudget::new(1000);
    let child = root.scope();
    let leaf = child.scope();
    let sibling = root.scope();
    let reservation = leaf.reserve(13).unwrap();
    let retained = Arc::clone(&reservation);
    let references = [Arc::strong_count(&root), Arc::strong_count(&child), Arc::strong_count(&leaf), Arc::strong_count(&sibling)];
    assert_eq!(root.reservation_lease_count().unwrap(), 1);
    assert_eq!(child.reservation_lease_count().unwrap(), 2);
    assert_eq!(leaf.reservation_lease_count().unwrap(), 3);
    assert_eq!(sibling.reservation_lease_count().unwrap(), 2);
    assert_eq!(references, [Arc::strong_count(&root), Arc::strong_count(&child), Arc::strong_count(&leaf), Arc::strong_count(&sibling)]);
    for budget in [&root, &child, &leaf] { assert_eq!((budget.used_bytes(), budget.peak_bytes()), (13, 13)); }
    assert_eq!((sibling.used_bytes(), sibling.peak_bytes()), (0, 0));
    drop(reservation);
    assert_eq!(root.used_bytes(), 13);
    assert_eq!(retained.budget().reservation_lease_count().unwrap(), 3);
    drop(retained);
    assert_eq!(root.used_bytes(), 0);
    let empty = leaf.reserve(0).unwrap();
    assert_eq!(empty.budget().reservation_lease_count().unwrap(), 3);
    drop(empty);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn a_caller_control_allowance_is_admitted_with_payload_before_reservation_construction() {
    for limit in [199, 200] {
        let root = MemoryBudget::new(limit);
        let child = root.scope();
        let leaf = child.scope();
        let controls = leaf.reservation_lease_count().unwrap();
        let required = 8 + controls * 64;
        assert_eq!(required, 200);
        let reservation = leaf.reserve(required);
        if limit == 199 {
            assert_eq!(reservation.unwrap_err().code.name, "rtdb/memory-budget-exceeded");
            for budget in [&root, &child, &leaf] { assert_eq!(budget.used_bytes(), 0); }
        } else {
            let reservation = reservation.unwrap();
            for budget in [&root, &child, &leaf] { assert_eq!(budget.used_bytes(), required); }
            let retained = Arc::clone(&reservation);
            drop(reservation);
            assert_eq!(root.used_bytes(), required);
            drop(retained);
            for budget in [&root, &child, &leaf] { assert_eq!(budget.used_bytes(), 0); }
        }
    }
}


#[test]
fn a_split_charge_moves_only_to_its_own_budget_even_when_the_parent_is_full() {
    let root = MemoryBudget::new(100);
    let child = root.scope();
    let mut destination = child.reserve(23).unwrap();
    let mut source = child.reserve(77).unwrap();
    let mut foreign = root.reserve(0).unwrap();
    let owner = Arc::get_mut(&mut source).unwrap();
    assert_eq!(owner.split_off(78).unwrap_err().code.name, "rtdb/undersized-reservation");
    let mut part = owner.split_off(47).unwrap();
    let piece = Arc::get_mut(&mut part).unwrap();
    assert_eq!(Arc::get_mut(&mut foreign).unwrap().absorb(piece).unwrap_err().code.name, "rtdb/reservation-budget");
    assert_eq!((owner.bytes(), piece.bytes(), foreign.bytes()), (30, 47, 0));
    Arc::get_mut(&mut destination).unwrap().absorb(piece).unwrap();
    assert_eq!((owner.bytes(), piece.bytes(), destination.bytes()), (30, 0, 70));
    drop(part);
    assert_eq!((child.used_bytes(), root.used_bytes()), (100, 100));
    drop(source);
    assert_eq!((child.used_bytes(), root.used_bytes()), (70, 70));
    drop(destination);
    assert_eq!((child.used_bytes(), root.used_bytes()), (0, 0));
}

#[test]
fn dependent_storage_can_receive_a_charge_but_cannot_be_absorbed() {
    let root = MemoryBudget::new(256);
    let backing = root.reserve(19).unwrap();
    let mut dependent = root.reserve_with_backing(41, std::iter::once(backing)).unwrap();
    let mut independent = root.reserve(7).unwrap();
    let cost = 41 + std::mem::size_of::<Arc<rtdb_budget::memory::MemoryReservation>>();
    let source = Arc::get_mut(&mut dependent).unwrap();
    let other = Arc::get_mut(&mut independent).unwrap();
    assert_eq!(other.absorb(source).unwrap_err().code.name, "rtdb/reservation-backing");
    assert_eq!((source.bytes(), other.bytes(), source.backing().len()), (cost, 7, 1));
    source.absorb(other).unwrap();
    assert_eq!((source.bytes(), other.bytes(), source.backing().len()), (cost + 7, 0, 1));
    drop(independent);
    assert_eq!(root.used_bytes(), cost + 7 + 19);
    drop(dependent);
    assert_eq!(root.used_bytes(), 0);
}

#[test]
fn moving_a_charge_does_not_require_headroom() {
    let memory = rtdb_budget::memory::MemoryBudget::new(128);
    let mut destination = memory.reserve(80).unwrap();
    let mut source = memory.reserve(48).unwrap();
    std::sync::Arc::get_mut(&mut destination).unwrap().absorb(std::sync::Arc::get_mut(&mut source).unwrap()).unwrap();
    assert_eq!((destination.bytes(), source.bytes(), memory.used_bytes()), (128, 0, 128));
    drop(source);
    assert_eq!(memory.used_bytes(), 128);
    drop(destination);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn try_reserve_admits_what_fits_and_refuses_the_rest_without_retaining_anything() {
    let root = MemoryBudget::new(100);
    let child = root.scope_with_limit(60);
    let held = child.try_reserve(60).expect("the child's whole limit fits");
    assert_eq!((child.used_bytes(), root.used_bytes()), (60, 60));
    assert!(child.try_reserve(1).is_none(), "the child's own limit refuses");
    let sibling = root.scope();
    let other = sibling.try_reserve(40).expect("the rest of the root fits");
    assert!(sibling.try_reserve(1).is_none(), "the shared root refuses");
    assert!(root.try_reserve(usize::MAX).is_none(), "an overflowing size is refused");
    assert_eq!((child.used_bytes(), sibling.used_bytes(), root.used_bytes()), (60, 40, 100));
    drop((held, other));
    assert_eq!(root.used_bytes(), 0);
    assert_eq!(root.try_reserve(100).expect("released bytes fit again").bytes(), 100);
}

#[test]
fn every_refusal_by_a_budget_is_resource_exhaustion() {
    let root = MemoryBudget::new(100);
    let leaf = root.scope_with_limit(50).scope();
    let mut reservation = leaf.reserve(10).unwrap();
    let refused_growth = Arc::get_mut(&mut reservation).unwrap().cover(51).unwrap_err();
    drop(reservation);
    for error in [leaf.reserve(51).unwrap_err(), root.reserve(usize::MAX).unwrap_err(), refused_growth] {
        assert!(error.is(&Kind::Busy(BusyKind::ResourceExhausted)), "{error}");
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    }
    assert_eq!(root.used_bytes(), 0);
    let settled = Arc::get_mut(&mut root.reserve(10).unwrap()).unwrap().settle_to(101).unwrap_err();
    assert!(settled.is(&Kind::Busy(BusyKind::ResourceExhausted)));
}

#[test]
fn idle_children_report_nothing_used_and_hold_nothing_back() {
    let limit = 64 << 10;
    let root = MemoryBudget::new(limit);
    let child = root.scope();
    let workers = (0..8).map(|_| {
        let child = Arc::clone(&child);
        std::thread::spawn(move || drop(child.reserve(100).unwrap()))
    }).collect::<Vec<_>>();
    for worker in workers { worker.join().unwrap(); }
    assert_eq!((child.used_bytes(), root.used_bytes()), (0, 0));
    assert!(child.peak_bytes() <= 800 && root.peak_bytes() <= 800, "peaks count only what was retained");
    assert_eq!(root.available_bytes(), limit);
    assert_eq!(child.available_bytes(), limit);
    let whole = root.reserve(limit).unwrap();
    assert!(child.try_reserve(1).is_none());
    drop(whole);
}

#[test]
fn concurrent_reservations_through_a_shared_child_never_exceed_the_limit_and_leak_nothing() {
    let limit = 256 << 10;
    let root = MemoryBudget::new(limit);
    let child = root.scope();
    let live = Arc::new(AtomicUsize::new(0));
    let threads = 16;
    let start = Arc::new(Barrier::new(threads));
    let workers = (0..threads).map(|thread| {
        let (child, live, start) = (Arc::clone(&child), Arc::clone(&live), Arc::clone(&start));
        std::thread::spawn(move || {
            let scope = child.scope();
            let mut held = Vec::new();
            start.wait();
            for step in 0..20_000usize {
                let bytes = 1 + (step * 7919 + thread * 104_729) % 12_000;
                if let Some(reservation) = scope.try_reserve(bytes) {
                    let total = live.fetch_add(bytes, Ordering::SeqCst) + bytes;
                    assert!(total <= limit, "{total} retained bytes exceed the {limit} byte limit");
                    held.push(reservation);
                }
                if held.len() > 8 || step % 3 == 0 {
                    if let Some(reservation) = held.pop() {
                        live.fetch_sub(reservation.bytes(), Ordering::SeqCst);
                        drop(reservation);
                    }
                }
            }
            for reservation in held.drain(..) { live.fetch_sub(reservation.bytes(), Ordering::SeqCst); }
            assert_eq!(scope.used_bytes(), 0);
        })
    }).collect::<Vec<_>>();
    for worker in workers { worker.join().unwrap(); }
    assert_eq!((live.load(Ordering::SeqCst), child.used_bytes(), root.used_bytes()), (0, 0, 0));
    assert!(root.peak_bytes() <= limit);
}

#[test]
fn a_root_counts_each_reservation_its_limit_refuses() {
    let root = MemoryBudget::new(100);
    let held = root.reserve(60).unwrap();
    assert_eq!(root.refused_count(), 0);
    assert!(root.reserve(41).is_err());
    assert!(root.try_reserve(41).is_none());
    assert!(root.reserve(usize::MAX).is_err());
    assert_eq!(root.refused_count(), 3);
    let _fits = root.reserve(40).unwrap();
    assert_eq!(root.refused_count(), 3);
    drop(held);
}

#[test]
fn a_child_refusal_is_counted_on_the_budget_whose_limit_refused() {
    let root = MemoryBudget::new(100);
    let child = root.scope_with_limit(50);
    assert!(child.reserve(51).is_err());
    assert_eq!((child.refused_count(), root.refused_count()), (1, 0));
    let outside = root.reserve(80).unwrap();
    assert!(child.reserve(30).is_err());
    assert_eq!((child.refused_count(), root.refused_count()), (1, 1));
    drop(outside);
    let mut lease = Arc::into_inner(child.reserve(10).unwrap()).unwrap();
    assert!(lease.cover(60).is_err());
    assert_eq!((child.refused_count(), root.refused_count()), (2, 1));
}

#[test]
fn a_prepaid_budget_counts_its_own_refusals_and_its_funding_refusals_apart() {
    let root = MemoryBudget::new(100);
    assert!(root.prepay(101).is_err());
    assert_eq!(root.refused_count(), 1);
    let prepaid = root.prepay(40).unwrap();
    assert!(prepaid.reserve(41).is_err());
    assert_eq!((prepaid.refused_count(), root.refused_count()), (1, 1));

    let reclaimable = root.prepay_reclaimable(40).unwrap();
    let _live = reclaimable.reserve(10).unwrap();
    reclaimable.settle_prepaid();
    assert!(reclaimable.reserve(31).is_err());
    assert_eq!((reclaimable.refused_count(), root.refused_count()), (1, 1));
    let _outside = root.reserve(50).unwrap();
    assert!(reclaimable.reserve(1).is_err());
    assert_eq!((reclaimable.refused_count(), root.refused_count()), (1, 2));
}
