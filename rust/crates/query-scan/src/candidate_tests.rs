use super::PageRange;

#[test]
fn path_and_scan_need_the_same_candidate_at_a_closed_endpoint() {
    use std::collections::BTreeSet;
    use rtdb_plan::{CandidateIids, IidScope};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::id::Iid;
    let memory = MemoryBudget::new(4096);
    let id = |n| Iid([n; 16]);
    let ids = [id(1), id(9)];
    let set = BTreeSet::from(ids);
    let arrow = CandidateIids::from_set(set.clone(), &memory).unwrap();
    let path = PageRange { lower: id(1), upper: id(8) };
    for scope in [IidScope::Set(&set), IidScope::Sorted(&arrow)] {
        let clipped = path.confined(Some((id(2), id(9))));
        assert!(scope.intersects(path.lower, path.upper));
        assert!(!scope.intersects(clipped.lower, clipped.upper));
        let edge = path.confined(Some((id(0), id(1))));
        assert!(scope.intersects(edge.lower, edge.upper));
        assert!(scope.intersects(id(8), id(1)));
        let gap = path.confined(Some((id(9), id(9))));
        assert!(gap.lower > gap.upper);
    }
}
