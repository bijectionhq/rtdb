use {
    crate::erase::settlement::Erasure,
    rtdb_budget::kernel::EraseBy,
    rtdb_value::{coord::Cut as Basis, timestamp::Timestamp},
};

pub fn settle_pending(
    erasure: Option<Erasure>,
    basis: Basis,
    pending: Option<Basis>,
    deadline_at: impl FnMut(u64) -> EraseBy,
) -> Option<Erasure> {
    if erasure == Some(Erasure::Pending) && pending != Some(basis) {
        let unreadable_by = super::arm::receipt_positions(basis.position())
            .into_iter()
            .map(deadline_at)
            .find_map(open_deadline)
            .unwrap_or(Timestamp::MIN);
        Some(Erasure::Armed { unreadable_by })
    } else {
        erasure
    }
}

pub fn open_deadline(deadline: EraseBy) -> Option<Timestamp> {
    match deadline {
        EraseBy::Due(deadline) => Some(deadline),
        EraseBy::Passed | EraseBy::Unknown => None,
    }
}

pub fn armed_deadline(erasure: Option<Erasure>) -> Option<Timestamp> {
    match erasure {
        Some(Erasure::Armed { unreadable_by }) => Some(unreadable_by),
        Some(Erasure::Pending) | None => None,
    }
}
