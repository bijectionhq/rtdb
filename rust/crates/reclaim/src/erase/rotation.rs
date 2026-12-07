pub fn retirement_deadline(deadline: rtdb_budget::kernel::EraseBy) -> Option<rtdb_value::timestamp::Timestamp> {
    use {rtdb_budget::kernel::EraseBy, rtdb_value::timestamp::Timestamp};

    match deadline {
        EraseBy::Passed => Some(Timestamp::MIN),
        EraseBy::Due(deadline) => Some(deadline),
        EraseBy::Unknown => None,
    }
}
