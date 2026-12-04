rtdb_testkit::writer_cell_fixture!(
    rtdb_testkit::log_cell::LogCell,
    crate::OrderedAdapterErasure,
    || crate::ByReachability
);
