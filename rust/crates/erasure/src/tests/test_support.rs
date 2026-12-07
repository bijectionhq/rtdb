rtdb_testkit::writer_cell_fixture!(
    rtdb_testkit::log_cell::LogCell,
    || crate::ByReachability::without_retirement()
);
