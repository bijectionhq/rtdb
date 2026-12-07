struct TestParkedFloor(rtdb_writer::DomainStorage);

#[async_trait::async_trait]
impl crate::ParkedFloorReader for TestParkedFloor {
    async fn retention_floor(
        &self,
        log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        witnessed: rtdb_value::timestamp::Timestamp,
    ) -> rtdb_value::error::Result<rtdb_log::restorable_floor::RestorableFloor> {
        let database = self.0.reader_at_head(log.clone(), head.clone(), self.0.store().as_ref(), None).await?;
        database.retention_floor(Some(witnessed)).await
    }

    async fn retains_terminal_root(&self, database: uuid::Uuid, through: u64) -> rtdb_value::error::Result<bool> {
        self.0.retains_terminal_root(database, through).await
    }
}

pub(crate) fn erasure_storage(storage: &rtdb_writer::DomainStorage) -> crate::ErasureStorage {
    let options = storage.options();
    crate::ErasureStorage::new(
        storage.domain(),
        std::sync::Arc::clone(storage.store()),
        std::sync::Arc::clone(storage.keys()),
        crate::ErasureOptions {
            cache_bytes: options.cache_bytes,
            memory: std::sync::Arc::clone(&options.memory),
            buffer_bytes: options.buffer_bytes,
            monotonic: std::sync::Arc::clone(&options.monotonic),
            wall: std::sync::Arc::clone(&options.wall),
            disposal_pace: options.disposal_pace,
            lineage_secrets: std::sync::Arc::clone(&options.lineage_secrets),
            erase_ledger_bytes: options.erase_ledger_bytes,
            erase_audit_pages: options.erase_audit_pages,
        },
        storage.families().clone(),
        storage.units().clone(),
        storage.reclaim_registers().clone(),
        std::sync::Arc::clone(storage.incidents()),
        std::sync::Arc::new(TestParkedFloor(storage.clone())),
    )
}

struct TestCollection(crate::ByReachability);

#[async_trait::async_trait]
impl rtdb_writer::Collection for TestCollection {
    async fn dispose(
        &self,
        storage: &rtdb_writer::DomainStorage,
        pool: &rtdb_log::PoolLog,
        ended: rtdb_store::directory::log_ended::LogEnded,
    ) -> rtdb_value::error::Result<rtdb_writer::domain::DisposalStep> {
        let erasure = erasure_storage(storage);
        Ok(match self.0.dispose(&erasure, pool, ended).await? {
            crate::DisposalStep::Gone => rtdb_writer::domain::DisposalStep::Gone,
            crate::DisposalStep::Deferred => rtdb_writer::domain::DisposalStep::Deferred,
            crate::DisposalStep::Remaining { until } => rtdb_writer::domain::DisposalStep::Remaining { until },
        })
    }

    async fn collect_parked(&self, storage: &rtdb_writer::DomainStorage, pool: &rtdb_log::PoolLog, db: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect_parked(&erasure, pool, db).await
    }

    async fn close_fork_edge(&self, storage: &rtdb_writer::DomainStorage, parent: &rtdb_log::DatabaseLog, child: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.close_fork_edge(&erasure, parent, child).await
    }

    async fn audit(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.audit(&erasure, time, db).await
    }

    async fn page_unfinished_drop(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid, deadline: Option<rtdb_value::timestamp::Timestamp>) {
        let erasure = erasure_storage(storage);
        self.0.page_unfinished_drop(&erasure, time, db, deadline).await;
    }

    async fn page_unread_suspension(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, db: uuid::Uuid, end: u64, erase_by: rtdb_value::timestamp::Timestamp) {
        let erasure = erasure_storage(storage);
        self.0.page_unread_suspension(&erasure, time, db, end, erase_by).await;
    }

    async fn collect(
        &self,
        storage: &rtdb_writer::DomainStorage,
        log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
    ) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.collect(&erasure, log, head).await
    }

    async fn run_erasures(&self, storage: &rtdb_writer::DomainStorage, time: &rtdb_log::KeeperTime, issuer: uuid::Uuid) -> rtdb_value::error::Result<()> {
        let erasure = erasure_storage(storage);
        self.0.run_erasures(&erasure, time, issuer).await
    }

    fn followed_successors(
        &self,
        store: std::sync::Arc<dyn rtdb_unit_store::ObjectStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
    ) -> std::sync::Arc<dyn rtdb_fold_persisted::catalog::roots::FollowedSuccessors> {
        self.0.followed_successors(store, units, database)
    }

    fn successors_through(
        &self,
        store: std::sync::Arc<dyn rtdb_unit_store::ObjectStore>,
        units: rtdb_unit_store::unit_store::UnitStore,
        database: uuid::Uuid,
        chain: &[uuid::Uuid],
    ) -> std::sync::Arc<dyn rtdb_fold_persisted::catalog::Successors> {
        self.0.successors_through(store, units, database, chain)
    }
}

rtdb_testkit::writer_cell_fixture!(
    rtdb_testkit::log_cell::LogCell,
    || TestCollection(crate::ByReachability::without_retirement())
);
