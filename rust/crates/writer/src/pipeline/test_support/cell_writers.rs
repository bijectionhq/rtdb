//! Writer seats and fault injection for the pipeline unit tests.

use std::sync::Arc;

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{cell_logs::CellLogs, gated::Gate, region::Region};
use crate::{DatabaseOpener, pipeline::WriterCore};

/// What a test has the seat of a writer ask.
#[derive(Clone, Copy, Default)]
struct Held<'a> {
    gate: Option<&'a Arc<Gate>>,
    region: Option<&'a Arc<Region>>,
}

impl CellLogs {
    /// Builds in this process every compaction `writer`'s root of `db_id` offers, and has `writer` accept each one, as a
    /// writer's job loop does with no workers to dispatch to.
    pub async fn compact_all(&self, db_id: Uuid, writer: &mut WriterCore) -> Result<()> {
        use rtdb_maintenance::jobs::{JobBuilder, JobReply};
        let Some(root) = writer.flush_read().job_root() else { return Ok(()) };
        let worker = self.jobs();
        let cancellation = tokio_util::sync::CancellationToken::new();
        for request in worker.compaction_requests(db_id, root).await? {
            if let Some(built) = worker.build(&request, &cancellation).await? {
                writer.flush_writer().accept_job(&request, JobReply::Built(built)).await?;
            }
        }
        Ok(())
    }

    /// Node `node`'s writer of `db`: it wakes a database at rest, or takes it over from a writer that fell silent. The same
    /// node again is a restart of it.
    pub async fn writer(&self, db: Uuid, node: u8) -> Result<WriterCore> { self.open(self.opener(node), db, None, Held::default()).await }

    pub async fn writer_with_grant(&self, db: Uuid, node: u8, grant: crate::SeatGrant) -> Result<WriterCore> {
        self.open(self.opener(node), db, Some(grant), Held::default()).await
    }

    /// [`Self::writer`], whose appends answer when `gate` says so.
    pub(crate) async fn gated_writer(&self, db: Uuid, node: u8, gate: &Arc<Gate>) -> Result<WriterCore> {
        self.open(self.opener(node), db, None, Held { gate: Some(gate), region: None }).await
    }

    /// [`Self::writer`] in a cell whose region answers as `region` does.
    pub(crate) async fn regional_writer(&self, db: Uuid, node: u8, region: &Arc<Region>, gate: Option<&Arc<Gate>>) -> Result<WriterCore> {
        self.open(self.opener(node), db, None, Held { gate, region: Some(region) }).await
    }

    /// [`Self::writer`], opened by `opener`.
    pub async fn writer_of(&self, opener: DatabaseOpener, db: Uuid) -> Result<WriterCore> { self.open(opener, db, None, Held::default()).await }

    async fn open(
        &self, opener: DatabaseOpener, db: Uuid, grant: Option<crate::SeatGrant>, held: Held<'_>,
    ) -> Result<WriterCore> {
        let won = opener.log().open_writer(DatabaseId::from_uuid(db)).await.map_err(rtdb_log::MutationError::anomaly)?;
        let mut database = opener.writer_core(db).await?;
        if let Some(gate) = held.gate { database.db_log.gate_appends(Arc::clone(gate)); }
        if let Some(region) = held.region { database.db_log.set_fence(region.fence()); }
        match grant {
            Some(grant) => database.seat_lifecycle().open_writer_with_grant(won, grant).await?,
            None => database.seat_lifecycle().open_writer(won).await?,
        };
        Ok(database)
    }
}
