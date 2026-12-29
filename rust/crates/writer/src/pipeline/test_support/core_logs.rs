//! Unit tests drive the writer core directly and can gate its log before seating it.

use std::sync::Arc;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{cell_logs::{AppendBarrier, CellLogs, OBSERVER}, gated::Gate, region::Region};
use crate::{DatabaseOpener, WriterCore};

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
        let worker = self.jobs();
        let cancellation = tokio_util::sync::CancellationToken::new();
        for _ in 0..32 {
            let Some(root) = writer.flush_read().job_root() else { return Ok(()) };
            let requests = worker.compaction_requests(db_id, root).await?;
            if requests.is_empty() { return Ok(()); }
            let mut applied = false;
            for request in requests {
                if let Some(built) = worker.build(&request, &cancellation).await?
                    && writer.flush_writer().accept_job(&request, JobReply::Built(built)).await? == Some(rtdb_catalog::Decision::Applied)
                {
                    applied = true;
                    break;
                }
            }
            if !applied { return Ok(()); }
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
        self.open_core(opener, db, grant, |database| {
            if let Some(gate) = held.gate { database.db_log.gate_appends(Arc::clone(gate)); }
            if let Some(region) = held.region { database.db_log.set_fence(region.fence()); }
        }).await
    }

    pub(super) async fn park_for_end(&self, db: Uuid, node: u8) -> Result<()> {
        self.writer(db, node).await?.seat_lifecycle().park_cold().await?;
        Ok(())
    }

    /// A reader of `db` that never appends: its root, and every committed record above it.
    pub async fn reader(&self, db: Uuid) -> Result<WriterCore> {
        self.opener(OBSERVER).opened_reader(db, crate::pipeline::seat::ReadHead::Latest).await
    }
}

#[tokio::test]
async fn append_barrier_holds_only_the_next_write_of_the_configured_opener() {
    let cell = super::Cell::new();
    let barrier = Arc::new(AppendBarrier::default());
    let opener = cell.logs.before_append(Some(Arc::clone(&barrier))).opener(1);
    barrier.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    cell.logs.opener(1).admit_write().await.unwrap();
    let mut write = std::pin::pin!(opener.admit_write());
    assert!(futures::poll!(&mut write).is_pending());
    barrier.entered.notified().await;
    barrier.release.notify_one();
    write.await.unwrap();
    opener.admit_write().await.unwrap();
}
