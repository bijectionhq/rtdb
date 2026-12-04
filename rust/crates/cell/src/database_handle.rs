use std::sync::Arc;

use rtdb_fold::HeadState;
use rtdb_types::{Anomaly, AnomalyCategory, AnomalyKind, Result};
use rtdb_writer::{MultiDatabase, Role, WritePipeline};
use tokio::sync::Mutex;

use crate::read_progress::AppliedProgress;

/// A local database's monitor. The log-confirmed head and write pipeline refer to the same placement.
pub struct DatabaseHandle {
    database: Arc<Mutex<MultiDatabase>>,
    writes: Arc<WritePipeline>,
}

impl DatabaseHandle {
    pub fn open(database: MultiDatabase) -> Self {
        let database = Arc::new(Mutex::new(database));
        let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
        Self { database, writes }
    }

    pub fn kernel(&self) -> &Arc<Mutex<MultiDatabase>> {
        &self.database
    }

    pub fn write_pipeline(&self) -> &Arc<WritePipeline> {
        &self.writes
    }

    /// The writer's log-confirmed head, or the database's uncapped replay head while following.
    pub async fn current_head(&self) -> Result<HeadState> {
        match self.writes.confirmed_head().await {
            Err(error) if error.is(AnomalyKind::NoWriter) => {
                let mut database = self.database.lock().await;
                let applied = database.head().cut();
                database.head_at(applied).await?;
                Ok(database.head())
            }
            reply => reply,
        }
    }

    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.writes.confirm_read().await.map(drop).map_err(not_held)
    }

    pub async fn linearizable_head(&self) -> Result<HeadState> {
        self.writes.confirmed_head().await.map_err(not_held)
    }

    pub async fn written_stream(&self) -> Option<u128> {
        let database = self.database.lock().await;
        matches!(database.role(), Role::Writer(_)).then(|| database.log_number())
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.database.lock().await.role() {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    pub async fn watch_applied(&self) -> AppliedProgress {
        let database = self.database.lock().await;
        AppliedProgress::watch(&database)
    }

    pub fn retained_log_bytes(&self) -> u64 {
        self.database.try_lock().ok().and_then(|database| database.retained_log_bytes()).unwrap_or_default()
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), Role::Writer(_))
    }
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(AnomalyKind::NoWriter) {
        Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

#[cfg(test)]
#[tokio::test]
async fn the_placed_handle_reports_the_writer_epoch_and_confirmed_basis() {
    let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| rtdb_types::Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let expected_stream = writer.log_number();
    let expected_epoch = match writer.role() {
        Role::Writer(epoch) => epoch.0,
        Role::Follower => panic!("test writer was opened as a follower"),
    };
    let handle = DatabaseHandle::open(writer);
    assert_eq!(handle.local_writer_epoch().await, Some(expected_epoch));
    assert_eq!(handle.written_stream().await, Some(expected_stream));
    assert_eq!(handle.linearizable_head().await.unwrap().cut().basis.database_id(), *id.as_bytes());
}
