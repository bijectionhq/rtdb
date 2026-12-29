//! The one writer of the database in memory: its birth and its attachment to the node.

use std::{sync::Arc, time::Duration};

use parking_lot::Mutex;
use rtdb_database::{DatabaseHandle, attached::LocalAttachments};
use rtdb_history::attachment::{placement::AttachmentGeneration, access::AttachmentAccess};
use rtdb_fold_persisted::{durable_roots::{self, ColdImage}, meta::DEFAULT_HISTORY_WINDOW};
use rtdb_log::{MutationError, Writer};
use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};
use rtdb_session::node_runtime::Node;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{SeatGrant, WriterHandle};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::{dues::{Dues, Duty, NOW}, storage::{Storage, random}};

/// The pool that a cursor or a page token of this database names.
const POOL: &str = "local";

/// The time from a commit to the pass that compacts it, so that one pass serves many commits.
const PASS_AFTER: Duration = Duration::from_secs(30);
/// The least and the longest time between two looks at the writer.
const LOOK_AFTER: Duration = Duration::from_millis(100);
const LOOK_EVERY: Duration = Duration::from_secs(60);

/// The writer and the handle that reads and commits go through.
pub(super) struct Seated {
    pub(super) writer: Arc<WriterHandle>,
    handle: Arc<DatabaseHandle>,
    epoch: u64,
    feed_key: Vec<u8>,
    /// Ends when the database closes.
    pub(super) jobs: CancellationToken,
}

/// Passive: the seat that the duties work on.
#[derive(Default)]
pub(super) struct Held(Mutex<Option<Arc<Seated>>>);

impl Held {
    /// The seat, or a refusal before the birth and after the end.
    pub(super) fn seated(&self) -> Result<Arc<Seated>> { self.0.lock().clone().ok_or_else(rtdb_log::errors::no_writer) }

    fn hold(&self, seated: Arc<Seated>) { *self.0.lock() = Some(seated); }

    fn take(&self) -> Option<Arc<Seated>> { self.0.lock().take() }

    /// Ends the jobs of the seat and has its writer leave. No task of the database may run any more.
    pub(super) async fn close(&self) -> Result<()> {
        let Some(seated) = self.take() else { return Ok(()) };
        seated.handle.stop_tasks();
        seated.writer.shutdown().await
    }
}

/// Active: looks after the writer, and ends the database when the writer is lost, because nothing else could have taken it and
/// what it held is gone.
pub(super) struct SeatKeeper {
    node: Node,
    storage: Arc<Storage>,
    dues: Arc<Dues>,
    held: Arc<Held>,
    catalog: Arc<str>,
    progress: Arc<Notify>,
}

impl SeatKeeper {
    pub(super) fn new(node: Node, storage: Arc<Storage>, dues: Arc<Dues>, held: Arc<Held>, catalog: Arc<str>) -> Self {
        Self { node, storage, dues, held, catalog, progress: Arc::default() }
    }

    /// Creates the empty database, seats its writer and attaches it to the node.
    pub(super) async fn bear(&self) -> Result<()> {
        let seated = self.seat(self.born().await?).await?;
        self.held.hold(Arc::clone(&seated));
        self.attach(&seated).await
    }

    async fn born(&self) -> Result<Writer> {
        let entropy = self.storage.entropy.as_ref();
        let statement = BirthStatement::new(random(entropy)?).ok_or_else(|| rtdb_value::errors::entropy_failed())?;
        let root = ColdImage::empty(DEFAULT_HISTORY_WINDOW, statement.over(Audience::Open, AudienceSalt::new(random(entropy)?)))?;
        durable_roots::put_birth_root(self.storage.opener.store(), self.storage.database, &root, None).await?;
        let (log, database) = (&self.storage.log, DatabaseId::from(self.storage.database));
        log.birth(database, root.digest()).await.map_err(MutationError::anomaly)?;
        log.open_writer(database).await.map_err(MutationError::anomaly)
    }

    async fn seat(&self, hold: Writer) -> Result<Arc<Seated>> {
        let feed_key = rtdb_domain::feed_key::at_birth(&[], self.storage.database);
        let mut core = self.storage.opener.writer_core(self.storage.database).await?;
        let WriterEpoch(epoch) = core.seat_lifecycle().open_writer_with_grant(hold, SeatGrant::default()).await?.generation.epoch();
        let writer = Arc::new(WriterHandle::new(core));
        let (dues, progress) = (Arc::clone(&self.dues), Arc::clone(&self.progress));
        writer.on_local_progress(move || {
            dues.arm_by(Duty::Pass, dues.after(PASS_AFTER));
            progress.notify_one();
        });
        let handle = Arc::new(DatabaseHandle::open(Arc::clone(&writer)));
        let jobs = self.node.cancellation().child_token();
        handle.bind_jobs(jobs.clone());
        Ok(Arc::new(Seated { writer, handle, epoch, feed_key, jobs }))
    }

    async fn attach(&self, seated: &Seated) -> Result<()> {
        let permit = self.node.reserve_open()?.ok_or_else(|| {
            Anomaly::from_code(rtdb_session::errors::NODE_CLOSED, "The node has no room for the database in memory")
        })?;
        let generation = AttachmentGeneration { database: DatabaseId::from(self.storage.database), writer_epoch: seated.epoch };
        LocalAttachments::attach(
            &self.node, self.catalog.to_string(), Arc::clone(&seated.handle), generation, permit, AttachmentAccess::Open,
            POOL.to_owned(), seated.feed_key.clone(),
        ).await
    }

    /// Looks after the writer until `stop`. An error is the loss of the writer.
    pub(super) async fn run(&self, stop: &CancellationToken) -> Result<()> {
        let mut wait = Duration::ZERO;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return Ok(()),
                () = self.storage.monotonic.sleep(wait.min(LOOK_AFTER)) => {}
            }
            tokio::select! {
                biased;
                () = stop.cancelled() => return Ok(()),
                () = self.storage.monotonic.sleep(wait.saturating_sub(LOOK_AFTER)) => {}
                () = self.progress.notified() => {}
            }
            wait = self.look()?;
        }
    }

    /// One look at the writer. Answers when to look again.
    fn look(&self) -> Result<Duration> {
        let seated = self.held.seated()?;
        let status = seated.writer.status();
        if !status.occupancy.holds(seated.epoch) { return Err(status.failure.unwrap_or_else(rtdb_log::errors::no_writer)); }
        if status.compaction_backlog { self.dues.arm_by(Duty::Pass, NOW); }
        if let Some(next) = status.row_expiry_due && let Some(at) = status.expiry_invitation.owed(next, self.dues.now()) {
            self.dues.arm(Duty::RowExpiry, at);
            status.expiry_invitation.armed(at);
        }
        Ok(LOOK_EVERY)
    }
}
