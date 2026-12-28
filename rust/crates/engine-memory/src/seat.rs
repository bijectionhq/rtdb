//! The one writer of the database in memory: its birth, its attachment to the node, and its rolls onto new segments.

use std::{sync::Arc, time::Duration};

use logkeeper_proto::Sealed;
use parking_lot::Mutex;
use rtdb_database::{DatabaseHandle, attached::LocalAttachments};
use rtdb_history::attachment::{placement::AttachmentGeneration, access::AttachmentAccess};
use rtdb_fold_persisted::{durable_roots::{self, ColdImage}, meta::DEFAULT_HISTORY_WINDOW};
use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement};
use rtdb_session::node_runtime::Node;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer::{Role, Roll, SeatGrant, WriterHandle, recovery::{ResealRefused, Won}};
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
const LOOK_AGAIN: Duration = Duration::from_secs(1);

/// The writer and the handle that reads and commits go through, for one segment of the log.
pub(super) struct Seated {
    pub(super) writer: Arc<WriterHandle>,
    handle: Arc<DatabaseHandle>,
    epoch: u64,
    feed_key: Vec<u8>,
    /// Ends when a roll takes the writer away or the database closes.
    pub(super) jobs: CancellationToken,
}

/// Passive: the seat that the duties work on, which a roll replaces.
#[derive(Default)]
pub(super) struct Held(Mutex<Option<Arc<Seated>>>);

impl Held {
    /// The seat, or a refusal while a roll replaces it.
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

/// Active: looks after the writer. It rolls the log segment before that is full or too old, and ends the database when the
/// writer is lost, because nothing else could have taken it and what it held is gone.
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

    async fn born(&self) -> Result<Won> {
        let entropy = self.storage.entropy.as_ref();
        let statement = BirthStatement::new(random(entropy)?).ok_or_else(|| rtdb_value::errors::entropy_failed())?;
        let cold = ColdImage::empty(DEFAULT_HISTORY_WINDOW, statement.over(Audience::Open, AudienceSalt::new(random(entropy)?)))?;
        durable_roots::put_birth_root(self.storage.opener.store(), self.storage.database, &cold, None).await?;
        let log = self.storage.pool.database(self.storage.database);
        let born = log.create(cold.root.clone()).await.map_err(rtdb_log::write_error)?;
        let root = self.storage.opener.parent_roots().image_of_head(&log.db, &born).await?.ok_or_else(rtdb_log::errors::no_writer)?;
        match log.seal_hot_at(born.version).await.map_err(rtdb_log::write_error)? {
            Sealed::Hot { head, writer } => Ok(Won { version: head.version, log, writer, root, tail: Vec::new() }),
            Sealed::Settled(_) => Err(rtdb_log::errors::no_writer()),
        }
    }

    async fn seat(&self, won: Won) -> Result<Arc<Seated>> {
        let feed_key = rtdb_domain::feed_key::at_birth(&[], self.storage.database);
        let writer = Arc::new(self.storage.opener.writer_database(self.storage.database).await?);
        writer.open_writer_with_grant(won, SeatGrant::default()).await?;
        let Role::Writer(WriterEpoch(epoch)) = writer.status().role else { return Err(rtdb_log::errors::no_writer()) };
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
            // A roll that began is finished also when `stop` comes, so that its writer can leave in order.
            wait = self.look().await?;
        }
    }

    /// One look at the writer. Answers when to look again.
    async fn look(&self) -> Result<Duration> {
        let seated = self.held.seated()?;
        let status = seated.writer.status();
        if !status.occupancy.holds(seated.epoch) { return Err(status.failure.unwrap_or_else(rtdb_log::errors::no_writer)); }
        if status.compaction_backlog { self.dues.arm_by(Duty::Pass, NOW); }
        if let Some(next) = status.row_expiry_due && let Some(at) = status.expiry_invitation.owed(next, self.dues.now()) {
            self.dues.arm(Duty::RowExpiry, at);
            status.expiry_invitation.armed(at);
        }
        if status.needs_reseal && !self.roll(&seated).await? { return Ok(LOOK_AGAIN); }
        let now = self.storage.monotonic.now().into_std();
        let roll = self.held.seated()?.writer.status().roll_due.map(|due| due.into_std().saturating_duration_since(now));
        Ok(roll.map_or(LOOK_EVERY, |roll| roll.clamp(LOOK_AFTER, LOOK_EVERY)))
    }

    /// Rolls the writer onto a new segment. False where the roll failed and the writer still holds its segment.
    async fn roll(&self, seated: &Arc<Seated>) -> Result<bool> {
        match seated.writer.roll().await {
            Ok(Roll::InPlace(_)) => { publish(&seated.writer).await; Ok(true) }
            Ok(Roll::NotDue | Roll::Resumed(_)) => Ok(true),
            Ok(Roll::Lost) => Err(rtdb_log::errors::no_writer()),
            Ok(Roll::Fenced) => self.reseat(seated).await.map(|()| true),
            Err(error) if seated.writer.status().occupancy.releases(seated.epoch) => Err(error),
            Err(error) => {
                tracing::warn!(code = %error.code.name, "The writer of the database in memory did not roll its segment; it is retried");
                Ok(false)
            }
        }
    }

    /// Opens a new writer on what the fenced one held, in the same epoch. Requests wait meanwhile.
    async fn reseat(&self, fenced: &Arc<Seated>) -> Result<()> {
        let _requests_wait = LocalAttachments::reopen(&self.node, &self.catalog);
        self.held.take();
        fenced.handle.stop_tasks();
        let withdrawn = fenced.writer.withdraw().await?.ok_or_else(rtdb_log::errors::no_writer)?;
        let buffers = self.storage.opener.buffers();
        let store = buffers.object_store();
        let won = match withdrawn.reseal(store.as_ref()).await {
            Ok(won) => won,
            // Nothing was fenced, so the writer opens on its own segment again.
            Err(ResealRefused { withdrawn: Some(kept), .. }) => {
                let head = kept.writer.installed_head().clone();
                Won::failover(kept.log, kept.writer, store.as_ref(), head).await?
            }
            Err(ResealRefused { anomaly, withdrawn: None }) => return Err(anomaly),
        };
        let seated = self.seat(won).await?;
        self.held.hold(Arc::clone(&seated));
        if seated.epoch != fenced.epoch { return Err(rtdb_log::errors::no_writer()); }
        LocalAttachments::detach(&self.node, self.catalog.to_string()).await?;
        self.attach(&seated).await?;
        publish(&seated.writer).await;
        Ok(())
    }
}

/// Publishes what the rolled segment holds, which lets the keepers drop it.
async fn publish(writer: &WriterHandle) {
    if let Err(error) = writer.flush().await {
        tracing::warn!(code = %error.code.name, "The writer did not publish after its roll; its own flush does it later");
    }
}
