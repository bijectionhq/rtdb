//! The claims of a job's uploads, held for as long as the job runs.
//!
//! An upload claim ends 15 minutes after it was given, and the writer publishes nothing with less than 5 minutes of it left.
//! So while a job runs its writer is asked for a later end every [`RENEW_EVERY`]. The builder gives each of its uploads a
//! claim with that end and says so. The writer then checks by keeper time that the former end still had its margin, and
//! from then on the job is published under the new end.
//!
//! Nothing revives an end that passed: a renewal that is confirmed too late stops the job. The writer gives no later end
//! once an erase was committed after the job was planned, because such a job is not published. Its build stops then, and
//! its claims end by themselves, at most 15 minutes after the last renewal, as those of a lost worker do. They are not
//! removed at once: an upload whose answer is still open would land without a claim.

#[path = "renewal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod renewal_step;
use rtdb_value::error::public;
use renewal_step as step;

use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use rtdb_unit_store::publication::lease::UploadLease;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

use super::{JobBuilder, JobReply, JobRequest, JobWriter};

/// How long after an end was asked for the next one is.
const RENEW_EVERY: Duration = Duration::from_secs(step::renewal_seconds());
/// How long after a failed or unanswered renewal the writer is asked again.
const ASK_AGAIN: Duration = Duration::from_secs(step::retry_seconds());
/// How long after an end was asked for a job can still be published under it.
const PUBLISHABLE: Duration = Duration::from_secs(step::publishable_seconds());

/// Passive: the end that a running job's uploads are held to. Its writer gives each later one.
pub struct Renewals<'w> {
    writer: Option<&'w dyn JobWriter>,
    monotonic: Arc<dyn Monotonic>,
    /// What the job was sent as, with the end that is confirmed.
    held: Option<JobRequest>,
    /// The ends that the writer gave since the confirmed one, and when each was asked for.
    given: Vec<(u64, Tick)>,
    next: Tick,
    /// When the confirmed end is too near.
    until: Tick,
}

impl<'w> Renewals<'w> {
    pub(super) fn of(writer: &'w dyn JobWriter, monotonic: Arc<dyn Monotonic>) -> Self { Self::new(Some(writer), monotonic) }

    /// For a job that is built under the end its request has, whoever publishes it.
    pub fn none(monotonic: Arc<dyn Monotonic>) -> Self { Self::new(None, monotonic) }

    fn new(writer: Option<&'w dyn JobWriter>, monotonic: Arc<dyn Monotonic>) -> Self {
        let now = monotonic.now();
        Self { writer, monotonic, held: None, given: Vec::new(), next: now, until: now }
    }

    /// `request` as its builder gets it now. It can have waited in its pass behind long jobs, or was with a worker that is
    /// gone, so its uploads get an end time of their own.
    pub(super) async fn begin(&mut self, request: &JobRequest) -> Result<JobRequest> {
        let mut request = request.clone();
        if let Some(writer) = self.writer {
            let asked = self.monotonic.now();
            let end = writer.upload_deadline().await?;
            request.root = request.root.with_upload_expires(end);
            self.given.clear();
            self.holds_from(asked);
        }
        self.held = Some(request.clone());
        Ok(request)
    }

    fn holds_from(&mut self, asked: Tick) {
        self.next = asked.saturating_add(RENEW_EVERY);
        self.until = asked.saturating_add(PUBLISHABLE);
    }

    /// Completes when the claims need a later end, and gives it. An error stops the job. Without a writer it never completes.
    pub(super) async fn due(&mut self) -> Result<u64> {
        let Some((writer, held)) = step::active(self.writer, self.held.as_ref()) else { return std::future::pending().await };
        loop {
            let asked = wait_to_ask(self.monotonic.as_ref(), self.next, self.until).await?;
            self.next = asked.saturating_add(ASK_AGAIN);
            if let Some(end) = later_end(writer, held).await? {
                self.given.push((end, asked));
                return Ok(end);
            }
        }
    }

    /// Every upload of the job so far has a claim that ends at `end` or later, and so has each one to come. The job is held
    /// to that end where the former one still had its margin after those claims were written.
    pub(super) async fn confirmed(&mut self, end: u64) -> Result<()> {
        let Some(asked) = self.asked_for(end) else { return Ok(()) };
        let (Some(writer), Some(held)) = (self.writer, &mut self.held) else { return Ok(()) };
        if !writer.uploads_held(held.root.upload_expires).await? { return Err(late()); }
        held.root = held.root.with_upload_expires(end);
        self.given.retain(|(given, _)| end < *given);
        self.holds_from(asked);
        Ok(())
    }

    /// When the writer was asked for `end`, where it gave that end since the confirmed one.
    fn asked_for(&self, end: u64) -> Option<Tick> {
        self.given.iter().find(|(given, _)| *given == end).map(|(_, asked)| *asked)
    }

    /// `request` under the end that its uploads are held to.
    pub(super) fn held(&self, request: &JobRequest) -> JobRequest { step::held_or(self.held.as_ref(), request).clone() }
}

/// The later end that the writer gives the uploads of `held`, or `None` where it is asked again. An error stops the job.
async fn later_end(writer: &dyn JobWriter, held: &JobRequest) -> Result<Option<u64>> {
    match writer.renew_uploads(&held.root, &held.ledger).await {
        Ok(end) => Ok(Some(end)),
        Err(error) if stops(&error) => Err(error),
        Err(error) => {
            tracing::warn!(job = ?held.job, code = error.code.name, "The claims of a job's uploads were not renewed; the writer is asked again");
            Ok(None)
        }
    }
}

async fn wait_to_ask(clock: &dyn Monotonic, next: Tick, until: Tick) -> Result<Tick> {
    clock.sleep_until(next).await;
    let asked = clock.now();
    if !step::in_time(until.saturating_duration_since(asked).as_nanos()) { return Err(late()); }
    Ok(asked)
}

fn stops(error: &Anomaly) -> bool {
    step::stops(error.code == crate::errors::JOB_LATE, error.has_detail(public::LEDGER_OVERTAKEN))
}

fn late() -> Anomaly {
    Anomaly::from_code(crate::errors::JOB_LATE, "The claims of a job's uploads were not renewed in time")
}

/// Builds `request` in this process and renews the claims of its uploads meanwhile.
pub(super) async fn build_held(
    builder: &dyn JobBuilder, request: &JobRequest, renewals: &mut Renewals<'_>, cancellation: &CancellationToken,
) -> Result<JobReply> {
    let request = renewals.begin(request).await?;
    let uploads = UploadLease::until(request.root.upload_expires);
    let token = cancellation.child_token();
    let build = builder.build_under(&request, &uploads, &token);
    tokio::pin!(build);
    loop {
        let renewal = async {
            let end = renewals.due().await?;
            match step::confirmable(end, renew(&uploads, end).await) {
                Some(confirmed) => renewals.confirmed(confirmed).await,
                None => Ok(()),
            }
        };
        let renewed = tokio::select! {
            biased;
            reply = &mut build => return reply,
            renewed = renewal => renewed,
        };
        if let Err(error) = renewed {
            token.cancel();
            let _ = build.await;
            return Err(error);
        }
    }
}

/// Whether every upload under `uploads` got its claim to `end`. The writer asks again after a failure.
pub(super) async fn renew(uploads: &UploadLease, end: u64) -> bool {
    uploads.renew(end).await
        .inspect_err(|error| tracing::warn!(code = %rtdb_value::error::Anomaly::from(error.clone()).code.name, "The claims of a job's uploads were not renewed; the writer asks again"))
        .is_ok()
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::{AtomicBool, Ordering}};

    use async_trait::async_trait;
    use rtdb_catalog::{Decision, PublishRecord};
    use rtdb_fold_core::erasure::LedgerMark;
    use {rtdb_storage_encoding::id::TableRef, rtdb_value::timestamp::Timestamp};

    use super::*;
    use crate::jobs::{ColdOffloadRecord, JobRoot, RetirementOwner};

    /// A writer whose keeper time is its clock, in seconds.
    struct Clocked {
        monotonic: Arc<dyn Monotonic>,
        origin: Tick,
        asked: Mutex<Vec<u64>>,
        erased: AtomicBool,
    }

    impl Clocked {
        fn new() -> Self {
            let monotonic = rtdb_effects::system::monotonic();
            let origin = monotonic.now();
            Self { monotonic, origin, asked: Mutex::default(), erased: AtomicBool::new(false) }
        }

        fn now(&self) -> u64 { 1 + self.monotonic.now().saturating_duration_since(self.origin).as_secs() }
    }

    #[async_trait]
    impl JobWriter for Clocked {
        async fn job_root(&self) -> Result<Option<JobRoot>> { unreachable!() }
        async fn upload_deadline(&self) -> Result<u64> { Ok(self.now() + 900) }
        async fn renew_uploads(&self, root: &JobRoot, _: &LedgerMark) -> Result<u64> {
            self.asked.lock().unwrap().push(root.upload_expires);
            if self.erased.load(Ordering::SeqCst) {
                return Err(rtdb_erase_ledger::erase_ledger::overtaken_refusal());
            }
            self.upload_deadline().await
        }
        async fn uploads_held(&self, end: u64) -> Result<bool> { Ok(self.now() + 300 < end) }
        async fn retirement_owners(&self) -> Result<Vec<RetirementOwner>> { unreachable!() }
        async fn publish_job(&self, _: &JobRoot, _: PublishRecord, _: LedgerMark) -> Result<Decision> { unreachable!() }
        async fn publish_cold_offload(&self, _: &JobRoot, _: ColdOffloadRecord, _: LedgerMark) -> Result<Decision> { unreachable!() }
        async fn maintain_routers(&self, _: &CancellationToken) -> Result<bool> { unreachable!() }
    }

    /// A build that takes this long, or until it is stopped.
    struct Takes(Duration);

    #[async_trait]
    impl JobBuilder for Takes {
        async fn build(&self, _: &JobRequest, cancellation: &CancellationToken) -> Result<Option<PublishRecord>> {
            tokio::select! {
                () = tokio::time::sleep(self.0) => Ok(None),
                () = cancellation.cancelled() => Err(crate::closed()),
            }
        }
    }

    fn request() -> JobRequest {
        JobRequest::cold_offload([1; 16], JobRoot::covering(9, 9, [2; 32], Timestamp::MIN, 1), LedgerMark::empty(), TableRef::new("public", "docs"))
    }

    /// Unrun.
    #[tokio::test(start_paused = true)]
    async fn a_job_of_an_hour_is_held_to_an_end_that_it_can_still_be_published_under() {
        let writer = Clocked::new();
        let mut renewals = Renewals::of(&writer, Arc::clone(&writer.monotonic));
        let reply = build_held(&Takes(Duration::from_secs(3600)), &request(), &mut renewals, &CancellationToken::new()).await;
        assert!(matches!(reply, Ok(JobReply::NotOffered)));
        let held = renewals.held(&request()).root.upload_expires;
        assert!(writer.uploads_held(held).await.unwrap(), "{held}");
        assert!(writer.asked.lock().unwrap().is_sorted(), "each renewal starts from the end before it");
    }

    /// Unrun.
    #[tokio::test(start_paused = true)]
    async fn a_job_stops_at_the_first_renewal_after_an_erase() {
        let writer = Clocked::new();
        writer.erased.store(true, Ordering::SeqCst);
        let mut renewals = Renewals::of(&writer, Arc::clone(&writer.monotonic));
        let stopped = build_held(&Takes(Duration::from_secs(3600)), &request(), &mut renewals, &CancellationToken::new()).await.unwrap_err();
        assert!(stopped.has_detail(public::LEDGER_OVERTAKEN));
        assert!(writer.now() < 600);
    }

    /// Unrun.
    #[tokio::test(start_paused = true)]
    async fn an_end_that_is_confirmed_too_late_is_not_revived() {
        let writer = Clocked::new();
        let mut renewals = Renewals::of(&writer, Arc::clone(&writer.monotonic));
        let first = renewals.begin(&request()).await.unwrap().root.upload_expires;
        let end = renewals.due().await.unwrap();
        tokio::time::advance(Duration::from_secs(400)).await;
        assert_eq!(renewals.confirmed(end).await.unwrap_err().code, crate::errors::JOB_LATE);
        assert_eq!(renewals.held(&request()).root.upload_expires, first);
    }

    /// Unrun.
    #[tokio::test(start_paused = true)]
    async fn a_worker_that_confirms_nothing_is_stopped_while_the_first_end_is_ahead() {
        let writer = Clocked::new();
        let mut renewals = Renewals::of(&writer, Arc::clone(&writer.monotonic));
        let first = renewals.begin(&request()).await.unwrap().root.upload_expires;
        let stopped = loop {
            if let Err(stopped) = renewals.due().await { break stopped; }
        };
        assert_eq!(stopped.code, crate::errors::JOB_LATE);
        assert!(writer.now() < first);
    }
}
