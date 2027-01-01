//! The uploads of a writer that no published root covers yet.
//!
//! A log can lose its tail while a writer still leads it, long before somebody declares the loss. Until then an upload
//! that ended can be the only copy of commits that a legal hold covers. So the fence of its writer epoch frees it only once a
//! published root holds everything that it can hold. The keepers are not asked: a quorum that answers now can be lost before
//! the deletion.
//!
//! The end of its lease alone frees nothing. A paused writer can still send a record that names the upload, and only the seal
//! of a successor or of a park refuses that record ([`WriterFence`]). So an upload of the seated writer stays while it writes.
//!
//! The next root that is published ends the wait, or the end of the database, which releases every claim. A database that
//! nobody writes to or opens keeps the upload, and after [`UNROOTED_MARGIN`] each pass tells the operator. An erase that is owed
//! doesn't wait for somebody: its follow-up opens the writer, also of a suspended database, and the root of its park covers the
//! upload.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unrooted_uploads_w50_step;

use super::*;
use rtdb_reclaim::{WriterFence, kernel_step::{RootReach, TenuresEnded, UploadContent, UploadStep, upload_covered_step}};
use rtdb_domain::lapse::{WitnessedLower, lapsed};
use rtdb_gc::unrooted_step;

/// How long an upload may wait for a root after its lease before a pass tells of it, and how often a pass looks again.
const UNROOTED_MARGIN: Duration = Duration::from_secs(24 * 60 * 60);

/// What the newest published root covers. A part that was not read, or could not be, covers nothing.
#[derive(Clone, Copy, Debug)]
pub(super) struct RootCover {
    registered_epoch: u64,
    newest: Option<RootReach>,
    ended: Option<TenuresEnded>,
    fence: Option<WriterFence>,
}

impl RootCover {
    fn first_expiry(&self, claims: &[Claim], lower: WitnessedLower) -> Option<Timestamp> {
        claims.iter().filter_map(|claim| self.waits(claim, Some(lower))).min()
    }

    fn has_waiting_claim(&self, tags: &ClaimsAfter) -> bool {
        tags.values().flatten().any(|claim| self.waits(claim, tags.lower()).is_some())
    }

    /// Whether the newest published root holds everything that the upload of `claim` can hold. No other claim asks for that.
    pub(super) fn reaches(&self, claim: &Claim) -> bool {
        let Claimant::WriterEpoch { epoch, projected, expires } = claim.claimant else { return true };
        let content = durable_roots::root_key_position(claim.db, &claim.object)
            .map_or(UploadContent::Version(projected.0), |at| UploadContent::Root(at.0));
        upload_covered_step(UploadStep { epoch: epoch.0, content, expires }, self.newest, self.ended)
    }

    /// What the log says of the writer epochs that can append no more. None where it was not read.
    pub(super) fn fence(&self) -> Option<WriterFence> { self.fence }

    /// Whether only the log can tell that the writer of `claim` is fenced. A later registered writer tells it too.
    fn asks_fence(&self, claim: &Claim) -> bool {
        matches!(claim.claimant, Claimant::WriterEpoch { epoch, .. } if unrooted_uploads_w50_step::asks_fence(epoch.0, self.registered_epoch))
    }

    /// The end of the lease of `claim`, where the missing root holds it. The birth of a fork has its own rule.
    fn waits(&self, claim: &Claim, lower: Option<WitnessedLower>) -> Option<Timestamp> {
        let Claimant::WriterEpoch { epoch, expires, .. } = claim.claimant else { return None };
        let expires = Timestamp(unrooted_step::lease_end(expires));
        if !unrooted_step::may_wait(epoch.0, self.registered_epoch, lapsed(expires, lower)) { return None; }
        (!self.reaches(claim)).then_some(expires)
    }
}

impl Reclamation<'_> {
    async fn read_tenures(&self, db: Uuid, tags: &ClaimsAfter, cover: &mut RootCover) {
        // Both parts come from one reading of the log.
        if tags.values().flatten().any(|claim| {
                unrooted_uploads_w50_step::needs_tenure(cover.asks_fence(claim), cover.waits(claim, tags.lower()).is_some())
            })
            && let Some((fence, ended)) = read_cover(db, "tenure", tenures_ended(self.time.as_ref(), db, cover.registered_epoch).await)
        {
            (cover.fence, cover.ended) = (Some(fence), Some(ended));
        }
    }

    /// Reads which writers are fenced and what the newest published root of `roots` covers, only as far as an upload among
    /// `tags` needs it. A reading that fails leaves the upload where it is, and the rest of the pass goes on.
    pub(super) async fn root_cover(
        &self, db: Uuid, roots: &RootSet, tags: &ClaimsAfter,
    ) -> RootCover {
        let mut cover = RootCover { registered_epoch: roots.registered_epoch, newest: None, ended: None, fence: None };
        self.read_tenures(db, tags, &mut cover).await;
        let Some(&(at, digest)) = roots.published.last() else { return cover };
        let mut reach = RootReach { at, version: None, witnessed: None };
        cover.newest = Some(reach);
        if !cover.has_waiting_claim(tags) { return cover; }
        reach.version = read_cover(db, "version", self.version_at(db, at).await);
        cover.newest = Some(reach);
        if !cover.has_waiting_claim(tags) { return cover; }
        reach.witnessed = read_cover(db, "time", self.witnessed_through(db, at, digest).await);
        cover.newest = Some(reach);
        cover
    }

    /// The version of the log position `at`. Any readable root gives the line, since the birth of a database fixes it for good.
    async fn version_at(&self, db: Uuid, at: u64) -> Result<Option<u64>> {
        let Some(root) = durable_roots::newest_cold(self.storage.store().as_ref(), db).await? else { return Ok(None) };
        Ok(Some(root.version_line()?.version(Lsn(at))?.0))
    }

    /// The newest keeper time in the image of the root. Its log carries that time in a record at or below the root, and the
    /// record was made after it. So content that was taken before that time lies below the root.
    async fn witnessed_through(&self, db: Uuid, at: u64, digest: [u8; 32]) -> Result<Option<u64>> {
        let catalog = BoundedCatalog::install(
            root_ref(db, rtdb_storage_encoding::coord::Lsn(at), digest), Arc::clone(self.storage.store()), self.storage.object_names(db).await?,
            crate::storage::page_cache(self.storage.options()), self.storage.head_codec(),
        ).await?;
        Ok(self.storage.open_head(&catalog)?.and_then(|head| head.witnessed_lo()).and_then(|time| unrooted_step::known_time(time.0)))
    }

    /// Tells of the uploads that have waited for a root for longer than [`UNROOTED_MARGIN`] after their lease, and answers
    /// when to look again.
    pub(super) fn tell_unrooted_uploads(
        &self, db: Uuid, cover: &RootCover, tags: &ClaimsAfter,
    ) -> Option<Timestamp> {
        let lower = tags.lower()?;
        let margin = UNROOTED_MARGIN.as_micros() as u64;
        let later = lower.as_timestamp().after_at_the_latest(margin).0;
        let (mut late, mut again) = (BTreeSet::new(), None);
        for (key, claims) in tags.iter() {
            let Some(expires) = cover.first_expiry(claims, lower) else { continue };
            let due = expires.after_at_the_latest(margin);
            let told = lapsed(due, Some(lower));
            if told { late.insert(key.clone()); }
            again = Some(unrooted_step::earliest(again, unrooted_step::next_look(told, due.0, later)));
        }
        self.report_unrooted(db, &late);
        again.map(Timestamp)
    }

    fn report_unrooted(&self, db: Uuid, late: &BTreeSet<ObjectKey>) {
        if let Some(object) = late.first() {
            super::super::erasure::ErasureIncident::UploadUnrooted { database: db, object: object.clone(), uploads: late.len() }
                .raise(self.storage.incidents());
        }
    }
}

fn read_cover<T>(db: Uuid, what: &str, read: Result<Option<T>>) -> Option<T> {
    read.unwrap_or_else(|error| {
        tracing::warn!(database = %db, code = error.code.name, what,
            "Keeping the uploads that no root covers, because what the newest root covers could not be read");
        None
    })
}

/// Which writer epochs of the log can append no more, and where their last record can lie. An old answer stays true.
///
/// The log does not say where the writer that leads it began. Its end, read after the state named that writer, lies past every
/// record of an earlier one. A parked log no longer names the writer that parked it. But `registered` had opened before the caller
/// read its epoch, and a park ends every writer before it, so that epoch and the earlier ones are over.
async fn tenures_ended(log: &dyn RtdbLog, db: Uuid, registered: u64) -> Result<Option<(WriterFence, TenuresEnded)>> {
    let id = DatabaseId::from(db);
    let (fence, through) = match log.state(id).await.map_err(StorageRefusal::anomaly)? {
        // A roll moves `generation.epoch()` (the log's HeadVersion) within one tenure, so an open log does not fence
        // earlier epochs of the seated writer; a successor takeover fences them through `roots.registered_epoch`.
        Some(State::Writing(_)) | Some(State::Closed { .. } | State::Lost { .. }) | None => return Ok(None),
        Some(State::Parked { through, .. }) => (WriterFence::parked(registered), through),
    };
    Ok(Some((fence, TenuresEnded { below: fence.below(), through: through.0 })))
}
