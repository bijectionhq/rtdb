//! The uploads of a writer that no published root covers yet.
//!
//! A log can lose its tail while its head still names a writer, long before somebody declares the loss. Until then an upload
//! that ended can be the only copy of commits that a legal hold covers. So the end of its lease or of its writer epoch frees
//! it only once a published root holds everything that it can hold. The keepers are not asked: a quorum that answers now can
//! be lost before the deletion.
//!
//! The next root that is published ends the wait, or the end of the database, which releases every claim. A database that
//! nobody writes to or opens keeps the upload, and after [`UNROOTED_MARGIN`] each pass tells the operator. An erase that is owed
//! doesn't wait for somebody: its follow-up opens the writer, also of a suspended database, and the root of its park covers the
//! upload.

use super::*;
use rtdb_reclaim::kernel_step::{RootReach, TenuresEnded, UploadContent, UploadStep, upload_covered_step};
use rtdb_domain::lapse::{WitnessedLower, lapsed};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unrooted_step;

/// How long an upload may wait for a root after its lease before a pass tells of it, and how often a pass looks again.
const UNROOTED_MARGIN: Duration = Duration::from_secs(24 * 60 * 60);

/// What the newest published root covers. A part that was not read, or could not be, covers nothing.
#[derive(Clone, Copy, Debug)]
pub(super) struct RootCover {
    registered_epoch: u64,
    newest: Option<RootReach>,
    ended: Option<TenuresEnded>,
}

impl RootCover {
    /// Whether the newest published root holds everything that the upload of `claim` can hold. No other claim asks for that.
    pub(super) fn reaches(&self, claim: &Claim) -> bool {
        let Claimant::WriterEpoch { epoch, projected, expires } = claim.claimant else { return true };
        let content = durable_roots::root_key_position(claim.db, &claim.object)
            .map_or(UploadContent::Version(projected.0), |at| UploadContent::Root(at.0));
        upload_covered_step(UploadStep { epoch: epoch.0, content, expires }, self.newest, self.ended)
    }

    /// The end of the lease of `claim`, where only the missing root still holds it. The birth of a fork has its own rule.
    fn waits(&self, claim: &Claim, lower: Option<WitnessedLower>) -> Option<Timestamp> {
        let Claimant::WriterEpoch { epoch, expires, .. } = claim.claimant else { return None };
        let expires = Timestamp(unrooted_step::lease_end(expires));
        if !unrooted_step::may_wait(epoch.0, self.registered_epoch, lapsed(expires, lower)) { return None; }
        (!self.reaches(claim)).then_some(expires)
    }
}

impl Reclamation<'_> {
    /// Reads what the newest published root of `roots` covers, only as far as an ended upload among `tags` needs it. A
    /// reading that fails leaves the upload where it is, and the rest of the pass goes on.
    pub(super) async fn root_cover(
        &self, db: Uuid, log: Option<&DatabaseLog>, roots: &RootSet, tags: &ClaimsAfter,
    ) -> RootCover {
        let mut cover = RootCover { registered_epoch: roots.registered_epoch, newest: None, ended: None };
        let Some(&(at, digest)) = roots.published.last() else { return cover };
        let mut reach = RootReach { at, version: None, witnessed: None };
        cover.newest = Some(reach);
        let waits = |cover: &RootCover| tags.values().flatten().any(|claim| cover.waits(claim, tags.lower()).is_some());
        if !waits(&cover) { return cover; }
        reach.version = read_cover(db, "version", self.version_at(db, at).await);
        cover.newest = Some(reach);
        if !waits(&cover) { return cover; }
        if let Some(log) = log { cover.ended = read_cover(db, "tenure", tenures_ended(log).await); }
        if !waits(&cover) { return cover; }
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
            root_ref(db, rtdb_value::coord::Lsn(at), digest), Arc::clone(self.storage.store()), self.storage.object_names(db).await?,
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
            let Some(expires) = claims.iter().filter_map(|claim| cover.waits(claim, Some(lower))).min() else { continue };
            let due = expires.after_at_the_latest(margin);
            let told = lapsed(due, Some(lower));
            if told { late.insert(key.clone()); }
            again = Some(unrooted_step::earliest(again, unrooted_step::next_look(told, due.0, later)));
        }
        if let Some(object) = late.first() {
            super::super::erasure::ErasureIncident::UploadUnrooted { database: db, object: object.clone(), uploads: late.len() }
                .raise(self.storage.incidents());
        }
        again.map(Timestamp)
    }
}

fn read_cover<T>(db: Uuid, what: &str, read: Result<Option<T>>) -> Option<T> {
    read.unwrap_or_else(|error| {
        tracing::warn!(database = %db, code = %error.code.name, what,
            "Keeping the uploads that no root covers, because what the newest root covers could not be read");
        None
    })
}

/// Which writer epochs of the log can append no more, and where their last record can lie. The segment that a head names
/// begins after every record of an earlier epoch, and a parked head covers its own epoch too. An old answer stays true.
/// A register that records no epoch answers nothing: a roll moves its version within one tenure.
async fn tenures_ended(log: &DatabaseLog) -> Result<Option<TenuresEnded>> {
    if log.scoped_heads().is_none() { return Ok(None); }
    let seen = log.observe_head().await.map_err(rtdb_log::log_error)?;
    let below = match &seen.head.value {
        Head::Open { .. } => seen.writer_epoch.0,
        Head::Sealed { .. } => seen.writer_epoch.0.saturating_add(1),
        Head::Ended { .. } => return Ok(None),
    };
    Ok(Some(TenuresEnded { below, through: seen.head.value.recorded().0 }))
}
