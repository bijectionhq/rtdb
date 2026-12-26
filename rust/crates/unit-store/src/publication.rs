//! Unit upload tagging (`UploadTag`, `claims`) and due-armed fork-staged unit publication
//! (Pass L §3.2, Decisions 17, 27, 27r, invariant 11).
//!
//! Fork uploads use the due-armed `ForkStaging` register as their durable intent before any
//! payload transfer, verifying pre-existing immutable content before allocating a provider
//! handle so retries preserve immutable dedup on unfenced providers (S3/Azure) without minting
//! superfluous handles.

pub mod claims;
pub mod ending;
pub mod lease;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod writer_kind;

use crate::{answer_step::{Content, compared, found, read_back}, keyrings::{KeyringCommit, ObjectErasure}, retirement::Retired, unit_store::UnitStore};
use claims::{ClaimName, Claimant};
use lease::UploadLease;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use bytes::Bytes;
use rtdb_blob::{
    ForkUploadId, ObjectKey, Published, ReadContext, StagePayload, spaces::ForkSpace,
    error::{Error, Result},
    sha256,
};
use rtdb_keys::names::KeyringId;
use rtdb_store::fork_upload::{ForkUpload, ForkUploadFence, staging::WritingForkStaging};
use rtdb_value::coord::{Version, WriterEpoch};
use uuid::Uuid;

/// Opaque per-attempt identifier minted by pass D's erase pass (Pass L §3.2, Decision 27r).
/// The unit crate carries this value and never interprets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JobAttempt(pub Uuid);

impl JobAttempt {
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    pub const fn for_position(position: u64) -> Self {
        Self(Uuid::from_u128(publication_step::attempt_id(position)))
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }

    pub const fn position(self) -> u64 {
        publication_step::attempt_position(self.0.as_u128())
    }
}

/// Concrete upload tagger carrying the database id and exhaustive [`TagOrigin`]
/// (Pass L §3.2, invariant 11).
///
/// Writer publications carry a non-optional [`TagOrigin::Writer`] epoch and erase jobs carry
/// [`TagOrigin::Job`], tracking recorded claim keys so a completed erase swap can release them.
#[derive(Clone)]
pub struct UploadTag {
    store: Arc<UnitStore>,
    database: Uuid,
    origin: TagOrigin,
    projected: Version,
    expires: u64,
    /// Gives the end in place of `expires` while a job renews its claims.
    lease: Option<UploadLease>,
    track: bool,
    claimed: Arc<parking_lot::Mutex<BTreeMap<ObjectKey, ObjectKey>>>,
}

impl UploadTag {
    pub fn new(store: Arc<UnitStore>, database: Uuid, origin: TagOrigin) -> Self {
        Self {
            store,
            database,
            origin,
            projected: Version(0),
            expires: 0,
            lease: None,
            track: publication_step::keeps_claims(&origin.issuer()),
            claimed: Arc::new(parking_lot::Mutex::new(BTreeMap::new())),
        }
    }

    pub fn writer(store: Arc<UnitStore>, database: Uuid, epoch: WriterEpoch) -> Self {
        Self::new(store, database, TagOrigin::Writer { epoch })
    }

    /// A writer upload tag carrying a keeper-witnessed attempt lease deadline (`expires`, Unix microseconds).
    /// Collection reconciles the claim against reachability and unrooted log-tail records once a keeper witness
    /// proves `lower >= expires`, bounding abandoned live-epoch uploads without deleting live in-flight work.
    pub fn writer_leased(store: Arc<UnitStore>, database: Uuid, epoch: WriterEpoch, expires: u64) -> Self {
        Self::writer(store, database, epoch).with_lease(expires)
    }

    /// Attaches a keeper-witnessed attempt lease deadline (`expires`, Unix microseconds; `0` = unleased).
    pub fn with_lease(mut self, expires: u64) -> Self {
        self.expires = expires;
        self
    }

    /// This tag for the uploads of a job whose claims are renewed under `lease` while it runs.
    pub fn under(mut self, lease: &UploadLease) -> Self {
        self.lease = Some(lease.clone());
        self
    }

    /// Returns a child tag sharing the same origin, projection, and lease with a fresh tracked claim set.
    /// Used for bounded upload scopes (census snapshots, flush cuts, checkpoints) that hand off or abandon claims.
    pub fn fresh_tracked(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            database: self.database,
            origin: self.origin,
            projected: self.projected,
            expires: self.expires,
            lease: self.lease.clone(),
            track: true,
            claimed: Arc::new(parking_lot::Mutex::new(BTreeMap::new())),
        }
    }

    /// This tag for uploads whose content is the database's state at `version`, with every erase its history orders at or
    /// below it applied. A collector reads it from the claim to tell a live writer's upload from one that can hold an
    /// erased row, so `version` is never above the state the content was taken from.
    pub fn projected_at(mut self, version: Version) -> Self {
        self.projected = version;
        self
    }

    pub fn erase_job(store: Arc<UnitStore>, issuer: Uuid, position: u64) -> Self {
        Self::new(
            store,
            issuer,
            TagOrigin::Job { issuer, attempt: JobAttempt::for_position(position) },
        )
    }

    /// An erase-job upload tag carrying a keeper-witnessed attempt lease deadline (`expires`, Unix microseconds).
    /// Collection treats the claim as lapsed once a keeper witness proves `lower >= expires`, resolving
    /// interrupted or ambiguous attempts without manual intervention.
    pub fn erase_job_leased(store: Arc<UnitStore>, issuer: Uuid, position: u64, expires: u64) -> Self {
        Self::erase_job(store, issuer, position).with_lease(expires).under(&UploadLease::until(expires))
    }

    /// Gives every upload of this tag a claim that ends at `to`, and every later one the same end ([`UploadLease::renew`]). The
    /// pass knows each claim before it is written, so it releases it with the others, whatever became of the write.
    /// Only before anything is released: it would claim a released upload again.
    pub async fn renew(&self, to: u64) -> Result<()> {
        let Some(lease) = &self.lease else {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::LEASE_NOT_LATER, "These uploads have no lease to renew").into());
        };
        let owed = lease.later(to)?;
        if self.track {
            for claim in owed.claims() {
                self.claimed.lock().insert(claim.key()?, claim.object.clone());
            }
        }
        owed.publish().await
    }

    pub fn lease_expires(&self) -> u64 {
        publication_step::claim_end(self.lease.as_ref().map(UploadLease::expires), self.expires)
    }

    pub fn database(&self) -> Uuid {
        self.database
    }

    pub fn origin(&self) -> TagOrigin {
        self.origin
    }

    pub(crate) fn covers(&self, destination: &UnitStore) -> bool {
        destination.shares_admission_mount(self.store.admission_mount())
    }

    pub async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> Result<()> {
        let database = publication_step::claimed_under(self.origin.issuer(), self.database);
        let mut claim = ClaimName { database, claimant: self.claimant(), ring: Some(ring), object: key.clone() };
        if let Some(lease) = &self.lease {
            let until = lease.begin(&self.store, claim.clone());
            claim = claim.ending(until);
        }
        let claimed = claim.publish(self.store.as_ref()).await?;
        if self.track {
            self.claimed.lock().insert(claimed.claim_key().clone(), key.clone());
        }
        Ok(())
    }

    fn claimant(&self) -> Claimant {
        match self.origin {
            TagOrigin::Writer { epoch } => Claimant::WriterEpoch { epoch, projected: self.projected, expires: self.expires },
            TagOrigin::Job { issuer, attempt } => {
                Claimant::EraseJob { issuer, position: attempt.position(), expires: self.expires }
            }
        }
    }

    /// What every claim of this pass not yet released names: each upload it began, with the keyring it was sealed under.
    pub fn claimed(&self) -> Result<Vec<ClaimName>> {
        self.claimed.lock().keys().map(ClaimName::parse).collect()
    }

    /// Releases every claim this pass recorded whatever stands, for a test. Production names the objects that something
    /// else holds or that are deleted ([`Self::release_retired`], [`Self::release_landed`], [`Self::release_objects`]).
    #[cfg(any(test, feature = "test-support"))]
    pub async fn release_all(&self) -> rtdb_value::error::Result<()> {
        let claim_keys: Vec<ObjectKey> = self.claimed.lock().keys().cloned().collect();
        for key in claim_keys {
            crate::passthrough::delete_missing_ok(self.store.as_ref(), &key).await?;
            self.claimed.lock().remove(&key);
        }
        Ok(())
    }

    /// Releases this pass's claims on the objects it deleted, and on no other.
    pub async fn release_retired(&self, gone: &[Retired]) -> rtdb_value::error::Result<()> {
        self.release_objects(&gone.iter().map(|gone| gone.object().clone()).collect()).await
    }

    /// Releases this pass's claims on what landed swaps hold, less the objects that a swap of unknown outcome also needs.
    pub async fn release_landed(
        &self, landed: &LandedSwaps, ambiguous: &BTreeSet<ObjectKey>,
    ) -> rtdb_value::error::Result<()> {
        self.release_objects(&landed.objects.difference(ambiguous).cloned().collect()).await
    }

    /// Releases only the claims recorded by this pass whose object keys are in `objects`: a log-tail claim holds each of
    /// these. Another holder has a function of its own that takes the evidence.
    pub async fn release_objects(&self, objects: &BTreeSet<ObjectKey>) -> rtdb_value::error::Result<()> {
        let claim_keys: Vec<ObjectKey> = self.claimed.lock().iter()
            .filter_map(|(claim_key, object)| objects.contains(object).then(|| claim_key.clone()))
            .collect();
        for key in claim_keys {
            crate::passthrough::delete_missing_ok(self.store.as_ref(), &key).await?;
            self.claimed.lock().remove(&key);
        }
        Ok(())
    }
}

/// The uploads that keyring swaps hold since they landed. [`Self::commit`] alone adds some, and only once the serving
/// region answered that the edits are in place.
#[derive(Debug, Default)]
pub struct LandedSwaps { objects: BTreeSet<ObjectKey> }

impl LandedSwaps {
    /// Applies `edits` to `ring` ([`UnitStore::erase`]). `dependencies` are the uploads that the edits lead to. They count as
    /// held where the swap landed in both regions or had nothing to edit. A recovery region that is behind still reads the
    /// former state, and an error leaves the outcome open, so neither adds any.
    pub async fn commit(
        &mut self, units: &UnitStore, ring: KeyringId, generation: std::num::NonZeroU64, edits: &[ObjectErasure],
        dependencies: &BTreeSet<ObjectKey>,
    ) -> Result<KeyringCommit> {
        let commit = units.erase(ring, generation, edits).await?;
        match commit {
            KeyringCommit::InStep | KeyringCommit::NoEdits => self.objects.extend(dependencies.iter().cloned()),
            KeyringCommit::Behind => {}
        }
        Ok(commit)
    }

    pub fn objects(&self) -> &BTreeSet<ObjectKey> { &self.objects }
}

/// Exhaustive origin of a published object (Pass L §3.2, invariant 11).
/// A writer's epoch is never absent: the birth of a fork uploads under [`WriterEpoch::GENESIS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TagOrigin {
    Writer { epoch: WriterEpoch },
    Job { issuer: Uuid, attempt: JobAttempt },
}

impl TagOrigin {
    /// The database whose erase job uploads. A writer has none.
    fn issuer(&self) -> Option<Uuid> {
        match self {
            Self::Writer { .. } => None,
            Self::Job { issuer, .. } => Some(*issuer),
        }
    }
}

/// Publishes sealed bytes or an immutable birth object through the due-armed fork attempt.
pub(crate) async fn publish_fork_staged_bytes(
    units: &ForkSpace<'_>,
    key: &ObjectKey,
    bytes: Bytes,
    fork: &WritingForkStaging,
    entropy: &dyn logkeeper_contract::effects::Entropy,
) -> Result<Published> {
    let digest = sha256(&bytes);
    let size = bytes.len() as u64;
    publish_fork_staged(units, key, StagePayload::Bytes(bytes), digest, size, fork, entropy).await
}

/// Publishes a sealed file through the same admission and transfer as sealed bytes.
pub(crate) async fn publish_fork_staged_file(
    units: &ForkSpace<'_>,
    key: &ObjectKey,
    spool: &crate::unit_store::SealedSpool,
    fork: &WritingForkStaging,
    entropy: &dyn logkeeper_contract::effects::Entropy,
) -> Result<Published> {
    let (source, digest, size) = spool.upload();
    publish_fork_staged(units, key, StagePayload::File(source.to_path_buf()), digest, size, fork, entropy).await
}

/// Checks whether `key` already holds immutable bytes matching `(digest, size)` before
/// allocating a provider upload handle, preserving immutable dedup on retries across unfenced
/// providers (S3/Azure) without minting an unfenced handle.
async fn existing_immutable_unit(
    units: &ForkSpace<'_>,
    key: &ObjectKey,
    expected_digest: [u8; 32],
    expected_size: u64,
    ctx: &ReadContext,
) -> Result<Option<Published>> {
    let Some(meta) = found(units.head(key, ctx).await)? else { return Ok(None) };
    let mut content = compared(meta.size, meta.sha256.as_ref(), expected_size, &expected_digest);
    if matches!(content, Content::Unread) && let Some((bytes, tag)) = units.get_tagged(key, ctx).await? {
        content = read_back(tag == meta.tag, bytes.len() as u64, &sha256(&bytes), expected_size, &expected_digest);
    }
    match content {
        Content::Same => Ok(Some(Published {
            digest: expected_digest,
            size: expected_size,
            tag: meta.tag,
            version: meta.version,
        })),
        Content::Other => Err(Error::ConflictingObject(key.to_string())),
        // It went or changed after it was listed. The upload that follows settles it at the provider.
        Content::Unread => Ok(None),
    }
}

async fn publish_fork_staged(
    units: &ForkSpace<'_>,
    key: &ObjectKey,
    payload: StagePayload,
    digest: [u8; 32],
    size: u64,
    fork: &WritingForkStaging,
    entropy: &dyn logkeeper_contract::effects::Entropy,
) -> Result<Published> {
    fork.ensure_open().await?;
    if let Some(existing) =
        existing_immutable_unit(units, key, digest, size, &ReadContext::foreground()).await?
    {
        fork.ensure_open().await?;
        return Ok(existing);
    }
    let upload = ForkUpload {
        id: ForkUploadId(Uuid::from_bytes(rtdb_effects::entropy::uuid_from(entropy).map_err(|error| Error::Unsent(error.to_string()))?)),
        key: key.clone(),
        length: size,
        digest,
        fence: ForkUploadFence::Unarmed,
    };
    fork.admit(&upload).await?;
    let token = units.allocate_fork(key, upload.id, size).await?;
    let allocated = match fork.record_allocation(&upload, token.clone()).await {
        Ok(allocated) => allocated,
        Err(error) => {
            // Salvage custody after a transient register failure, even during Draining.
            // Never authorize on this path. If the slot is already gone, only the
            // provider can reclaim an empty session whose cancellation is lost.
            if fork.record_allocation(&upload, token.clone()).await.is_err() {
                match units.cancel_fork(key, upload.id, &token).await {
                    Ok(answer) if answer.releases_allocation() => {}
                    Ok(_) => tracing::warn!(%key, operation = %upload.id.0, "Empty fork session needs provider cleanup"),
                    Err(error) => tracing::warn!(%key, operation = %upload.id.0, code = %rtdb_value::error::Anomaly::from(error).code.name,
                        "Empty fork session needs provider cleanup"),
                }
            }
            return Err(error.into());
        }
    };
    let attached = fork.authorize(&allocated).await?;
    let receipt = units.transfer_fork(key, upload.id, &token, payload, digest, size).await?;
    fork.resolved(&attached, receipt).await.map_err(Error::from)
}
