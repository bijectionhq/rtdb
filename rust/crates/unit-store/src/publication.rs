//! Unit publication policy, create-only `UploadIntent` records, and passive intent settlement
//! (Pass L §3.2, Decisions 17, 27, 27r, invariants 10–12).
//!
//! Ordinary logged submissions record the log entry and upload tag in one create-only [`UploadIntent`] in [`ImmutableSpace`].
//! Order for staged submissions: `stage` returns an opaque namespace-bound [`UploadToken`],
//! the intent is written create-only, then `complete_staged` publishes the bytes.
//! Fork uploads use the due-armed register as their intent before any payload transfer.
//! Settlement fences the token through the leaf (`abort`) before absence can be trusted, and verifies
//! the stored bytes' SHA-256 digest against the intent.

pub mod claims;

use crate::unit_store::UnitStore;
use claims::{ClaimName, Claimant};
use std::{collections::{BTreeMap, BTreeSet}, path::Path, sync::Arc};

use bytes::Bytes;
use rtdb_blob::{
    AbortOutcome, ForkUploadId, ImmutableSpace, ObjectKey, Published, ReadContext, StagePayload,
    UnitSpace, UploadToken,
    error::{Error, Result},
    file_sha256, sha256,
};
use rtdb_keys::names::KeyringId;
use rtdb_store::{
    fork_upload::{ForkUpload, ForkUploadFence, staging::WritingForkStaging},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Format version of persisted [`UploadIntent`] JSON envelopes.
pub const UPLOAD_INTENT_FORMAT: u32 = 1;

/// Format version of persisted [`UploadCancellation`] JSON envelopes.
pub const UPLOAD_CANCELLATION_FORMAT: u32 = 1;

/// Payload-free unit publication policy selected once by pass O's profile match (Pass L §3.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnitPublication {
    Direct,
    Logged,
}

/// Non-optional writer epoch carried by [`TagOrigin::Writer`] (Pass L invariant 11).
/// Fork birth uses [`WriterEpoch::GENESIS`] rather than an `Option`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WriterEpoch(pub u64);

impl WriterEpoch {
    pub const GENESIS: Self = Self(0);

    pub const fn new(epoch: u64) -> Self {
        Self(epoch)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }
}

/// Opaque per-attempt identifier minted by pass D's erase pass (Pass L §3.2, Decision 27r).
/// The unit crate carries this value and never interprets it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct JobAttempt(pub Uuid);

impl JobAttempt {
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    pub const fn for_position(position: u64) -> Self {
        Self(Uuid::from_u128(position as u128))
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }

    pub const fn position(self) -> u64 {
        self.0.as_u128() as u64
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
    projected: u64,
    expires: u64,
    track: bool,
    claimed: Arc<parking_lot::Mutex<BTreeMap<ObjectKey, ObjectKey>>>,
}

impl UploadTag {
    pub fn new(store: Arc<UnitStore>, database: Uuid, origin: TagOrigin) -> Self {
        Self {
            store,
            database,
            origin,
            projected: 0,
            expires: 0,
            track: matches!(origin, TagOrigin::Job { .. }),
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

    /// Returns a child tag sharing the same origin, projection, and lease with a fresh tracked claim set.
    /// Used for bounded upload scopes (census snapshots, flush cuts, checkpoints) that hand off or abandon claims.
    pub fn fresh_tracked(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            database: self.database,
            origin: self.origin,
            projected: self.projected,
            expires: self.expires,
            track: true,
            claimed: Arc::new(parking_lot::Mutex::new(BTreeMap::new())),
        }
    }

    /// This tag for uploads whose content is the database's state at `version`, with every erase its history orders at or
    /// below it applied. A collector reads it from the claim to tell a live writer's upload from one that can hold an
    /// erased row, so `version` is never above the state the content was taken from.
    pub fn projected_at(mut self, version: u64) -> Self {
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
        let mut tag = Self::erase_job(store, issuer, position);
        tag.expires = expires;
        tag
    }

    pub fn lease_expires(&self) -> u64 {
        self.expires
    }

    pub fn database(&self) -> Uuid {
        self.database
    }

    pub fn origin(&self) -> TagOrigin {
        self.origin
    }

    pub async fn tag(&self, key: &ObjectKey, ring: KeyringId) -> Result<()> {
        let (database, claimant) = match self.origin {
            TagOrigin::Writer { epoch } => (
                self.database,
                Claimant::WriterEpoch { epoch: epoch.as_u64(), projected: self.projected, expires: self.expires },
            ),
            TagOrigin::Job { issuer, attempt } => (
                issuer,
                Claimant::EraseJob { issuer, position: attempt.position(), expires: self.expires },
            ),
        };
        let claim = ClaimName { database, claimant, ring: Some(ring), object: key.clone() };
        let claimed = claim.publish(self.store.as_ref()).await?;
        if self.track {
            self.claimed.lock().insert(claimed.claim_key().clone(), key.clone());
        }
        Ok(())
    }

    /// What every claim of this pass not yet released names: each upload it began, with the keyring it was sealed under.
    pub fn claimed(&self) -> Result<Vec<ClaimName>> {
        self.claimed.lock().keys().map(ClaimName::parse).collect()
    }

    /// Releases every `Claimant::EraseJob` claim recorded by this pass once its keyring swap names
    /// the uploaded successors.
    pub async fn release_all(&self) -> rtdb_value::error::Result<()> {
        let claim_keys: Vec<ObjectKey> = self.claimed.lock().keys().cloned().collect();
        for key in claim_keys {
            crate::passthrough::delete_missing_ok(self.store.as_ref(), &key).await?;
            self.claimed.lock().remove(&key);
        }
        Ok(())
    }

    /// Releases only the `Claimant::EraseJob` claims recorded by this pass whose object keys are in `objects`.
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

/// Exhaustive origin of a published object (Pass L §3.2, invariant 11).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TagOrigin {
    Writer { epoch: WriterEpoch },
    Job { issuer: Uuid, attempt: JobAttempt },
}

/// Submission mode carried inside [`UploadIntent`] (Pass L invariant 10).
/// A `Direct` intent cannot hold a token and a `Staged` intent cannot lack one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", content = "token", rename_all = "snake_case")]
pub enum Submission {
    Direct,
    Staged(UploadToken),
}

/// One create-only upload intent written in [`ImmutableSpace`] per submission (Pass L §3.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadIntent {
    pub database: Uuid,
    pub origin: TagOrigin,
    pub keyring: Option<KeyringId>,
    pub key: ObjectKey,
    pub digest: [u8; 32],
    pub size: u64,
    pub submission: Submission,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IntentEnvelope {
    format: u32,
    intent: UploadIntent,
}

/// Durable create-only cancellation record written in [`ImmutableSpace`] BEFORE calling provider
/// `abort` (`DELETE`), so a later retry seeing an ended provider session (`404`/`410`,
/// `NoSuchUpload`, `InvalidBlockList`) separates explicit cancellation from a lost completion
/// reply via durable local state rather than provider status codes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UploadCancellation {
    pub database: Uuid,
    pub key: ObjectKey,
    pub intent_digest: [u8; 32],
    pub digest: [u8; 32],
    pub size: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CancellationEnvelope {
    format: u32,
    cancellation: UploadCancellation,
}

/// Outcome of passively settling an [`UploadIntent`] against the backing [`BlobStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    /// The target unit holds the exact expected immutable content (either committed by this
    /// upload or converged after a fenced cancellation).
    Written,
    /// Cancellation was fenced (or direct submission is epoch-fenced by the caller) and the key
    /// is absent or holds rival bytes: no late write from this intent can land.
    Abandoned,
    /// Provider cancellation returned [`AbortOutcome::Unconfirmed`] and this exact upload was not
    /// confirmed as committed: a racing or delayed write cannot be ruled out, so callers must
    /// retain the intent and cancellation record.
    Pending,
}

/// Prefix under [`ImmutableSpace`] holding all [`UploadIntent`] objects for `database`.
pub fn intents_prefix(database: Uuid) -> Result<ObjectKey> {
    ObjectKey::new(format!("intents/{}", database.simple()))
}

/// Prefix under [`ImmutableSpace`] holding all [`UploadCancellation`] records for `database`.
pub fn cancellations_prefix(database: Uuid) -> Result<ObjectKey> {
    ObjectKey::new(format!("cancellations/{}", database.simple()))
}

/// Encodes `intent` into its versioned envelope bytes.
pub fn encode_intent(intent: &UploadIntent) -> Result<Bytes> {
    let encoded = serde_json::to_vec(&IntentEnvelope {
        format: UPLOAD_INTENT_FORMAT,
        intent: intent.clone(),
    })
    .map_err(|error| Error::CorruptUnit { key: intent.key.to_string(), reason: format!("Upload intent encoding failed: {error}") })?;
    Ok(Bytes::from(encoded))
}

/// Decodes `bytes` as an [`UploadIntent`], refusing unknown formats.
pub fn decode_intent(key: &ObjectKey, bytes: &[u8]) -> Result<UploadIntent> {
    let envelope: IntentEnvelope = serde_json::from_slice(bytes)
        .map_err(|error| Error::CorruptUnit { key: key.to_string(), reason: format!("Upload intent decoding failed: {error}") })?;
    if envelope.format != UPLOAD_INTENT_FORMAT {
        return Err(Error::Unsupported(format!(
            "upload intent {key} has format {}",
            envelope.format
        )));
    }
    Ok(envelope.intent)
}

/// Deterministic content-addressed key for `intent` under `intents/<database>/<sha256-of-encoded>`.
pub fn intent_key(intent: &UploadIntent) -> Result<(ObjectKey, Bytes)> {
    let bytes = encode_intent(intent)?;
    let digest = rtdb_value::ordered_hex::hex_bytes(&sha256(&bytes));
    let key = ObjectKey::new(format!("intents/{}/{digest}", intent.database.simple()))?;
    Ok((key, bytes))
}

/// Writes one create-only [`UploadIntent`] into `immutable`.
/// An identical retry is idempotent through [`ImmutableSpace::publish`].
pub async fn write_intent(immutable: &ImmutableSpace, intent: &UploadIntent) -> Result<ObjectKey> {
    let (key, bytes) = intent_key(intent)?;
    immutable.publish(&key, bytes).await?;
    Ok(key)
}

/// Deterministic content-addressed key for `intent`'s durable cancellation record under
/// `cancellations/<database>/<sha256-of-encoded-intent>`.
pub fn cancel_intent_key(intent: &UploadIntent) -> Result<(ObjectKey, Bytes)> {
    let encoded_intent = encode_intent(intent)?;
    let intent_digest = sha256(&encoded_intent);
    let cancellation = UploadCancellation {
        database: intent.database,
        key: intent.key.clone(),
        intent_digest,
        digest: intent.digest,
        size: intent.size,
    };
    let bytes = serde_json::to_vec(&CancellationEnvelope {
        format: UPLOAD_CANCELLATION_FORMAT,
        cancellation,
    })
    .map_err(|error| Error::CorruptUnit {
        key: intent.key.to_string(),
        reason: format!("Upload cancellation encoding failed: {error}"),
    })?;
    let digest_hex = rtdb_value::ordered_hex::hex_bytes(&intent_digest);
    let key = ObjectKey::new(format!("cancellations/{}/{digest_hex}", intent.database.simple()))?;
    Ok((key, Bytes::from(bytes)))
}

/// Writes one create-only [`UploadCancellation`] into `immutable` BEFORE issuing a provider
/// `abort` (`DELETE`). Identical retries are idempotent through [`ImmutableSpace::publish`].
pub async fn record_cancellation(
    immutable: &ImmutableSpace,
    intent: &UploadIntent,
) -> Result<ObjectKey> {
    let (key, bytes) = cancel_intent_key(intent)?;
    immutable.publish(&key, bytes).await?;
    Ok(key)
}

/// Returns whether a durable [`UploadCancellation`] has been recorded for `intent`.
/// Fails closed on any storage read error other than `MissingObject`.
pub async fn is_cancelled(
    immutable: &ImmutableSpace,
    intent: &UploadIntent,
    ctx: &ReadContext,
) -> Result<bool> {
    let (key, _) = cancel_intent_key(intent)?;
    match immutable.head(&key, ctx).await {
        Ok(_) => Ok(true),
        Err(Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// Reads and decodes one [`UploadIntent`] from `immutable`.
pub async fn read_intent(
    immutable: &ImmutableSpace,
    key: &ObjectKey,
    ctx: &ReadContext,
) -> Result<UploadIntent> {
    let bytes = immutable.read(key, None, ctx).await?;
    decode_intent(key, &bytes)
}

/// Stages bytes into `units`, records the create-only [`UploadIntent`] in `immutable` BEFORE
/// completing, and then completes create-only (Pass L §3.2).
/// If recording the intent fails, revokes the staged upload token before returning the error.
pub async fn publish_staged_bytes(
    units: &UnitSpace,
    immutable: &ImmutableSpace,
    database: Uuid,
    origin: TagOrigin,
    keyring: Option<KeyringId>,
    key: &ObjectKey,
    bytes: Bytes,
) -> Result<(Published, ObjectKey)> {
    let digest = sha256(&bytes);
    let size = bytes.len() as u64;
    let token = units.stage(key, StagePayload::Bytes(bytes)).await?;
    publish_staged_with_token(units, immutable, database, origin, keyring, key, digest, size, token).await
}

/// Publishes sealed bytes through the due-armed fork attempt.
pub async fn publish_fork_staged_bytes(
    units: &UnitSpace,
    key: &ObjectKey,
    bytes: Bytes,
    fork: &WritingForkStaging,
) -> Result<Published> {
    let digest = sha256(&bytes);
    let size = bytes.len() as u64;
    publish_fork_staged(units, key, StagePayload::Bytes(bytes), digest, size, fork).await
}

/// Stages a file into `units` through the same durable intent-before-complete publication path.
pub async fn publish_staged_file(
    units: &UnitSpace,
    immutable: &ImmutableSpace,
    database: Uuid,
    origin: TagOrigin,
    keyring: Option<KeyringId>,
    key: &ObjectKey,
    source: &Path,
) -> Result<(Published, ObjectKey)> {
    let path = source.to_path_buf();
    let (digest, size) = tokio::task::spawn_blocking(move || file_sha256(&path))
        .await
        .map_err(|error| Error::Task(error.to_string()))??;
    let token = units.stage(key, StagePayload::File(source.to_path_buf())).await?;
    publish_staged_with_token(units, immutable, database, origin, keyring, key, digest, size, token).await
}

/// Publishes a sealed file through the same admission and transfer as sealed bytes.
pub async fn publish_fork_staged_file(
    units: &UnitSpace,
    key: &ObjectKey,
    source: &Path,
    fork: &WritingForkStaging,
) -> Result<Published> {
    let path = source.to_path_buf();
    let (digest, size) = tokio::task::spawn_blocking(move || file_sha256(&path))
        .await
        .map_err(|error| Error::Task(error.to_string()))??;
    publish_fork_staged(units, key, StagePayload::File(source.to_path_buf()), digest, size, fork).await
}

async fn publish_fork_staged(
    units: &UnitSpace, key: &ObjectKey, payload: StagePayload, digest: [u8; 32], size: u64,
    fork: &WritingForkStaging,
) -> Result<Published> {
    let upload = ForkUpload {
        id: ForkUploadId(Uuid::new_v4()),
        key: key.clone(),
        length: size,
        digest,
        fence: ForkUploadFence::Unarmed,
    };
    let staging_error = |error: rtdb_value::error::Anomaly| Error::Remote {
        key: key.to_string(),
        message: error.to_string(),
    };
    fork.admit(&upload).await.map_err(staging_error)?;
    let token = units.allocate_fork(key, upload.id, size).await?;
    let attached = match fork.attach(&upload, token.clone()).await {
        Ok(attached) => attached,
        Err(error) => {
            match units.cancel_fork(key, upload.id, &token).await {
                Ok(rtdb_blob::ForkCancellation::Fenced) => {}
                outcome => tracing::warn!(%key, ?outcome, "Could not confirm cancellation of the unattached fork upload"),
            }
            return Err(staging_error(error));
        }
    };
    let published = units.transfer_fork(key, upload.id, &token, payload, digest, size).await?;
    fork.resolved(&attached).await.map_err(staging_error)?;
    Ok(published)
}

#[allow(clippy::too_many_arguments)]
async fn publish_staged_with_token(
    units: &UnitSpace,
    immutable: &ImmutableSpace,
    database: Uuid,
    origin: TagOrigin,
    keyring: Option<KeyringId>,
    key: &ObjectKey,
    digest: [u8; 32],
    size: u64,
    token: UploadToken,
) -> Result<(Published, ObjectKey)> {
    let intent = UploadIntent {
        database,
        origin,
        keyring,
        key: key.clone(),
        digest,
        size,
        submission: Submission::Staged(token.clone()),
    };
    let intent_object = match write_intent(immutable, &intent).await {
        Ok(recorded) => recorded,
        Err(error) => {
            if error.is_unknown_write() {
                if let Err(cancel_err) = record_cancellation(immutable, &intent).await {
                    tracing::warn!(
                        %key,
                        %cancel_err,
                        "Could not record durable cancellation after unknown upload-intent write; leaving abort to settlement"
                    );
                    return Err(error);
                }
            }
            if let Err(abort) = units.abort(&token).await {
                tracing::warn!(%key, %abort, "Could not abort the staged upload after recording its intent failed");
            }
            return Err(error);
        }
    };
    let published = units.complete_staged(&token, digest, size).await?;
    Ok((published, intent_object))
}

/// Resumes completion of a durable staged [`UploadIntent`] after a crash, lost reply, or expired
/// provider session. Consults durable [`UploadCancellation`] in `immutable` before sending
/// `complete` so explicit cancellation is separated from a lost completion reply by durable state:
/// - If durably cancelled: returns `Ok(Published)` only when `units.completed(token)` proves THIS
///   exact token already published the object; otherwise returns definite `Err(Error::Closed)`.
/// - If not cancelled: completes via `units.complete_staged(token, intent.digest, intent.size)`.
async fn observe_intent_content(
    units: &UnitSpace,
    intent: &UploadIntent,
    meta: &rtdb_blob::BlobMeta,
    ctx: &ReadContext,
) -> Result<Option<bool>> {
    if meta.size != intent.size {
        return Ok(Some(false));
    }
    match meta.sha256 {
        Some(digest) => Ok(Some(digest == intent.digest)),
        None => match units.read(&intent.key, None, ctx).await {
            Ok(bytes) => Ok(Some(bytes.len() as u64 == intent.size && sha256(&bytes) == intent.digest)),
            Err(Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error),
        },
    }
}

pub async fn resume_staged_intent(
    intent: &UploadIntent,
    units: &UnitSpace,
    immutable: &ImmutableSpace,
    ctx: &ReadContext,
) -> Result<Published> {
    let Submission::Staged(token) = &intent.submission else {
        return Err(Error::Task("resume_staged_intent requires a staged upload intent".into()));
    };
    if is_cancelled(immutable, intent, ctx).await? {
        if let Some(meta) = units.completed(token).await? {
            let (observed_present, content_matches) = match observe_intent_content(units, intent, &meta, ctx).await? {
                Some(matches) => (true, matches),
                None => (false, false),
            };
            return match logkeeper_proto::settle_staged_upload(observed_present, content_matches, true) {
                logkeeper_proto::StagedUploadSettlement::Owned => Ok(Published {
                    digest: intent.digest,
                    size: intent.size,
                    tag: meta.tag,
                    version: meta.version,
                }),
                logkeeper_proto::StagedUploadSettlement::Conflict => {
                    Err(Error::ConflictingObject(intent.key.to_string()))
                }
                logkeeper_proto::StagedUploadSettlement::OtherOperation
                | logkeeper_proto::StagedUploadSettlement::Unsettled => Err(Error::Closed(format!(
                    "staged upload intent for {} was durably cancelled",
                    intent.key
                ))),
            };
        }
        return Err(Error::Closed(format!(
            "staged upload intent for {} was durably cancelled",
            intent.key
        )));
    }
    units.complete_staged(token, intent.digest, intent.size).await
}

/// Passively settles `intent` against `units` (Pass L §3.2) via
/// [`logkeeper_proto::settle_cancelled_upload`]:
/// 1. For [`Submission::Staged`], ALWAYS records a durable [`UploadCancellation`] in `immutable`
///    BEFORE calling `units.abort(token)` (`DELETE`), so a later retry encountering an ended
///    session tells cancellation apart from lost completion via durable local state.
/// 2. Routes `(provider_fenced, observed_present, content_matches, operation_matches)` through
///    [`logkeeper_proto::settle_cancelled_upload`]:
///    - `Committed` (THIS exact upload committed) -> [`Settlement::Written`] even on non-fencing
///      providers (resolving lost-success unknown-forever on S3/Azure/ambiguous GCS);
///    - `ConvergedOther` (fenced + identical immutable object) -> [`Settlement::Written`];
///    - `Conflict | Abandoned` (fenced + rival or absent) -> [`Settlement::Abandoned`];
///    - `Pending` (`AbortOutcome::Unconfirmed` and not owned) -> [`Settlement::Pending`].
/// 3. For [`Submission::Direct`], callers invoke this only behind an epoch/job fence
///    (`provider_fenced = true`), settling matching content as `Written` and absence/conflict as
///    `Abandoned`.
/// Stores no retirement state; pass D decides when to call this and removes the intent and
/// cancellation record through its retirement handle.
pub async fn settle_intent(
    intent: &UploadIntent,
    units: &UnitSpace,
    immutable: &ImmutableSpace,
    ctx: &ReadContext,
) -> Result<Settlement> {
    let (provider_fenced, owned_meta) = match &intent.submission {
        Submission::Direct => (true, None),
        Submission::Staged(token) => {
            record_cancellation(immutable, intent).await?;
            match units.abort(token).await? {
                AbortOutcome::Revoked => (true, None),
                AbortOutcome::AlreadyEnded { completed } => (true, completed),
                AbortOutcome::Unconfirmed => (false, None),
            }
        }
    };
    let (observed_present, content_matches, operation_matches) = if let Some(meta) = owned_meta {
        match observe_intent_content(units, intent, &meta, ctx).await? {
            Some(matches) => (true, matches, true),
            None => (false, false, false),
        }
    } else if !provider_fenced {
        // Provider cancellation is Unconfirmed and this exact upload is not confirmed committed.
        // Any non-owned observation stays CancelSettlement::Pending so an unfenced upload is
        // never dismissed while a racing/delayed write could still land.
        (false, false, false)
    } else {
        match units.head(&intent.key, ctx).await {
            Ok(meta) => match observe_intent_content(units, intent, &meta, ctx).await? {
                Some(matches) => (true, matches, false),
                None => (false, false, false),
            },
            Err(Error::MissingObject(_)) => (false, false, false),
            Err(error) => return Err(error),
        }
    };
    Ok(match logkeeper_proto::settle_cancelled_upload(
        provider_fenced,
        observed_present,
        content_matches,
        operation_matches,
    ) {
        logkeeper_proto::CancelSettlement::Committed
        | logkeeper_proto::CancelSettlement::ConvergedOther => Settlement::Written,
        logkeeper_proto::CancelSettlement::Conflict
        | logkeeper_proto::CancelSettlement::Abandoned => Settlement::Abandoned,
        logkeeper_proto::CancelSettlement::Pending => Settlement::Pending,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_blob::{BlobStore as _, StorageRoot, memory::MemoryBlobStore};

    #[tokio::test]
    async fn staged_publication_records_intent_before_completing_and_settles_exact_digest() {
        let store = MemoryBlobStore::new("ns-pub");
        let (opened, _) = store.open_with_retirement(&StorageRoot::root()).unwrap();
        let (units, spaces) = opened.open_units(|units, _, _| Ok::<_, Error>(units)).unwrap();
        let db = Uuid::from_u128(7);
        let key = ObjectKey::new("tables/t/data/l00.unit").unwrap();
        let payload = Bytes::from_static(b"sealed-unit-bytes");

        let (published, intent_obj) = publish_staged_bytes(
            &units,
            &spaces.immutable,
            db,
            TagOrigin::Writer { epoch: WriterEpoch::new(3) },
            None,
            &key,
            payload.clone(),
        )
        .await
        .unwrap();
        assert_eq!(published.digest, sha256(&payload));

        let ctx = ReadContext::foreground();
        let decoded = read_intent(&spaces.immutable, &intent_obj, &ctx).await.unwrap();
        assert_eq!(decoded.database, db);
        assert_eq!(decoded.origin, TagOrigin::Writer { epoch: WriterEpoch::new(3) });
        assert!(matches!(decoded.submission, Submission::Staged(_)));

        assert_eq!(
            settle_intent(&decoded, &units, &spaces.immutable, &ctx).await.unwrap(),
            Settlement::Written
        );
        assert!(is_cancelled(&spaces.immutable, &decoded, &ctx).await.unwrap());
        // Even after settle_intent recorded cancellation, resume_staged_intent confirms Written
        // because this exact token had already published the object.
        let resumed = resume_staged_intent(&decoded, &units, &spaces.immutable, &ctx).await.unwrap();
        assert_eq!(resumed.tag, published.tag);
    }

    #[tokio::test]
    async fn settle_intent_records_cancellation_before_abort_and_separates_cancelled_from_completed() {
        let store = MemoryBlobStore::new("ns-abort");
        let (opened, _) = store.open_with_retirement(&StorageRoot::root()).unwrap();
        let (units, spaces) = opened.open_units(|units, _, _| Ok::<_, Error>(units)).unwrap();
        let key = ObjectKey::new("tables/t/data/orphan.unit").unwrap();
        let payload = Bytes::from_static(b"uncommitted");
        let token = units.stage(&key, StagePayload::Bytes(payload.clone())).await.unwrap();
        let intent = UploadIntent {
            database: Uuid::from_u128(9),
            origin: TagOrigin::Job { issuer: Uuid::from_u128(11), attempt: JobAttempt::from_uuid(Uuid::from_u128(12)) },
            keyring: None,
            key: key.clone(),
            digest: sha256(&payload),
            size: payload.len() as u64,
            submission: Submission::Staged(token.clone()),
        };
        let ctx = ReadContext::foreground();
        write_intent(&spaces.immutable, &intent).await.unwrap();
        assert!(!is_cancelled(&spaces.immutable, &intent, &ctx).await.unwrap());

        assert_eq!(
            settle_intent(&intent, &units, &spaces.immutable, &ctx).await.unwrap(),
            Settlement::Abandoned
        );
        assert!(is_cancelled(&spaces.immutable, &intent, &ctx).await.unwrap());
        // Because settle_intent durably recorded cancellation and aborted the token, completing
        // or resuming it afterwards MUST fail with Closed even if another upload later writes
        // identical bytes at the same key.
        assert!(units.complete_staged(&token, sha256(&payload), payload.len() as u64).await.is_err());
        units.publish(&key, payload.clone()).await.unwrap();
        assert!(matches!(
            resume_staged_intent(&intent, &units, &spaces.immutable, &ctx).await,
            Err(Error::Closed(_))
        ));
    }

    #[tokio::test]
    async fn settle_intent_reports_abandoned_when_existing_object_has_different_digest() {
        let store = MemoryBlobStore::without_native_sha256("ns-conflict");
        let (opened, _) = store.open_with_retirement(&StorageRoot::root()).unwrap();
        let (units, spaces) = opened.open_units(|units, _, _| Ok::<_, Error>(units)).unwrap();
        let key = ObjectKey::new("tables/t/data/other.unit").unwrap();
        let full_key = ObjectKey::new(format!("units/{key}")).unwrap();
        store.create(&full_key, Bytes::from_static(b"different-bytes")).await.unwrap();
        let intent = UploadIntent {
            database: Uuid::from_u128(1),
            origin: TagOrigin::Writer { epoch: WriterEpoch::GENESIS },
            keyring: None,
            key,
            digest: sha256(b"expected-bytes!"),
            size: 15,
            submission: Submission::Direct,
        };
        assert_eq!(
            settle_intent(&intent, &units, &spaces.immutable, &ReadContext::foreground()).await.unwrap(),
            Settlement::Abandoned
        );
    }

    #[tokio::test]
    async fn settle_intent_returns_pending_on_unconfirmed_abort_and_written_only_when_owned() {
        use std::ops::Range;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage,
            NamespaceId, ReplaceOutcome, Tag, UploadToken,
        };

        struct UnconfirmedAbortStore {
            inner: Arc<dyn BlobStore>,
        }

        #[async_trait::async_trait]
        impl BlobStore for UnconfirmedAbortStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> { self.inner.create(key, bytes).await }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
                let _ = self.inner.abort(token).await?;
                match self.inner.completed(token).await? {
                    Some(meta) => Ok(AbortOutcome::AlreadyEnded { completed: Some(meta) }),
                    None => Ok(AbortOutcome::Unconfirmed),
                }
            }
            async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        }

        let leaf = MemoryBlobStore::new("ns-unconfirmed-intent");
        let (opened, _) = leaf
            .open_decorated(&StorageRoot::root(), |inner| Arc::new(UnconfirmedAbortStore { inner }))
            .unwrap();
        let (units, spaces) = opened.open_units(|units, _, _| Ok::<_, Error>(units)).unwrap();
        let ctx = ReadContext::foreground();

        // 1. Unconfirmed abort with absent key -> Pending (never fabricates Abandoned).
        let key_absent = ObjectKey::new("tables/t/data/racing.unit").unwrap();
        let payload = Bytes::from_static(b"racing-payload");
        let token_absent = units.stage(&key_absent, StagePayload::Bytes(payload.clone())).await.unwrap();
        let intent_absent = UploadIntent {
            database: Uuid::from_u128(20),
            origin: TagOrigin::Writer { epoch: WriterEpoch::new(1) },
            keyring: None,
            key: key_absent.clone(),
            digest: sha256(&payload),
            size: payload.len() as u64,
            submission: Submission::Staged(token_absent),
        };
        assert_eq!(
            settle_intent(&intent_absent, &units, &spaces.immutable, &ctx).await.unwrap(),
            Settlement::Pending
        );

        // 2. Unconfirmed abort when ANOTHER upload wrote identical bytes -> still Pending
        //    (our unfenced upload must not be dismissed while it could still land after erasure).
        units.publish(&key_absent, payload.clone()).await.unwrap();
        assert_eq!(
            settle_intent(&intent_absent, &units, &spaces.immutable, &ctx).await.unwrap(),
            Settlement::Pending
        );

        // 3. Lost success: THIS exact upload committed -> abort reports AlreadyEnded { completed: Some }
        //    -> settles Written instead of staying Pending forever.
        let key_owned = ObjectKey::new("tables/t/data/owned.unit").unwrap();
        let token_owned = units.stage(&key_owned, StagePayload::Bytes(payload.clone())).await.unwrap();
        units.complete_staged(&token_owned, sha256(&payload), payload.len() as u64).await.unwrap();
        let intent_owned = UploadIntent {
            database: Uuid::from_u128(20),
            origin: TagOrigin::Writer { epoch: WriterEpoch::new(1) },
            keyring: None,
            key: key_owned,
            digest: sha256(&payload),
            size: payload.len() as u64,
            submission: Submission::Staged(token_owned),
        };
        assert_eq!(
            settle_intent(&intent_owned, &units, &spaces.immutable, &ctx).await.unwrap(),
            Settlement::Written
        );
    }
}
