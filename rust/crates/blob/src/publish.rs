#[path = "publish_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_step;
use publish_step as step;

use crate::Tag;
use std::{path::Path, time::Duration};

use bytes::Bytes;
use logkeeper_primitives::{Attempt, ImmutableSettlement, MutationSends, Sent, settle_immutable};
use crate::upload::{StagedUploadSettlement, settle_staged_upload};
use rtdb_value::position::PhysicalObjectVersion;

use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::ObjectKey,
    object::{BlobMeta, CreateOutcome, UploadToken, file_sha256, sha256},
    read_back::{ByHead, by_head, holds},
    store::BlobStore,
};

/// Verified receipt of an immutable content-addressed publication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Published {
    pub digest: [u8; 32],
    pub size: u64,
    pub tag: Tag,
    pub version: Option<PhysicalObjectVersion>,
}

/// Sends of one immutable create before its unknown outcome reaches the caller.
const PUBLISH_SENDS: u32 = 3;
const FIRST_RESEND_PAUSE: Duration = Duration::from_millis(100);

/// Creates `key` holding `bytes`, whose digest is `digest`. An adapter sends a create once and answers an unknown
/// outcome with an error satisfying [`Error::is_unknown_write`] (`Error::Remote`, non-denial `Error::Io`, or
/// `OutcomeUnknown`). Sending it again is sound here and only here: `Occupied` is settled by content via
/// [`settle_immutable`], so it does not matter which send landed. Once any send answers unknown, a later definite
/// refusal or unsettled/interrupted read-back speaks for that attempt only and never downgrades the call from unknown
/// (`MutationSends`). A register create has no such identity and is never sent again.
pub(crate) async fn create_content(clock: &dyn bijection_effects::Monotonic, store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes, digest: [u8; 32], sends_limit: u32) -> Result<Published> {
    let mut pause = FIRST_RESEND_PAUSE;
    let mut attempts = 1;
    let mut sends = MutationSends::default();
    let mut prior = None;
    loop {
        let error = match send_content(store, key, bytes.clone(), digest, &mut sends, prior).await {
            CreateSend::Done(result) => return result,
            CreateSend::Unknown(error) => error,
        };
        let Some(next) = step::next_send(attempts, sends_limit) else { return Err(error); };
        prior = Some(error);
        if rtdb_buggify::buggify!("blob::delay_resend") {
            rtdb_effects::yield_now().await;
        }
        clock.sleep(pause).await;
        pause *= 4;
        attempts = next;
    }
}

enum CreateSend {
    Done(Result<Published>),
    Unknown(Error),
}

async fn send_content(
    store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes, digest: [u8; 32],
    sends: &mut MutationSends, prior: Option<Error>,
) -> CreateSend {
    let size = bytes.len() as u64;
    let pending = sends.begin();
    if rtdb_buggify::buggify!("blob::race_content_create") {
        rtdb_effects::yield_now().await;
    }
    let result = match store.create(key, bytes).await {
        Ok(CreateOutcome::Created(tag)) => {
            pending.finish(Sent::Committed);
            Ok(Published { digest, size, tag, version: None })
        }
        Ok(CreateOutcome::Occupied) => {
            let attempt = pending.finish(Sent::Refused);
            settle_occupied(store, key, digest, size, attempt, prior).await
        }
        Err(error) if error.is_unknown_write() => {
            pending.finish(Sent::Unknown);
            return CreateSend::Unknown(error);
        }
        Err(error) => {
            let attempt = pending.finish(Sent::Refused);
            Err(step::failure(attempt == Attempt::Settle, false, prior, error))
        }
    };
    CreateSend::Done(result)
}

async fn settle_occupied(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64,
    attempt: Attempt, prior: Option<Error>,
) -> Result<Published> {
    if rtdb_buggify::buggify!("blob::delay_occupied_check") {
        rtdb_effects::yield_now().await;
    }
    verify_occupied(store, key, digest, size).await.map_err(|error| {
        let conflict = matches!(error, Error::ConflictingObject(_));
        step::failure(attempt == Attempt::Settle, conflict, prior, error)
    })
}

/// Immutable publication once above all provider adapters (Pass L §3.2, invariant 2).
///
/// Adapters implement only create-only [`BlobStore::create`].
/// On `Occupied`, `publish` verifies that the existing object's stored SHA-256 equals the digest
/// of `bytes` (using native provider SHA-256 metadata when available, otherwise reading back once)
/// and refuses `Error::ConflictingObject` on any mismatch. Exists is never silent success.
pub async fn publish(clock: &dyn bijection_effects::Monotonic, store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes) -> Result<Published> {
    let digest = sha256(&bytes);
    create_content(clock, store, key, bytes, digest, PUBLISH_SENDS).await
}

/// Two-pass immutable file publication (Pass L §3.2): hashes the file first, creates from its bytes,
/// and verifies stored SHA-256 on `Occupied`.
pub async fn publish_file(
    clock: &dyn bijection_effects::Monotonic,
    store: &dyn BlobStore,
    key: &ObjectKey,
    source: &Path,
) -> Result<Published> {
    publish_file_with_limit(clock, store, key, source, PUBLISH_SENDS).await
}

pub(crate) async fn publish_file_with_limit(
    clock: &dyn bijection_effects::Monotonic,
    store: &dyn BlobStore, key: &ObjectKey, source: &Path, sends_limit: u32,
) -> Result<Published> {
    let (digest, expected_size) = file_sha256(source)?;
    let bytes = crate::object::read_staged_file(source).await.map_err(|error| Error::io(source, error))?;
    if !step::source_size(bytes.len() as u64, expected_size) || sha256(&bytes) != digest {
        return Err(Error::Unsent(format!(
            "source file {} changed while publishing {key}",
            source.display()
        )));
    }
    create_content(clock, store, key, Bytes::from(bytes), digest, sends_limit).await
}

/// Provider-gathered evidence from reading back a target object after an ended-session completion
/// reply (such as GCS `404`/`410`, S3 `NoSuchUpload`, Azure `InvalidBlockList`, or a completed
/// local upload handle).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EndedUploadObservation {
    /// Target key is absent, disappeared during read-back, or changed ETag/generation mid-read.
    Absent,
    /// Target key is present with `tag`, `content_matches` (expected size + digest + provider
    /// checksum), and `operation_matches` (carries THIS exact upload's `rtdb_upload_op`).
    Present { tag: Tag, content_matches: bool, operation_matches: bool },
}

/// Pure shared ended-upload settlement over [`crate::upload::settle_staged_upload`]:
/// - [`StagedUploadSettlement::Owned`] -> `Ok(CreateOutcome::Created(tag))`
/// - [`StagedUploadSettlement::OtherOperation`] -> `Err(Error::Closed(..))`
/// - [`StagedUploadSettlement::Conflict`] -> `Err(Error::ConflictingObject(..))`
/// - [`StagedUploadSettlement::Unsettled`] -> `Err(Error::Remote { .. })`
///
/// Provider adapters gather provider-specific facts (HTTP status, ETag stability, CRC32C,
/// `rtdb_upload_op`, SHA-256) and delegate classification here so no competing decision tables
/// exist across `memory`, `gcs`, `s3`, `azure`, and `store-fs`.
pub fn settle_ended_upload_observation(
    key: &ObjectKey,
    observation: EndedUploadObservation,
    closed_message: impl Into<String>,
    absent_message: impl Into<String>,
) -> Result<CreateOutcome> {
    let (seen, tag) = match observation {
        EndedUploadObservation::Absent => (None, None),
        EndedUploadObservation::Present { tag, content_matches, operation_matches } => {
            (Some((content_matches, operation_matches)), Some(tag))
        }
    };
    let (observed_present, content_matches, operation_matches) = step::ended_facts(seen);
    match (settle_staged_upload(observed_present, content_matches, operation_matches), tag) {
        (StagedUploadSettlement::Owned, Some(tag)) => Ok(CreateOutcome::Created(tag)),
        (StagedUploadSettlement::OtherOperation, _) => Err(Error::Closed(closed_message.into())),
        (StagedUploadSettlement::Conflict, _) => Err(Error::ConflictingObject(key.to_string())),
        // The rule owns only an object that was seen. Without its tag nothing is settled.
        (StagedUploadSettlement::Owned, None) | (StagedUploadSettlement::Unsettled, _) => Err(Error::Remote {
            key: key.to_string(),
            message: absent_message.into(),
        }),
    }
}

/// Completes a staged upload, keeping two regimes strictly separate:
/// - **Immutable content convergence (`CreateOutcome::Occupied`)**: the provider definitively
///   reported `412`/`Occupied` (this completion changed nothing); service-level policy settles
///   via [`settle_immutable`] (`verify_occupied`).
/// - **Operation-bound unknown settlement (`Error::is_unknown_write`)**: the provider reply was
///   lost or uncertain; settlement routes through [`BlobStore::completed`] and
///   [`settle_staged_upload`], returning `Ok(Published)` iff [`StagedUploadSettlement::Owned`]
///   (THIS exact upload token committed matching size, tag, and SHA-256), `ConflictingObject`
///   on rival bytes, and preserving the original unknown error on `OtherOperation`, `Unsettled`,
///   or interrupted read-back.
/// - **Definite refusals** (`PermissionDenied`, `Closed`, `ForeignUploadToken`, `IoLaneFull`,
///   `MissingObject`, etc.) fail immediately without reading back.
pub async fn publish_staged(
    store: &dyn BlobStore,
    token: &UploadToken,
    expected_digest: [u8; 32],
    expected_size: u64,
) -> Result<Published> {
    token.verify_namespace(store.namespace())?;
    if rtdb_buggify::buggify!("blob::race_stage_completion") {
        rtdb_effects::yield_now().await;
    }
    match store.complete(token).await {
        Ok(CreateOutcome::Created(tag)) => {
            Ok(Published { digest: expected_digest, size: expected_size, tag, version: None })
        }
        Ok(CreateOutcome::Occupied) => verify_occupied(store, token.key(), expected_digest, expected_size).await,
        Err(error) if error.is_unknown_write() => {
            settle_completion(store, token, expected_digest, expected_size, error).await
        }
        Err(error) => Err(error),
    }
}

async fn settle_completion(
    store: &dyn BlobStore, token: &UploadToken, digest: [u8; 32], size: u64, unknown: Error,
) -> Result<Published> {
    let key = token.key();
    let (meta, evidence) = match observe_completion(store, token, digest, size).await {
        Ok(observation) => observation,
        Err(_) => return Err(unknown),
    };
    let (present, same) = step::observed(evidence);
    match (settle_staged_upload(present, same, meta.is_some()), meta) {
        (StagedUploadSettlement::Owned, Some(meta)) => {
            Ok(Published { digest, size, tag: meta.tag, version: meta.version })
        }
        (StagedUploadSettlement::Conflict, _) => Err(Error::ConflictingObject(key.to_string())),
        (StagedUploadSettlement::Owned, None)
        | (StagedUploadSettlement::OtherOperation | StagedUploadSettlement::Unsettled, _) => Err(unknown),
    }
}

async fn observe_completion(
    store: &dyn BlobStore, token: &UploadToken, digest: [u8; 32], size: u64,
) -> Result<(Option<BlobMeta>, Option<bool>)> {
    let meta = store.completed(token).await?;
    let evidence = match &meta {
        Some(owned) => completion_evidence(store, token.key(), digest, size, owned).await?,
        None => rival_evidence(store, token.key(), digest, size).await,
    };
    Ok((meta, evidence))
}

async fn completion_evidence(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64, meta: &BlobMeta,
) -> Result<Option<bool>> {
    match by_head(&digest, Some(size), meta.sha256.as_ref(), meta.size) {
        ByHead::Same => Ok(Some(true)),
        ByHead::Other => Ok(Some(false)),
        ByHead::Unsaid => read_evidence(store, key, digest, size, meta, &ReadContext::foreground()).await,
    }
}

async fn rival_evidence(store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64) -> Option<bool> {
    let result = verify_occupied(store, key, digest, size).await;
    step::rival_content(result.is_ok(), matches!(result, Err(Error::ConflictingObject(_))))
}

async fn read_evidence(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64, meta: &BlobMeta, ctx: &ReadContext,
) -> Result<Option<bool>> {
    let Some((bytes, tag)) = store.get_tagged(key, ctx).await? else { return Ok(None); };
    Ok(step::stable_read(tag == meta.tag, bytes).map(|stored| {
        holds(&digest, Some(size), &sha256(&stored), stored.len() as u64)
    }))
}

pub(crate) async fn verify_occupied(
    store: &dyn BlobStore,
    key: &ObjectKey,
    expected_digest: [u8; 32],
    expected_size: u64,
) -> Result<Published> {
    let (observed, content_matches) = occupied_evidence(store, key, expected_digest, expected_size).await?;
    match (settle_immutable(observed.is_some(), content_matches), observed) {
        (ImmutableSettlement::Won, Some(meta)) => Ok(Published {
            digest: expected_digest,
            size: expected_size,
            tag: meta.tag,
            version: meta.version,
        }),
        (ImmutableSettlement::Conflict, _) => Err(Error::ConflictingObject(key.to_string())),
        // The rule wins only for an object that was seen.
        (ImmutableSettlement::Won, None) | (ImmutableSettlement::Unsettled, _) => Err(Error::MissingObject(key.to_string())),
    }
}

async fn occupied_evidence(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64,
) -> Result<(Option<BlobMeta>, bool)> {
    let ctx = ReadContext::foreground();
    let meta = match store.head(key, &ctx).await {
        Ok(meta) => meta,
        Err(Error::MissingObject(_)) => return Ok((None, false)),
        Err(error) => return Err(error),
    };
    let evidence = match by_head(&digest, Some(size), meta.sha256.as_ref(), meta.size) {
        ByHead::Other => Some(false),
        ByHead::Same if !rtdb_buggify::buggify!("blob::verify_occupied_by_read") => Some(true),
        ByHead::Same | ByHead::Unsaid => read_evidence(store, key, digest, size, &meta, &ctx).await?,
    };
    let (present, same) = step::observed(evidence);
    Ok((present.then_some(meta), same))
}

#[cfg(test)]
mod tests {
    use super::step;

    #[test]
    fn only_a_conflict_displaces_an_unknown_during_settlement() {
        assert_eq!(step::failure(true, false, Some("unknown"), "refused"), "unknown");
        assert_eq!(step::failure(true, true, Some("unknown"), "conflict"), "conflict");
        assert_eq!(step::failure(false, false, Some("unknown"), "refused"), "refused");
        assert_eq!(step::failure(true, false, None, "interrupted"), "interrupted");
        assert_eq!(step::next_send(1, 0), None);
        assert_eq!(step::next_send(u32::MAX - 1, u32::MAX), Some(u32::MAX));
        assert_eq!(step::next_send(u32::MAX, u32::MAX), None);
    }
}
