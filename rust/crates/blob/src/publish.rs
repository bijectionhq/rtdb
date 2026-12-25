use crate::Tag;
use std::{path::Path, time::Duration};

use bytes::Bytes;
use logkeeper_proto::{
    Attempt, ImmutableSettlement, MutationSends, Sent, StagedUploadSettlement, settle_immutable,
    settle_staged_upload,
};
use rtdb_value::position::PhysicalObjectVersion;

use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::ObjectKey,
    object::{CreateOutcome, UploadToken, file_sha256, sha256},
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
pub(crate) async fn create_content(store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes, digest: [u8; 32], sends_limit: u32) -> Result<Published> {
    let size = bytes.len() as u64;
    let mut pause = FIRST_RESEND_PAUSE;
    let mut attempts = 1;
    let mut sends = MutationSends::default();
    let mut unknown_error: Option<Error> = None;
    loop {
        let pending = sends.begin();
        if rtdb_effects::buggify!("blob::race_content_create") {
            rtdb_effects::yield_now().await;
        }
        match store.create(key, bytes.clone()).await {
            Ok(CreateOutcome::Created(tag)) => {
                pending.finish(Sent::Committed);
                return Ok(Published { digest, size, tag, version: None });
            }
            Ok(CreateOutcome::Occupied) => {
                let attempt = pending.finish(Sent::Refused);
                if rtdb_effects::buggify!("blob::delay_occupied_check") {
                    rtdb_effects::yield_now().await;
                }
                return match verify_occupied(store, key, digest, size).await {
                    Ok(published) => Ok(published),
                    Err(conflict @ Error::ConflictingObject(_)) => Err(conflict),
                    Err(error) if attempt == Attempt::Settle => Err(unknown_error.unwrap_or(error)),
                    Err(error) => Err(error),
                };
            }
            Err(error) if error.is_unknown_write() => {
                pending.finish(Sent::Unknown);
                if attempts < sends_limit {
                    unknown_error = Some(error);
                    if rtdb_effects::buggify!("blob::delay_resend") {
                        rtdb_effects::yield_now().await;
                    }
                    tokio::time::sleep(pause).await;
                    pause *= 4;
                    attempts += 1;
                } else {
                    return Err(error);
                }
            }
            Err(error) => {
                if matches!(pending.finish(Sent::Refused), Attempt::Settle) {
                    return Err(unknown_error.unwrap_or(error));
                }
                return Err(error);
            }
        }
    }
}

/// Immutable publication once above all provider adapters (Pass L §3.2, invariant 2).
///
/// Adapters implement only create-only [`BlobStore::create`].
/// On `Occupied`, `publish` verifies that the existing object's stored SHA-256 equals the digest
/// of `bytes` (using native provider SHA-256 metadata when available, otherwise reading back once)
/// and refuses `Error::ConflictingObject` on any mismatch. Exists is never silent success.
pub async fn publish(store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes) -> Result<Published> {
    let digest = sha256(&bytes);
    create_content(store, key, bytes, digest, PUBLISH_SENDS).await
}

/// Two-pass immutable file publication (Pass L §3.2): hashes the file first, creates from its bytes,
/// and verifies stored SHA-256 on `Occupied`.
pub async fn publish_file(
    store: &dyn BlobStore,
    key: &ObjectKey,
    source: &Path,
) -> Result<Published> {
    publish_file_with_limit(store, key, source, PUBLISH_SENDS).await
}

pub(crate) async fn publish_file_with_limit(
    store: &dyn BlobStore, key: &ObjectKey, source: &Path, sends_limit: u32,
) -> Result<Published> {
    let (digest, expected_size) = file_sha256(source)?;
    let bytes = crate::object::read_staged_file(source).await.map_err(|error| Error::io(source, error))?;
    if bytes.len() as u64 != expected_size || sha256(&bytes) != digest {
        return Err(Error::Unsent(format!(
            "source file {} changed while publishing {key}",
            source.display()
        )));
    }
    create_content(store, key, Bytes::from(bytes), digest, sends_limit).await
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

/// Pure shared ended-upload settlement over [`logkeeper_proto::settle_staged_upload`]:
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
    let (observed_present, content_matches, operation_matches, tag) = match observation {
        EndedUploadObservation::Absent => (false, false, false, None),
        EndedUploadObservation::Present { tag, content_matches, operation_matches } => {
            (true, content_matches, operation_matches, Some(tag))
        }
    };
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
    if rtdb_effects::buggify!("blob::race_stage_completion") {
        rtdb_effects::yield_now().await;
    }
    match store.complete(token).await {
        Ok(CreateOutcome::Created(tag)) => {
            Ok(Published { digest: expected_digest, size: expected_size, tag, version: None })
        }
        Ok(CreateOutcome::Occupied) => verify_occupied(store, token.key(), expected_digest, expected_size).await,
        Err(error) if error.is_unknown_write() => match store.completed(token).await {
            Ok(Some(meta)) => {
                let (observed_present, content_matches) = if meta.size != expected_size {
                    (true, false)
                } else if let Some(stored) = meta.sha256 {
                    (true, stored == expected_digest)
                } else {
                    let ctx = ReadContext::foreground();
                    match store.get_tagged(token.key(), &ctx).await {
                        Ok(Some((bytes, tag))) if tag == meta.tag => {
                            (true, bytes.len() as u64 == expected_size && sha256(&bytes) == expected_digest)
                        }
                        Ok(_) | Err(_) => (false, false),
                    }
                };
                match settle_staged_upload(observed_present, content_matches, true) {
                    StagedUploadSettlement::Owned => Ok(Published {
                        digest: expected_digest,
                        size: expected_size,
                        tag: meta.tag,
                        version: meta.version,
                    }),
                    StagedUploadSettlement::Conflict => {
                        Err(Error::ConflictingObject(token.key().to_string()))
                    }
                    StagedUploadSettlement::OtherOperation | StagedUploadSettlement::Unsettled => {
                        Err(error)
                    }
                }
            }
            Ok(None) => {
                // Provider reports this token did not publish the object: distinguish rival bytes
                // (Conflict) from OtherOperation / Unsettled / interrupted read-back (preserve unknown).
                let (observed_present, content_matches) =
                    match verify_occupied(store, token.key(), expected_digest, expected_size).await {
                        Ok(_) => (true, true),
                        Err(Error::ConflictingObject(_)) => (true, false),
                        Err(_) => (false, false),
                    };
                match settle_staged_upload(observed_present, content_matches, false) {
                    StagedUploadSettlement::Conflict => {
                        Err(Error::ConflictingObject(token.key().to_string()))
                    }
                    StagedUploadSettlement::Owned
                    | StagedUploadSettlement::OtherOperation
                    | StagedUploadSettlement::Unsettled => Err(error),
                }
            }
            Err(_) => Err(error),
        },
        Err(error) => Err(error),
    }
}

pub(crate) async fn verify_occupied(
    store: &dyn BlobStore,
    key: &ObjectKey,
    expected_digest: [u8; 32],
    expected_size: u64,
) -> Result<Published> {
    let ctx = ReadContext::foreground();
    let (observed, content_matches) = match store.head(key, &ctx).await {
        Ok(meta) => {
            if meta.size != expected_size {
                (Some(meta), false)
            } else {
                match meta.sha256 {
                    Some(digest) if digest != expected_digest => (Some(meta), false),
                    Some(_) if !rtdb_effects::buggify!("blob::verify_occupied_by_read") => (Some(meta), true),
                    _ => match store.get_tagged(key, &ctx).await {
                        Ok(Some((stored, tag))) if tag == meta.tag => {
                            let matches =
                                stored.len() as u64 == expected_size && sha256(&stored) == expected_digest;
                            (Some(meta), matches)
                        }
                        Ok(Some(_) | None) => (None, false),
                        Err(error) => return Err(error),
                    },
                }
            }
        }
        Err(Error::MissingObject(_)) => (None, false),
        Err(error) => return Err(error),
    };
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
