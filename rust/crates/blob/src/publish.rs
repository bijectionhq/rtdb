use crate::Tag;
use std::{path::Path, time::Duration};

use bytes::Bytes;
use logkeeper_proto::{Attempt, ImmutableSettlement, MutationSends, Sent, settle_immutable};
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
async fn create_content(store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes, digest: [u8; 32]) -> Result<Published> {
    let size = bytes.len() as u64;
    let mut pause = FIRST_RESEND_PAUSE;
    let mut attempts = 1;
    let mut sends = MutationSends::default();
    let mut unknown_error: Option<Error> = None;
    loop {
        match store.create(key, bytes.clone()).await {
            Ok(CreateOutcome::Created(tag)) => {
                sends.record(Sent::Committed);
                return Ok(Published { digest, size, tag, version: None });
            }
            Ok(CreateOutcome::Occupied) => match verify_occupied(store, key, digest, size).await {
                Ok(published) => return Ok(published),
                Err(conflict @ Error::ConflictingObject(_)) => return Err(conflict),
                Err(error) => {
                    return Err(if sends.preserves_doubt() {
                        unknown_error.unwrap_or(error)
                    } else {
                        error
                    });
                }
            },
            Err(error) if error.is_unknown_write() => {
                sends.record(Sent::Unknown);
                if attempts < PUBLISH_SENDS {
                    unknown_error = Some(error);
                    tokio::time::sleep(pause).await;
                    pause *= 4;
                    attempts += 1;
                } else {
                    return Err(error);
                }
            }
            Err(error) => {
                if matches!(sends.record(Sent::Refused), Attempt::Settle) {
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
    create_content(store, key, bytes, digest).await
}

/// Two-pass immutable file publication (Pass L §3.2): hashes the file first, creates from its bytes,
/// and verifies stored SHA-256 on `Occupied`.
pub async fn publish_file(
    store: &dyn BlobStore,
    key: &ObjectKey,
    source: &Path,
) -> Result<Published> {
    let (digest, expected_size) = file_sha256(source)?;
    let bytes = tokio::fs::read(source).await.map_err(|error| Error::io(source, error))?;
    if bytes.len() as u64 != expected_size || sha256(&bytes) != digest {
        return Err(Error::Task(format!(
            "source file {} changed while publishing {key}",
            source.display()
        )));
    }
    create_content(store, key, Bytes::from(bytes), digest).await
}

/// Completes a staged upload and verifies stored content identity on `Occupied` or settles an
/// unknown completion outcome (`Error::Remote`, `Error::Io`, or `OutcomeUnknown`) strictly via
/// operation- and content-bound [`BlobStore::completed`]. Definite refusals (`PermissionDenied`,
/// `Closed`, `ForeignUploadToken`, `IoLaneFull`, `MissingObject`, etc.) are returned immediately
/// without reading back, so an aborted or unauthorized token never succeeds merely because
/// matching bytes exist. On an unknown completion, `Ok(Published)` is returned only when
/// `store.completed(token)` proves THIS exact upload token published the object with matching
/// size and SHA-256; rival bytes at the key surface `Error::ConflictingObject`, while absence,
/// unreadable keys, or matching bytes published by another upload preserve the unknown error.
pub async fn publish_staged(
    store: &dyn BlobStore,
    token: &UploadToken,
    expected_digest: [u8; 32],
    expected_size: u64,
) -> Result<Published> {
    token.verify_namespace(store.namespace())?;
    match store.complete(token).await {
        Ok(CreateOutcome::Created(tag)) => {
            Ok(Published { digest: expected_digest, size: expected_size, tag, version: None })
        }
        Ok(CreateOutcome::Occupied) => verify_occupied(store, token.key(), expected_digest, expected_size).await,
        Err(error) if error.is_unknown_write() => match store.completed(token).await {
            Ok(Some(meta)) => {
                if meta.size != expected_size
                    || meta.sha256.is_some_and(|stored| stored != expected_digest)
                {
                    return Err(Error::ConflictingObject(token.key().to_string()));
                }
                if meta.sha256.is_some() {
                    Ok(Published {
                        digest: expected_digest,
                        size: expected_size,
                        tag: meta.tag,
                        version: meta.version,
                    })
                } else {
                    verify_occupied(store, token.key(), expected_digest, expected_size).await
                }
            }
            Ok(None) => match verify_occupied(store, token.key(), expected_digest, expected_size).await {
                Err(conflict @ Error::ConflictingObject(_)) => Err(conflict),
                _ => Err(error),
            },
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
                    Some(digest) => (Some(meta), digest == expected_digest),
                    None => match store.read(key, None, &ctx).await {
                        Ok(stored) => {
                            let matches = stored.len() as u64 == expected_size && sha256(&stored) == expected_digest;
                            (Some(meta), matches)
                        }
                        Err(Error::MissingObject(_)) => (None, false),
                        Err(error) => return Err(error),
                    },
                }
            }
        }
        Err(Error::MissingObject(_)) => (None, false),
        Err(error) => return Err(error),
    };
    match settle_immutable(observed.is_some(), content_matches) {
        ImmutableSettlement::Won => {
            let meta = observed.expect("ImmutableSettlement::Won requires an observed object");
            Ok(Published {
                digest: expected_digest,
                size: expected_size,
                tag: meta.tag,
                version: meta.version,
            })
        }
        ImmutableSettlement::Conflict => Err(Error::ConflictingObject(key.to_string())),
        ImmutableSettlement::Unsettled => Err(Error::MissingObject(key.to_string())),
    }
}
