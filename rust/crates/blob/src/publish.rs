#[path = "publish_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publish_step;
use publish_step as step;
pub(crate) use publish_step::stable_read;

use crate::Tag;
use std::time::Duration;

use bytes::Bytes;
use crate::mutation::{Attempt, ImmutableSettlement, MutationSends, PendingSend, Sent, failed_send, settle_immutable};
use crate::upload::{StagedReceipt, staged_receipt};
use rtdb_storage_encoding::position::PhysicalObjectVersion;

use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use crate::{
    io_region::ReadContext, object::{BlobMeta, CreateOutcome, UploadToken, sha256},
    read_back::{by_head, holds, settled_by_head}, store::BlobStore,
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
const FIRST_RESEND_PAUSE_MS: u64 = 100;

/// Creates `key` holding `bytes`, whose digest is `digest`. An adapter sends a create once and answers an unknown
/// outcome with an error satisfying [`Error::is_unknown_write`] (`Error::Remote`, non-denial `Error::Io`, or
/// `OutcomeUnknown`). Sending it again is sound here and only here: `Occupied` is settled by content via
/// [`settle_immutable`], so it does not matter which send landed. Once any send answers unknown, a later definite
/// refusal or unsettled/interrupted read-back speaks for that attempt only and never downgrades the call from unknown
/// (`MutationSends`). A register create has no such identity and is never sent again.
pub(crate) async fn create_content(clock: &dyn bijection_effects::Monotonic, store: &dyn BlobStore, key: &ObjectKey, bytes: Bytes, digest: [u8; 32], sends_limit: u32) -> Result<Published> {
    let mut turn = step::Resend { sent: 1, pause_ms: FIRST_RESEND_PAUSE_MS };
    let mut sends = MutationSends::default();
    let mut prior = None;
    loop {
        let error = match send_content(store, key, bytes.clone(), digest, &mut sends, prior).await {
            CreateSend::Done(result) => return result,
            CreateSend::Unknown(error) => error,
        };
        let Some(next) = step::next_resend(turn, sends_limit) else { return Err(error); };
        prior = Some(error);
        pause_before_resend(clock, turn.pause_ms).await;
        turn = next;
    }
}

async fn pause_before_resend(clock: &dyn bijection_effects::Monotonic, pause_ms: u64) {
    if rtdb_buggify::buggify!("blob::delay_resend") {
        rtdb_effects::yield_now().await;
    }
    clock.sleep(Duration::from_millis(pause_ms)).await;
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
    match store.create(key, bytes).await {
        Ok(CreateOutcome::Created(tag)) => {
            pending.finish(Sent::Committed);
            CreateSend::Done(Ok(Published { digest, size, tag, version: None }))
        }
        Ok(CreateOutcome::Occupied) => {
            let attempt = pending.finish(Sent::Refused);
            CreateSend::Done(settle_occupied(store, key, digest, size, attempt, prior).await)
        }
        Err(error) => settle_failed_send(pending, prior, error),
    }
}

fn settle_failed_send(pending: PendingSend<'_>, prior: Option<Error>, error: Error) -> CreateSend {
    let unknown = error.is_unknown_write();
    let attempt = pending.finish(failed_send(unknown));
    if unknown { return CreateSend::Unknown(error); }
    CreateSend::Done(Err(step::failure(attempt == Attempt::Settle, false, prior, error)))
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

/// Refuse a changed source before the first immutable create.
pub fn verify_source(key: &ObjectKey, bytes: &[u8], digest: [u8; 32], size: u64) -> Result<()> {
    if !step::source_size(bytes.len() as u64, size) || sha256(bytes) != digest {
        return Err(Error::CorruptUnit { key: key.to_string(), reason: "The sealed bytes changed before upload".into() });
    }
    Ok(())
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
/// - `Owned` -> `Ok(CreateOutcome::Created(tag))`
/// - `OtherOperation` -> `Err(Error::Closed(..))`
/// - `Conflict` -> `Err(Error::ConflictingObject(..))`
/// - `Unsettled` -> `Err(Error::Remote { .. })`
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
    match ended_receipt(observation) {
        StagedReceipt::Owned(tag) => Ok(CreateOutcome::Created(tag)),
        StagedReceipt::OtherOperation => Err(Error::Closed(closed_message.into())),
        StagedReceipt::Conflict => Err(Error::ConflictingObject(key.to_string())),
        StagedReceipt::Unsettled => Err(Error::Remote { key: key.to_string(), message: absent_message.into() }),
    }
}

fn ended_receipt(observation: EndedUploadObservation) -> StagedReceipt<Tag> {
    match observation {
        EndedUploadObservation::Absent => staged_receipt(None, None),
        EndedUploadObservation::Present { tag, content_matches, operation_matches } =>
            staged_receipt(Some(content_matches), operation_matches.then_some(tag)),
    }
}

/// Completes a staged upload, keeping two regimes strictly separate:
/// - **Immutable content convergence (`CreateOutcome::Occupied`)**: the provider definitively
///   reported `412`/`Occupied` (this completion changed nothing); service-level policy settles
///   via [`settle_immutable`] (`verify_occupied`).
/// - **Operation-bound unknown settlement (`Error::is_unknown_write`)**: the provider reply was
///   lost or uncertain; settlement routes through [`BlobStore::completed`] and
///   `staged_receipt`, returning `Ok(Published)` iff it is `Owned`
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
        Err(error) => settle_completion(store, token, expected_digest, expected_size, error).await,
    }
}

async fn settle_completion(
    store: &dyn BlobStore, token: &UploadToken, digest: [u8; 32], size: u64, error: Error,
) -> Result<Published> {
    if !error.is_unknown_write() { return Err(error); }
    let Ok((meta, evidence)) = observe_completion(store, token, digest, size).await else { return Err(error) };
    published_by(staged_receipt(evidence, meta), token.key(), digest, size, error)
}

/// The publication that the receipt proves. Evidence of no outcome leaves the write with its `unknown` error.
fn published_by(
    receipt: StagedReceipt<BlobMeta>, key: &ObjectKey, digest: [u8; 32], size: u64, unknown: Error,
) -> Result<Published> {
    match receipt {
        StagedReceipt::Owned(meta) => Ok(Published { digest, size, tag: meta.tag, version: meta.version }),
        StagedReceipt::Conflict => Err(Error::ConflictingObject(key.to_string())),
        StagedReceipt::OtherOperation | StagedReceipt::Unsettled => Err(unknown),
    }
}

async fn observe_completion(
    store: &dyn BlobStore, token: &UploadToken, digest: [u8; 32], size: u64,
) -> Result<(Option<BlobMeta>, Option<bool>)> {
    let meta = store.completed(token).await?;
    let evidence = match &meta {
        Some(owned) => content_evidence(store, token.key(), digest, size, owned, false).await?,
        None => rival_evidence(store, token.key(), digest, size).await,
    };
    Ok((meta, evidence))
}

/// Whether the object of `meta` holds the content, by its metadata or by its bytes. `reread` asks for the bytes where
/// the metadata agrees.
async fn content_evidence(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64, meta: &BlobMeta, reread: bool,
) -> Result<Option<bool>> {
    match settled_by_head(by_head(&digest, Some(size), meta.sha256.as_ref(), meta.size), reread) {
        Some(same) => Ok(Some(same)),
        None => read_evidence(store, key, digest, size, meta).await,
    }
}

/// An object that is missing is an answer. Every other error stays one.
pub(crate) fn found(read: Result<BlobMeta>) -> Result<Option<BlobMeta>> {
    match read {
        Ok(meta) => Ok(Some(meta)),
        Err(Error::MissingObject(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

async fn rival_evidence(store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64) -> Option<bool> {
    let result = verify_occupied(store, key, digest, size).await;
    step::rival_content(result.is_ok(), matches!(result, Err(Error::ConflictingObject(_))))
}

async fn read_evidence(
    store: &dyn BlobStore, key: &ObjectKey, digest: [u8; 32], size: u64, meta: &BlobMeta,
) -> Result<Option<bool>> {
    let Some((bytes, tag)) = store.get_tagged(key, &ReadContext::foreground()).await? else { return Ok(None); };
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
    let Some(meta) = found(store.head(key, &ReadContext::foreground()).await)? else { return Ok((None, false)) };
    let reread = rtdb_buggify::buggify!("blob::verify_occupied_by_read");
    let evidence = content_evidence(store, key, digest, size, &meta, reread).await?;
    let (present, same) = step::observed(evidence);
    Ok((present.then_some(meta), same))
}

#[cfg(test)]
mod tests {
    use super::*;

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

    #[test]
    fn each_resend_waits_four_times_longer_until_the_limit() {
        let first = step::Resend { sent: 1, pause_ms: 100 };
        let second = step::next_resend(first, 3).unwrap();
        assert_eq!(second, step::Resend { sent: 2, pause_ms: 400 });
        let third = step::next_resend(second, 3).unwrap();
        assert_eq!(third, step::Resend { sent: 3, pause_ms: 1_600 });
        assert_eq!(step::next_resend(third, 3), None);
        let long = step::Resend { sent: 1, pause_ms: u64::MAX / 4 + 1 };
        assert_eq!(step::next_resend(long, 2).unwrap().pause_ms, u64::MAX);
    }

    #[test]
    fn an_upload_owns_its_name_only_by_its_own_operation_and_content() {
        let settle = |observation| {
            settle_ended_upload_observation(&ObjectKey::new("a").unwrap(), observation, "closed", "absent")
        };
        let seen = |content_matches, operation_matches| EndedUploadObservation::Present {
            tag: Tag("t".into()), content_matches, operation_matches,
        };
        assert_eq!(settle(seen(true, true)).unwrap(), CreateOutcome::Created(Tag("t".into())));
        assert!(matches!(settle(seen(true, false)), Err(Error::Closed(_))));
        for own in [false, true] { assert!(matches!(settle(seen(false, own)), Err(Error::ConflictingObject(_)))); }
        assert!(matches!(settle(EndedUploadObservation::Absent), Err(Error::Remote { .. })));
    }
}
