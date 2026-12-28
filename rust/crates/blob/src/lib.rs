//! Provider-neutral byte-storage contract, disjoint spaces, tag-CAS registers and I/O admission (Pass L).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, reason = "Only tests call it. A broken promise fails the test.")]
pub mod contract;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contract_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod digest_step;
pub mod durable;
pub mod error;
#[cfg(any(test, feature = "test-support"))]
pub mod consulted;
#[allow(clippy::indexing_slicing, reason = "A class is an `IoClass` as a number, or a position in the same three classes.")]
pub mod io_lane;
pub mod io_region;
pub mod key;
pub mod memory;
pub mod mutation;
pub mod namespace;
pub mod object;
pub mod probe;
pub mod profile;
pub mod provider;
pub mod publish;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_back;
pub mod read_lease;
pub mod read_reservation;
pub mod scoped;
pub mod spaces;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod spaces_step;
pub mod store;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod upload;

/// The largest object that a whole read is sure to get back from every provider. A provider may take more, and none takes less.
/// An object that a database needs to open stays below it.
pub const WHOLE_OBJECT_BYTES: usize = 512 << 20;

pub use error::{Error, LeaseCutoff, Result, SUCCESSOR_MOVED};
pub use io_lane::{IoClass, IoLane};
pub use io_region::{
    HeldView, IoAdmission, IoRegion, ReadContext, ReadContextGuard, ReadContextSlot,
    ReadContextSource, RootReadAuthority,
};
pub use key::{FamilySpace, ObjectKey, StorageRoot};
pub use namespace::NamespaceId;
pub use bijection_object_store::{Tag, TaggedObject};
pub use upload::{CancelSettlement, ForkCancellation};
pub use object::{
    AbortOutcome, BlobMeta, ChildCursor, ChildPage, ChildRequest, ChildTail, CreateOutcome, Dated,
    DeleteOutcome, EraseOutcome, ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken,
    Gathering, ListContinuation, ListPage, Listing, ListingWalk, Observed, ReadSince, ReplaceOutcome, StagePayload, UPLOAD_OPERATION_METADATA_KEY, Walked,
    UploadOperationId, UploadToken, digest_mismatch,
    sha256, wrong_size,
};
pub use profile::{
    Durability, Holds, LocalFile, LocalFileReader, LocalFiles, Locality, ProviderProfile,
    RetentionHolds, StageExpiry, VersionContinuation, VersionEntry, VersionInventory, VersionPage, Versioning,
};
pub use publish::{
    EndedUploadObservation, Published, publish, publish_staged,
    settle_ended_upload_observation,
};
pub use read_lease::ReadLease;
pub use read_reservation::{ObjectReadAllocation, ReadReservation, RetainedBytes, reserve_read};
pub use scoped::ScopedKey;
pub use spaces::{
    ImmutableSpace, LeaseSpace, OpenedProvider, ProviderSpaces, RegisterSpace, RetirementHandle, UnitSpace,
};
pub use store::{BlobRetirement, BlobStore, DEFAULT_LIST_PAGE_LIMIT, list_all};

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::memory::MemoryBlobStore;

    #[tokio::test]
    async fn publish_accepts_identical_retry_and_refuses_conflict() {
        for store in [
            MemoryBlobStore::new("ns-native"),
            MemoryBlobStore::without_native_sha256("ns-readback"),
        ] {
            let key = ObjectKey::new("a/b.bin").unwrap();
            let first = publish(rtdb_effects::system::monotonic().as_ref(), store.as_ref(), &key, Bytes::from_static(b"hello")).await.unwrap();
            let retry = publish(rtdb_effects::system::monotonic().as_ref(), store.as_ref(), &key, Bytes::from_static(b"hello")).await.unwrap();
            assert_eq!(first.digest, retry.digest);
            assert_eq!(first.size, 5);
            let conflict = publish(rtdb_effects::system::monotonic().as_ref(), store.as_ref(), &key, Bytes::from_static(b"other")).await;
            assert!(matches!(conflict, Err(Error::ConflictingObject(_))));
        }
    }

    #[test]
    fn upload_source_must_match_the_sealed_length_and_digest() {
        let key = ObjectKey::new("files/one").unwrap();
        let digest = sha256(b"hello");
        publish::verify_source(&key, b"hello", digest, 5).unwrap();
        assert!(matches!(publish::verify_source(&key, b"hello", digest, 4), Err(Error::CorruptUnit { .. })));
        assert!(matches!(publish::verify_source(&key, b"other", digest, 5), Err(Error::CorruptUnit { .. })));
    }

    #[tokio::test]
    async fn register_reads_absent_and_preserves_values_on_create_and_tag_conflicts() {
        let store = MemoryBlobStore::new("ns-reg");
        let (opened, _) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::parse("cell-1").unwrap()).unwrap();
        let reg = opened.registers;
        let key = ObjectKey::new("head").unwrap();
        let ctx = ReadContext::foreground();

        assert_eq!(reg.get_tagged(&key, &ctx).await.unwrap(), None);
        let CreateOutcome::Created(t1) = reg.create(&key, Bytes::from_static(b"v1")).await.unwrap() else {
            panic!("expected created");
        };
        assert_eq!(reg.create(&key, Bytes::from_static(b"v1-dup")).await.unwrap(), CreateOutcome::Occupied);
        assert_eq!(reg.get_tagged(&key, &ctx).await.unwrap(), Some((Bytes::from_static(b"v1"), t1.clone())));

        let ReplaceOutcome::Replaced(t2) = reg.replace(&key, &t1, Bytes::from_static(b"v2")).await.unwrap() else {
            panic!("expected swap");
        };
        assert_eq!(reg.replace(&key, &t1, Bytes::from_static(b"stale")).await.unwrap(), ReplaceOutcome::Conflict);
        assert_eq!(reg.get_tagged(&key, &ctx).await.unwrap(), Some((Bytes::from_static(b"v2"), t2.clone())));

        assert_eq!(reg.delete_tagged(&key, &t1).await.unwrap(), DeleteOutcome::Conflict);
        assert_eq!(reg.delete_tagged(&key, &t2).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(reg.get_tagged(&key, &ctx).await.unwrap(), None);
        assert_eq!(reg.delete_tagged(&key, &t2).await.unwrap(), DeleteOutcome::Missing);
    }

    #[tokio::test]
    async fn spaces_are_disjoint_and_retirement_observes_holds() {
        let store = MemoryBlobStore::new("ns-space");
        let (opened, retirement) = store.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let (units, spaces) = opened.open_units(|units, _, _, _| Ok::<_, Error>(units)).unwrap();
        let key = ObjectKey::new("same-name").unwrap();

        units.publish(&key, Bytes::from_static(b"unit")).await.unwrap();
        spaces.immutable.publish(&key, Bytes::from_static(b"imm")).await.unwrap();
        spaces.registers.create(&key, Bytes::from_static(b"reg")).await.unwrap();

        let ctx = ReadContext::foreground();
        assert_eq!(units.read(&key, None, &ctx).await.unwrap(), Bytes::from_static(b"unit"));
        assert_eq!(spaces.immutable.read(&key, None, &ctx).await.unwrap(), Bytes::from_static(b"imm"));
        assert_eq!(spaces.registers.get_tagged(&key, &ctx).await.unwrap().unwrap().0, Bytes::from_static(b"reg"));

        let full_unit = units.qualify(&key).unwrap();
        let meta = store.head(&full_unit, &ctx).await.unwrap();
        let Holds::Retention(holds) = &spaces.profile.holds else {
            panic!("expected retention holds");
        };
        let until = Timestamp(5_000_000);
        holds.place_hold(&full_unit, meta.version.as_ref().unwrap(), until).await.unwrap();

        store.set_clock_micros(1_000_000);
        assert_eq!(retirement.erase(FamilySpace::Unit, &key).await.unwrap(), EraseOutcome::Held { until });

        store.set_clock_micros(6_000_000);
        assert_eq!(retirement.erase(FamilySpace::Unit, &key).await.unwrap(), EraseOutcome::Settled);
        assert!(matches!(units.read(&key, None, &ctx).await, Err(Error::MissingObject(_))));
    }

    #[tokio::test]
    async fn staged_upload_token_is_namespace_bound_and_revocable() {
        let s1 = MemoryBlobStore::new("ns-1");
        let s2 = MemoryBlobStore::new("ns-2");
        let key = ObjectKey::new("staged/item").unwrap();
        let token = s1.stage(&key, StagePayload(Bytes::from_static(b"abc"))).await.unwrap();
        let ctx = ReadContext::foreground();
        assert!(matches!(s1.read(&key, None, &ctx).await, Err(Error::MissingObject(_))));
        assert!(matches!(s2.complete(&token).await, Err(Error::ForeignUploadToken { .. })));

        assert_eq!(s1.abort(&token).await.unwrap(), AbortOutcome::Revoked);
        assert_eq!(s1.abort(&token).await.unwrap(), AbortOutcome::AlreadyEnded { completed: None });
        assert!(s1.complete(&token).await.is_err());
        assert_eq!(s1.completed(&token).await.unwrap(), None);

        let token2 = s1.stage(&key, StagePayload(Bytes::from_static(b"abc"))).await.unwrap();
        let published = publish_staged(s1.as_ref(), &token2, sha256(b"abc"), 3).await.unwrap();
        assert_eq!(published.size, 3);
        let meta2 = s1.completed(&token2).await.unwrap().expect("token2 completed");
        assert_eq!(meta2.tag, published.tag);
        assert_eq!(s1.completed(&token).await.unwrap(), None);
        let ended = s1.abort(&token2).await.unwrap();
        assert!(ended.is_fenced());
        assert_eq!(ended.completed(), Some(&meta2));
        assert_eq!(ended, AbortOutcome::AlreadyEnded { completed: Some(meta2) });
        for (outcome, fenced) in [
            (AbortOutcome::Revoked, true),
            (AbortOutcome::AlreadyEnded { completed: None }, true),
            (AbortOutcome::Unconfirmed, false),
        ] {
            assert_eq!(outcome.is_fenced(), fenced);
            assert_eq!(outcome.completed(), None);
        }
        assert_eq!(s1.abort(&token).await.unwrap(), AbortOutcome::AlreadyEnded { completed: None });
    }

    /// The memory store with one scripted [`Fate`] for each create or completion. Past the script it answers honestly.
    struct LostReplies {
        inner: Arc<MemoryBlobStore>,
        script: std::sync::Mutex<std::collections::VecDeque<Fate>>,
        sends: std::sync::atomic::AtomicUsize,
    }

    /// `Refused` is a definite denial. The others answer `Remote`: the write landed, vanished, or lost to another object.
    #[derive(Clone, Copy, Debug)]
    enum Fate { Lands, Vanishes, Rival, Refused }

    impl LostReplies {
        fn new(script: &[Fate]) -> Self {
            Self {
                inner: MemoryBlobStore::without_native_sha256("ns-lost"),
                script: std::sync::Mutex::new(script.iter().copied().collect()),
                sends: std::sync::atomic::AtomicUsize::new(0),
            }
        }

        fn sends(&self) -> usize { self.sends.load(std::sync::atomic::Ordering::Relaxed) }

        async fn answer<T>(&self, key: &ObjectKey, write: impl Future<Output = Result<T>>) -> Result<T> {
            self.sends.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let fate = self.script.lock().unwrap().pop_front();
            match fate {
                None => return write.await,
                Some(Fate::Refused) => return Err(Error::PermissionDenied { key: key.to_string(), message: "denied".into() }),
                Some(Fate::Lands) => { write.await?; }
                Some(Fate::Rival) => { self.inner.create(key, Bytes::from_static(b"rival")).await?; }
                Some(Fate::Vanishes) => {}
            }
            Err(Error::Remote { key: key.to_string(), message: "the reply was lost".into() })
        }
    }

    #[async_trait]
    impl BlobStore for LostReplies {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
            self.answer(key, self.inner.create(key, bytes)).await
        }
        async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
            self.answer(token.key(), self.inner.complete(token)).await
        }
        async fn replace(&self, _: &ObjectKey, _: &Tag, _: Bytes) -> Result<ReplaceOutcome> { unreachable!() }
        async fn delete_tagged(&self, _: &ObjectKey, _: &Tag) -> Result<DeleteOutcome> { unreachable!() }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
            self.inner.read(key, range, ctx).await
        }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }
        async fn list_page(&self, _: Option<&ObjectKey>, _: Option<&ListContinuation>, _: usize, _: &ReadContext) -> Result<ListPage> {
            unreachable!()
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
        async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
            self.inner.allocate_fork(key, id, size).await
        }
        async fn transfer_fork(
            &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
        ) -> Result<ForkReply<CreateOutcome>> {
            self.answer(token.key(), self.inner.transfer_fork(token, payload, expected)).await
        }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
            let _ = self.inner.cancel_fork(token).await?;
            Ok(token.reply((), ForkCancellation::Unconfirmed))
        }
        async fn completed_fork(
            &self, token: &ForkUploadToken, expected: ExpectedObject,
        ) -> Result<ForkReply<Option<BlobMeta>>> {
            self.inner.completed_fork(token, expected).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    /// An unknown create is sent again and settled by content, whether or not an earlier send landed. Controls: another
    /// object at the key is a conflict, a denial is never sent again, and a bounded run of lost replies stays unknown.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_publication_is_sent_again_and_settled_by_its_content() {
        use Fate::{Lands, Refused, Rival, Vanishes};
        let key = ObjectKey::new("a/b.bin").unwrap();
        let bytes = Bytes::from_static(b"hello");
        for (script, sends) in [(&[Lands][..], 2), (&[Vanishes][..], 2), (&[Vanishes, Lands][..], 3)] {
            let store = LostReplies::new(script);
            let published = publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes.clone()).await.unwrap();
            assert_eq!((published.digest, published.size), (sha256(&bytes), 5), "{script:?}");
            assert_eq!(store.inner.read(&key, None, &ReadContext::foreground()).await.unwrap(), bytes);
            assert_eq!(store.sends(), sends, "{script:?}");
        }
        let store = LostReplies::new(&[Rival]);
        assert!(matches!(publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes.clone()).await, Err(Error::ConflictingObject(_))));
        let store = LostReplies::new(&[Refused]);
        assert!(matches!(publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes.clone()).await, Err(Error::PermissionDenied { .. })));
        assert_eq!(store.sends(), 1);
        let store = LostReplies::new(&[Vanishes; 4]);
        assert!(matches!(publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes).await, Err(Error::Remote { .. })));
        assert_eq!(store.sends(), 3);
    }

    /// Once an immutable create answered unknown (`Error::Remote` or `OutcomeUnknown`), a definite refusal or
    /// interrupted/absent read-back on a resend speaks for that attempt only and never downgrades the call to a
    /// definite non-application error.
    #[tokio::test(start_paused = true)]
    async fn an_immutable_create_preserves_unknown_when_a_resend_is_refused() {
        use Fate::{Lands, Refused, Vanishes};
        let key = ObjectKey::new("a/doubt.bin").unwrap();
        let bytes = Bytes::from_static(b"hello");
        for script in [&[Lands, Refused][..], &[Vanishes, Refused][..]] {
            let store = LostReplies::new(script);
            let result = publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes.clone()).await;
            assert!(matches!(result, Err(Error::Remote { .. })), "{script:?}: {result:?}");
            assert_eq!(store.sends(), 2, "{script:?}");
        }

        // Lost ack surfaced as OutcomeUnknown (Faulty::lost_ack) and interrupted read-back after Occupied
        // both preserve the unknown write error instead of downgrading doubt.
        struct InterruptedReadback {
            inner: Arc<MemoryBlobStore>,
            creates: std::sync::Mutex<std::collections::VecDeque<Result<CreateOutcome>>>,
            head_error: std::sync::Mutex<Option<Error>>,
        }
        #[async_trait]
        impl BlobStore for InterruptedReadback {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
                let scripted = self.creates.lock().unwrap().pop_front();
                match scripted {
                    Some(reply) => reply,
                    None => self.inner.create(key, bytes).await,
                }
            }
            async fn replace(&self, _: &ObjectKey, _: &Tag, _: Bytes) -> Result<ReplaceOutcome> { unreachable!() }
            async fn delete_tagged(&self, _: &ObjectKey, _: &Tag) -> Result<DeleteOutcome> { unreachable!() }
            async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
                self.inner.read(key, range, ctx).await
            }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
                let err = self.head_error.lock().unwrap().take();
                if let Some(err) = err {
                    return Err(err);
                }
                self.inner.head(key, ctx).await
            }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
                self.inner.get_tagged(key, ctx).await
            }
            async fn list_page(&self, _: Option<&ObjectKey>, _: Option<&ListContinuation>, _: usize, _: &ReadContext) -> Result<ListPage> {
                unreachable!()
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.inner.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        const TEST_ACK_LOST: rtdb_value::error::Code = public::OUTCOME_UNKNOWN.named("rtdb.blob/ack-lost");
        let outcome_unknown = || {
            Error::Anomaly(rtdb_value::error::Anomaly::from_code(
                TEST_ACK_LOST,
                "injected ack loss",
            ))
        };
        let store = InterruptedReadback {
            inner: MemoryBlobStore::new("ns-interrupted-readback"),
            creates: std::sync::Mutex::new(std::collections::VecDeque::from([
                Err(outcome_unknown()),
                Ok(CreateOutcome::Occupied),
            ])),
            head_error: std::sync::Mutex::new(Some(Error::PermissionDenied {
                key: key.to_string(),
                message: "readback denied".into(),
            })),
        };
        let err = publish(rtdb_effects::system::monotonic().as_ref(), &store, &key, bytes.clone()).await.unwrap_err();
        assert!(err.is_unknown_write(), "interrupted read-back must preserve unknown write error: {err:?}");

        let vanished = InterruptedReadback {
            inner: MemoryBlobStore::new("ns-vanished-readback"),
            creates: std::sync::Mutex::new(std::collections::VecDeque::from([
                Err(outcome_unknown()),
                Ok(CreateOutcome::Occupied),
            ])),
            head_error: std::sync::Mutex::new(Some(Error::MissingObject(key.to_string()))),
        };
        let err = publish(rtdb_effects::system::monotonic().as_ref(), &vanished, &key, bytes.clone()).await.unwrap_err();
        assert!(err.is_unknown_write(), "absent read-back after doubt must preserve unknown write error: {err:?}");

        // Control: Error::Io(PermissionDenied) is a definite denial, not an unknown write.
        let io_denied = Error::io("/denied", std::io::Error::new(std::io::ErrorKind::PermissionDenied, "eacces"));
        assert!(!io_denied.is_unknown_write());
        let store_denied = InterruptedReadback {
            inner: MemoryBlobStore::new("ns-io-denied"),
            creates: std::sync::Mutex::new(std::collections::VecDeque::from([Err(io_denied)])),
            head_error: std::sync::Mutex::new(None),
        };
        let err = publish(rtdb_effects::system::monotonic().as_ref(), &store_denied, &key, bytes).await.unwrap_err();
        assert!(!err.is_unknown_write());
    }

    /// A completion whose reply is lost is settled by the content it left. Controls: a completion that did not land keeps
    /// its unknown error, another object at the key surfaces `ConflictingObject`, and definite refusals (denial or aborted
    /// token) never succeed even when matching bytes already occupy the key.
    #[tokio::test]
    async fn an_unknown_completion_is_settled_by_its_content() {
        let key = ObjectKey::new("staged/item").unwrap();
        let digest = sha256(b"hello");
        let store = LostReplies::new(&[Fate::Lands]);
        let token = store.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        let published = publish_staged(&store, &token, digest, 5).await.unwrap();
        assert_eq!(store.sends(), 1);
        assert_eq!(published.digest, digest);

        let store = LostReplies::new(&[Fate::Vanishes]);
        let token = store.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(publish_staged(&store, &token, digest, 5).await, Err(Error::Remote { .. })));

        let store = LostReplies::new(&[Fate::Rival]);
        let token = store.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(publish_staged(&store, &token, digest, 5).await, Err(Error::ConflictingObject(_))));

        // Definite refusal or aborted token must NOT settle to Published even if matching bytes exist.
        let store = LostReplies::new(&[Fate::Refused]);
        store.inner.create(&key, Bytes::from_static(b"hello")).await.unwrap();
        let token = store.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        assert!(matches!(publish_staged(&store, &token, digest, 5).await, Err(Error::PermissionDenied { .. })));

        let mem = MemoryBlobStore::new("ns-aborted-occupied");
        let aborted = mem.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        assert_eq!(mem.abort(&aborted).await.unwrap(), AbortOutcome::Revoked);
        mem.create(&key, Bytes::from_static(b"hello")).await.unwrap();
        assert!(matches!(publish_staged(mem.as_ref(), &aborted, digest, 5).await, Err(Error::Closed(_))));

        // Even when an unknown write error occurs while another upload wrote identical bytes,
        // publish_staged must not falsely credit the non-owning token via content-only read-back.
        let store = LostReplies::new(&[Fate::Vanishes]);
        let sibling_token = store.stage(&key, StagePayload(Bytes::from_static(b"hello"))).await.unwrap();
        store.inner.create(&key, Bytes::from_static(b"hello")).await.unwrap();
        assert!(matches!(publish_staged(&store, &sibling_token, digest, 5).await, Err(Error::Remote { .. })));

        // Shared pure ended-upload classifier matches upload::settle_staged_upload across all 4 states.
        let tag = Tag("\"t-owned\"".into());
        assert_eq!(
            settle_ended_upload_observation(
                &key,
                EndedUploadObservation::Present {
                    tag: tag.clone(),
                    content_matches: true,
                    operation_matches: true,
                },
                "closed",
                "absent",
            )
            .unwrap(),
            CreateOutcome::Created(tag.clone()),
        );
        assert!(matches!(
            settle_ended_upload_observation(
                &key,
                EndedUploadObservation::Present {
                    tag: tag.clone(),
                    content_matches: true,
                    operation_matches: false,
                },
                "closed",
                "absent",
            ),
            Err(Error::Closed(_))
        ));
        assert!(matches!(
            settle_ended_upload_observation(
                &key,
                EndedUploadObservation::Present {
                    tag,
                    content_matches: false,
                    operation_matches: true,
                },
                "closed",
                "absent",
            ),
            Err(Error::ConflictingObject(_))
        ));
        assert!(matches!(
            settle_ended_upload_observation(&key, EndedUploadObservation::Absent, "closed", "absent"),
            Err(Error::Remote { .. })
        ));
    }

    #[tokio::test]
    async fn fork_transfer_requires_fenced_cancel_and_preserves_unknown_replies() {
        let key = ObjectKey::new("fork/unit").unwrap();
        let bytes = Bytes::from_static(b"hello");
        let digest = sha256(&bytes);
        let id = ForkUploadId(uuid::Uuid::from_u128(1));

        // 1. On a fenced store, Occupied after a concurrent identical write fences and settles.
        let fenced = MemoryBlobStore::new("fork-fenced");
        let (opened, _) = fenced.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let (units, _) = opened.open_units(|units, _, _, _| Ok::<_, Error>(units)).unwrap();
        units.publish(&key, bytes.clone()).await.unwrap();
        let units = units.fork_uploads();
        let token = units.allocate_fork(&key, id, 5).await.unwrap();
        let published = units.transfer_fork(&key, id, &token, StagePayload(bytes.clone()), digest, 5).await.unwrap();
        assert!(published.into_publication(&token, &key, digest, 5).is_some());

        // 2. On an unconfirmed-cancel provider (S3/Azure), Occupied refuses with Error::Closed so
        //    fork staging retains the unfenced upload, and a lost reply stays Error::Remote.
        let inner = Arc::new(LostReplies::new(&[]));
        let (opened, _) = inner.inner.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let opened = OpenedProvider::from_probed(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), opened.profile, inner.clone() as Arc<dyn BlobStore>, inner.clone() as Arc<dyn BlobStore>, &StorageRoot::root()).unwrap();
        let (units, _) = opened.open_units(|units, _, _, _| Ok::<_, Error>(units)).unwrap();
        units.publish(&key, bytes.clone()).await.unwrap();
        let units = units.fork_uploads();
        let token = units.allocate_fork(&key, id, 5).await.unwrap();
        assert!(matches!(
            units.transfer_fork(&key, id, &token, StagePayload(bytes.clone()), digest, 5).await,
            Err(Error::Closed(_))
        ));

        let inner = Arc::new(LostReplies::new(&[Fate::Lands]));
        let (opened, _) = inner.inner.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let opened = OpenedProvider::from_probed(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), opened.profile, inner.clone() as Arc<dyn BlobStore>, inner as Arc<dyn BlobStore>, &StorageRoot::root()).unwrap();
        let (units, _) = opened.open_units(|units, _, _, _| Ok::<_, Error>(units)).unwrap();
        let units = units.fork_uploads();
        let token = units.allocate_fork(&key, id, 5).await.unwrap();
        assert!(matches!(
            units.transfer_fork(&key, id, &token, StagePayload(bytes), digest, 5).await,
            Err(Error::Remote { .. })
        ));
    }

    /// `MemoryBlobStore::content_tagged` reproduces S3's content-hash ETag aliasing on `A -> B -> A` and
    /// `A -> delete -> A`, while distinct bytes produce distinct tags.
    #[tokio::test]
    async fn content_tagged_memory_store_reproduces_s3_aba_tag_aliasing() {
        let store = MemoryBlobStore::content_tagged("s3-sim");
        let key = ObjectKey::new("reg/k").unwrap();
        let CreateOutcome::Created(t1) = store.create(&key, Bytes::from_static(b"A")).await.unwrap() else { panic!() };
        let ReplaceOutcome::Replaced(t2) = store.replace(&key, &t1, Bytes::from_static(b"B")).await.unwrap() else { panic!() };
        assert_ne!(t1, t2);
        let ReplaceOutcome::Replaced(t3) = store.replace(&key, &t2, Bytes::from_static(b"A")).await.unwrap() else { panic!() };
        assert_eq!(t1, t3);
        assert_eq!(store.delete_tagged(&key, &t3).await.unwrap(), DeleteOutcome::Deleted);
        let CreateOutcome::Created(t4) = store.create(&key, Bytes::from_static(b"A")).await.unwrap() else { panic!() };
        assert_eq!(t1, t4);
    }

    struct StuckListStore {
        ns: NamespaceId,
        tokens: std::sync::Mutex<std::vec::IntoIter<&'static str>>,
    }

    #[async_trait]
    impl BlobStore for StuckListStore {
        fn namespace(&self) -> &NamespaceId { &self.ns }
        async fn create(&self, _: &ObjectKey, _: Bytes) -> Result<CreateOutcome> { unreachable!() }
        async fn replace(&self, _: &ObjectKey, _: &Tag, _: Bytes) -> Result<ReplaceOutcome> { unreachable!() }
        async fn delete_tagged(&self, _: &ObjectKey, _: &Tag) -> Result<DeleteOutcome> { unreachable!() }
        async fn read(&self, _: &ObjectKey, _: Option<std::ops::Range<u64>>, _: &ReadContext) -> Result<Bytes> { unreachable!() }
        async fn head(&self, _: &ObjectKey, _: &ReadContext) -> Result<BlobMeta> { unreachable!() }
        async fn get_tagged(&self, _: &ObjectKey, _: &ReadContext) -> Result<Option<(Bytes, Tag)>> { unreachable!() }
        async fn list_page(&self, _: Option<&ObjectKey>, _: Option<&ListContinuation>, _: usize, _: &ReadContext) -> Result<ListPage> {
            let next = self.tokens.lock().unwrap().next().map(ListContinuation::new);
            Ok(ListPage { entries: Vec::new(), next })
        }
        async fn stage(&self, _: &ObjectKey, _: StagePayload) -> Result<UploadToken> { unreachable!() }
        async fn complete(&self, _: &UploadToken) -> Result<CreateOutcome> { unreachable!() }
        async fn abort(&self, _: &UploadToken) -> Result<AbortOutcome> { unreachable!() }
        async fn completed(&self, _: &UploadToken) -> Result<Option<BlobMeta>> { unreachable!() }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    #[tokio::test]
    async fn list_all_refuses_non_advancing_continuation() {
        let store = |tokens: Vec<&'static str>| StuckListStore {
            ns: NamespaceId::from_probe("stuck"),
            tokens: std::sync::Mutex::new(tokens.into_iter()),
        };
        let ctx = ReadContext::foreground();
        for tokens in [vec![""], vec!["a", "a"], vec!["a", "b", "a"]] {
            let err = list_all(&store(tokens), None, 10, &ctx).await.unwrap_err();
            assert!(matches!(err, Error::Remote { .. }));
        }
        assert!(list_all(&store(vec!["z", "a"]), None, 10, &ctx).await.unwrap().is_empty());
    }

    #[test]
    fn direct_child_listing_preserves_readable_names_and_its_cursor() {
        use object::ProviderChild::{Object, Prefix};

        let prefix = ObjectKey::new("members").unwrap();
        let expected = ListContinuation::new("next");
        let tail = ChildTail::More(ChildCursor::Provider(expected.clone()));
        let page = ChildPage::from_provider_entries(
            [Object(Some("members/a")), Object(Some("members/a\\b")), Prefix(Some("members/z")),
                Object(None), Object(Some("members/z")), Object(Some("members/z")), Object(Some("members/late"))],
            &prefix,
            None,
            "members/",
            std::num::NonZeroUsize::new(4).unwrap(),
            tail,
            false,
        );
        assert_eq!(page.keys, ["members/a", "members/z", "members/late"].map(|key| ObjectKey::new(key).unwrap()));
        assert_eq!(page.unreadable, 2);
        assert!(page.missing_names);
        assert!(matches!(page.tail, ChildTail::More(ChildCursor::Provider(token)) if token == expected));
    }

    #[test]
    fn a_child_page_keeps_only_one_component_below_the_projected_directory() {
        use object::ProviderChild::Object;

        let base = ObjectKey::new("mount").unwrap();
        let prefix = ObjectKey::new("members").unwrap();
        let page = ChildPage::from_provider_entries(
            [
                Object(Some("mount/members/é")),
                Object(Some("mount/members/keys")),
                Object(Some("mount/members/a/b")),
                Object(Some("mount/membership/a")),
                Object(Some("other/members/b")),
                Object(Some("mount/members")),
            ],
            &prefix,
            Some(&base),
            "mount/members/",
            std::num::NonZeroUsize::new(6).unwrap(),
            ChildTail::End,
            false,
        );
        assert_eq!(page.keys, ["members/é", "members/keys"].map(|key| ObjectKey::new(key).unwrap()));
        assert_eq!(page.unreadable, 4);
        assert!(!page.missing_names);
    }

    #[test]
    fn a_terminal_child_page_validates_prefix_shape_and_count() {
        use object::ProviderChild::Prefix;

        let prefix = ObjectKey::new("members").unwrap();
        let read = |names| ChildPage::from_provider_entries(names, &prefix, None, "members/",
            std::num::NonZeroUsize::new(2).unwrap(), ChildTail::End, false);
        assert!(!read(vec![Prefix(Some("members/a/")), Prefix(Some("members/b/"))]).missing_names);
        assert!(read(vec![Prefix(Some("members/a/")), Prefix(Some("members/b"))]).missing_names);
        assert!(read(vec![Prefix(Some("members/a/")), Prefix(Some("members/a/"))]).missing_names);
        assert!(read(vec![Prefix(Some("members/a/")), Prefix(Some("members/b/")), Prefix(Some("members/c/"))]).missing_names);
        for invalid in ["members/", "members//", "members/a/b/", "members/.hidden/", "membership/a/"] {
            let page = read(vec![Prefix(Some(invalid))]);
            assert!(page.child_prefixes.is_empty());
            assert!(page.missing_names);
            assert_eq!(page.unreadable, 0);
        }
    }

    #[test]
    fn a_directory_cursor_resumes_after_all_descendants_of_that_name() {
        let prefix = ObjectKey::new("répertoire").unwrap();
        let keys = [
            "répertoire", "répertoires/a", "répertoire/β/one", "répertoire/β/two/deep", "répertoire/γ",
        ].map(|name| ObjectKey::new(name).unwrap());
        let request = |cursor| ChildRequest { limit: std::num::NonZeroUsize::new(1).unwrap(), cursor };
        let first = provider::children(keys.iter(), &prefix, request(None)).unwrap();
        assert_eq!(first.child_prefixes, ["β"]);
        assert!(first.keys.is_empty());
        assert!(!first.missing_names);
        let ChildTail::More(cursor) = first.tail else { panic!() };
        let second = provider::children(keys.iter(), &prefix, request(Some(cursor))).unwrap();
        assert!(second.child_prefixes.is_empty());
        assert_eq!(second.keys, [ObjectKey::new("répertoire/γ").unwrap()]);
        assert!(matches!(second.tail, ChildTail::End));
    }

    #[tokio::test]
    async fn a_decorated_memory_provider_reaches_the_store_through_the_decorator_in_every_space() {
        struct Refusing(Arc<dyn BlobStore>);

        #[async_trait]
        impl BlobStore for Refusing {
            fn namespace(&self) -> &NamespaceId { self.0.namespace() }
            async fn create(&self, key: &ObjectKey, _: Bytes) -> Result<CreateOutcome> {
                Err(Error::Remote { key: key.to_string(), message: "refused".into() })
            }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> { self.0.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> { self.0.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> Result<Bytes> { self.0.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> { self.0.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> { self.0.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> Result<ListPage> {
                self.0.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> { self.0.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> { self.0.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> { self.0.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> { self.0.completed(token).await }
            fn certifies_tagged_absence(&self) -> bool { true }
        }

        let blob = MemoryBlobStore::new("decorated");
        let (opened, _) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |inner| Arc::new(Refusing(inner))).unwrap();
        let key = ObjectKey::new("x").unwrap();
        assert!(matches!(opened.registers.create(&key, Bytes::from_static(b"r")).await, Err(Error::Remote { .. })));
        assert!(matches!(opened.immutable.create(&key, Bytes::from_static(b"i")).await, Err(Error::Remote { .. })));
        assert!(blob.list_page(None, None, 10, &ReadContext::foreground()).await.unwrap().entries.is_empty(), "nothing reached the store");
    }
}
