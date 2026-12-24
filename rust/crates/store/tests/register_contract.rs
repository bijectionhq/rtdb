use std::sync::Arc;

use bytes::Bytes;
use rtdb_store::register::{CasOutcome, DeleteOutcome, RegisterStore, RemovableRoot};

#[tokio::test]
async fn create_and_compare_and_swap_follow_the_observed_tag() {
    let store = RegisterStore::in_memory();
    const HEADS: RemovableRoot = RemovableRoot::new("heads/");
    let key = "heads/one";
    let removable = HEADS.removable_key(key).unwrap();
    let first = Bytes::from_static(b"v1");
    let second = Bytes::from_static(b"v2");
    let third = Bytes::from_static(b"v3");

    assert_eq!(store.get_tagged(key).await.unwrap(), None);
    let initial = store.create(key, first.clone()).await.unwrap().applied().unwrap();
    assert_eq!(store.create(key, first.clone()).await.unwrap(), CasOutcome::Conflict);
    assert_eq!(store.get_tagged(key).await.unwrap(), Some((first, initial.clone())));

    let current = store.cas(key, Some(&initial), second.clone()).await.unwrap().applied().unwrap();
    assert_eq!(store.cas(key, Some(&initial), third.clone()).await.unwrap(), CasOutcome::Conflict);
    assert!(matches!(store.read_tagged(key, &initial).await.unwrap(),
        rtdb_blob::TaggedObject::Changed(value, tag) if value == second && tag == current));

    let latest = store.cas(key, Some(&current), third.clone()).await.unwrap().applied().unwrap();
    assert_eq!(store.delete_tagged(&removable, &current).await.unwrap(), DeleteOutcome::Conflict);
    assert_eq!(store.get_tagged(key).await.unwrap(), Some((third, latest.clone())));
    assert_eq!(store.delete_tagged(&removable, &latest).await.unwrap(), DeleteOutcome::Deleted);
    assert_eq!(store.delete_tagged(&removable, &latest).await.unwrap(), DeleteOutcome::Missing);
    assert_eq!(store.get_tagged(key).await.unwrap(), None);
}

#[tokio::test]
async fn typed_register_mutations_require_the_declared_discipline_and_family() {
    use rtdb_store::register::{GrantClass, RegisterFamily, WriteDiscipline};

    let store = RegisterStore::in_memory();
    let owner = rtdb_store::register_owner!();
    for (name, policy, can_replace) in [
        ("create", WriteDiscipline::CreateOnly, false),
        ("create-delete", WriteDiscipline::CreateThenDelete, false),
        ("cas", WriteDiscipline::Cas, true),
        ("cas-delete", WriteDiscipline::CasThenDelete, true),
    ] {
        let register = store.family(RegisterFamily::new(GrantClass::PoolMutable, policy, owner, name, 1));
        let key = register.key("pool", &["row"]).unwrap();
        let tag = register.create(&key, &1u32).await.unwrap().applied().unwrap();
        let replace = register.cas(&key, Some(&tag), &2).await;
        assert_eq!(replace.is_ok(), can_replace);
        let other = store.family(RegisterFamily::new(
            GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, owner, "other", 1,
        ));
        assert!(other.cas(&key, None, &3u32).await.is_err());
    }
}

#[tokio::test]
async fn a_full_register_inventory_starts_one_listing_and_carries_read_authority() {
    use rtdb_blob::{ObjectKey, ReadContext, ReadContextSource, ReadLease, StorageRoot, memory::MemoryBlobStore, probe::Probe};

    let probe = Probe::new();
    let (opened, _) = MemoryBlobStore::new("register-pages")
        .open_decorated(&StorageRoot::root(), |inner| probe.decorate(inner)).unwrap();
    let store = RegisterStore::new(opened.registers);
    for n in 0..2_001 {
        assert!(store.create(&format!("rows/{n:04}"), "value").await.unwrap().applied().is_some());
    }
    let keys = store.list_all("rows/").await.unwrap();
    assert_eq!(keys.len(), 2_001);
    assert_eq!(keys.last().unwrap(), "rows/2000");
    assert_eq!(probe.lists_of(&ObjectKey::new("registers/rows").unwrap()), 1);

    let lease = Arc::new(ReadLease::new(0, Arc::new(|| 0)));
    let scoped = store.with_read_context(ReadContextSource::fixed(ReadContext::background().with_lease(Some(lease))));
    assert_eq!(scoped.get_tagged("rows/0000").await.unwrap_err().code, rtdb_blob::error::READ_LEASE_EXPIRED);
    assert_eq!(scoped.list_all("rows/").await.unwrap_err().code, rtdb_blob::error::READ_LEASE_EXPIRED);
}

#[derive(Clone, Copy, Debug)]
enum WriteFault {
    Pending,
    /// The write waits before it lands, and its answer waits after that.
    Slow,
    LandedThenUnknown,
    DroppedUnknown,
    BusyRefusal,
}

/// S3-faithful test double whose tags are a deterministic digest of the stored bytes alone,
/// reproducing single-part `PutObject` MD5 ETag aliasing when identical bytes return.
struct ContentTaggedStore {
    inner: Arc<dyn rtdb_blob::BlobStore>,
    objects: parking_lot::Mutex<std::collections::BTreeMap<rtdb_blob::ObjectKey, Bytes>>,
    faults: parking_lot::Mutex<std::collections::VecDeque<WriteFault>>,
    read_faults: parking_lot::Mutex<std::collections::VecDeque<rtdb_blob::error::Error>>,
}

impl ContentTaggedStore {
    fn open() -> (Arc<Self>, RegisterStore) {
        let holder: parking_lot::Mutex<Option<Arc<Self>>> = parking_lot::Mutex::new(None);
        let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("content-tagged")
            .open_decorated(&rtdb_blob::StorageRoot::root(), |inner| {
                let store = Arc::new(Self {
                    inner,
                    objects: parking_lot::Mutex::default(),
                    faults: parking_lot::Mutex::default(),
                    read_faults: parking_lot::Mutex::default(),
                });
                *holder.lock() = Some(Arc::clone(&store));
                store as Arc<dyn rtdb_blob::BlobStore>
            })
            .unwrap();
        let store = holder.lock().take().unwrap();
        (store, RegisterStore::new(opened.registers))
    }

    fn push_fault(&self, fault: WriteFault) {
        self.faults.lock().push_back(fault);
    }

    fn push_read_fault(&self, fault: rtdb_blob::error::Error) {
        self.read_faults.lock().push_back(fault);
    }

    fn tag(bytes: &[u8]) -> rtdb_blob::Tag {
        let digest = rtdb_blob::sha256(bytes);
        let mut hex = String::with_capacity(66);
        hex.push('"');
        for byte in digest {
            use std::fmt::Write;
            write!(hex, "{byte:02x}").unwrap();
        }
        hex.push('"');
        rtdb_blob::Tag(hex)
    }

    fn remote_unknown(key: &rtdb_blob::ObjectKey) -> rtdb_blob::error::Error {
        rtdb_blob::error::Error::Remote {
            key: key.to_string(),
            message: "injected 503 unknown write outcome".into(),
        }
    }
}

#[async_trait::async_trait]
impl rtdb_blob::BlobStore for ContentTaggedStore {
    fn namespace(&self) -> &rtdb_blob::NamespaceId {
        self.inner.namespace()
    }

    async fn create(
        &self,
        key: &rtdb_blob::ObjectKey,
        bytes: Bytes,
    ) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> {
        let fault = self.faults.lock().pop_front();
        match fault {
            Some(WriteFault::Pending) => return std::future::pending().await,
            Some(WriteFault::DroppedUnknown) => return Err(Self::remote_unknown(key)),
            Some(WriteFault::BusyRefusal) => return Err(rtdb_blob::error::Error::IoLaneFull),
            _ => {}
        }
        let mut objects = self.objects.lock();
        if objects.contains_key(key) {
            return Ok(rtdb_blob::CreateOutcome::Occupied);
        }
        let tag = Self::tag(&bytes);
        objects.insert(key.clone(), bytes);
        if matches!(fault, Some(WriteFault::LandedThenUnknown)) {
            return Err(Self::remote_unknown(key));
        }
        Ok(rtdb_blob::CreateOutcome::Created(tag))
    }

    async fn replace(
        &self,
        key: &rtdb_blob::ObjectKey,
        tag: &rtdb_blob::Tag,
        bytes: Bytes,
    ) -> rtdb_blob::error::Result<rtdb_blob::ReplaceOutcome> {
        let fault = self.faults.lock().pop_front();
        match fault {
            Some(WriteFault::Pending) => return std::future::pending().await,
            Some(WriteFault::Slow) => {
                tokio::task::yield_now().await;
                let answer = self.replace(key, tag, bytes).await;
                tokio::task::yield_now().await;
                return answer;
            }
            Some(WriteFault::DroppedUnknown) => return Err(Self::remote_unknown(key)),
            Some(WriteFault::BusyRefusal) => return Err(rtdb_blob::error::Error::IoLaneFull),
            _ => {}
        }
        let mut objects = self.objects.lock();
        let Some(current) = objects.get(key) else {
            return Ok(rtdb_blob::ReplaceOutcome::Conflict);
        };
        if Self::tag(current) != *tag {
            return Ok(rtdb_blob::ReplaceOutcome::Conflict);
        }
        let next_tag = Self::tag(&bytes);
        objects.insert(key.clone(), bytes);
        if matches!(fault, Some(WriteFault::LandedThenUnknown)) {
            return Err(Self::remote_unknown(key));
        }
        Ok(rtdb_blob::ReplaceOutcome::Replaced(next_tag))
    }

    async fn delete_tagged(
        &self,
        key: &rtdb_blob::ObjectKey,
        tag: &rtdb_blob::Tag,
    ) -> rtdb_blob::error::Result<rtdb_blob::DeleteOutcome> {
        let fault = self.faults.lock().pop_front();
        match fault {
            Some(WriteFault::Pending) => return std::future::pending().await,
            Some(WriteFault::DroppedUnknown) => return Err(Self::remote_unknown(key)),
            Some(WriteFault::BusyRefusal) => return Err(rtdb_blob::error::Error::IoLaneFull),
            _ => {}
        }
        let mut objects = self.objects.lock();
        match objects.get(key) {
            None => Ok(rtdb_blob::DeleteOutcome::Missing),
            Some(current) if Self::tag(current) == *tag => {
                objects.remove(key);
                if matches!(fault, Some(WriteFault::LandedThenUnknown)) {
                    return Err(Self::remote_unknown(key));
                }
                Ok(rtdb_blob::DeleteOutcome::Deleted)
            }
            Some(_) => Ok(rtdb_blob::DeleteOutcome::Conflict),
        }
    }

    async fn read(
        &self,
        key: &rtdb_blob::ObjectKey,
        range: Option<std::ops::Range<u64>>,
        ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<Bytes> {
        self.inner.read(key, range, ctx).await
    }

    async fn head(
        &self,
        key: &rtdb_blob::ObjectKey,
        ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<rtdb_blob::BlobMeta> {
        self.inner.head(key, ctx).await
    }

    async fn get_tagged(
        &self,
        key: &rtdb_blob::ObjectKey,
        _ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<Option<(Bytes, rtdb_blob::Tag)>> {
        if let Some(error) = self.read_faults.lock().pop_front() {
            return Err(error);
        }
        Ok(self.objects.lock().get(key).map(|bytes| (bytes.clone(), Self::tag(bytes))))
    }

    async fn list_page(
        &self,
        prefix: Option<&rtdb_blob::ObjectKey>,
        continuation: Option<&rtdb_blob::ListContinuation>,
        limit: usize,
        ctx: &rtdb_blob::ReadContext,
    ) -> rtdb_blob::error::Result<rtdb_blob::ListPage> {
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }

    async fn stage(
        &self,
        key: &rtdb_blob::ObjectKey,
        payload: rtdb_blob::StagePayload,
    ) -> rtdb_blob::error::Result<rtdb_blob::UploadToken> {
        self.inner.stage(key, payload).await
    }

    async fn complete(
        &self,
        token: &rtdb_blob::UploadToken,
    ) -> rtdb_blob::error::Result<rtdb_blob::CreateOutcome> {
        self.inner.complete(token).await
    }

    async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_blob::error::Result<rtdb_blob::AbortOutcome> {
        self.inner.abort(token).await
    }

    async fn completed(
        &self,
        token: &rtdb_blob::UploadToken,
    ) -> rtdb_blob::error::Result<Option<rtdb_blob::BlobMeta>> {
        self.inner.completed(token).await
    }
    fn certifies_tagged_absence(&self) -> bool { true }
}

#[tokio::test]
async fn stale_writes_deletes_and_polls_are_refused_after_aba_and_recreation_on_content_tagged_store() {
    use rtdb_store::{
        register::{GrantClass, IdentifiedRead, RegisterFamily, RegisterRead, RemovableRegister, WriteDiscipline},
        value_envelope::encode_value,
    };

    let (_, store) = ContentTaggedStore::open();
    const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolMutable,
        WriteDiscipline::CasThenDelete,
        rtdb_store::register_owner!(),
        "aba-test",
        1,
    );
    let reg: RemovableRegister<String> = store.removable(rtdb_store::removable_family!(FAMILY));
    let key = reg.key("pool-a", &["slot"]).unwrap();

    // A1 -> B -> A2 (value restored to "A").
    let tag_a1 = reg.create(&key, &"A".to_owned()).await.unwrap().applied().unwrap();
    let obs_a1 = reg.read_identified(&key).await.unwrap().unwrap();
    let tag_b = reg.cas(&key, Some(&tag_a1), &"B".to_owned()).await.unwrap().applied().unwrap();
    let tag_a2 = reg.cas(&key, Some(&tag_b), &"A".to_owned()).await.unwrap().applied().unwrap();
    let obs_a2 = reg.read_identified(&key).await.unwrap().unwrap();

    assert_ne!(obs_a1.write, obs_a2.write);
    assert_ne!(tag_a1, tag_a2, "restoring A must mint a distinct S3 content tag");
    assert_eq!(
        reg.cas(&key, Some(&tag_a1), &"C".to_owned()).await.unwrap(),
        CasOutcome::Conflict,
        "delayed replace under pre-ABA tag cannot clobber A2",
    );
    assert_eq!(
        reg.delete_tagged(&key, &tag_a1).await.unwrap(),
        DeleteOutcome::Conflict,
        "delayed delete under pre-ABA tag cannot remove A2",
    );
    assert!(matches!(
        reg.read_if_changed(&key, &tag_a1).await.unwrap(),
        RegisterRead::Changed(tagged) if tagged.value == "A" && tagged.tag == tag_a2,
    ));
    assert!(matches!(
        reg.read_if_changed_identified(&key, &tag_a1).await.unwrap(),
        IdentifiedRead::Changed(identified) if identified == obs_a2,
    ));

    // Delete A2 and recreate A3 with identical value "A".
    assert_eq!(reg.delete_tagged(&key, &tag_a2).await.unwrap(), DeleteOutcome::Deleted);
    let tag_a3 = reg.create(&key, &"A".to_owned()).await.unwrap().applied().unwrap();
    let obs_a3 = reg.read_identified(&key).await.unwrap().unwrap();
    assert_ne!(obs_a2.write, obs_a3.write);
    assert_ne!(tag_a2, tag_a3);
    assert_eq!(reg.cas(&key, Some(&tag_a2), &"D".to_owned()).await.unwrap(), CasOutcome::Conflict);
    assert_eq!(reg.delete_tagged(&key, &tag_a2).await.unwrap(), DeleteOutcome::Conflict);
    assert!(matches!(
        reg.read_if_changed(&key, &tag_a2).await.unwrap(),
        RegisterRead::Changed(tagged) if tagged.value == "A" && tagged.tag == tag_a3,
    ));

    // Negative control: deterministic {format, value} bytes without WriteId DO alias on ContentTaggedStore.
    let raw_key = "control/aba";
    let det_a = encode_value(1, &"A").unwrap();
    let det_b = encode_value(1, &"B").unwrap();
    let det_c = encode_value(1, &"C").unwrap();
    let raw_tag_a1 = store.create(raw_key, det_a.clone()).await.unwrap().applied().unwrap();
    let raw_tag_b = store.cas(raw_key, Some(&raw_tag_a1), det_b).await.unwrap().applied().unwrap();
    let raw_tag_a2 = store.cas(raw_key, Some(&raw_tag_b), det_a).await.unwrap().applied().unwrap();
    assert_eq!(raw_tag_a1, raw_tag_a2, "control confirms ContentTaggedStore reproduces S3 ETag aliasing");
    assert_eq!(store.read_tagged(raw_key, &raw_tag_a1).await.unwrap(), rtdb_blob::TaggedObject::Unchanged);
    assert!(store.cas(raw_key, Some(&raw_tag_a1), det_c).await.unwrap().applied().is_some());
}

#[tokio::test]
async fn cancelled_register_sends_keep_doubt_across_replacement_and_refusal() {
    use rtdb_store::register::{DeleteSendOutcome, DeleteSettlement, GrantClass, RegisterFamily, RemovableRegister, SendOutcome, WriteDiscipline};

    let (faulty, store) = ContentTaggedStore::open();
    const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, rtdb_store::register_owner!(), "cancel", 1,
    );
    let reg: RemovableRegister<u64> = store.removable(rtdb_store::removable_family!(FAMILY));
    let key = reg.key("pool", &["row"]).unwrap();
    reg.create(&key, &1).await.unwrap().applied().unwrap();
    let original = reg.read_identified(&key).await.unwrap().unwrap();
    let mut write = reg.prepare_replace(&key, &original, &2).unwrap();
    let mut delete = reg.prepare_delete(&key, &original).unwrap();
    for _ in 0..2 {
        faulty.push_fault(WriteFault::Pending);
        tokio::select! {
            biased;
            _ = reg.send(&mut write) => unreachable!(),
            _ = std::future::ready(()) => {}
        }
        faulty.push_fault(WriteFault::Pending);
        tokio::select! {
            biased;
            _ = reg.send_delete(&mut delete) => unreachable!(),
            _ = std::future::ready(()) => {}
        }
        assert!(write.in_doubt() && delete.in_doubt());
    }
    reg.cas(&key, Some(&original.tag), &3).await.unwrap().applied().unwrap();
    assert_eq!(reg.send(&mut write).await.unwrap(), SendOutcome::Unknown);
    assert_eq!(reg.send_delete(&mut delete).await.unwrap(), DeleteSendOutcome::Unknown);
    assert!(matches!(reg.settle_delete(&delete).await.unwrap(), DeleteSettlement::Superseded(_)));
}

#[tokio::test]
async fn prepared_write_distinguishes_ambiguous_retry_from_new_mutation_and_honors_in_doubt() {
    use rtdb_store::register::{
        GrantClass, Register, RegisterFamily, SendOutcome, WriteDiscipline, WriteSettlement,
    };

    let (faulty, store) = ContentTaggedStore::open();
    let cas_family = RegisterFamily::new(
        GrantClass::PoolMutable,
        WriteDiscipline::CasThenDelete,
        rtdb_store::register_owner!(),
        "prepared-cas",
        1,
    );
    let reg: Register<u64> = store.family(cas_family);
    let key = reg.key("pool-a", &["k"]).unwrap();
    reg.create(&key, &10).await.unwrap().applied().unwrap();
    let observed = reg.read_identified(&key).await.unwrap().unwrap();

    // Send #1 lands on the store, then returns OUTCOME_UNKNOWN.
    let mut prepared = reg.prepare_replace(&key, &observed, &20).unwrap();
    faulty.push_fault(WriteFault::LandedThenUnknown);
    assert_eq!(reg.send(&mut prepared).await.unwrap(), SendOutcome::Unknown);
    assert!(prepared.in_doubt());

    // Resending the SAME PreparedWrite hits 412 Conflict (because send #1 landed), which MUST stay
    // SendOutcome::Unknown (never NotApplied) while in_doubt is latched.
    assert_eq!(reg.send(&mut prepared).await.unwrap(), SendOutcome::Unknown);

    // Even a subsequent definite busy refusal (IoLaneFull) MUST stay Unknown while in_doubt is latched.
    faulty.push_fault(WriteFault::BusyRefusal);
    assert_eq!(reg.send(&mut prepared).await.unwrap(), SendOutcome::Unknown);

    // Settling the original PreparedWrite proves Applied via its WriteId.
    let landed = match reg.settle(&prepared).await.unwrap() {
        WriteSettlement::Applied(current) => current,
        other => panic!("expected Applied settlement, got {other:?}"),
    };
    assert_eq!(landed.value, 20);
    assert_eq!(landed.write, prepared.write_id());

    // Negative control: preparing a NEW mutation with the same value 20 mints a fresh WriteId and
    // cannot claim Applied against the already-landed first mutation.
    let rival_prepared = reg.prepare_replace(&key, &observed, &20).unwrap();
    assert_ne!(rival_prepared.write_id(), prepared.write_id());
    assert_eq!(
        reg.settle(&rival_prepared).await.unwrap(),
        WriteSettlement::Unknown(Some(landed.clone())),
    );

    // Dropped unknown send leaves predecessor intact -> settles as Pending, and resending the SAME
    // PreparedWrite applies cleanly.
    let mut dropped = reg.prepare_replace(&key, &landed, &30).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(reg.send(&mut dropped).await.unwrap(), SendOutcome::Unknown);
    assert_eq!(
        reg.settle(&dropped).await.unwrap(),
        WriteSettlement::Pending(Some(landed.clone())),
    );
    let applied_tag = match reg.send(&mut dropped).await.unwrap() {
        SendOutcome::Applied(tag) => tag,
        other => panic!("expected retry of pending PreparedWrite to apply, got {other:?}"),
    };
    let final_obs = reg.read_identified(&key).await.unwrap().unwrap();
    assert_eq!(final_obs.tag, applied_tag);
    assert_eq!(final_obs.write, dropped.write_id());
    assert_eq!(final_obs.value, 30);

    // CreateOnly discipline: rival create settles as definite NotApplied, not Unknown; absent while
    // in_doubt stays Pending (law_outcome = Pending) and may resend the exact same PreparedWrite.
    let create_only_family = RegisterFamily::new(
        GrantClass::PoolCreateOnly,
        WriteDiscipline::CreateOnly,
        rtdb_store::register_owner!(),
        "prepared-create-only",
        1,
    );
    let create_only: Register<u64> = store.family(create_only_family);
    let co_key = create_only.key("pool-a", &["once"]).unwrap();
    let mut attempt = create_only.prepare_create(&co_key, &1).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(create_only.send(&mut attempt).await.unwrap(), SendOutcome::Unknown);
    assert!(attempt.in_doubt());
    let pending_co = create_only.settle(&attempt).await.unwrap();
    assert_eq!(pending_co, WriteSettlement::Pending(None));
    assert_eq!(pending_co.law_outcome(), logkeeper_law::Verdict::Pending);

    create_only.create(&co_key, &1).await.unwrap().applied().unwrap();
    let winner = create_only.read_identified(&co_key).await.unwrap().unwrap();
    assert_ne!(winner.write, attempt.write_id());
    let lost_co = create_only.settle(&attempt).await.unwrap();
    assert_eq!(lost_co, WriteSettlement::NotApplied(Some(winner)));
    assert_eq!(lost_co.law_outcome(), logkeeper_law::Verdict::Decided(logkeeper_law::CasDecision::Lost));

    // CreateOnly retry of the exact same PreparedWrite after an absent Pending observation succeeds
    // under single-send If-None-Match: * atomicity, and Present(w) settles Applied (Won).
    let co_retry_key = create_only.key("pool-a", &["retry-once"]).unwrap();
    let mut retry_attempt = create_only.prepare_create(&co_retry_key, &42).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(create_only.send(&mut retry_attempt).await.unwrap(), SendOutcome::Unknown);
    assert_eq!(create_only.settle(&retry_attempt).await.unwrap(), WriteSettlement::Pending(None));
    faulty.push_fault(WriteFault::LandedThenUnknown);
    assert_eq!(create_only.send(&mut retry_attempt).await.unwrap(), SendOutcome::Unknown);
    let landed_co = create_only.settle(&retry_attempt).await.unwrap();
    assert_eq!(landed_co.law_outcome(), logkeeper_law::Verdict::Decided(logkeeper_law::CasDecision::Won));
    assert!(matches!(landed_co, WriteSettlement::Applied(current) if current.write == retry_attempt.write_id()));
}

#[tokio::test]
async fn late_retry_payload_aba_and_delete_recreate_settle_superseded_not_landed_or_pending() {
    use rtdb_store::register::{
        DeleteSendOutcome, DeleteSettlement, GrantClass, RegisterFamily, RemovableRegister, SendOutcome,
        WriteDiscipline, WriteSettlement,
    };

    let (faulty, store) = ContentTaggedStore::open();
    const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolMutable,
        WriteDiscipline::CasThenDelete,
        rtdb_store::register_owner!(),
        "c15-03-pairs",
        1,
    );
    let reg: RemovableRegister<u64> = store.removable(rtdb_store::removable_family!(FAMILY));

    // Pair 1 (late retry vs fresh write, payload-ABA): w1 writes 20 (in doubt); rival installs
    // 99 (w2) then rewrites identical payload 20 (w3). Read-back sees (20, w3) -> must settle
    // Unknown/Superseded (never Applied). Negative control: payload equals 20 while WriteId differs.
    let aba_key = reg.key("pool-a", &["aba"]).unwrap();
    reg.create(&aba_key, &10).await.unwrap().applied().unwrap();
    let base = reg.read_identified(&aba_key).await.unwrap().unwrap();
    let mut w1 = reg.prepare_replace(&aba_key, &base, &20).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(reg.send(&mut w1).await.unwrap(), SendOutcome::Unknown);
    assert!(w1.in_doubt());

    let tag_w2 = reg.cas(&aba_key, Some(&base.tag), &99).await.unwrap().applied().unwrap();
    reg.cas(&aba_key, Some(&tag_w2), &20).await.unwrap().applied().unwrap();
    let observed_w3 = reg.read_identified(&aba_key).await.unwrap().unwrap();
    assert_eq!(observed_w3.value, 20, "control: stored payload matches w1's intended value");
    assert_ne!(observed_w3.write, w1.write_id(), "control: fresh WriteId separates w3 from w1");
    let settled_aba = reg.settle(&w1).await.unwrap();
    assert_eq!(settled_aba, WriteSettlement::Unknown(Some(observed_w3)));
    assert_eq!(settled_aba.tagged(), logkeeper_law::TaggedSettlement::Superseded);
    assert_eq!(settled_aba.law_outcome(), logkeeper_law::Verdict::Pending);

    // Pair 2 (delete -> recreate): conditional delete of w is in doubt; peer recreates key with
    // identical payload 77 under a fresh WriteId w''. Late resend hits Conflict -> must stay
    // DeleteSendOutcome::Unknown (while in_doubt), and settle_delete must return Superseded(w''),
    // never Pending/Resend.
    let del_key = reg.key("pool-a", &["del-recreate"]).unwrap();
    reg.create(&del_key, &77).await.unwrap().applied().unwrap();
    let orig = reg.read_identified(&del_key).await.unwrap().unwrap();
    let mut delete_w = reg.prepare_delete(&del_key, &orig).unwrap();
    faulty.push_fault(WriteFault::LandedThenUnknown);
    assert_eq!(reg.send_delete(&mut delete_w).await.unwrap(), DeleteSendOutcome::Unknown);
    assert!(delete_w.in_doubt());

    // Before recreation, key is absent -> settles Absent (never Deleted without witnessing).
    assert_eq!(reg.settle_delete(&delete_w).await.unwrap(), DeleteSettlement::Absent);

    // Peer recreates the key with identical value 77 (fresh WriteId w'').
    reg.create(&del_key, &77).await.unwrap().applied().unwrap();
    let recreated = reg.read_identified(&del_key).await.unwrap().unwrap();
    assert_eq!(recreated.value, 77);
    assert_ne!(recreated.write, orig.write);
    assert_ne!(recreated.tag, orig.tag);

    let mut reused_tag = recreated.clone();
    reused_tag.tag = orig.tag.clone();
    assert_eq!(delete_w.settle_observed(Some(reused_tag.clone())), DeleteSettlement::Superseded(reused_tag));
    let mut changed_tag = orig.clone();
    changed_tag.tag = recreated.tag.clone();
    assert_eq!(delete_w.settle_observed(Some(changed_tag.clone())), DeleteSettlement::Superseded(changed_tag));
    assert!(delete_w.in_doubt());

    // Resending the in-doubt PreparedDelete hits 412 Conflict, which stays Unknown (never definite
    // Conflict), and must leave the recreated object intact.
    assert_eq!(reg.send_delete(&mut delete_w).await.unwrap(), DeleteSendOutcome::Unknown);
    faulty.push_fault(WriteFault::BusyRefusal);
    assert_eq!(reg.send_delete(&mut delete_w).await.unwrap(), DeleteSendOutcome::Unknown);
    let settled_del = reg.settle_delete(&delete_w).await.unwrap();
    assert_eq!(settled_del, DeleteSettlement::Superseded(recreated.clone()));
    assert_eq!(settled_del.law(), logkeeper_law::DeleteSettlement::Superseded);
    assert_eq!(reg.read_identified(&del_key).await.unwrap(), Some(recreated));

    // Mirror history: dropped unknown delete leaves exact (tag, write) intact -> Pending(orig),
    // and resending the same PreparedDelete removes it cleanly.
    let retry_del_key = reg.key("pool-a", &["del-retry"]).unwrap();
    reg.create(&retry_del_key, &88).await.unwrap().applied().unwrap();
    let target = reg.read_identified(&retry_del_key).await.unwrap().unwrap();
    let mut dropped_del = reg.prepare_delete(&retry_del_key, &target).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(reg.send_delete(&mut dropped_del).await.unwrap(), DeleteSendOutcome::Unknown);
    assert_eq!(reg.settle_delete(&dropped_del).await.unwrap(), DeleteSettlement::Pending(target));
    assert_eq!(reg.send_delete(&mut dropped_del).await.unwrap(), DeleteSendOutcome::Deleted);
    assert_eq!(reg.read_identified(&retry_del_key).await.unwrap(), None);

    // Clean single-send Conflict (never in doubt) stays definite DeleteSendOutcome::Conflict.
    let clean_key = reg.key("pool-a", &["del-clean"]).unwrap();
    reg.create(&clean_key, &1).await.unwrap().applied().unwrap();
    let first = reg.read_identified(&clean_key).await.unwrap().unwrap();
    let mut stale_del = reg.prepare_delete(&clean_key, &first).unwrap();
    reg.cas(&clean_key, Some(&first.tag), &2).await.unwrap().applied().unwrap();
    assert_eq!(reg.send_delete(&mut stale_del).await.unwrap(), DeleteSendOutcome::Conflict);
    assert!(!stale_del.in_doubt());
}

#[tokio::test]
async fn interrupted_readback_during_settle_preserves_outcome_unknown_and_exchange_settles_write_id() {
    use rtdb_store::{
        fork_upload::staging::ForkStaging,
        register::{
            Attempts, Db, GrantClass, RegisterFamily, RemovableRegister, Ruling, SendOutcome, UpdateOutcome,
            WriteDiscipline,
        },
    };
    use uuid::Uuid;

    let (faulty, store) = ContentTaggedStore::open();
    const FAMILY: RegisterFamily = RegisterFamily::new(
        GrantClass::PoolMutable,
        WriteDiscipline::CasThenDelete,
        rtdb_store::register_owner!(),
        "interrupted-settle",
        1,
    );
    let reg: RemovableRegister<u64> = store.removable(rtdb_store::removable_family!(FAMILY));

    // 1. Interrupted read-back during settle / settle_delete while in_doubt preserves OUTCOME_UNKNOWN
    //    even when the read-back error is a definite denial.
    let key = reg.key("pool-a", &["write-readback"]).unwrap();
    let mut write = reg.prepare_create(&key, &10).unwrap();
    faulty.push_fault(WriteFault::LandedThenUnknown);
    assert_eq!(reg.send(&mut write).await.unwrap(), SendOutcome::Unknown);
    faulty.push_read_fault(rtdb_blob::error::Error::PermissionDenied {
        key: key.to_string(),
        message: "readback denied".into(),
    });
    let err = reg.settle(&write).await.unwrap_err();
    assert_eq!(err.code, rtdb_store::errors::OUTCOME_UNKNOWN);

    // Control: calling settle before any ambiguous send surfaces the underlying read error.
    let fresh_write = reg.prepare_create(&key, &20).unwrap();
    faulty.push_read_fault(rtdb_blob::error::Error::PermissionDenied {
        key: key.to_string(),
        message: "clean readback denied".into(),
    });
    let clean_err = reg.settle(&fresh_write).await.unwrap_err();
    assert_eq!(clean_err.code, rtdb_blob::error::PERMISSION_DENIED);

    // Same interrupted read-back protection on settle_delete while in_doubt.
    let current = reg.read_identified(&key).await.unwrap().unwrap();
    let mut del = reg.prepare_delete(&key, &current).unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    assert_eq!(reg.send_delete(&mut del).await.unwrap(), rtdb_store::register::DeleteSendOutcome::Unknown);
    faulty.push_read_fault(rtdb_blob::error::Error::PermissionDenied {
        key: key.to_string(),
        message: "delete readback denied".into(),
    });
    let del_err = reg.settle_delete(&del).await.unwrap_err();
    assert_eq!(del_err.code, rtdb_store::errors::OUTCOME_UNKNOWN);

    // 2. Register::exchange settles lost-ack wins via WriteId, preserves OUTCOME_UNKNOWN on dropped
    //    writes (never silently resending), and refuses to forge apply on interrupted read-back.
    let upd_key = reg.key("pool-a", &["update-settle"]).unwrap();
    reg.create(&upd_key, &1).await.unwrap().applied().unwrap();
    faulty.push_fault(WriteFault::LandedThenUnknown);
    let outcome = reg
        .exchange(&upd_key, Attempts::UpTo(4), |cur| Ruling::Write(cur.copied().unwrap_or(0) + 1))
        .await
        .and_then(|ended| ended.into_update(&upd_key))
        .unwrap();
    assert!(matches!(outcome, UpdateOutcome::Applied(tagged) if tagged.value == 2));

    faulty.push_fault(WriteFault::DroppedUnknown);
    let err = reg
        .exchange(&upd_key, Attempts::UpTo(4), |cur| Ruling::Write(cur.copied().unwrap_or(0) + 1))
        .await
        .and_then(|ended| ended.into_update(&upd_key))
        .unwrap_err();
    assert_eq!(err.code, rtdb_store::errors::OUTCOME_UNKNOWN);
    assert_eq!(reg.read(&upd_key).await.unwrap().unwrap().value, 2);

    // 3. ForkStaging::settle_identified settles a lost-ack delete cleanly via settle_delete,
    //    refuses if the attempt was recreated under a new WriteId, and preserves OUTCOME_UNKNOWN
    //    when settle_delete's read-back is interrupted.
    let staging = ForkStaging::new(&store, "domain", Db(Uuid::from_u128(1))).unwrap();
    let a1 = Uuid::from_u128(11);
    staging.prepare(a1, 50).await.unwrap();
    let obs1 = staging.observe_identified(a1).await.unwrap().unwrap();
    faulty.push_fault(WriteFault::LandedThenUnknown);
    staging.settle_identified(a1, &obs1).await.unwrap();
    assert!(staging.observe(a1).await.unwrap().is_none());

    let a2 = Uuid::from_u128(12);
    staging.prepare(a2, 50).await.unwrap();
    let obs2 = staging.observe_identified(a2).await.unwrap().unwrap();
    faulty.push_fault(WriteFault::DroppedUnknown);
    faulty.push_read_fault(rtdb_blob::error::Error::PermissionDenied {
        key: "fork-staging".into(),
        message: "readback denied".into(),
    });
    let fs_err = staging.settle_identified(a2, &obs2).await.unwrap_err();
    assert_eq!(fs_err.code, rtdb_store::errors::OUTCOME_UNKNOWN);
}

#[tokio::test]
async fn an_exchange_judges_each_reading_once_and_tells_a_lost_answer_as_unsettled() {
    use rtdb_store::register::{Attempts, Exchanged, RecordPlace, Ruling, WriteDiscipline, encode_envelope, unsettled};

    let (faulty, store) = ContentTaggedStore::open();
    let place = RecordPlace { key: "exchanged", format: 1, discipline: WriteDiscipline::CasThenDelete };
    let raise = |held: Option<&u64>| Ruling::<u64, ()>::Write(held.map_or(1, |held| held + 1));
    let overwrite = |value: u64| {
        *faulty.objects.lock().values_mut().next().unwrap() = Bytes::from(encode_envelope(1, &value).unwrap());
    };

    // The answer is lost and the write landed: the read-back finds its identity.
    faulty.push_fault(WriteFault::LandedThenUnknown);
    let written = store.exchange(place, Attempts::UpTo(4), raise).await.unwrap();
    assert!(matches!(written, Exchanged::Written(written) if written.value == 1));

    // The write was dropped, and nothing proves it. The step is not asked again, because the first write may land yet.
    faulty.push_fault(WriteFault::DroppedUnknown);
    let mut asked = 0;
    let dropped = store.exchange(place, Attempts::Unbounded, |held| { asked += 1; raise(held) }).await.unwrap();
    assert_eq!((asked, dropped), (1, Exchanged::Unsettled));
    let told = unsettled(place.key);
    assert_eq!(told.code, rtdb_store::errors::OUTCOME_UNKNOWN);
    assert_eq!(told.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);

    // A write whose read-back fails is unsettled too, also when it landed.
    faulty.push_fault(WriteFault::LandedThenUnknown);
    let mut shown = Vec::new();
    let unread = store.exchange(place, Attempts::UpTo(4), |held| {
        shown.push(held.copied());
        faulty.push_read_fault(rtdb_blob::error::Error::PermissionDenied { key: "exchanged".into(), message: "read-back denied".into() });
        raise(held)
    }).await.unwrap();
    assert_eq!((shown, unread), (vec![Some(1)], Exchanged::Unsettled));

    // Another writer gets in between: the step judges its record, and the value judged over the old one is gone.
    let mut shown = Vec::new();
    let raced = store.exchange(place, Attempts::UpTo(4), |held| {
        if shown.is_empty() { overwrite(40); }
        shown.push(held.copied());
        raise(held)
    }).await.unwrap();
    assert!(matches!(raced, Exchanged::Written(written) if written.value == 41));
    assert_eq!(shown, [Some(2), Some(40)]);

    // A refusal, a spent budget and a kept record write nothing.
    let refused = store.exchange(place, Attempts::UpTo(4), |held: Option<&u64>| Ruling::Refuse(held.copied())).await.unwrap();
    assert_eq!(refused, Exchanged::Refused(Some(41)));
    let contended = store.exchange(place, Attempts::UpTo(1), |held| { overwrite(50); raise(held) }).await.unwrap();
    assert_eq!(contended, Exchanged::Contended);
    let kept = store.exchange(place, Attempts::UpTo(1), |_: Option<&u64>| Ruling::<u64, ()>::Keep).await.unwrap();
    assert!(matches!(kept, Exchanged::Kept(Some(kept)) if kept.value == 50));
}

/// A record of 1 whose next replacement waits before it lands and before it answers.
async fn slow_record() -> (rtdb_store::register::Register<u64>, rtdb_store::register::RegisterKey) {
    use rtdb_store::register::{GrantClass, Register, RegisterFamily, WriteDiscipline};

    let (faulty, store) = ContentTaggedStore::open();
    let reg: Register<u64> = store.family(RegisterFamily::new(
        GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, rtdb_store::register_owner!(), "dropped", 1,
    ));
    let key = reg.key("pool", &["row"]).unwrap();
    reg.create(&key, &1).await.unwrap().applied().unwrap();
    faulty.push_fault(WriteFault::Slow);
    (reg, key)
}

#[tokio::test]
async fn a_send_dropped_anywhere_keeps_the_doubt_of_a_write_that_may_have_landed() {
    use rtdb_effects::cancel::{Cut, at_every_await};

    let mut landed_unheard = 0;
    let awaits = at_every_await(
        async || {
            let (reg, key) = slow_record().await;
            let original = reg.read_identified(&key).await.unwrap().unwrap();
            let write = reg.prepare_replace(&key, &original, &2).unwrap();
            (reg, key, tokio::sync::Mutex::new(write))
        },
        async |(reg, _, write)| reg.send(&mut *write.lock().await).await,
        async |(reg, key, write), cut| {
            let landed = reg.read(&key).await.unwrap().unwrap().value == 2;
            if let Cut::Dropped = cut && landed {
                landed_unheard += 1;
                assert!(write.into_inner().in_doubt(), "a later refusal must not say that nothing was written");
            }
        },
    ).await;
    assert_eq!((awaits, landed_unheard), (2, 1));
}

async fn add_one(reg: &rtdb_store::register::Register<u64>, key: &rtdb_store::register::RegisterKey) -> rtdb_value::error::Result<()> {
    use rtdb_store::register::{Attempts, Ruling};

    let ended = reg.exchange(key, Attempts::UpTo(3), |held| held.map_or(Ruling::Keep, |held| Ruling::Write(held + 1))).await?;
    ended.into_update(key).map(drop)
}

#[tokio::test]
async fn an_update_dropped_anywhere_changed_the_record_once_or_not_at_all_and_stops_nobody() {
    use rtdb_effects::cancel::{Cut, at_every_await};

    let awaits = at_every_await(
        slow_record,
        async |(reg, key)| add_one(reg, key).await,
        async |(reg, key), cut| {
            let left = reg.read(&key).await.unwrap().unwrap().value;
            match cut {
                Cut::Ended(answer) => assert_eq!((answer.is_ok(), left), (true, 2)),
                Cut::Dropped => assert!(left == 1 || left == 2),
            }
            add_one(&reg, &key).await.unwrap();
            assert_eq!(reg.read(&key).await.unwrap().unwrap().value, left + 1);
        },
    ).await;
    assert_eq!(awaits, 2);
}
