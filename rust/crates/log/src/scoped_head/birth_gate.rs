//! The create-only head comparison decides birth against every other
//! birth and unborn fence. Until the two permanent slots beside the head are ready
//! it holds the exact first head. A read shows that head and writes nothing.
//! The first write over it, a losing birth or a recovery finishes the birth.
//!
//! A delayed create after a slot is lost must never recreate usable state.
//! Only a marker is created, once per slot and generation. A fresh gate
//! observation *after* reading the marker authorizes replacing its exact
//! tag. No helper can reissue a consumed marker, even with content tags.

use super::*;
use rtdb_value::format_tag;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;

const GATE: &[u8] = format_tag::named(b"rtdb/birth-gate/v1\0");
const SLOT: &[u8] = format_tag::named(b"rtdb/birth-slot/v1\0");

fn gate(generation: u64, initial: &Bytes) -> Bytes {
    [GATE, &generation.to_be_bytes(), initial.as_ref()].concat().into()
}

fn marker(generation: u64) -> Bytes {
    [SLOT, &generation.to_be_bytes()].concat().into()
}

fn gated(bytes: &[u8]) -> Result<Option<(u64, &[u8])>, RegisterError> {
    let Some(body) = format_tag::body(GATE, bytes) else { return Ok(None); };
    let (generation, raw) = body.split_first_chunk::<8>().ok_or_else(malformed)?;
    Ok(Some((u64::from_be_bytes(*generation), raw)))
}

fn open_gate(bytes: &Bytes) -> Result<Option<(u64, Bytes)>, RegisterError> {
    Ok(gated(bytes)?.map(|(generation, raw)| (generation, bytes.slice_ref(raw))))
}

/// The head object that stored register bytes stand for: the initial head inside a birth gate, and otherwise the bytes.
pub(super) fn logical(bytes: &[u8]) -> Option<&[u8]> {
    Some(gated(bytes).ok()?.map_or(bytes, |(_, initial)| initial))
}

/// What one read of a head key found, without a write.
pub(super) struct Loaded {
    /// The stored head, or the initial head of a birth that is not finished.
    pub(super) head: Bytes,
    pub(super) tag: Tag,
    /// The generation of the birth gate that `tag` names.
    pub(super) gate: Option<u64>,
}

enum Permission {
    Create(u64),
    Observe { generation: u64, tag: Tag },
}

/// What a helper found out about one slot.
enum Turn {
    /// The slot holds these bytes already.
    Held(Bytes, Tag),
    /// This helper may create the marker of the generation.
    Create(u64),
}

/// Refuse a marker of a later generation than the gate that was read after it.
fn check_marker(raw: &[u8], gate: u64) -> Result<(), RegisterError> {
    let marked = u64::from_be_bytes(raw.try_into().map_err(|_| malformed())?);
    if birth_step::marker_stands(marked, gate) { Ok(()) } else { Err(malformed()) }
}

impl ScopedHeadRegisters {
    fn initial_log(key: &str, initial: &[u8]) -> Result<LogRef, RegisterError> {
        let (head, ..) = decode(initial).ok_or_else(malformed)?;
        if !birth_step::initial_slot(
            key == head_key(&head.log_ref),
            annex_step::birth(head.version.0, matches!(head.head, Head::Sealed { .. }), head.annex.len()),
        ) {
            return Err(malformed());
        }
        Ok(head.log_ref)
    }

    fn initial_slots(&self, key: &str, initial: &[u8]) -> Result<Vec<(String, Bytes)>, RegisterError> {
        self.birth_slots(&Self::initial_log(key, initial)?)
    }

    pub(super) async fn publish_birth_head(&self, key: &str, initial: Bytes) -> Result<Tag, RegisterError> {
        let slots = self.initial_slots(key, &initial)?;
        match self.store.put_if(key, gate(0, &initial), Condition::Absent).await {
            Ok(_) => match self.finish_birth(key, &initial, slots, Permission::Create(0)).await {
                Ok(tag) => return Ok(tag),
                Err(RegisterError::Lost | RegisterError::Ambiguous) => {}
                Err(error @ (RegisterError::Denied { .. } | RegisterError::Busy)) => return Err(error),
                Err(_) => return Err(RegisterError::Ambiguous),
            },
            Err(RegisterError::Ambiguous) => {}
            Err(RegisterError::Lost) => {
                self.finish_winner(key).await;
                return Err(RegisterError::Lost);
            }
            Err(error) => return Err(error),
        }
        self.settled_birth(key, initial).await
    }

    /// Once the gate may have won, a failed helper or a later head
    /// cannot establish a definite loss. Only the exact head wins.
    async fn settled_birth(&self, key: &str, initial: Bytes) -> Result<Tag, RegisterError> {
        match self.finish_head(key).await {
            Ok(Some((observed, tag))) if observed == initial => Ok(tag),
            _ => Err(RegisterError::Ambiguous),
        }
    }

    /// The logical head at `key`. It never writes, so it leaves a standing birth gate as it is.
    pub(super) async fn load_head(&self, key: &str) -> Result<Option<Loaded>, RegisterError> {
        let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None); };
        let Some((generation, initial)) = open_gate(&bytes)? else {
            return Ok(Some(Loaded { head: bytes, tag, gate: None }));
        };
        Self::initial_log(key, &initial)?;
        Ok(Some(Loaded { head: initial, tag, gate: Some(generation) }))
    }

    /// The head at `key` for a writer, after it finished any interrupted birth there.
    pub(super) async fn finish_head(&self, key: &str) -> Result<Option<(Bytes, Tag)>, RegisterError> {
        let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None); };
        self.past_gate(key, bytes, tag).await.map(Some)
    }

    /// The loss is definite whatever becomes of the winner, and the next writer finishes a birth that this call could not.
    pub(super) async fn finish_winner(&self, key: &str) {
        let _ = self.finish_head(key).await;
    }

    /// Finish the birth whose gate was read as `head` under `tag`, and answer the tag of that same head once it is published.
    pub(super) async fn publish_read_birth(
        &self, key: &str, generation: u64, head: &Bytes, tag: &Tag,
    ) -> Result<Tag, RegisterError> {
        let (published, tag) = self.past_gate(key, gate(generation, head), tag.clone()).await?;
        if published == *head { Ok(tag) } else { Err(RegisterError::Lost) }
    }

    /// Finish the birth of every gate that stands at the key, until a head does.
    async fn past_gate(&self, key: &str, mut bytes: Bytes, mut tag: Tag) -> Result<(Bytes, Tag), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let Some((generation, initial)) = open_gate(&bytes)? else { return Ok((bytes, tag)); };
            let slots = self.initial_slots(key, &initial)?;
            let permission = Permission::Observe { generation, tag };
            match self.finish_birth(key, &initial, slots, permission).await {
                Ok(tag) => return Ok((initial, tag)),
                Err(RegisterError::Lost) => {
                    (bytes, tag) = self.store.get(key).await?.ok_or_else(|| RegisterError::unprovisioned(key))?;
                }
                Err(error) => return Err(error),
            }
        }
        Err(RegisterError::Busy)
    }

    async fn stage_slot(&self, key: &str, generation: u64) -> Result<(Bytes, Tag), RegisterError> {
        let bytes = marker(generation);
        let put = self.store.put_if(key, bytes.clone(), Condition::Absent).await;
        match draft_step::provisioned(seal_preparations::told(&put)) {
            draft_step::After::Written => match put {
                Ok(tag) => Ok((bytes, tag)),
                Err(_) => self.store.get(key).await?.ok_or_else(|| RegisterError::unprovisioned(key)),
            },
            draft_step::After::Again => Err(RegisterError::Lost),
            draft_step::After::Failed => put.map(|tag| (bytes, tag)),
        }
    }

    /// Complete existing markers without changing the gate. A
    /// stream of readers cannot keep invalidating publication.
    async fn slot_turn(
        &self, key: &str, name: &str, initial: &Bytes, mut permission: Permission,
    ) -> Result<(Permission, Turn), RegisterError> {
        let (generation, tag) = match &permission {
            Permission::Create(generation) => {
                let turn = Turn::Create(*generation);
                return Ok((permission, turn));
            }
            Permission::Observe { generation, tag } => (generation, tag),
        };
        match self.store.get(name).await {
            Ok(Some((bytes, held))) => return Ok((permission, Turn::Held(bytes, held))),
            Ok(None) | Err(RegisterError::Denied { .. }) => {}
            Err(error) => return Err(error),
        }
        // Never infer ownership of a generation from readback.
        let next = generation.checked_add(1).ok_or_else(revision_exhausted)?;
        self.store.put_if(key, gate(next, initial), Condition::Matches(tag.clone())).await?;
        permission = Permission::Create(next);
        Ok((permission, Turn::Create(next)))
    }

    async fn finish_birth(
        &self, key: &str, initial: &Bytes, slots: Vec<(String, Bytes)>, mut permission: Permission,
    ) -> Result<Tag, RegisterError> {
        let mut observed = Vec::with_capacity(slots.len());
        for (name, empty) in slots {
            let turn;
            (permission, turn) = self.slot_turn(key, &name, initial, permission).await?;
            let generation = match turn {
                Turn::Held(bytes, tag) => { observed.push((name, empty, bytes, tag)); continue; }
                Turn::Create(generation) => generation,
            };
            let (bytes, tag) = self.stage_slot(&name, generation).await?;
            observed.push((name, empty, bytes, tag));
        }
        let (current, gate_tag) = self.store.get(key).await?.ok_or_else(|| RegisterError::unprovisioned(key))?;
        let Some((generation, held)) = open_gate(&current)? else { return Err(RegisterError::Lost); };
        if held != *initial { return Err(malformed()); }
        for (name, empty, bytes, tag) in observed {
            if bytes == empty { continue; }
            let raw = format_tag::body(SLOT, &bytes).ok_or_else(malformed)?;
            check_marker(raw, generation)?;
            put_if_exact(self.store.as_ref(), &name, empty, Condition::Matches(tag)).await?;
        }
        put_if_exact(self.store.as_ref(), key, initial.clone(), Condition::Matches(gate_tag)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::{HeadRegister, MemoryRegisters};
    use logkeeper_contract::{ClusterId, FeedKey, LogId};

    fn cold() -> HeadRecord {
        let log_ref = LogRef { cluster: ClusterId::new("c").unwrap(), owner: logkeeper_testkit::test_group("p"), log: LogId(1) };
        HeadRecord {
            feed_key: FeedKey::for_log(log_ref.log), log_ref, version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: Head::Sealed { cut: SealedCut::empty([9; 32]), proof: DurablePoint::Empty },
        }
    }

    fn stored(head: &HeadRecord) -> Bytes {
        encode_with_birth(1, RecordedCut::default(), &head.bytes(), BirthEvidence::default(), head.version).unwrap()
    }

    #[tokio::test]
    async fn duplicate_birth_cannot_reprovision_a_lost_annex() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let head = cold();
        let key = head_key(&head.log_ref);
        let mut later = cold();
        later.version = HeadVersion(9);
        let before = stored(&later);
        let tag = store.put_if(&key, before.clone(), Condition::Absent).await.unwrap();
        assert_eq!(registers.put_if(&key, head.bytes().into(), Condition::Absent).await, Err(RegisterError::Lost));
        assert_eq!(store.keys(), vec![key.clone()]);
        assert_eq!(store.get(&key).await.unwrap(), Some((before, tag)));
        assert!(registers.installations_clear(&head.log_ref).await.is_err());
    }

    #[tokio::test]
    async fn a_delayed_creator_cannot_activate_a_marker_after_publication() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let head = cold();
        let key = head_key(&head.log_ref);
        let initial = stored(&head);
        store.put_if(&key, initial.clone(), Condition::Absent).await.unwrap();
        let slots = registers.birth_slots(&head.log_ref).unwrap();
        assert_eq!(registers.finish_birth(&key, &initial, slots, Permission::Create(0)).await, Err(RegisterError::Lost));
        for (name, _) in registers.birth_slots(&head.log_ref).unwrap() {
            assert_eq!(store.get(&name).await.unwrap().unwrap().0, marker(0));
        }
        assert!(registers.installations_clear(&head.log_ref).await.is_err());
    }

    #[tokio::test]
    async fn competing_writers_finish_an_interrupted_birth_that_readers_only_show() {
        let head = cold();
        let key = head_key(&head.log_ref);
        let initial = stored(&head);
        for ready in 0..=2 {
            let store = Arc::new(MemoryRegisters::new());
            let registers = ScopedHeadRegisters::new(store.clone());
            store.put_if(&key, gate(2, &initial), Condition::Absent).await.unwrap();
            let slots = registers.birth_slots(&head.log_ref).unwrap();
            for (index, (name, empty)) in slots.iter().take(ready).enumerate() {
                let value = if index % 2 == 0 { marker(1) } else { empty.clone() };
                store.put_if(name, value, Condition::Absent).await.unwrap();
            }
            let standing = store.get(&key).await.unwrap().unwrap();
            let names = store.keys();
            let (raw, read) = registers.get(&key).await.unwrap().unwrap();
            assert_eq!(raw, Bytes::from(head.bytes()));
            assert_eq!(registers.head_object(&key).await.unwrap().unwrap().into_tag(), read);
            assert_eq!(registers.read_log(&head.log_ref, None).await.unwrap().head, head.clone().into());
            assert!(registers.installed_keepers(&head.log_ref).await.unwrap().is_empty());
            assert_eq!(store.get(&key).await.unwrap().unwrap(), standing);
            assert_eq!(store.keys(), names);

            let (left, right) = tokio::join!(registers.finish_head(&key), registers.finish_head(&key));
            let (raw, tag) = left.unwrap().unwrap();
            assert_eq!(raw, initial);
            assert_eq!(right.unwrap().unwrap().1, tag);
            assert_eq!(store.get(&key).await.unwrap(), Some((initial.clone(), tag)));
            for (name, empty) in slots {
                assert_eq!(store.get(&name).await.unwrap().unwrap().0, empty);
            }
        }
    }

    #[test]
    fn a_reader_of_stored_bytes_sees_the_public_head_of_an_unfinished_birth_and_a_pending_restore() {
        let head = cold();
        let initial = stored(&head);
        let working = stored(&HeadRecord { version: HeadVersion(2), ..cold() });
        let pending = PendingRestore { retry: [4; 32], base: &initial, working: &working }.encode().unwrap();
        for bytes in [initial.clone(), gate(3, &initial), pending] {
            assert_eq!(decode_public_head(&bytes), Some(head.clone()));
            assert_eq!(decode_written_birth(&log_address::database(&head.log_ref).unwrap(), &bytes), Ok(None));
        }
        assert_eq!(decode_public_head(&marker(0)), None);
        assert_eq!(decode_public_head(&gate(3, &marker(0))), None);
    }

    #[tokio::test]
    async fn an_annex_write_over_the_tag_of_a_gate_finishes_that_birth_first() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let head = cold();
        let key = head_key(&head.log_ref);
        store.put_if(&key, gate(0, &stored(&head)), Condition::Absent).await.unwrap();
        let (_, tag) = registers.get(&key).await.unwrap().unwrap();
        let next = HeadRecord { version: HeadVersion(2), ..head.clone() };
        registers.put_if(&key, next.bytes().into(), Condition::Matches(tag.clone())).await.unwrap();
        assert_eq!(registers.get(&key).await.unwrap().unwrap().0, Bytes::from(next.bytes()));
        for (name, empty) in registers.birth_slots(&head.log_ref).unwrap() {
            assert_eq!(store.get(&name).await.unwrap().unwrap().0, empty);
        }
        assert_eq!(registers.put_if(&key, next.bytes().into(), Condition::Matches(tag)).await, Err(RegisterError::Lost));
    }

    /// A store that answers the creation of every slot with `error`.
    struct RefusedSlots {
        inner: MemoryRegisters,
        error: RegisterError,
    }

    impl Objects for RefusedSlots {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            Objects::get(&self.inner, key)
        }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            Box::pin(async move {
                if format_tag::body(SLOT, &bytes).is_some() { return Err(self.error.clone()); }
                Objects::put_if(&self.inner, key, bytes, condition).await
            })
        }
    }

    #[tokio::test]
    async fn a_birth_keeps_the_denial_or_backoff_of_its_provisioning() {
        let head = cold();
        let key = head_key(&head.log_ref);
        let denied = RegisterError::Denied { operation: logkeeper_contract::ObjectOperation::Put, object: key.clone() };
        for (error, answer) in [
            (denied.clone(), denied),
            (RegisterError::Busy, RegisterError::Busy),
            (RegisterError::Failed("reset".into()), RegisterError::Ambiguous),
        ] {
            let registers = ScopedHeadRegisters::new(Arc::new(RefusedSlots { inner: MemoryRegisters::new(), error }));
            assert_eq!(registers.put_if(&key, head.bytes().into(), Condition::Absent).await, Err(answer));
        }
    }

    #[test]
    fn both_unborn_retirement_and_a_losing_birth_finish_the_winner() {
        super::super::tests::with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let (log, registers) = cell.scoped_handle(1);
            for id in [42, 43, 44] {
                let child = scope.clone().db(Uuid::from_u128(id));
                let db = log_ref(&child);
                let head = HeadRecord { log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), ..cold() };
                let order = RetireUnborn {
                    child: child.clone(), feed_key: head.feed_key.clone(), reservation: [1; 32], decision: [2; 32],
                };
                if id == 44 {
                    let receipt = order.clone().receipt();
                    let retired = RetireUnbornOutcome::RetiredUnborn(receipt.clone());
                    for _ in 0..2 { assert_eq!(registers.retire_unborn(order.clone()).await.unwrap(), retired); }
                    let other = RetireUnborn { decision: [3; 32], ..order };
                    assert!(matches!(registers.retire_unborn(other).await,
                        Err(WriteError::Definite(Refusal::JudgeRefused { code, .. })) if code == crate::errors::FORK_DISPOSITION.name));
                    assert!(log.birth(&db, Birth::empty(db.log, [9; 32])).await.is_err());
                    assert!(crate::refusal::is_retired_unborn(&registers.read(&child, None).await.unwrap_err()));
                    assert_eq!(registers.unborn_receipt(&child).await.unwrap(), Some(receipt));
                    for (name, _) in registers.birth_slots(&db).unwrap() {
                        assert!(registers.store.get(&name).await.unwrap().is_none());
                    }
                    continue;
                }
                let key = head_key(&db);
                registers.store.put_if(&key, gate(0, &stored(&head)), Condition::Absent).await.unwrap();
                if id == 42 {
                    assert_eq!(registers.retire_unborn(order).await.unwrap(), RetireUnbornOutcome::Occupied(head.clone()));
                } else {
                    assert_eq!(log.birth(&db, Birth::empty(db.log, [9; 32])).await, Err(WriteError::Definite(Refusal::Exists)));
                }
                assert_eq!(registers.store.get(&key).await.unwrap().unwrap().0, stored(&head));
                for (name, empty) in registers.birth_slots(&db).unwrap() {
                    assert_eq!(registers.store.get(&name).await.unwrap().unwrap().0, empty);
                }
            }
        });
    }

    #[tokio::test]
    async fn a_gate_does_not_replace_a_conflicting_slot() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let head = cold();
        let key = head_key(&head.log_ref);
        let pending = gate(1, &stored(&head));
        store.put_if(&key, pending.clone(), Condition::Absent).await.unwrap();
        let (name, _) = registers.birth_slots(&head.log_ref).unwrap().remove(0);
        let conflict = Bytes::from_static(b"another record");
        store.put_if(&name, conflict.clone(), Condition::Absent).await.unwrap();
        assert_eq!(registers.finish_head(&key).await, Err(malformed()));
        assert_eq!(store.get(&name).await.unwrap().unwrap().0, conflict);
        let held = store.get(&key).await.unwrap().unwrap().0;
        assert_eq!(open_gate(&held).unwrap().unwrap().1, stored(&head));
    }
}
