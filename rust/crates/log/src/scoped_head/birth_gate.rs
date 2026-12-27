//! The create-only head comparison decides birth against every other
//! birth and unborn fence. Until the four permanent annex slots are ready
//! it holds the exact first head, so any reader can finish the same birth.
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

/// Keep our private marker out of Logkeeper's versioned cursor decoder.
pub(super) fn staged(bytes: &[u8]) -> bool {
    format_tag::body(SLOT, bytes).is_some()
}

fn open_gate(bytes: &Bytes) -> Result<Option<(u64, Bytes)>, RegisterError> {
    let Some(body) = format_tag::body(GATE, bytes) else { return Ok(None); };
    let (generation, raw) = body.split_first_chunk::<8>().ok_or_else(malformed)?;
    Ok(Some((u64::from_be_bytes(*generation), bytes.slice_ref(raw))))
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
    fn initial_slots(&self, key: &str, initial: &Bytes) -> Result<Vec<(String, Bytes)>, RegisterError> {
        let (head, ..) = decode(initial).ok_or_else(malformed)?;
        if key != head_key(&head.db)
            || !annex_step::birth(head.version.0, matches!(head.head, Head::Cold(_)), head.annex.len())
        {
            return Err(malformed());
        }
        self.birth_slots(&head.db)
    }

    pub(super) async fn publish_birth_head(&self, key: &str, initial: Bytes) -> Result<Tag, RegisterError> {
        let slots = self.initial_slots(key, &initial)?;
        match self.store.put_if(key, gate(0, &initial), Condition::Absent).await {
            Ok(_) => match self.finish_birth(key, &initial, slots, Permission::Create(0)).await {
                Ok(tag) => return Ok(tag),
                Err(RegisterError::Lost | RegisterError::Ambiguous) => {}
                Err(_) => return Err(RegisterError::Ambiguous),
            },
            Err(RegisterError::Ambiguous) => {}
            Err(error) => return Err(error),
        }
        self.settled_birth(key, initial).await
    }

    /// Once the gate may have won, a failed helper or a later head
    /// cannot establish a definite loss. Only the exact head wins.
    async fn settled_birth(&self, key: &str, initial: Bytes) -> Result<Tag, RegisterError> {
        match self.load_head(key).await {
            Ok(Some((observed, tag))) if observed == initial => Ok(tag),
            _ => Err(RegisterError::Ambiguous),
        }
    }

    pub(super) async fn load_head(&self, key: &str) -> Result<Option<(Bytes, Tag)>, RegisterError> {
        let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None); };
        self.past_gate(key, bytes, tag).await.map(Some)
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
        match draft_step::provisioned(annex_records::told(&put)) {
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
    use logkeeper_contract::{CellId, ColdImage, DbId, FeedKey};

    fn cold() -> HeadRecord {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        HeadRecord {
            feed_key: FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: Head::Cold(ColdImage::empty(Bytes::new())),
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
        let key = head_key(&head.db);
        let mut later = cold();
        later.version = HeadVersion(9);
        let before = stored(&later);
        let tag = store.put_if(&key, before.clone(), Condition::Absent).await.unwrap();
        assert_eq!(registers.put_if(&key, head.bytes().into(), Condition::Absent).await, Err(RegisterError::Lost));
        assert_eq!(store.keys(), vec![key.clone()]);
        assert_eq!(store.get(&key).await.unwrap(), Some((before, tag)));
        assert!(registers.installations_clear(&head.db).await.is_err());
        assert!(registers.get_cursor(&head.db, MaintenanceCursor::Retirement).await.is_err());
    }

    #[tokio::test]
    async fn a_delayed_creator_cannot_activate_a_marker_after_publication() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let head = cold();
        let key = head_key(&head.db);
        let initial = stored(&head);
        store.put_if(&key, initial.clone(), Condition::Absent).await.unwrap();
        let slots = registers.birth_slots(&head.db).unwrap();
        assert_eq!(registers.finish_birth(&key, &initial, slots, Permission::Create(0)).await, Err(RegisterError::Lost));
        for (name, _) in registers.birth_slots(&head.db).unwrap() {
            assert_eq!(store.get(&name).await.unwrap().unwrap().0, marker(0));
        }
        assert!(registers.installations_clear(&head.db).await.is_err());
        assert!(registers.get_cursor(&head.db, MaintenanceCursor::Orphan).await.is_err());
    }

    #[tokio::test]
    async fn competing_readers_finish_an_interrupted_birth_before_returning_its_tag() {
        let head = cold();
        let key = head_key(&head.db);
        let initial = stored(&head);
        for ready in 0..=4 {
            let store = Arc::new(MemoryRegisters::new());
            let registers = ScopedHeadRegisters::new(store.clone());
            store.put_if(&key, gate(2, &initial), Condition::Absent).await.unwrap();
            let slots = registers.birth_slots(&head.db).unwrap();
            for (index, (name, empty)) in slots.iter().take(ready).enumerate() {
                let value = if index % 2 == 0 { marker(1) } else { empty.clone() };
                store.put_if(name, value, Condition::Absent).await.unwrap();
            }
            let (left, right) = tokio::join!(registers.get(&key), registers.head_object(&key));
            let (raw, tag) = left.unwrap().unwrap();
            assert_eq!(raw, Bytes::from(head.bytes()));
            assert_eq!(right.unwrap().unwrap().into_tag(), tag);
            assert_eq!(store.get(&key).await.unwrap(), Some((initial.clone(), tag)));
            for (name, empty) in slots {
                assert_eq!(store.get(&name).await.unwrap().unwrap().0, empty);
            }
        }
    }

    #[test]
    fn both_unborn_retirement_and_a_losing_birth_finish_the_winner() {
        super::super::tests::with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let (log, registers) = cell.scoped_handle(1, Arc::new(logkeeper_contract::NoRoots), |_| Ok(None));
            for id in [42, 43, 44] {
                let db = DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(id) };
                let head = HeadRecord { db: db.clone(), feed_key: FeedKey::for_database(db.db), ..cold() };
                let order = RetireUnborn {
                    child: db.clone(), feed_key: head.feed_key.clone(), reservation: [1; 32], decision: [2; 32],
                };
                if id == 44 {
                    let receipt = order.receipt();
                    assert_eq!(log.retire_unborn(order).await.unwrap(), RetireUnbornOutcome::RetiredUnborn(receipt.clone()));
                    assert_eq!(log.birth(&db, Birth::empty(db.db, Bytes::new())).await,
                        Err(WriteError::Definite(Refusal::RetiredUnborn { receipt: Box::new(receipt) })));
                    for (name, _) in registers.birth_slots(&db).unwrap() {
                        assert!(registers.store.get(&name).await.unwrap().is_none());
                    }
                    continue;
                }
                let key = head_key(&db);
                registers.store.put_if(&key, gate(0, &stored(&head)), Condition::Absent).await.unwrap();
                if id == 42 {
                    assert_eq!(log.retire_unborn(order).await.unwrap(), RetireUnbornOutcome::Occupied(head.clone()));
                } else {
                    assert_eq!(log.birth(&db, Birth::empty(db.db, Bytes::new())).await, Err(WriteError::Definite(Refusal::Exists)));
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
        let key = head_key(&head.db);
        let pending = gate(1, &stored(&head));
        store.put_if(&key, pending.clone(), Condition::Absent).await.unwrap();
        let name = MaintenanceCursor::Retirement.key(&head.db);
        let conflict = Bytes::from(MaintenanceCursor::Retirement.encode(SegmentId(9)));
        store.put_if(&name, conflict.clone(), Condition::Absent).await.unwrap();
        assert_eq!(registers.get(&key).await, Err(malformed()));
        assert_eq!(store.get(&name).await.unwrap().unwrap().0, conflict);
        let held = store.get(&key).await.unwrap().unwrap().0;
        assert_eq!(open_gate(&held).unwrap().unwrap().1, stored(&head));
    }
}
