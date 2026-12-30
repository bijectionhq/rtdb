//! How a read records its answers: it is admitted, announces every answer, fills each announcement and confirms the batch.
//!
//! [`super::reserve_run`] decides the order of the announcements and [`super::hold_run`] that of a fill.

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible};

use bytes::Bytes;
use rtdb_blob::ReplaceOutcome;
use rtdb_unit_contract::{error::Error, key::ObjectKey};
use rtdb_effects::plan::{drive, lent};
use rtdb_storage_encoding::read_token::{AnswerHandle, AnswerReadToken, TokenPayload};
use rtdb_unit_store::ephemeral::{CustodyMount, WitnessFence};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{HeldAnswers, MAX_HELD_ANSWER_BYTES, ended, hold_run, position_step, reserve_run, witness_usable};

/// Captured before opening the read's masks. A different mount cannot borrow this admission.
#[derive(Clone, Debug)]
pub struct WitnessAdmission {
    mount: CustodyMount,
    database: Uuid,
    fence: WitnessFence,
}

/// Exact reservation tags authorized together against one post-reservation fence.
/// Retirement revokes outstanding fills by removing their tags.
#[derive(Debug)]
pub struct WitnessBatch {
    admission: WitnessAdmission,
    slots: BTreeMap<AnswerHandle, WitnessSlot>,
}

#[derive(Debug)]
enum WitnessSlot {
    Reserved(rtdb_blob::Tag),
    Compare,
    Held,
}

impl WitnessBatch {
    pub fn floor(&self) -> u64 { self.admission.fence.floor }
}

/// The refusal of a read that asks for a recorded answer at a cut whose answers have ended. The same read is refused for good.
fn passed_cut() -> Anomaly {
    Anomaly::from_code(AnswerReadToken::invalid().code,
        "No answer can be recorded at this cut any more: read at a newer cut, or without `request_query_witnesses`")
}

/// Refuses handles of which one names no cut, or a cut below `floor`, whose answers have ended.
fn require_recordable(floor: u64, handles: &BTreeSet<AnswerHandle>) -> Result<()> {
    if handles.iter().any(|handle| !position_step::names_cut(handle.position)) { return Err(AnswerReadToken::invalid()); }
    if handles.iter().any(|handle| position_step::has_ended(handle.position, floor)) {
        return Err(passed_cut().with_answer_floor(floor));
    }
    Ok(())
}

/// What a reader is told where its run ended without a fence.
fn ended_read(refusal: reserve_run::Refusal<Anomaly>) -> Anomaly {
    match refusal {
        reserve_run::Refusal::Ended | reserve_run::Refusal::Stray => AnswerReadToken::invalid(),
        reserve_run::Refusal::Failed(error) => error,
    }
}

impl HeldAnswers {
    pub async fn admit(&self) -> Result<WitnessAdmission> {
        let database = self.home.database();
        let fence = self.custody.fence(database).await?;
        Ok(WitnessAdmission { mount: self.custody.mount(), database, fence })
    }

    /// Whether `admission` was given for this database on this mount.
    fn issued(&self, admission: &WitnessAdmission) -> bool {
        admission.database == self.home.database() && admission.mount.is_of(&self.custody)
    }

    /// Announce every key before checking the generation, so even a purge on
    /// another mount must see or revoke every authorized conditional fill.
    pub async fn reserve(
        &self, admission: WitnessAdmission, handles: BTreeSet<AnswerHandle>,
    ) -> Result<WitnessBatch> {
        if !self.issued(&admission) {
            return Err(AnswerReadToken::invalid());
        }
        require_recordable(admission.fence.floor, &handles)?;
        let minimum = handles.iter().map(|handle| handle.position).min().ok_or_else(AnswerReadToken::invalid)?;
        let wanted = reserve_run::Wanted { admitted: admission.fence, minimum, total: handles.len() };
        let handles = &handles.into_iter().collect::<Vec<_>>();
        let sampled = &admission;
        let port = |(ask, mut slots): (reserve_run::Ask, BTreeMap<AnswerHandle, WitnessSlot>)| async move {
            let told = self.reservation_act(sampled, handles, &mut slots, ask).await;
            Ok::<_, Infallible>((told.unwrap_or_else(reserve_run::Told::Failed), slots))
        };
        let Ok((end, slots)) = drive(lent(reserve_run::begin(wanted), BTreeMap::new()), port).await;
        let fence = end.map_err(ended_read)?;
        Ok(WitnessBatch { admission: WitnessAdmission { fence, ..admission }, slots })
    }

    /// Carries out one act of a reservation.
    async fn reservation_act(
        &self, admission: &WitnessAdmission, handles: &[AnswerHandle],
        slots: &mut BTreeMap<AnswerHandle, WitnessSlot>, ask: reserve_run::Ask,
    ) -> Result<reserve_run::Told<Anomaly>> {
        let index = match ask {
            reserve_run::Ask::Look | reserve_run::Ask::LookAgain =>
                return Ok(reserve_run::Told::Fence(self.custody.fence(admission.database).await?)),
            reserve_run::Ask::Announce(index) => index,
        };
        let handle = *handles.get(index).ok_or_else(AnswerReadToken::invalid)?;
        let slot = self.custody.announce_lease(&self.home.key(handle)?, admission.fence.generation).await?
            .map_or(WitnessSlot::Compare, WitnessSlot::Reserved);
        slots.insert(handle, slot);
        Ok(reserve_run::Told::Announced)
    }

    /// Acknowledge the complete batch only while all of its leases are live.
    pub async fn confirm(&self, batch: &WitnessBatch) -> Result<()> {
        if !self.issued(&batch.admission) {
            return Err(AnswerReadToken::invalid());
        }
        let minimum = batch.slots.keys().map(|handle| handle.position).min().ok_or_else(AnswerReadToken::invalid)?;
        let held = batch.slots.values().filter(|slot| matches!(slot, WitnessSlot::Held)).count();
        let port = |ask: reserve_run::Ask| async move {
            Ok::<_, Infallible>(match ask {
                reserve_run::Ask::Look | reserve_run::Ask::LookAgain => match self.custody.fence(batch.admission.database).await {
                    Ok(fence) => reserve_run::Told::Fence(fence),
                    Err(error) => reserve_run::Told::Failed(Anomaly::from(error)),
                },
                // A confirmation has nothing to announce.
                reserve_run::Ask::Announce(_) => reserve_run::Told::Failed(AnswerReadToken::invalid()),
            })
        };
        let Ok(end) = drive(reserve_run::confirm(batch.admission.fence, minimum, held, batch.slots.len()), port).await;
        end.map(drop).map_err(ended_read)
    }

    pub async fn hold(
        &self, batch: &mut WitnessBatch, handle: AnswerHandle, body: Vec<u8>,
    ) -> Result<()> {
        if !ended::may_hold(body.len(), MAX_HELD_ANSWER_BYTES, witness_usable(handle.position, batch.floor(), true)) {
            return Err(AnswerReadToken::invalid());
        }
        let bytes = Bytes::from(body);
        if !self.issued(&batch.admission)
            || rtdb_blob::spaces::LeaseSpace::is_pending(&bytes)
            || AnswerHandle::from_body(handle.position, &bytes) != handle
        {
            return Err(AnswerReadToken::invalid());
        }
        let key = self.home.key(handle)?;
        let sealed = self.home.seal(&key, &bytes)?;
        let slot = batch.slots.get_mut(&handle).ok_or_else(AnswerReadToken::invalid)?;
        // Spend the tag before sending. Cancellation or an unknown outcome leaves
        // only exact readback, never a second conditional send from this slot.
        let tag = match std::mem::replace(slot, WitnessSlot::Compare) {
            WitnessSlot::Reserved(tag) => Some(tag),
            WitnessSlot::Compare | WitnessSlot::Held => None,
        };
        self.hold_in(slot, tag, &key, &sealed).await
    }

    /// Stores `answer` under `name` with the `tag` that `slot` gave up, or finds that it stands there. Then `slot` holds it.
    async fn hold_in(
        &self, slot: &mut WitnessSlot, tag: Option<rtdb_blob::Tag>, name: &ObjectKey, answer: &Bytes,
    ) -> Result<()> {
        let port = |ask: hold_run::Ask<rtdb_blob::Tag>| async move {
            Ok::<_, Infallible>(match ask {
                hold_run::Ask::Fill(tag) => {
                    let reply = self.custody.fill_lease(name, &tag, answer.clone()).await;
                    hold_run::fill_step(reply.map(|outcome| match outcome {
                        ReplaceOutcome::Replaced(_) => true,
                        ReplaceOutcome::Conflict => false,
                    }))
                }
                hold_run::Ask::Compare => hold_run::compare_step(match self.custody.read_exact(name, answer.len()).await {
                    Ok(found) => Ok(found == *answer),
                    Err(Error::MissingObject(_) | Error::CorruptUnit { .. }) => Ok(false),
                    Err(error) => Err(error),
                }),
            })
        };
        let Ok(end) = drive(hold_run::begin(tag), port).await;
        end.map_err(|refusal| match refusal {
            hold_run::Refusal::Lost | hold_run::Refusal::Stray => AnswerReadToken::invalid(),
            hold_run::Refusal::Failed(error) => error.into(),
        })?;
        *slot = WitnessSlot::Held;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_unit_contract::StorageRoot;
    use rtdb_blob::memory::MemoryBlobStore;
    use rtdb_keys::lineage::ObjectNameKey;
    use rtdb_unit_store::{
        ephemeral::{EphemeralCustody, WitnessChange, register_reads}, memory::{units, units_of}, retirement::ObjectRetirement,
    };

    use super::super::{ANSWER_SEAL_BYTES, AnswerHome};
    use super::*;

    fn answers(custody: EphemeralCustody, database: Uuid) -> HeldAnswers {
        HeldAnswers::new(custody, database, rtdb_keys::memory::object_name_key())
    }

    fn mount(leaf: &Arc<MemoryBlobStore>) -> rtdb_unit_store::unit_store::UnitStore {
        units_of(leaf, rtdb_keys::memory::boot_clock_keyrings())
    }

    fn reserved(batch: &WitnessBatch, handle: AnswerHandle) -> rtdb_blob::Tag {
        let WitnessSlot::Reserved(tag) = &batch.slots[&handle] else { panic!() };
        tag.clone()
    }

    #[test]
    fn only_a_replacement_or_exact_readback_confirms_a_hold() {
        use hold_run::{Told, compare_step, fill_step};
        assert!(matches!(fill_step::<()>(Ok(true)), Told::Filled));
        assert!(matches!(fill_step::<()>(Ok(false)), Told::Changed));
        assert!(matches!(compare_step::<()>(Ok(true)), Told::Same));
        assert!(matches!(compare_step::<()>(Ok(false)), Told::Other));
        assert!(matches!(fill_step(Err(7)), Told::Failed(7)));
        assert!(matches!(compare_step(Err(8)), Told::Failed(8)));
    }

    #[test]
    fn a_held_answer_is_not_named_by_the_digest_of_its_body() {
        let handle = AnswerHandle::from_body(7, b"a guessed answer");
        let digest = handle.digest.iter().map(|byte| format!("{byte:02x}")).collect::<String>();
        let under = |secret: [u8; 32]| AnswerHome::new(Uuid::nil(), ObjectNameKey::derive(&secret).unwrap()).key(handle).unwrap();
        assert!(!under([1; 32]).as_str().contains(&digest));
        assert_ne!(under([1; 32]), under([2; 32]), "only the lineage secret gives the name");
        assert_eq!(under([1; 32]), under([1; 32]));
    }

    #[tokio::test]
    async fn ephemeral_custody_holds_only_leases_and_the_durable_store_refuses_them() {
        let store = units();
        let custody = store.ephemeral_custody();
        let held = answers(custody.clone(), Uuid::nil());
        let body = b"witness".to_vec();
        let (lease, other) = (AnswerHandle::from_body(1, &body), AnswerHandle::from_body(2, &body));
        let key = held.home.key(lease).unwrap();
        let admission = held.admit().await.unwrap();
        let before = register_reads();
        let mut batch = held.reserve(admission, BTreeSet::from([lease, other])).await.unwrap();
        assert_eq!(register_reads(), before + 2);
        held.hold(&mut batch, other, body.clone()).await.unwrap();
        held.hold(&mut batch, lease, body.clone()).await.unwrap();
        held.hold(&mut batch, lease, body.clone()).await.unwrap();
        assert_eq!(register_reads(), before + 2);
        held.confirm(&batch).await.unwrap();
        assert_eq!(register_reads(), before + 3);
        let stored = custody.read_exact(&key, body.len() + ANSWER_SEAL_BYTES).await.unwrap();
        assert!(!stored.windows(body.len()).any(|window| window == body), "the body is stored under a key");
        assert_eq!(held.home.open(&key, &stored).unwrap(), body);
        assert!(held.home.open(&held.home.key(other).unwrap(), &stored).is_none(), "and opens at its own address alone");
        assert!(held.home.open(&key, &body).is_none(), "a body without a key is no answer");
        assert!(answers(custody.clone(), Uuid::from_u128(1)).hold(&mut batch, lease, body.clone()).await.is_err());
        assert!(answers(units().ephemeral_custody(), Uuid::nil()).hold(&mut batch, lease, body.clone()).await.is_err());
        assert!(matches!(store.put(&key, body.into()).await, Err(Error::InvalidKey(_))));
        assert!(matches!(custody.read_register(&key).await, Err(Error::InvalidKey(_))));
        let floor = WitnessFence::key(Uuid::nil()).unwrap();
        assert!(custody.announce_lease(&floor, 0).await.is_err(), "a durable register is no lease");
        let tag = reserved(&held.reserve(held.admit().await.unwrap(), [AnswerHandle::from_body(3, b"next")].into()).await.unwrap(),
            AnswerHandle::from_body(3, b"next"));
        assert!(matches!(custody.fill_lease(&floor, &tag, Bytes::new()).await, Err(Error::InvalidKey(_))));
    }

    #[tokio::test]
    async fn revoked_sends_cannot_fill_a_recreated_content_tagged_key() {
        let leaf = MemoryBlobStore::content_tagged("witness-race");
        let store = mount(&leaf);
        let (_, deletion) = leaf.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let held = answers(store.ephemeral_custody(), db);
        let body = b"delayed".to_vec();
        let handle = AnswerHandle::from_body(7, &body);
        let stale = held.admit().await.unwrap();
        let key = held.home.key(handle).unwrap();
        let mut old = held.reserve(held.admit().await.unwrap(), [handle].into()).await.unwrap();
        let old_tag = reserved(&old, handle);
        store.change_witness_fence(db, WitnessChange::Raise(7)).await.unwrap();
        store.change_witness_fence(db, WitnessChange::Purge).await.unwrap();
        assert!(held.reserve(stale, [handle].into()).await.is_err());
        retirement.retire_lease(&held.custody, &key).await.unwrap();

        let reopened = answers(mount(&leaf).ephemeral_custody(), db);
        let mut fresh = reopened.reserve(reopened.admit().await.unwrap(), [handle].into()).await.unwrap();
        assert_ne!(reserved(&fresh, handle), old_tag);
        assert_eq!(held.custody.fill_lease(&key, &old_tag, body.clone().into()).await.unwrap(), ReplaceOutcome::Conflict);
        assert!(held.hold(&mut old, handle, body.clone()).await.is_err());
        reopened.hold(&mut fresh, handle, body.clone()).await.unwrap();
        let stored = reopened.custody.read_exact(&key, body.len() + ANSWER_SEAL_BYTES).await.unwrap();
        assert_eq!(held.home.open(&key, &stored).unwrap(), body);
    }

    #[tokio::test]
    async fn replacement_revokes_a_pending_send_before_reusing_the_same_cut_and_digest() {
        let leaf = MemoryBlobStore::content_tagged("interrupted-rotation");
        let store = mount(&leaf);
        let db = Uuid::nil();
        let old = answers(store.ephemeral_custody(), db);
        let body = b"unaffected".to_vec();
        let handle = AnswerHandle::from_body(7, &body);
        let key = old.home.key(handle).unwrap();
        let batch = old.reserve(old.admit().await.unwrap(), [handle].into()).await.unwrap();
        let tag = reserved(&batch, handle);
        store.change_witness_fence(db, WitnessChange::Purge).await.unwrap();

        let current = answers(mount(&leaf).ephemeral_custody(), db);
        let mut fresh = current.reserve(current.admit().await.unwrap(), [handle].into()).await.unwrap();
        assert_ne!(tag, reserved(&fresh, handle));
        assert!(old.custody.announce_lease(&key, 0).await.unwrap().is_none());
        assert_eq!(old.custody.fill_lease(&key, &tag, body.clone().into()).await.unwrap(), ReplaceOutcome::Conflict);
        current.hold(&mut fresh, handle, body).await.unwrap();
        current.confirm(&fresh).await.unwrap();
        assert!(old.confirm(&batch).await.is_err());
    }

    #[tokio::test]
    async fn floor_collection_revokes_an_authorized_but_unobserved_send() {
        let leaf = MemoryBlobStore::new("witness-floor");
        let store = mount(&leaf);
        let (_, deletion) = leaf.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let retirement = ObjectRetirement::new(Arc::new(deletion));
        let db = Uuid::nil();
        let held = answers(store.ephemeral_custody(), db);
        let body = b"lost reply".to_vec();
        let handle = AnswerHandle::from_body(7, &body);
        let key = held.home.key(handle).unwrap();
        let batch = held.reserve(held.admit().await.unwrap(), [handle].into()).await.unwrap();
        store.change_witness_fence(db, WitnessChange::Raise(8)).await.unwrap();
        retirement.retire_lease(&held.custody, &key).await.unwrap();
        let late = held.custody.fill_lease(&key, &reserved(&batch, handle), body.into()).await;
        assert_eq!(late.unwrap(), ReplaceOutcome::Conflict);
        assert!(matches!(held.custody.head_fresh(&key).await, Err(Error::MissingObject(_))));
    }
}
