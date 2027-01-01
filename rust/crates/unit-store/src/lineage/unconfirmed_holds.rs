//! The fence instances of retention holds that an ended database left, and whether the retention authority has decided.
//!
//! The record lives at `lineage/<ended>/unconfirmed-holds` and outlives the database: no sweep removes it. It is written before the
//! masking mark of the database closes, so whoever reads a closed mark finds here whether somebody may have been told that a hold
//! was placed ([`UnconfirmedHolds::told`]). An instance is added here first, and only then ignored by a gate or taken out of the
//! family's slot. Until the decision its units stay gated from here ([`UnconfirmedHolds::kept`]), while the slot is free for the
//! other holds of the family.
//!
//! Each closed mark has a record, so one that is missing was lost. A missing record says that somebody may have been told, and so
//! does a damaged one. Nobody knows then which units it named, so every unit stays gated, the instances stay in the slot, and
//! the decision writes the record anew.

use rtdb_value::outcome::Turn;

use super::{
    *,
    fence_types::{FenceIdentity, FenceInstance, FencePhase},
    fork_fence::drain_step::{HoldRecord, HoldRuling, hold_over, leaves_slot, releases},
    unread::read_record,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unconfirmed_holds_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unconfirmed_holds_w42_step;

const RECORD_FORMAT: u8 = 1;

/// The largest record. A unit takes about 120 bytes, so this holds about 280,000. One more instance is refused with
/// [`UNCONFIRMED_HOLDS_FULL`](rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_FULL) and stays in the slot.
pub const MAX_UNCONFIRMED_HOLDS_BYTES: usize = 32 * 1024 * 1024;

/// One instance that a hold of the ended database left.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnconfirmedHold {
    pub identity: FenceIdentity,
    /// The digests of the held units, as the erase ledger has them. They go when the hold waits for no decision any more. A hold
    /// that waits and names none gates every unit.
    pub units: BTreeSet<[u8; 32]>,
    /// The position of the committed erase, if the hold had become its publication.
    pub published: Option<u64>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnconfirmedHolds {
    pub database: Uuid,
    /// Whether the caller of a hold may have got a yes, or no answer, for a commit that is lost. False only where the End of the
    /// log proves that nobody did. Each instance in `holds` was then dropped, and its entry is what says so.
    pub told: bool,
    /// Whether the retention authority decided about this end.
    pub decided: bool,
    pub holds: Vec<UnconfirmedHold>,
}

/// The record of one ended database as one read found it, also where it is missing or damaged.
pub struct SeenHolds {
    /// Where the stored one is missing or damaged, this says that somebody may have been told and that nobody decided.
    record: UnconfirmedHolds,
    failed: bool,
    tag: Option<Tag>,
}

impl SeenHolds {
    /// Whether no hold waits for a decision, whatever is handed over later.
    pub fn is_final(&self) -> bool { self.record.is_final() }

    /// Whether a hold that it names waits for a decision, or nobody knows which ones it named.
    pub fn waits(&self) -> bool { unconfirmed_holds_step::waits(self.failed, self.record.kept().next().is_some()) }

    /// The ids of the holds that still stand, as their callers named them, and whether that is all of them. A record that
    /// is missing or damaged can not say which ones there were.
    pub fn lost_requests(&self) -> (BTreeSet<[u8; 32]>, bool) {
        (self.record.kept().map(|hold| hold.identity.request_id).collect(), !self.failed)
    }
}

/// The retention authority's decision about the retention holds of one ended database, bound to the version of the record that was read
/// before the decision was judged. Only [`Self::decide`] makes one, and it serves once.
///
/// ```compile_fail,E0451
/// fn forged(seen: rtdb_unit_store::lineage::unconfirmed_holds::SeenHolds) -> rtdb_unit_store::lineage::unconfirmed_holds::HoldRelease {
///     rtdb_unit_store::lineage::unconfirmed_holds::HoldRelease { seen }
/// }
/// ```
///
/// ```compile_fail,E0382
/// use rtdb_unit_store::lineage::unconfirmed_holds::HoldRelease;
/// fn twice(release: HoldRelease) -> (HoldRelease, HoldRelease) { (release, release) }
/// ```
#[must_use]
pub struct HoldRelease { seen: SeenHolds }

impl HoldRelease {
    /// The one constructor. `ruling` was judged after `seen` was read, and about the same database.
    pub fn decide(seen: SeenHolds, ruling: HoldRuling) -> Option<Self> { releases(ruling).then_some(Self { seen }) }
}

fn record_key(database: Uuid) -> Result<ObjectKey> {
    Ok(Passthrough::register_entry(Register::Lineage, &format!("{}/unconfirmed-holds", database.simple()))?.key().clone())
}

fn missing(database: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_MISSING, format!(
        "The record of the retention holds that {database} left is gone. Nobody knows which units it named until the retention authority decides"))
}

fn full(database: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_FULL, format!(
        "The record of the retention holds that {database} left would pass {MAX_UNCONFIRMED_HOLDS_BYTES} bytes. The instance stays in the fence slot of its family"))
}

impl UnconfirmedHolds {
    fn unstated(database: Uuid) -> Self { Self { database, told: true, decided: false, holds: Vec::new() } }

    fn encoded(&self) -> Result<Bytes> {
        let bytes = framed(RECORD_FORMAT, &serde_json::to_vec(self).map_err(|_| malformed())?);
        if !unconfirmed_holds_step::fits(bytes.len(), MAX_UNCONFIRMED_HOLDS_BYTES) { return Err(full(self.database)); }
        Ok(bytes)
    }

    async fn read(store: &UnitStore, database: Uuid) -> Result<Option<(Self, Tag)>> {
        let read = read_record::<Self>(store, &record_key(database)?, RECORD_FORMAT).await?;
        let recorded = read.as_ref().map(|(record, _)| record.database.as_u128());
        if unconfirmed_holds_step::is_foreign(recorded, database.as_u128()) { return Err(malformed()); }
        Ok(read)
    }

    /// The record of `database`. `None` before its masking mark closes. After that it was lost, and somebody may have been told.
    pub async fn of(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        Ok(Self::read(store, database).await?.map(|(record, _)| record))
    }

    /// Stores what the End of `database` says about its holds, before its masking mark closes. The first statement stands.
    pub async fn open(store: &UnitStore, database: Uuid, told: bool) -> Result<()> {
        let opened = Self { told, ..Self::unstated(database) };
        store.create(&record_key(database)?, opened.encoded()?).await?;
        Ok(())
    }

    /// Adds each of `instances` that the record lacks, and answers the record as it is stored then. The caller read the
    /// masking mark of `database` closed, so a missing record is refused with
    /// [`UNCONFIRMED_HOLDS_MISSING`](rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_MISSING).
    pub async fn hand_over<'a>(
        store: &UnitStore, database: Uuid, instances: impl Iterator<Item = &'a FenceInstance> + Clone,
    ) -> Result<Self> {
        let mut backoff = store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(record) = Self::try_handoff(store, database, instances.clone()).await? { return Ok(record); }
        }
    }

    async fn try_handoff<'a>(
        store: &UnitStore, database: Uuid, instances: impl Iterator<Item = &'a FenceInstance>,
    ) -> Result<Option<Self>> {
        let (mut record, tag) = Self::read(store, database).await?.ok_or_else(|| missing(database))?;
        let before = record.holds.len();
        for instance in instances { record.receive(instance); }
        let stored = if unconfirmed_holds_step::grew(before, record.holds.len()) {
            Some(record.stored(store, Some(&tag)).await?)
        } else {
            None
        };
        Ok(unconfirmed_holds_step::handoff_complete(record, stored))
    }

    fn receive(&mut self, instance: &FenceInstance) {
        use unconfirmed_holds_w42_step::Handoff;
        let known = self.says(&instance.identity).handed;
        let units = match unconfirmed_holds_w42_step::handoff(known, self.is_final()) {
            Handoff::Known => return,
            Handoff::Released => BTreeSet::new(),
            Handoff::KeepUnits => instance.hold_units(),
        };
        self.holds.push(UnconfirmedHold {
            identity: instance.identity,
            units,
            published: match instance.phase {
                FencePhase::Publishing { mark } => Some(mark),
                FencePhase::Arming | FencePhase::Capturing | FencePhase::Captured | FencePhase::Granted { .. } => None,
            },
        });
    }

    /// Reads the record of `database` for a decision about it.
    pub async fn seen(store: &UnitStore, database: Uuid) -> Result<SeenHolds> {
        // The tag is read first, so a record that is put back meanwhile is not taken for the damaged one.
        let tag = store.get_tagged(&record_key(database)?).await?.map(|(_, tag)| tag);
        Ok(match Self::read(store, database).await {
            Ok(Some((record, tag))) => SeenHolds { record, failed: false, tag: Some(tag) },
            Ok(None) => SeenHolds { record: Self::unstated(database), failed: true, tag: None },
            Err(error) if error.fate().turn() == Turn::Stop => SeenHolds { record: Self::unstated(database), failed: true, tag },
            Err(error) => return Err(error),
        })
    }

    /// Records that the retention authority decided, which releases every hold of the database. One that is handed over later is released
    /// too: its instance was not in the slot when the database ended, so its writer had committed nothing and told nobody. The
    /// digests of the units go in the same step, because nothing asks for them any more. It writes over a record that can not
    /// be read, because the decision is about whatever that one named.
    ///
    /// False if the record changed since it was read. Nothing is released then, and the decision has to be judged again.
    pub async fn decide(store: &UnitStore, release: HoldRelease) -> Result<bool> {
        let SeenHolds { mut record, tag, failed: _ } = release.seen;
        if record.decided { return Ok(true); }
        record.decided = true;
        for hold in &mut record.holds { hold.units.clear(); }
        record.stored(store, tag.as_ref()).await
    }

    #[cfg(test)]
    pub(super) async fn decided_by_the_authority(store: &UnitStore, database: Uuid) {
        let seen = Self::seen(store, database).await.unwrap();
        let release = HoldRelease::decide(seen, HoldRuling::Decided { current: true }).unwrap();
        assert!(Self::decide(store, release).await.unwrap());
    }

    /// Writes this record over the one under `tag`, or as the first one. Whether it was written.
    async fn stored(&self, store: &UnitStore, tag: Option<&Tag>) -> Result<bool> {
        let (key, bytes) = (record_key(self.database)?, self.encoded()?);
        Ok(match tag {
            Some(tag) => matches!(store.replace(&key, tag, bytes).await?, ReplaceOutcome::Replaced(_)),
            None => matches!(store.create(&key, bytes).await?, CreateOutcome::Created(_)),
        })
    }

    /// What it says about the instance `identity`.
    pub(super) fn says(&self, identity: &FenceIdentity) -> HoldRecord {
        HoldRecord { told: self.told, handed: self.holds.iter().any(|hold| hold.identity == *identity), decided: self.decided }
    }

    /// Whether the instance may leave the slot of a family whose issuer's mark is closed.
    pub fn leaves_slot(&self, identity: &FenceIdentity) -> bool { leaves_slot(true, self.says(identity)) }

    /// Whether the instance gates nobody any more, where the issuer's mark is closed.
    pub fn is_over(&self, identity: &FenceIdentity) -> bool { hold_over(true, self.says(identity)) }

    /// The holds whose units stay gated until the retention authority decides.
    pub fn kept(&self) -> impl Iterator<Item = &UnconfirmedHold> { self.holds.iter().filter(|hold| !self.is_over(&hold.identity)) }

    /// How many holds wait for the retention authority, and on how many units. An attempt that was repeated counts as one hold.
    pub fn waiting(&self) -> (usize, usize) {
        let holds: BTreeSet<_> = self.kept().map(|hold| hold.identity.request_id).collect();
        let units: BTreeSet<_> = self.kept().flat_map(|hold| &hold.units).collect();
        (holds.len(), units.len())
    }

    /// Whether no hold of the ended database, handed over or still to come, waits for a decision.
    pub fn is_final(&self) -> bool { unconfirmed_holds_step::is_final(self.told, self.decided) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::fork_fence::{ForkFence, HoldOpen, SlotRecord};
    use rtdb_format_keys::log_record::scope::FreezeAttempt;
    use rtdb_storage_encoding::coord::HOME_OWNER;

    const LOST: Uuid = Uuid::from_u128(1);
    const UNIT: [u8; 32] = [7; 32];

    async fn placed(store: &UnitStore) -> FenceIdentity {
        let attempt = FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 };
        let hold = ForkFence::hold(LOST, LOST, [2; 32], attempt, BTreeSet::from([(b"case".to_vec(), BTreeSet::from([UNIT]))]));
        let HoldOpen::Opened(instance) = hold.open_hold(store, Vec::new(), None, None, || 0).await.unwrap() else { panic!("it opens") };
        instance.identity
    }

    async fn stored_as_garbage(store: &UnitStore) {
        let key = record_key(LOST).unwrap();
        let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
        assert!(matches!(store.replace(&key, &tag, framed(RECORD_FORMAT, b"{")).await.unwrap(), ReplaceOutcome::Replaced(_)));
    }

    /// Unrun. The answer may have reached the caller, so the units stay named until the retention authority decides, and the slot is free.
    #[tokio::test]
    async fn a_hold_that_somebody_may_have_been_told_of_is_kept_until_the_decision_and_leaves_the_slot() {
        let store = crate::memory::units();
        let identity = placed(&store).await;
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();
        let record = ForkFence::release_ended(&store, LOST, LOST).await.unwrap();
        assert!(SlotRecord::current(&store, LOST).await.unwrap().instances.is_empty());
        assert_eq!(record.kept().map(|hold| hold.units.clone()).collect::<Vec<_>>(), [BTreeSet::from([UNIT])]);

        UnconfirmedHolds::decided_by_the_authority(&store, LOST).await;
        let record = UnconfirmedHolds::of(&store, LOST).await.unwrap().unwrap();
        assert!(record.is_over(&identity) && record.kept().next().is_none());
        assert_eq!(record.holds.len(), 1, "the record still says which hold it was");
    }

    /// Unrun. The log was sealed at its end and nobody was answered. The hold is dropped, with an entry that says so.
    #[tokio::test]
    async fn a_hold_that_nobody_was_told_of_is_dropped_with_an_entry() {
        let store = crate::memory::units();
        UnconfirmedHolds::open(&store, LOST, false).await.unwrap();
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();
        let identity = placed(&store).await;
        let record = ForkFence::release_ended(&store, LOST, LOST).await.unwrap();
        assert!(!record.told, "the first statement stands");
        assert!(record.is_over(&identity) && record.kept().next().is_none());
        assert_eq!(record.holds.iter().map(|hold| hold.identity).collect::<Vec<_>>(), [identity]);
    }

    /// Unrun. A record that is missing or damaged never lets a hold go. The decision ends the wait for both.
    #[tokio::test]
    async fn a_missing_or_damaged_record_counts_as_told_until_the_decision() {
        let store = crate::memory::units();
        let first = placed(&store).await;
        let refused = ForkFence::release_ended(&store, LOST, LOST).await.unwrap_err();
        assert_eq!(refused.code, rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_MISSING);
        assert_eq!(SlotRecord::current(&store, LOST).await.unwrap().instances.len(), 1, "the hold stays in the slot");
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();
        let record = ForkFence::release_ended(&store, LOST, LOST).await.unwrap();
        assert!(record.kept().any(|hold| hold.identity == first));

        let store = crate::memory::units();
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();
        let second = placed(&store).await;
        stored_as_garbage(&store).await;
        ForkFence::publication(LOST, LOST, 9).open_publication(&store, Vec::new()).await.unwrap();
        ForkFence::release_ended(&store, LOST, LOST).await.unwrap_err();
        let standing = SlotRecord::current(&store, LOST).await.unwrap().instances;
        assert_eq!(standing.iter().map(|instance| instance.identity).collect::<Vec<_>>(), [second], "only the publication of an erase goes");

        UnconfirmedHolds::decided_by_the_authority(&store, LOST).await;
        let record = ForkFence::release_ended(&store, LOST, LOST).await.unwrap();
        assert!(record.is_over(&second) && SlotRecord::current(&store, LOST).await.unwrap().instances.is_empty());
    }

    /// Unrun. Nothing but a clear and current decision releases a told hold, and one that was judged on an older record releases
    /// nothing.
    #[tokio::test]
    async fn a_told_hold_leaves_the_record_only_by_a_current_decision_on_what_it_names() {
        let store = crate::memory::units();
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();
        for ruling in [HoldRuling::Unknown, HoldRuling::Decided { current: false }] {
            assert!(HoldRelease::decide(UnconfirmedHolds::seen(&store, LOST).await.unwrap(), ruling).is_none());
        }
        let stale = HoldRelease::decide(UnconfirmedHolds::seen(&store, LOST).await.unwrap(), HoldRuling::Decided { current: true }).unwrap();
        placed(&store).await;
        ForkFence::release_ended(&store, LOST, LOST).await.unwrap();
        assert!(!UnconfirmedHolds::decide(&store, stale).await.unwrap());
        let record = UnconfirmedHolds::of(&store, LOST).await.unwrap().unwrap();
        assert!(!record.decided && record.waiting() == (1, 1));
    }

    /// Unrun. The largest record that fits is taken, and the instance that passes the limit is refused by name.
    #[test]
    fn a_record_past_its_limit_is_refused_by_name() {
        let mut record = UnconfirmedHolds::unstated(LOST);
        let identity = FenceIdentity { issuer: LOST, request_id: [2; 32], attempt: FreezeAttempt { coordinator: HOME_OWNER, epoch: 1, h: 0 }, instance: [3; 16] };
        let units = |many: u32| (0..many).map(|unit| { let mut digest = [255; 32]; digest[..4].copy_from_slice(&unit.to_be_bytes()); digest }).collect();
        record.holds.push(UnconfirmedHold { identity, units: units(1_000), published: None });
        assert!(record.encoded().is_ok());
        record.holds[0].units = units(300_000);
        assert_eq!(record.encoded().unwrap_err().code, rtdb_unit_contract::errors::UNCONFIRMED_HOLDS_FULL);
    }
}
