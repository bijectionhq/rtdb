//! What a declared loss lost: the cut up to which its successor continues the lost history, and the pins that ended with it.
//!
//! RTDB keeps opaque pins and never learns why a caller placed one. So a loss asks nobody. The pass that releases the lost log
//! writes the record at `collection/lost-cut/<lost db>` before anything of the lost database goes, and from then on its remains
//! are garbage like those of any other ended database. Whoever placed a pin reads here that it is gone, and decides outside
//! RTDB what follows from that.
//!
//! The record keeps the end in two numbers, because an imported database counts them apart. RTDB compares the position with
//! records of the lost log. A caller is told the version. The log proves the position alone. It never says that nothing was
//! acknowledged above it, so a commit that a caller was told of can be among what was lost.
//!
//! A pin is lost if its caller may have been told that it was placed, or got no answer, for a commit that is lost
//! ([`UnconfirmedHolds::kept`]). The record names it by the id that the caller chose. Its units are released with the same
//! write that ends it in the lineage, and never before the cut names it.
//!
//! The record holds ids and positions. It outlives what is left of the lost log, because RTDB never deletes the birth record
//! of a lost database either.

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag};
use rtdb_unit_store::lineage::{fork_fence::HoldRuling, unconfirmed_holds::{HoldRelease, SeenHolds, UnconfirmedHolds}};
use rtdb_unit_contract::writer_kind::EndMark;
use rtdb_unit_store::ending;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::lost_cut_step::{self as step};
use super::{COLLECTION_FORMAT, busy, CollectionKey, CollectionRecords, DisposalEnd, StoredEnding, malformed_retirement};

/// How many lost pins one cut names. A loss of more says that its list is not complete.
pub const MAX_LOST_PINS: usize = 4096;

/// The pins that ended with a lost database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PinsLost {
    /// The ids that the callers gave them.
    pub pin_ids: BTreeSet<[u8; 32]>,
    /// Whether these are all of them. If not, every pin on the lost database counts as lost.
    pub complete: bool,
}

impl PinsLost {
    /// These and the ones that `seen` still keeps.
    fn with(&self, kept: BTreeSet<[u8; 32]>, readable: bool) -> Self {
        let mut pin_ids = self.pin_ids.clone();
        pin_ids.extend(kept);
        let complete = step::names_every_pin(self.complete, readable, pin_ids.len(), MAX_LOST_PINS);
        Self { pin_ids: pin_ids.into_iter().take(MAX_LOST_PINS).collect(), complete }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LostCut {
    pub database: Uuid,
    pub successor: Uuid,
    /// The log position of the cut. No caller is told this number.
    pub end_at: u64,
    /// The version up to which the successor continues the lost history. The control record of the lost log's own End says it,
    /// also after the successor is gone.
    pub end_version: Version,
    pub pins_lost: PinsLost,
}

/// A loss that the log proved, and the database that continues the lost history. Only a verified cut makes one, so nothing of a
/// database goes on a caller's own belief that it was lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContinuedLoss { database: Uuid, end: Lsn, successor: Uuid }

impl ContinuedLoss {
    pub fn new(cut: &rtdb_log::LostCut, successor: Uuid) -> Result<Self> {
        let database = cut.cursor().database().uuid();
        if !step::distinct_successor(database.as_u128(), successor.as_u128()) { return Err(malformed_retirement()); }
        Ok(Self { database, end: cut.cursor().through(), successor })
    }

    pub fn database(self) -> Uuid { self.database }
    pub fn successor(self) -> Uuid { self.successor }
    /// The last position that survived.
    pub fn end(self) -> Lsn { self.end }
}

/// A declared loss ends its log.
impl From<ContinuedLoss> for rtdb_frame_evidence::ended::EndedIssuer {
    fn from(lost: ContinuedLoss) -> Self { Self::attested(lost.database) }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredLostCut {
    format: u8,
    successor: Uuid,
    end_at: u64,
    end_version: Version,
    pins_lost: PinsLost,
}

impl LostCut {
    /// Whether this is the cut of `lost`. `end_version` is the version at the end, where the caller read it.
    fn is_of(&self, lost: ContinuedLoss, end_version: Option<Version>) -> bool {
        step::loss_match_step(
            (lost.database.as_u128(), lost.successor.as_u128(), lost.end.0),
            (self.database.as_u128(), self.successor.as_u128(), self.end_at),
            self.end_version.0, end_version.map(|version| version.0),
        )
    }

    fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(&StoredLostCut {
            format: COLLECTION_FORMAT, successor: self.successor, end_at: self.end_at, end_version: self.end_version,
            pins_lost: self.pins_lost.clone(),
        }).map(Bytes::from).map_err(|_| malformed_retirement())
    }

    fn decode(database: Uuid, bytes: &[u8]) -> Result<Self> {
        let StoredLostCut { format, successor, end_at, end_version, pins_lost } =
            serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        if !step::lost_cut_header_step(format, COLLECTION_FORMAT, pins_lost.pin_ids.len(), MAX_LOST_PINS) {
            return Err(malformed_retirement());
        }
        Ok(Self { database, successor, end_at, end_version, pins_lost })
    }
}

impl CollectionRecords<'_> {
    /// What the loss of `database` lost. `None` until a pass recorded it.
    pub async fn lost_cut(&self, database: Uuid) -> Result<Option<LostCut>> {
        Ok(self.tagged_lost_cut(database).await?.map(|(cut, _)| cut))
    }

    async fn tagged_lost_cut(&self, database: Uuid) -> Result<Option<(LostCut, Tag)>> {
        let key = CollectionKey::LostCut { database }.encode()?;
        let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { return Ok(None) };
        Ok(Some((LostCut::decode(database, &bytes)?, tag)))
    }

    /// Whether the cut of `lost` is recorded. Refuses a record of another loss.
    pub async fn has_lost_cut(&self, lost: ContinuedLoss) -> Result<bool> {
        match self.lost_cut(lost.database).await? {
            Some(cut) if !cut.is_of(lost, None) => Err(malformed_retirement()),
            cut => Ok(cut.is_some()),
        }
    }

    /// Records what `lost`, whose last surviving record has `end_version`, lost. The caller settled the lost database's part of the fence
    /// slot of its family, so every pin of it is on the record of its lineage and no later one can come.
    pub async fn record_lost_cut(&self, lost: ContinuedLoss, end_version: Version) -> Result<()> {
        let (kept, readable) = UnconfirmedHolds::seen(self.store, lost.database).await?.lost_requests();
        let cut = LostCut {
            database: lost.database, successor: lost.successor, end_at: lost.end.0, end_version,
            pins_lost: PinsLost { pin_ids: BTreeSet::new(), complete: true }.with(kept, readable),
        };
        let key = CollectionKey::LostCut { database: lost.database }.encode()?;
        match self.store.create(&key, cut.encode()?).await? {
            CreateOutcome::Created(_) => Ok(()),
            CreateOutcome::Occupied => {
                let observed = self.lost_cut(lost.database).await?;
                let same = observed.map(|record| record.is_of(lost, Some(end_version)));
                step::occupied_cut(same).map_err(|why| match why {
                    step::CutRefusal::Vanished => busy(),
                    step::CutRefusal::Mismatch => malformed_retirement(),
                })
            }
        }
    }

    /// Ends the pins of the lost `database` in its lineage, once its cut is recorded. A pin that the cut does not name yet is
    /// added first. The lost log takes no commit after its end, so nothing makes the cut out of date.
    pub async fn release_lost_pins(&self, database: Uuid) -> Result<()> {
        self.retry_edits((), |()| self.release_attempt(database)).await
    }

    async fn release_attempt(&self, database: Uuid) -> Result<std::ops::ControlFlow<()>> {
        use std::ops::ControlFlow::{Break, Continue};
        let seen = UnconfirmedHolds::seen(self.store, database).await?;
        if seen.is_final() { return Ok(Break(())); }
        let Some((cut, tag)) = self.tagged_lost_cut(database).await? else { return Ok(Break(())) };
        let released = self.name_and_release_pins(seen, cut, tag).await?;
        Ok(if released { Break(()) } else { Continue(()) })
    }

    async fn name_and_release_pins(&self, seen: SeenHolds, cut: LostCut, tag: Tag) -> Result<bool> {
        let (kept, readable) = seen.lost_requests();
        let prior = &cut.pins_lost;
        let pins = prior.with(kept, readable);
        let changed = step::pin_write_step(prior.pin_ids == pins.pin_ids, prior.complete, pins.complete);
        if changed {
            let named = LostCut { pins_lost: pins, ..cut };
            if !self.replace_cut(named, tag).await? { return Ok(false); }
        }
        let Some(release) = HoldRelease::decide(seen, HoldRuling::Decided { current: true }) else { return Ok(true) };
        UnconfirmedHolds::decide(self.store, release).await
    }

    async fn replace_cut(&self, named: LostCut, tag: Tag) -> Result<bool> {
        let key = CollectionKey::LostCut { database: named.database }.encode()?;
        Ok(matches!(self.store.replace(&key, &tag, named.encode()?).await?, ReplaceOutcome::Replaced(_)))
    }

    /// Whether `ended` is a declared loss whose cut is not recorded yet. Until then nothing of the database goes. The first
    /// other answer closes the claims of the lost database, so whoever may delete reads them after that.
    pub async fn awaits_lost_cut(&self, ended: &StoredEnding) -> Result<bool> {
        let lost = ended.ending() == DisposalEnd::DeclaredLoss;
        let awaits = self.awaits_cut_of(ended.database(), lost).await?;
        if lost && !awaits { ending::close(self.store, ended.database(), EndMark::Writers).await?; }
        Ok(awaits)
    }

    /// Refuses every later claim of a writer of `database`, which ends as `ending` says, for ever. Leaves the claims of a lost
    /// database open until its cut is recorded. The caller reads the claims after this.
    pub async fn close_claims(&self, database: Uuid, ending: DisposalEnd) -> Result<()> {
        if !self.awaits_cut_of(database, ending == DisposalEnd::DeclaredLoss).await? {
            ending::close(self.store, database, EndMark::Writers).await?;
        }
        Ok(())
    }

    async fn awaits_cut_of(&self, database: Uuid, lost: bool) -> Result<bool> {
        let recorded = lost && self.lost_cut(database).await?.is_some();
        Ok(step::awaits_cut(lost, recorded))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOST: Uuid = Uuid::from_u128(1);

    /// The cut of an imported database, whose versions lie 100 above the positions of its log.
    fn cut(pins_lost: PinsLost) -> LostCut {
        LostCut { database: LOST, successor: Uuid::from_u128(2), end_at: 9, end_version: Version(109), pins_lost }
    }

    fn pins(ids: impl IntoIterator<Item = u8>, complete: bool) -> PinsLost {
        PinsLost { pin_ids: ids.into_iter().map(|id| [id; 32]).collect(), complete }
    }

    #[test]
    fn a_cut_is_of_one_loss_and_one_end_version() {
        let loss = ContinuedLoss { database: LOST, end: Lsn(9), successor: Uuid::from_u128(2) };
        let cut = cut(pins([], true));
        assert!(cut.is_of(loss, None) && cut.is_of(loss, Some(Version(109))));
        assert!(!cut.is_of(loss, Some(Version(9))));
        for other in [
            ContinuedLoss { database: Uuid::from_u128(3), ..loss }, ContinuedLoss { end: Lsn(8), ..loss },
            ContinuedLoss { successor: Uuid::from_u128(3), ..loss },
        ] {
            assert!(!cut.is_of(other, None));
            assert!(!cut.is_of(other, Some(cut.end_version)));
        }
    }

    #[test]
    fn only_a_loss_without_its_cut_keeps_its_remains() {
        assert!(step::awaits_cut(true, false));
        assert!(!step::awaits_cut(true, true));
        assert!(!step::awaits_cut(false, false));
    }

    #[test]
    fn a_list_of_lost_pins_grows_and_never_becomes_complete_again() {
        let first = pins([1], true);
        assert_eq!(first.with(BTreeSet::from([[2; 32]]), true), pins([1, 2], true));
        let unread = first.with(BTreeSet::new(), false);
        assert_eq!(unread, pins([1], false));
        assert_eq!(unread.with(BTreeSet::from([[2; 32]]), true), pins([1, 2], false));

        let many = (0..=MAX_LOST_PINS).map(pin_id).collect();
        let cropped = pins([], true).with(many, true);
        assert_eq!((cropped.pin_ids.len(), cropped.complete), (MAX_LOST_PINS, false));
    }

    fn pin_id(id: usize) -> [u8; 32] {
        let mut pin = [0; 32];
        pin[..8].copy_from_slice(&(id as u64).to_be_bytes());
        pin
    }

    #[test]
    fn a_stored_incomplete_list_may_fill_but_never_exceed_the_bound() {
        let mut record = cut(pins([], false));
        record.pins_lost.pin_ids.extend((0..MAX_LOST_PINS).map(pin_id));
        assert_eq!(LostCut::decode(LOST, &record.encode().unwrap()).unwrap(), record);
        record.pins_lost.pin_ids.insert(pin_id(MAX_LOST_PINS));
        assert!(LostCut::decode(LOST, &record.encode().unwrap()).is_err());
    }

    #[test]
    fn the_stored_form_reads_back_and_refuses_an_unknown_field_or_format() {
        let record = cut(pins([3, 4], true));
        let bytes = record.encode().unwrap();
        assert_eq!(LostCut::decode(LOST, &bytes).unwrap(), record);
        let stored: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        for (field, value) in [("reason", serde_json::json!("hold")), ("format", serde_json::json!(COLLECTION_FORMAT ^ 1))] {
            let mut other = stored.clone();
            other[field] = value;
            assert!(LostCut::decode(LOST, &serde_json::to_vec(&other).unwrap()).is_err(), "{field}");
        }
    }

    #[tokio::test]
    async fn the_pins_of_a_lost_database_end_only_after_its_cut_names_them() {
        let (store, _) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        UnconfirmedHolds::open(&store, LOST, true).await.unwrap();

        records.release_lost_pins(LOST).await.unwrap();
        assert!(!UnconfirmedHolds::of(&store, LOST).await.unwrap().unwrap().decided, "no cut is recorded yet");

        let key = CollectionKey::LostCut { database: LOST }.encode().unwrap();
        assert!(matches!(store.create(&key, cut(pins([], true)).encode().unwrap()).await.unwrap(), CreateOutcome::Created(_)));
        records.release_lost_pins(LOST).await.unwrap();
        assert!(UnconfirmedHolds::of(&store, LOST).await.unwrap().unwrap().decided);
        assert_eq!(records.lost_cut(LOST).await.unwrap(), Some(cut(pins([], true))));
    }

    #[tokio::test]
    async fn a_lineage_that_lost_its_record_of_pins_makes_the_list_incomplete() {
        let (store, _) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        let key = CollectionKey::LostCut { database: LOST }.encode().unwrap();
        assert!(matches!(store.create(&key, cut(pins([5], true)).encode().unwrap()).await.unwrap(), CreateOutcome::Created(_)));

        records.release_lost_pins(LOST).await.unwrap();

        assert_eq!(records.lost_cut(LOST).await.unwrap().unwrap().pins_lost, pins([5], false));
        records.release_lost_pins(LOST).await.unwrap();
        assert_eq!(records.lost_cut(LOST).await.unwrap().unwrap().pins_lost, pins([5], false), "a repeat adds nothing");
    }
}
