//! Masking marks track acknowledged erase positions per database.

use rtdb_unit_store::lineage::{fork_fence::ForkFence, unconfirmed_holds::UnconfirmedHolds};
use rtdb_frame_evidence::ended::EndedIssuer;
use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};

const FAMILY: RegisterFamily = RegisterFamily::new(
    GrantClass::DomainMutable, WriteDiscipline::CasThenDelete, rtdb_register_schema::register_owner!(), "masking-mark", 1,
);

use rtdb_store::register::{Attempts, DEFAULT_CAS_BUDGET, Db, Exchanged, Expected, RegisterStore, Ruling, Tag, Tagged, unsettled};
use rtdb_value::error::{Anomaly, Result};
use rtdb_unit_store::unit_store::UnitStore;
use uuid::Uuid;

use crate::retirement::Retirement;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod decision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod register_step;

pub use ledger::MaskingMark;

use decision::{ProvedMark, ToldThrough, is_whole};
use ledger::Listing;
use register_step::{MarkRefusal, MarkRegister, advancing, closing, opening};

impl MarkRegister {
    fn mark(&self) -> MaskingMark { MaskingMark { erase: self.erase, entries: self.entries } }
}

#[cfg(test)]
pub(crate) fn ended(db: Uuid) -> EndedIssuer {
    use rtdb_domain::{birth::FeedKey, placement::{PoolId, Scope}};
    use rtdb_frame_evidence::unborn::UnbornFenceReceipt;

    EndedIssuer::from_unborn(&UnbornFenceReceipt {
        child: Scope {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        }.db(db),
        feed_key: FeedKey::new(b"reserved".to_vec()).unwrap(),
        reservation: [1; 32],
        decision: [2; 32],
    })
}

/// Passive single-writer register codec for `masking-mark/<domain>/<db>`.
pub struct MaskingMarkRegisters<'a> {
    store: &'a RegisterStore,
}

impl<'a> MaskingMarkRegisters<'a> {
    pub fn new(store: &'a RegisterStore) -> Self {
        Self { store }
    }

    pub fn masking_mark_key(domain: &str, db: Db) -> Result<RegisterKey> {
        FAMILY.key(domain, &[&db.to_string()])
    }

    pub async fn masking_mark(&self, domain: &str, db: Db) -> Result<Option<Tagged<MaskingMark>>> {
        Ok(self.store.family::<MarkRegister>(FAMILY).read(&Self::masking_mark_key(domain, db)?).await?
            .map(|mark| Tagged { value: mark.value.mark(), tag: mark.tag }))
    }

    /// The mark of `db` and whether it is closed, in one read. A closed mark never moves again.
    pub async fn closing(&self, domain: &str, db: Db) -> Result<(MaskingMark, bool)> {
        Ok(self.store.family::<MarkRegister>(FAMILY).read(&Self::masking_mark_key(domain, db)?).await?
            .map_or((MaskingMark::default(), false), |mark| (mark.value.mark(), mark.value.closed)))
    }

    /// Closes the masking mark of the database that `ended`, by CAS from the mark as read, and answers the last erase it
    /// covers. A publisher delayed since before the End can then no longer raise it. Repeating it changes nothing.
    pub async fn close(&self, domain: &str, ended: EndedIssuer) -> Result<ClosedMark> {
        self.close_database(domain, Db(ended.database())).await
    }

    /// The mark of `db`, if it is closed. Only a checked End closes one, so a closed mark shows that the database ended.
    pub async fn closed(&self, domain: &str, db: Db) -> Result<Option<ClosedMark>> {
        let (mark, closed) = self.closing(domain, db).await?;
        Ok(closed.then_some(ClosedMark { database: db.0, erase: mark.erase }))
    }

    /// The register of the database that `ended`, or `None` where it has none.
    pub(crate) async fn standing(&self, domain: &str, ended: EndedIssuer) -> Result<Option<MarkStanding>> {
        let db = Db(ended.database());
        Ok(self.store.family::<MarkRegister>(FAMILY).read(&Self::masking_mark_key(domain, db)?).await?.map(|mark| {
            if mark.value.closed {
                MarkStanding::Closed(ClosedMark { database: db.0, erase: mark.value.erase })
            } else {
                MarkStanding::Open(mark.value.mark())
            }
        }))
    }

    /// Changes the register at `key` by the rule of `step`, and answers what it holds then. A write that may have landed is an
    /// `OUTCOME_UNKNOWN` error, and a repeat finds it.
    async fn change(
        &self, key: &RegisterKey, step: impl FnMut(Option<&MarkRegister>) -> Ruling<MarkRegister, MarkRefusal>,
    ) -> Result<std::result::Result<Option<MarkRegister>, MarkRefusal>> {
        match self.store.family::<MarkRegister>(FAMILY).exchange(key, Attempts::UpTo(DEFAULT_CAS_BUDGET), step).await? {
            Exchanged::Written(written) => Ok(Ok(Some(written.value))),
            Exchanged::Kept(held) => Ok(Ok(held.map(|held| held.value))),
            Exchanged::Refused(refusal) => Ok(Err(refusal)),
            Exchanged::Contended => Err(contended(key.as_str())),
            Exchanged::Unsettled => Err(unsettled(key.as_str())),
        }
    }

    async fn close_database(&self, domain: &str, db: Db) -> Result<ClosedMark> {
        let held = self.change(&Self::masking_mark_key(domain, db)?, closing).await?.map_err(|_| closed(db))?;
        Ok(ClosedMark { database: db.0, erase: held.and_then(|held| held.erase) })
    }

    /// Loses a mark, which nothing in production does.
    #[cfg(test)]
    pub(crate) async fn lose(&self, domain: &str, db: Db) -> Result<()> {
        let marks = self.store.removable::<MarkRegister>(rtdb_store::removable_family!(FAMILY));
        if let Some(held) = marks.read(&Self::masking_mark_key(domain, db)?).await? {
            marks.delete_tagged(&held.tag).await?;
        }
        Ok(())
    }

    /// Gives `db` a mark at no position, unless it has one. Refused on a closed mark, so an ended database gets no new
    /// ledger entry.
    pub async fn open_masking_mark(&self, domain: &str, db: Db) -> Result<()> {
        self.change(&Self::masking_mark_key(domain, db)?, opening).await?.map(|_| ()).map_err(|_| closed(db))
    }

    /// Advances `db`'s masking mark to at least `to`, by CAS from the mark as read; a mark already there is left as it
    /// is, so a mark never moves back. Refused past a closed mark, and where the mark has not reached `after`, the erase
    /// before `to`: its entry may be missing, and a mark over it would hide that from every descendant ([`decision::may_pass`]).
    /// `number` is the one that the entry at `to` carries, and the mark counts it only as the next one.
    /// Refused too where there is no register: the entry at `to` followed one, so it was lost.
    pub async fn advance_masking_mark(&self, domain: &str, db: Db, to: u64, after: Option<u64>, number: u64) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        self.change(&key, |held| advancing(held, to, after, number)).await?.map(|_| ()).map_err(|refusal| match refusal {
            MarkRefusal::Closed => closed(db),
            MarkRefusal::Missing => missing(db),
            MarkRefusal::Skipped => skipped(db, to, after),
        })
    }

    /// The register of `db` where it does not say what its ledger shows, unless it is closed.
    pub(crate) async fn lost(&self, domain: &str, db: Db, positions: Vec<u64>, retired: Option<Retirement>, told: bool) -> Result<Option<LostMark>> {
        let observed = self.store.family::<MarkRegister>(FAMILY).read(&Self::masking_mark_key(domain, db)?).await?;
        let register = observed.as_ref().map(|mark| mark.value.erase);
        if observed.as_ref().is_some_and(|mark| mark.value.closed) || is_whole(register, positions.len(), told || retired.is_some()) {
            return Ok(None);
        }
        Ok(Some(LostMark { database: db.0, observed: observed.map(|mark| mark.tag), listing: Listing { positions, retired, numbered: false } }))
    }

    /// Puts the `proved` mark where the register is still as `lost` found it. Whether it did: a register that changed since
    /// was closed, or has a mark again. Refused while an erase is owed that the lost mark may have reached.
    pub(crate) async fn restore(&self, domain: &str, lost: &LostMark, proved: ProvedMark) -> Result<bool> {
        let db = Db(Uuid::from_bytes(proved.database().0));
        if lost.database != db.0 || proved.owes().is_some() { return Err(missing(db)); }
        let entries = proved.erase().map_or(0, |at| lost.listing.number_of(at));
        let register = MarkRegister { erase: proved.erase(), entries, closed: false };
        let key = Self::masking_mark_key(domain, db)?;
        Ok(self.store.family::<MarkRegister>(FAMILY).cas(Expected::at(key.as_str(), lost.observed.as_ref())?, &register).await?.applied().is_some())
    }
}

/// A masking mark that is gone, or stands at no position over a ledger that proves it had one, with that ledger as listed
/// before the register was read. It may be out of date at once: only the exchange in [`MaskingMarkRegisters::restore`] acts
/// on it.
#[derive(Debug)]
pub struct LostMark {
    database: Uuid,
    observed: Option<Tag>,
    listing: Listing,
}

impl LostMark {
    pub fn newest_entry(&self) -> Option<u64> { self.listing.newest() }

    pub fn retired(&self) -> Option<u64> { self.listing.frontier() }

    /// Whether the ledger holds no entry and retired none, so that a reader takes its database for one that never erased.
    pub fn reads_as_never_erased(&self) -> bool { self.listing.reads_as_never_erased() }

    pub(crate) fn positions(&self) -> &[u64] { &self.listing.positions }
    /// The number that the entry at `position` has in the listed ledger.
    pub(crate) fn number_of(&self, position: u64) -> u64 { self.listing.number_of(position) }

    /// This mark with the `numbers` that its listed entries carry, in their order.
    pub(crate) fn numbered(self, numbers: &[u64]) -> Self {
        Self { listing: self.listing.carrying(numbers), ..self }
    }

    /// The newest erase of `remembered` that this ledger neither lists nor retired.
    pub fn unaccounted(&self, remembered: &[u64]) -> Option<u64> {
        self.listing.unaccounted(remembered)
    }

    /// Where the mark had come, as far as the log and this ledger show it ([`decision::proved_mark`]). `None` also where the ledger
    /// lost an entry with it: the mark would count the ledger as whole. `remembered` has to name the newest erase that was told.
    /// The numbers then show every older one (`decision::a_numbered_ledger_lost_nothing_older`).
    pub fn proved(&self, told: ToldThrough, owed: Option<u64>, remembered: &[u64]) -> Option<ProvedMark> {
        self.listing.proved(told, owed, remembered)
    }
}

pub(crate) fn missing(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::MASKING_MARK_MISSING, format!("The erase ledger of {db} has entries that its masking mark does not account for"))
}

/// A process without the domain's masking marks can neither publish an erase nor tell whether a ledger is whole.
pub(crate) fn unconfigured(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::MASKING_MARK_MISSING, format!("The erase ledger of {db} needs masking marks, and this process has none"))
}

fn closed(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::MASKING_MARK_CLOSED, format!("{db} has ended, so its erase can no longer be published"))
}

pub(crate) fn skipped(db: Db, to: u64, after: Option<u64>) -> Anomaly {
    Anomaly::from_code(crate::errors::ERASE_LEDGER,
        format!("The erase of {db} at {to} cannot be published before the one at {}", after.unwrap_or_default()))
}

fn contended(key: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::MASKING_MARK_CONTENDED, format!("{key} kept changing under its advance"))
}

/// How far the masking mark of an ended database has come.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarkStanding {
    /// An erase of the database can still be published.
    Open(MaskingMark),
    Closed(ClosedMark),
    /// The mark is gone, or was opened again at no position over a ledger that had one. Only the writer that owns the
    /// database can put it back, and an ended database has none.
    Lost,
}

/// The final masking mark of one ended database. Only [`MaskingMarkRegisters`] makes one, from a closed register.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClosedMark {
    database: Uuid,
    erase: Option<u64>,
}

impl ClosedMark {
    /// The last erase the database published. No later one ever will be.
    pub fn erase(&self) -> Option<u64> { self.erase }

    /// Removes the fence instances the ended database left in its family's slot. The instance of an erase ends with its mask:
    /// one at or below this mark has landed, and one above it never can. Whoever closed the mark flagged each living relative
    /// with such an erase first. The instance of a legal hold is put on the record of the ended database before it goes, which
    /// keeps its units gated until the custodian decides, and that record is the answer
    /// ([`ForkFence::release_ended`]). The holds on rows and the one that keeps what is left of a lost log are not changed here.
    pub async fn settle_instances(&self, store: &UnitStore, family: Uuid) -> Result<UnconfirmedHolds> {
        ForkFence::release_ended(store, family, self.database).await
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn the_first_erase_is_entry_one_even_at_position_zero() {
        let mark = MaskingMark::default();
        assert_eq!(mark.number_of(0), Some(1));
        assert_eq!(mark.number_of(u64::MAX), Some(1));
    }

    #[test]
    fn a_publisher_mark_cannot_be_read_or_advanced_as_a_home_mark() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let db = Db(uuid::Uuid::from_u128(2));
            let marks = MaskingMarkRegisters::new(&registers);
            let key = MaskingMarkRegisters::masking_mark_key("blue", db).unwrap();
            let old = serde_json::json!({"erase": 7, "publisher_marks": {"inherited": null, "through": {"1": 7}}});
            assert!(registers.family(FAMILY).create(&key, &old).await.unwrap().applied().is_some());
            assert!(marks.masking_mark("blue", db).await.is_err());
            assert!(marks.advance_masking_mark("blue", db, 8, None, 1).await.is_err());
            assert_eq!(registers.family::<serde_json::Value>(FAMILY).read(&key).await.unwrap().unwrap().value, old);
        })
    }

    /// The history a judgement without the close gets wrong: the mark is read at 7, the instance of the erase at 8 is
    /// removed because its issuer ended, a relative writes the held unit, and the delayed raise to 8 then hides it.
    #[test]
    fn a_publisher_delayed_past_the_end_cannot_raise_a_closed_mark() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarkRegisters::new(&registers);
            let db = Db(Uuid::from_u128(3));
            marks.open_masking_mark("blue", db).await.unwrap();
            marks.advance_masking_mark("blue", db, 7, None, 1).await.unwrap();
            assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), Some(7));
            assert_eq!(marks.advance_masking_mark("blue", db, 8, None, 2).await.unwrap_err().code,
                crate::errors::MASKING_MARK_CLOSED);
            assert_eq!(marks.open_masking_mark("blue", db).await.unwrap_err().code, crate::errors::MASKING_MARK_CLOSED);
            marks.advance_masking_mark("blue", db, 7, None, 1).await.unwrap();
            assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), Some(7));
            assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), entries: 1 });
        })
    }

    #[test]
    fn a_mark_never_written_closes_with_no_erase() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarkRegisters::new(&registers);
            let db = Db(Uuid::from_u128(4));
            assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), None);
            assert_eq!(marks.open_masking_mark("blue", db).await.unwrap_err().code, crate::errors::MASKING_MARK_CLOSED);
            assert_eq!(marks.advance_masking_mark("blue", db, 1, None, 1).await.unwrap_err().code,
                crate::errors::MASKING_MARK_CLOSED);
        })
    }

    #[test]
    fn a_masking_mark_only_moves_forward() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarkRegisters::new(&registers);
            let db = Db(uuid::Uuid::from_u128(1));
            assert_eq!(marks.masking_mark("blue", db).await.unwrap(), None);
            marks.open_masking_mark("blue", db).await.unwrap();
            marks.advance_masking_mark("blue", db, 7, None, 1).await.unwrap();
            marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
            let observed = marks.masking_mark("blue", db).await.unwrap().unwrap().value;
            assert_eq!(observed, MaskingMark { erase: Some(7), entries: 1 });
            assert_eq!(serde_json::to_value(observed).unwrap(), serde_json::json!({"erase": 7, "entries": 1}));
        })
    }

    /// The history a raise without the predecessor gets wrong: the erase at 5 has no entry yet, the one at 7 is published,
    /// and a descendant that reads the mark at 7 never learns of 5.
    #[test]
    fn a_mark_waits_for_the_erase_before_it() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarkRegisters::new(&registers);
            let db = Db(Uuid::from_u128(5));
            marks.open_masking_mark("blue", db).await.unwrap();
            marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
            assert_eq!(marks.advance_masking_mark("blue", db, 7, Some(5), 2).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
            assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(3), entries: 1 });
            marks.advance_masking_mark("blue", db, 5, Some(3), 2).await.unwrap();
            marks.advance_masking_mark("blue", db, 7, Some(5), 3).await.unwrap();
            assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), entries: 3 });
        })
    }

    /// A state opened from a root knows no erase before the newest one, so only the number shows that the mark skips one.
    #[test]
    fn a_mark_counts_an_entry_only_as_the_next_one() {
        crate::run(async {
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarkRegisters::new(&registers);
            let db = Db(Uuid::from_u128(6));
            marks.open_masking_mark("blue", db).await.unwrap();
            marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
            for number in [0, 1, 3] {
                assert_eq!(marks.advance_masking_mark("blue", db, 7, None, number).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
            }
            marks.advance_masking_mark("blue", db, 7, None, 2).await.unwrap();
            assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), Some(7));
            assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), entries: 2 });
        })
    }
}
