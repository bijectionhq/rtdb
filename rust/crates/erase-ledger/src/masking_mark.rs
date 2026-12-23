//! Masking marks track acknowledged erase positions per database.

use rtdb_blob::Tag;
use rtdb_lineage::lineage::hold_fence::HoldFence;
use rtdb_log::{ended::LogEnded, terminal_register::{cas, component, read}};
use rtdb_store::register::{Db, RegisterStore, Tagged};
use rtdb_value::error::{Anomaly, Result};
use rtdb_unit_store::unit_store::UnitStore;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::retirement::{self, Retirement};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod decision;

use decision::{ProvedMark, ToldThrough, in_order, is_whole, may_pass, proved_mark};

/// `masking-mark/<domain>/<db>`: the newest position of a database's erase ledger, which a descendant reads
/// in place of listing it. Its writer advances it before acknowledging the erase at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
/// Its writer opens it at no position before it writes its first entry, and writes the next one only once the mark reached
/// that. A ledger with entries therefore always has a mark, at some position where it has two, and a reader refuses one
/// that has not ([`is_whole`]).
///
/// It also counts the entries that the ledger ever had through that position. A reader compares the count with the listing,
/// so it refuses a ledger that lost any one of them, and not only the newest.
///
/// Wire shape: `{"erase": <position> | null, "entries": <count>}`, position as the ledger names its entries, with
/// `"closed": true` once the database has ended. A closed mark stays for good: without it a publisher that comes back late could open a new one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MaskingMark {
    /// The newest entry of the database's erase ledger.
    pub erase: Option<u64>,
    /// How many entries the ledger has had through `erase`, the retired ones included.
    pub entries: u64,
}

impl MaskingMark {
    /// Which entry of the ledger the one at `position` is, from 1, where it is the newest one or the next. `None` where the
    /// mark is past it.
    pub(crate) fn number_of(self, position: u64) -> Option<u64> {
        match self.erase {
            Some(erase) if erase > position => None,
            Some(erase) if erase == position => Some(self.entries),
            _ => self.entries.checked_add(1),
        }
    }

    /// The mark as it stands over a ledger that `retired` a prefix. Only marked entries are retired, so an older mark is
    /// taken at the frontier.
    pub(crate) fn over(self, retired: Option<Retirement>) -> Self {
        match retired {
            Some(retired) if Some(retired.through) > self.erase => Self { erase: Some(retired.through), entries: retired.entries },
            _ => self,
        }
    }
}

/// The register's value. A closed mark never moves again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkRegister {
    erase: Option<u64>,
    entries: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    closed: bool,
}

impl MarkRegister {
    fn mark(&self) -> MaskingMark { MaskingMark { erase: self.erase, entries: self.entries } }
}

/// Passive single-writer register codec for `masking-mark/<domain>/<db>`.
pub struct MaskingMarkRegisters<'a> {
    store: &'a RegisterStore,
}

impl<'a> MaskingMarkRegisters<'a> {
    pub fn new(store: &'a RegisterStore) -> Self {
        Self { store }
    }

    pub fn masking_mark_key(domain: &str, db: Db) -> Result<String> {
        component("domain", domain)?;
        Ok(format!("masking-mark/{domain}/{db}"))
    }

    pub async fn masking_mark(&self, domain: &str, db: Db) -> Result<Option<Tagged<MaskingMark>>> {
        Ok(read::<MarkRegister>(self.store, &Self::masking_mark_key(domain, db)?).await?
            .map(|mark| Tagged { value: mark.value.mark(), tag: mark.tag }))
    }

    /// Closes the masking mark of the database that `ended`, by CAS from the mark as read, and answers the last erase it
    /// covers. A publisher delayed since before the End can then no longer raise it. Repeating it changes nothing.
    pub async fn close(&self, domain: &str, ended: LogEnded) -> Result<ClosedMark> {
        self.close_database(domain, Db(ended.db())).await
    }

    /// The register of the database that `ended`, or `None` where it has none.
    pub(crate) async fn standing(&self, domain: &str, ended: LogEnded) -> Result<Option<MarkStanding>> {
        let db = Db(ended.db());
        Ok(read::<MarkRegister>(self.store, &Self::masking_mark_key(domain, db)?).await?.map(|mark| {
            if mark.value.closed {
                MarkStanding::Closed(ClosedMark { database: db.0, erase: mark.value.erase })
            } else {
                MarkStanding::Open(mark.value.mark())
            }
        }))
    }

    async fn close_database(&self, domain: &str, db: Db) -> Result<ClosedMark> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            let observed = read::<MarkRegister>(self.store, &key).await?;
            let erase = observed.as_ref().and_then(|observed| observed.value.erase);
            let mark = ClosedMark { database: db.0, erase };
            if observed.as_ref().is_some_and(|observed| observed.value.closed) { return Ok(mark) }
            let register = MarkRegister { erase, entries: observed.as_ref().map_or(0, |observed| observed.value.entries), closed: true };
            if cas(self.store, &key, observed.as_ref().map(|observed| &observed.tag), &register).await?.applied().is_some() {
                return Ok(mark);
            }
        }
        Err(contended(&key))
    }

    /// Loses a mark, which nothing in production does.
    #[cfg(test)]
    pub(crate) async fn lose(&self, domain: &str, db: Db) -> Result<()> {
        self.store.delete(&Self::masking_mark_key(domain, db)?).await
    }

    /// Gives `db` a mark at no position, unless it has one. Refused on a closed mark, so an ended database gets no new
    /// ledger entry.
    pub async fn open_masking_mark(&self, domain: &str, db: Db) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            match read::<MarkRegister>(self.store, &key).await? {
                Some(mark) if mark.value.closed => return Err(closed(db)),
                Some(_) => return Ok(()),
                None => {}
            }
            if cas(self.store, &key, None, &MarkRegister { erase: None, entries: 0, closed: false }).await?.applied().is_some() { return Ok(()) }
        }
        Err(contended(&key))
    }

    /// Advances `db`'s masking mark to at least `to`, by CAS from the mark as read; a mark already there is left as it
    /// is, so a mark never moves back. Refused past a closed mark, and where the mark has not reached `after`, the erase
    /// before `to`: its entry may be missing, and a mark over it would hide that from every descendant ([`may_pass`]).
    /// `number` is the one that the entry at `to` carries, and the mark counts it only as the next one.
    /// Refused too where there is no register: the entry at `to` followed one, so it was lost.
    pub async fn advance_masking_mark(&self, domain: &str, db: Db, to: u64, after: Option<u64>, number: u64) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            let observed = read::<MarkRegister>(self.store, &key).await?;
            let (erase, is_closed) = observed.as_ref().map_or((None, false), |observed| (observed.value.erase, observed.value.closed));
            let entries = observed.as_ref().map_or(0, |observed| observed.value.entries);
            let raised = crate::mark_step::raised(erase, is_closed, Some(to)).ok_or_else(|| closed(db))?;
            if observed.is_none() { return Err(missing(db)); }
            if raised == erase { return Ok(()) }
            if !may_pass(erase, after) { return Err(skipped(db, to, after)); }
            if entries.checked_add(1) != Some(number) { return Err(skipped(db, to, after)); }
            let register = MarkRegister { erase: raised, entries: number, closed: is_closed };
            if cas(self.store, &key, observed.as_ref().map(|observed| &observed.tag), &register).await?.applied().is_some() { return Ok(()) }
        }
        Err(contended(&key))
    }

    /// The register of `db` where it does not say what its ledger shows, unless it is closed.
    pub(crate) async fn lost(&self, domain: &str, db: Db, positions: Vec<u64>, retired: Option<Retirement>, told: bool) -> Result<Option<LostMark>> {
        let observed = read::<MarkRegister>(self.store, &Self::masking_mark_key(domain, db)?).await?;
        let register = observed.as_ref().map(|mark| mark.value.erase);
        if observed.as_ref().is_some_and(|mark| mark.value.closed) || is_whole(register, positions.len(), told || retired.is_some()) {
            return Ok(None);
        }
        Ok(Some(LostMark { database: db.0, observed: observed.map(|mark| mark.tag), positions, retired, numbered: false }))
    }

    /// Puts the `proved` mark where the register is still as `lost` found it. Whether it did: a register that changed since
    /// was closed, or has a mark again. Refused while an erase is owed that the lost mark may have reached.
    pub(crate) async fn restore(&self, domain: &str, lost: &LostMark, proved: ProvedMark) -> Result<bool> {
        let db = Db(Uuid::from_bytes(proved.database().0));
        if lost.database != db.0 || proved.owes().is_some() { return Err(missing(db)); }
        let entries = proved.erase().map_or(0, |at| lost.number_of(at));
        let register = MarkRegister { erase: proved.erase(), entries, closed: false };
        Ok(cas(self.store, &Self::masking_mark_key(domain, db)?, lost.observed.as_ref(), &register).await?.applied().is_some())
    }
}

/// A masking mark that is gone, or stands at no position over a ledger that proves it had one, with that ledger as listed
/// before the register was read. It may be out of date at once: only the exchange in [`MaskingMarkRegisters::restore`] acts
/// on it.
#[derive(Debug)]
pub struct LostMark {
    database: Uuid,
    observed: Option<Tag>,
    positions: Vec<u64>,
    retired: Option<Retirement>,
    /// The listed entries follow the retired ones and each other without a gap.
    numbered: bool,
}

impl LostMark {
    pub fn newest_entry(&self) -> Option<u64> { self.positions.last().copied() }

    pub fn retired(&self) -> Option<u64> { retirement::through(self.retired) }

    /// Whether the ledger holds no entry and retired none, so that a reader takes its database for one that never erased.
    pub fn reads_as_never_erased(&self) -> bool { self.positions.is_empty() && self.retired.is_none() }

    pub(crate) fn positions(&self) -> &[u64] { &self.positions }

    /// This mark with the `numbers` that its listed entries carry, in their order.
    pub(crate) fn numbered(self, numbers: &[u64]) -> Self {
        let first = retirement::entries(self.retired).saturating_add(1);
        let numbered = numbers.len() == self.positions.len() && in_order(first, numbers);
        Self { numbered, ..self }
    }

    /// Which entry of its ledger the one at `position` is, listed or the next.
    pub(crate) fn number_of(&self, position: u64) -> u64 {
        let gone = retirement::entries(self.retired);
        if Some(position) <= retirement::through(self.retired) { return gone; }
        gone + self.positions.iter().filter(|&&at| at < position).count() as u64 + 1
    }

    /// The newest erase of `remembered` that this ledger neither lists nor retired.
    pub fn unaccounted(&self, remembered: &[u64]) -> Option<u64> {
        let retired = self.retired();
        remembered.iter().copied().filter(|&at| Some(at) > retired && !self.positions.contains(&at)).max()
    }

    /// Where the mark had come, as far as the log and this ledger show it ([`proved_mark`]). `None` also where the ledger
    /// lost an entry with it: the mark would count the ledger as whole. `remembered` has to name the newest erase that was told.
    /// The numbers then show every older one (`decision::a_numbered_ledger_lost_nothing_older`).
    pub fn proved(&self, told: ToldThrough, owed: Option<u64>, remembered: &[u64]) -> Option<ProvedMark> {
        if !self.numbered { return None; }
        proved_mark(told, &self.positions, self.retired(), owed, remembered)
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

    /// Removes the fence instances the ended database left in its family's slot. An instance protects held units until
    /// its mask lands: one at or below this mark has landed, and one above it never can.
    pub async fn settle_instances(&self, store: &UnitStore, family: Uuid) -> Result<()> {
        HoldFence::release_ended(store, family, self.database).await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_log::terminal_register::Registers;

    use super::*;

    #[tokio::test]
    async fn a_publisher_mark_cannot_be_read_or_advanced_as_a_home_mark() {
        let registers = Registers::in_memory();
        let db = Db(uuid::Uuid::from_u128(2));
        let marks = MaskingMarkRegisters::new(registers.objects());
        let key = MaskingMarkRegisters::masking_mark_key("blue", db).unwrap();
        let old = serde_json::json!({"erase": 7, "publisher_marks": {"inherited": null, "through": {"1": 7}}});
        assert!(cas(registers.objects(), &key, None, &old).await.unwrap().applied().is_some());
        assert!(marks.masking_mark("blue", db).await.is_err());
        assert!(marks.advance_masking_mark("blue", db, 8, None, 1).await.is_err());
        assert_eq!(read::<serde_json::Value>(registers.objects(), &key).await.unwrap().unwrap().value, old);
    }

    /// The history a judgement without the close gets wrong: the mark is read at 7, the instance of the erase at 8 is
    /// removed because its issuer ended, a relative writes the held unit, and the delayed raise to 8 then hides it.
    #[tokio::test]
    async fn a_publisher_delayed_past_the_end_cannot_raise_a_closed_mark() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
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
    }

    #[tokio::test]
    async fn a_mark_never_written_closes_with_no_erase() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(Uuid::from_u128(4));
        assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), None);
        assert_eq!(marks.open_masking_mark("blue", db).await.unwrap_err().code, crate::errors::MASKING_MARK_CLOSED);
        assert_eq!(marks.advance_masking_mark("blue", db, 1, None, 1).await.unwrap_err().code,
            crate::errors::MASKING_MARK_CLOSED);
    }

    #[tokio::test]
    async fn a_masking_mark_only_moves_forward() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(uuid::Uuid::from_u128(1));
        assert_eq!(marks.masking_mark("blue", db).await.unwrap(), None);
        marks.open_masking_mark("blue", db).await.unwrap();
        marks.advance_masking_mark("blue", db, 7, None, 1).await.unwrap();
        marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
        let observed = marks.masking_mark("blue", db).await.unwrap().unwrap().value;
        assert_eq!(observed, MaskingMark { erase: Some(7), entries: 1 });
        assert_eq!(serde_json::to_value(observed).unwrap(), serde_json::json!({"erase": 7, "entries": 1}));
    }

    /// The history a raise without the predecessor gets wrong: the erase at 5 has no entry yet, the one at 7 is published,
    /// and a descendant that reads the mark at 7 never learns of 5.
    #[tokio::test]
    async fn a_mark_waits_for_the_erase_before_it() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(Uuid::from_u128(5));
        marks.open_masking_mark("blue", db).await.unwrap();
        marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
        assert_eq!(marks.advance_masking_mark("blue", db, 7, Some(5), 2).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
        assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(3), entries: 1 });
        marks.advance_masking_mark("blue", db, 5, Some(3), 2).await.unwrap();
        marks.advance_masking_mark("blue", db, 7, Some(5), 3).await.unwrap();
        assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), entries: 3 });
    }

    /// A state opened from a root knows no erase before the newest one, so only the number shows that the mark skips one.
    #[tokio::test]
    async fn a_mark_counts_an_entry_only_as_the_next_one() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(Uuid::from_u128(6));
        marks.open_masking_mark("blue", db).await.unwrap();
        marks.advance_masking_mark("blue", db, 3, None, 1).await.unwrap();
        for number in [0, 1, 3] {
            assert_eq!(marks.advance_masking_mark("blue", db, 7, None, number).await.unwrap_err().code, crate::errors::ERASE_LEDGER);
        }
        marks.advance_masking_mark("blue", db, 7, None, 2).await.unwrap();
        assert_eq!(marks.close_database("blue", db).await.unwrap().erase(), Some(7));
        assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), entries: 2 });
    }
}
