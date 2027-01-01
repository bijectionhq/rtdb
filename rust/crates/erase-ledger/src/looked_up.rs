//! The closed units that one write looked up, kept for as long as the write is not decided.
//!
//! A decision never reads a page. It refuses, and [`OwnAnswers`] remembers which units it lacked. Then the write reads their pages
//! on its own task, outside the turn, and is ordered again. Its answers take none of the common places, so nobody pushes them out,
//! and each round answers at least one unit more ([`crate::closed_units`], CLOSED-18 and 19).

use futures::{StreamExt, stream};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::RunsOfUnits;
use rtdb_value::error::{Anomaly, Result};
use std::{collections::BTreeMap, fmt, sync::{Arc, Mutex, MutexGuard, PoisonError}};

use crate::closed_units::own::{MOST_OWN, Next, OWN_BYTES, Own, find, goes_on, keep, may_keep, may_note, next};

/// How many pages one write reads at once.
const READS_AT_ONCE: usize = 64;

/// A unit, and the ledger of whose runs it is asked.
type Asked = ([u8; 16], [u8; 32]);

struct Kept {
    memory: Arc<MemoryBudget>,
    /// Pays for the answers and for the units that are lacking.
    charge: Option<Arc<MemoryReservation>>,
    answers: BTreeMap<Asked, Own>,
    /// The units that the last decision lacked, with the runs to read.
    lacked: BTreeMap<Asked, Arc<dyn RunsOfUnits>>,
    /// The memory of the node had no room for one more unit.
    short: Option<Anomaly>,
}

impl Kept {
    /// Takes the memory for one unit more.
    fn pays(&mut self) -> bool {
        let bytes = (self.answers.len() + self.lacked.len() + 1) * OWN_BYTES;
        let paid = match self.charge.as_mut().and_then(Arc::get_mut) {
            Some(charge) => charge.cover(bytes),
            None => self.memory.reserve(bytes).map(|charge| self.charge = Some(charge)),
        };
        match paid {
            Ok(()) => true,
            Err(refused) => {
                self.short.get_or_insert(refused);
                false
            }
        }
    }

    fn keeps(&mut self, at: Asked, answer: Own) {
        let kept = keep(self.answers.get(&at).copied(), answer);
        self.answers.insert(at, kept);
    }

    /// Keeps one answer more, where the write has a place and the memory for it.
    fn learns(&mut self, at: Asked, answer: Own) {
        if may_keep(self.answers.len()) && self.pays() { self.keeps(at, answer); }
    }

    /// Notes that the decision lacked a unit.
    fn lacks(&mut self, at: Asked, runs: &Arc<dyn RunsOfUnits>) {
        if may_note(self.lacked.len()) && self.pays() { self.lacked.insert(at, Arc::clone(runs)); }
    }
}

/// What one write looked up.
pub struct OwnAnswers(Mutex<Kept>);

impl fmt::Debug for OwnAnswers {
    /// Names no unit.
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result { to.debug_struct("OwnAnswers").finish_non_exhaustive() }
}

impl OwnAnswers {
    /// `memory` pays for the answers of this write. A write that has nothing to look up takes none of it.
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self(Mutex::new(Kept {
            memory: Arc::clone(memory), charge: None, answers: BTreeMap::new(), lacked: BTreeMap::new(), short: None,
        }))
    }

    fn kept(&self) -> MutexGuard<'_, Kept> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Whether `runs` hold `unit`. This never waits and starts nothing. `None` says that the unit is lacking, and it is noted.
    pub(crate) fn ask(&self, runs: &Arc<dyn RunsOfUnits>, unit: &[u8; 32]) -> Option<bool> {
        let (at, through) = ((runs.issuer(), *unit), runs.through());
        let mut kept = self.kept();
        if let Some(closed) = find(kept.answers.get(&at).copied(), through) { return Some(closed); }
        if let Some(closed) = runs.kept(unit) {
            kept.learns(at, Own { closed, through });
            return Some(closed);
        }
        kept.lacks(at, runs);
        None
    }

    /// Takes the units that the last decision lacked, for one round of reads. `None` says that no read helps.
    fn take_lacked(&self) -> Result<Option<BTreeMap<Asked, Arc<dyn RunsOfUnits>>>> {
        let mut kept = self.kept();
        let lacked = std::mem::take(&mut kept.lacked);
        if let Some(short) = kept.short.take() { return Err(short); }
        match next(kept.answers.len(), lacked.len()) {
            Next::Read => Ok(Some(lacked)),
            Next::Divide => Err(too_many()),
            Next::Refuse => Ok(None),
        }
    }

    /// Reads the pages of the units that the last decision lacked. Answers whether the write goes on: one of them at least was
    /// answered. Refuses where they are too many for one write, or where the node has no memory for them now.
    ///
    /// The caller polls the reads, so they end with the caller and need no runtime of their own. What was read before a caller
    /// stops waiting is kept.
    pub async fn look_up(&self) -> Result<bool> {
        let Some(lacked) = self.take_lacked()? else { return Ok(false) };
        let futs: Vec<_> = lacked.into_iter().map(|(at, runs)| async move {
            let read = runs.read(at.1).await;
            (at, read.map(|closed| Own { closed, through: runs.through() }))
        }).collect();
        let mut reads = stream::iter(futs).buffer_unordered(READS_AT_ONCE);
        let mut learnt = 0;
        while let Some((at, read)) = reads.next().await {
            if let Some(answer) = read {
                self.kept().keeps(at, answer);
                learnt += 1;
            }
        }
        Ok(goes_on(learnt))
    }
}

/// The refusal of a write that no repeat helps.
fn too_many() -> Anomaly {
    Anomaly::from_code(crate::errors::TOO_MANY_UNITS, format!(
        "The write names too many units: more than {MOST_OWN} of them have to be looked up among the older erases. Nothing was \
         written. Divide it into smaller writes"))
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erasure::ReadingPage;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    /// Runs whose pages know that an even first byte is closed.
    #[derive(Debug, Default)]
    struct Pages {
        through: u64,
        away: AtomicBool,
        read: AtomicUsize,
    }

    impl RunsOfUnits for Pages {
        fn issuer(&self) -> [u8; 16] { [7; 16] }
        fn through(&self) -> u64 { self.through }
        fn admits(&self, _: &[u8; 32]) -> bool { true }
        fn ask(&self, _: &[u8; 32]) -> Option<bool> { None }
        fn kept(&self, _: &[u8; 32]) -> Option<bool> { None }
        fn read(&self, unit: [u8; 32]) -> ReadingPage<'_> {
            Box::pin(async move {
                self.read.fetch_add(1, Ordering::Relaxed);
                (!self.away.load(Ordering::Relaxed)).then_some(unit[31] % 2 == 0)
            })
        }
    }

    fn unit(number: usize) -> [u8; 32] {
        let mut unit = [0; 32];
        unit[24..].copy_from_slice(&number.to_be_bytes());
        unit
    }

    fn pages(through: u64) -> (Arc<Pages>, Arc<dyn RunsOfUnits>) {
        let pages = Arc::new(Pages { through, ..Pages::default() });
        (Arc::clone(&pages), pages)
    }

    /// Unrun. There are far more units than common places, and one round is enough.
    #[test]
    fn a_write_finds_all_of_its_answers_in_the_next_round() {
        crate::run(async {
            let own = OwnAnswers::new(&MemoryBudget::new(64 << 20));
            let (pages, runs) = pages(5);
            for number in 0..3_000 { assert_eq!(own.ask(&runs, &unit(number)), None); }
            assert!(own.look_up().await.unwrap());
            for number in 0..3_000 { assert_eq!(own.ask(&runs, &unit(number)), Some(number % 2 == 0)); }
            assert!(!own.look_up().await.unwrap(), "nothing is lacking");
            assert_eq!(pages.read.load(Ordering::Relaxed), 3_000);

            // Later runs may hold a unit that was open.
            let (_, later) = self::pages(6);
            assert_eq!((own.ask(&later, &unit(0)), own.ask(&later, &unit(1))), (Some(true), None));
        })
    }

    /// Unrun. A page that is away never lets a unit pass, and the write is not sent round for nothing.
    #[test]
    fn a_round_that_answers_nothing_is_the_last_one() {
        crate::run(async {
            let own = OwnAnswers::new(&MemoryBudget::new(64 << 20));
            let (pages, runs) = pages(5);
            pages.away.store(true, Ordering::Relaxed);
            assert_eq!(own.ask(&runs, &unit(1)), None);
            assert!(!own.look_up().await.unwrap());
            assert_eq!(own.ask(&runs, &unit(1)), None);
            pages.away.store(false, Ordering::Relaxed);
            assert!(own.look_up().await.unwrap());
            assert_eq!(own.ask(&runs, &unit(1)), Some(false));
        })
    }

    /// Unrun.
    #[test]
    fn a_write_beyond_its_allowance_hears_that_it_must_be_divided() {
        crate::run(async {
            let own = OwnAnswers::new(&MemoryBudget::new(64 << 20));
            let (pages, runs) = pages(5);
            for number in 0..=MOST_OWN { assert_eq!(own.ask(&runs, &unit(number)), None); }
            assert_eq!(own.look_up().await.unwrap_err().code, crate::errors::TOO_MANY_UNITS);
            assert_eq!(pages.read.load(Ordering::Relaxed), 0);

            let poor = OwnAnswers::new(&MemoryBudget::new(OWN_BYTES));
            for number in 0..2 { assert_eq!(poor.ask(&runs, &unit(number)), None); }
            assert_ne!(poor.look_up().await.unwrap_err().code, crate::errors::TOO_MANY_UNITS, "the node may have room later");
        })
    }
}
