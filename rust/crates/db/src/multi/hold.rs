//! Journal holds and the trim rule (RTDB Multi writer-driven design, section 4.4).
//!
//! A `Hold { id, from, until }` promises that no trim reaches `from` while it is
//! active. It is active from its record until the `Unhold` with the same `id`, or,
//! when `until` is set, until the writer's lower clock bound reaches it. Replay
//! tracks every hold that has no `Unhold`; expiry is judged at the trim, because a
//! hold record carries no clock sample.
//!
//! The sealed writer may call `trim(epoch, T)` only when all of these hold:
//! - T0: it holds the sealed epoch and a live serving permit (`require_authority`);
//! - T1: a read-back checkpoint with `through == T` covers the range (`certify_checkpoint`);
//! - T2: no active hold has `from <= T` (`Holds::blocks`);
//! - T3: Store watch history is preserved through `T` (`preserves_store_watch_history`).
//!
//! Checkpoints carry the unsettled hold inventory so replay can start after
//! the original hold records while the protected prefix remains retained.

use std::collections::BTreeMap;

use rtdb_format::journal::{Hold, Record};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};

use super::{next, store_watch_checkpoint_busy, Lsn, MultiDatabase};
use super::replay_protection::decision::blocks_trim;

/// The holds that replay has seen and no `Unhold` has released.
#[derive(Default)]
pub(crate) struct Holds(BTreeMap<[u8; 16], Hold>);

fn fault(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}

impl Holds {
    /// Applies a `Hold` record at journal position `at`.
    pub(crate) fn hold(&mut self, hold: Hold, at: u64) -> Result<()> {
        if hold.id == [0; 16] || hold.from == 0 || hold.from > at {
            return Err(fault(
                "A journal hold must have an ID and name a position at or before its record",
            ));
        }
        if self.0.insert(hold.id, hold).is_some() {
            return Err(fault("A journal hold repeats an active ID"));
        }
        Ok(())
    }

    /// Applies an `Unhold` record. Releasing an expired hold is valid; releasing
    /// an unknown or already released one is a fault.
    pub(crate) fn unhold(&mut self, id: [u8; 16]) -> Result<()> {
        self.0
            .remove(&id)
            .map(drop)
            .ok_or_else(|| fault("A journal unhold names no active hold"))
    }

    /// Whether an active hold forbids trimming through `through`, judged at the
    /// writer's lower clock bound `lower` (T2).
    pub(crate) fn blocks(&self, through: u64, lower: i64) -> bool {
        self.0
            .values()
            .any(|hold| blocks_trim(hold.from, hold.until, through, lower))
    }

    pub(crate) fn get(&self, id: [u8; 16]) -> Option<Hold> { self.0.get(&id).cloned() }

    pub(crate) fn contains(&self, id: [u8; 16]) -> bool {
        self.0.contains_key(&id)
    }

    pub(crate) fn discard_trimmed(&mut self, floor: Lsn) {
        self.0.retain(|_, hold| hold.from >= floor.0 || hold.until.is_none());
    }

    pub(crate) fn checkpoint(&self) -> Vec<Hold> {
        self.0.values().copied().collect()
    }

    pub(crate) fn from_checkpoint(holds: &[Hold], through: Lsn) -> Result<Self> {
        let mut inventory = Self::default();
        for &hold in holds {
            inventory.hold(hold, through.0)?;
        }
        Ok(inventory)
    }

    pub(crate) fn ids(&self) -> Vec<[u8; 16]> {
        self.0.keys().copied().collect()
    }
}

fn held() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/journal-held",
        "An active journal hold keeps the positions the trim would remove",
    )
}

impl MultiDatabase {
    /// What forbids trimming the journal through `through` under T2 and T3, if anything.
    pub(super) fn trim_refusal(&self, through: Lsn) -> Result<Option<Anomaly>> {
        if !self.preserves_store_watch_history(through)? {
            return Ok(Some(store_watch_checkpoint_busy()));
        }
        Ok(self
            .state()
            .holds
            .blocks(through.0, self.lower())
            .then(held))
    }

    /// Appends a hold on the journal positions from `from`, until `until` or its `Unhold`.
    pub async fn hold_journal(
        &mut self,
        id: [u8; 16],
        from: Lsn,
        until: Option<Timestamp>,
    ) -> Result<()> {
        self.refresh().await?;
        let lease = self.authority()?;
        let state = self.state();
        if id == [0; 16]
            || state.holds.contains(id)
            || from < state.journal_floor
            || from > next(state.head)?
            || until.is_some_and(|until| until.0 <= self.lower())
        {
            return Err(Anomaly::incorrect(
                "rtdb/journal-hold",
                "The hold must be new, live and name a retained position",
            ));
        }
        self.append_control(
            lease,
            Record::Hold(Hold {
                id,
                from: from.0,
                until: until.map(|until| until.0),
            }),
        )
        .await
    }

    /// The IDs of the holds this database has applied and not released. None
    /// before its first replay.
    pub fn journal_holds(&self) -> Vec<[u8; 16]> {
        self.committed.as_ref().map_or_else(Vec::new, |state| state.holds.ids())
    }

    /// Releases the hold `id` if it is active, and reports whether it was.
    pub async fn release_journal_hold(&mut self, id: [u8; 16]) -> Result<bool> {
        self.refresh().await?;
        if !self.state().holds.contains(id) {
            return Ok(false);
        }
        self.unhold_journal(id).await.map(|()| true)
    }

    /// Releases the active hold `id`.
    pub async fn unhold_journal(&mut self, id: [u8; 16]) -> Result<()> {
        self.refresh().await?;
        let lease = self.authority()?;
        if !self.state().holds.contains(id) {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb/journal-hold",
                "No active journal hold has this ID",
            ));
        }
        self.append_control(lease, Record::Unhold { id }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hold(id: u8, from: u64, until: Option<i64>) -> Hold {
        Hold {
            id: [id; 16],
            from,
            until,
        }
    }

    #[test]
    fn a_duplicate_hold_and_a_duplicate_or_unknown_unhold_fault() {
        let mut holds = Holds::default();
        assert_eq!(holds.unhold([1; 16]).unwrap_err().code, "rtdb/multi-replay");
        holds.hold(hold(1, 3, None), 4).unwrap();
        assert_eq!(
            holds.hold(hold(1, 3, None), 5).unwrap_err().code,
            "rtdb/multi-replay"
        );
        assert_eq!(
            holds.hold(hold(2, 6, None), 5).unwrap_err().code,
            "rtdb/multi-replay"
        );
        assert_eq!(
            holds.hold(hold(3, 0, None), 5).unwrap_err().code,
            "rtdb/multi-replay"
        );
        holds.unhold([1; 16]).unwrap();
        assert_eq!(holds.unhold([1; 16]).unwrap_err().code, "rtdb/multi-replay");
        assert_eq!(holds.unhold([9; 16]).unwrap_err().code, "rtdb/multi-replay");
    }

    #[test]
    fn a_hold_blocks_trims_at_or_past_its_from_until_its_deadline() {
        let mut holds = Holds::default();
        holds.hold(hold(1, 5, Some(100)), 6).unwrap();
        assert!(!holds.blocks(4, 0));
        assert!(holds.blocks(5, 99));
        assert!(holds.blocks(9, 99));
        assert!(!holds.blocks(9, 100), "the deadline is exclusive");
        holds.hold(hold(2, 7, None), 8).unwrap();
        assert!(holds.blocks(9, i64::MAX));
        assert!(!holds.blocks(6, i64::MAX));
    }

    /// A journal with a floor, random holds, releases, clock steps and trims. Every
    /// trim the rule accepts leaves each active hold's positions and record retained.
    #[test]
    fn random_holds_and_trims_never_remove_a_held_position() {
        for seed in 1..=200u64 {
            let mut random = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
            let mut next_random = move |bound: u64| {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                random % bound
            };
            let mut holds = Holds::default();
            let (mut floor, mut head, mut now) = (1u64, 0u64, 0i64);
            // Every hold the model has not released: (id, from, record position, until).
            let mut live: Vec<(u8, u64, u64, Option<i64>)> = Vec::new();
            let mut ids = 0u8;
            for _ in 0..200 {
                match next_random(5) {
                    0 | 1 => head += 1,
                    2 => {
                        head += 1;
                        ids += 1;
                        let from = floor + next_random(head - floor + 1);
                        let until = (next_random(2) == 0).then(|| now + next_random(20) as i64 + 1);
                        holds.hold(hold(ids, from, until), head).unwrap();
                        live.push((ids, from, head, until));
                    }
                    3 => {
                        if live.is_empty() {
                            continue;
                        }
                        head += 1;
                        let (id, ..) = live.remove(next_random(live.len() as u64) as usize);
                        holds.unhold([id; 16]).unwrap();
                    }
                    _ => {
                        now += next_random(10) as i64;
                        if head < floor {
                            continue;
                        }
                        let through = floor + next_random(head - floor + 1) - 1;
                        if through >= floor && !holds.blocks(through, now) {
                            floor = through + 1;
                        }
                    }
                }
                for &(_, from, record, until) in &live {
                    if until.is_none_or(|until| now < until) {
                        assert!(
                            floor <= from && floor <= record,
                            "seed {seed}: trim passed a held position"
                        );
                    }
                }
            }
        }
    }
}
