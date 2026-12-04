//! Log holds and the trim rule (RTDB Multi writer-driven design, section 4.4).
//!
//! A `Hold { id, from, until }` promises that no trim reaches `from` while it is
//! active. It is active from its record until the `Unhold` with the same `id`, or,
//! when `until` is set, until the writer's lower clock bound reaches it. The fold
//! metadata carries every hold that has no `Unhold`, so a root carries them; expiry
//! is judged at the trim, because a hold record carries no clock sample.
//!
//! The writer drops log segments through `T` (`drop_covered`) only when all of these hold:
//! - T0: it is still the writer under the tenure it was opened with (`require_authority`);
//! - T1: `T` is the `through` of the newest root object's `Checkpoint`, which every dropped segment's end is at or
//!   below (IDEAL §0.1);
//! - T2: no active hold has `from <= T` (`Holds::blocks`);
//! - T3: Store watch history is preserved through `T` (`preserves_store_watch_history`).
//!
//! A writer opened from a root past a hold's record still has the hold, from the root's fold metadata.

use rtdb_format::db_log::{Hold, Record};
use rtdb_index::fold_meta::{FoldMeta, FoldMetaEffect, LogHeld};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};

use super::{next, store_watch_trim_busy, Lsn, MultiDatabase};
use super::replay_protection::decision::blocks_trim;

/// The holds the head's fold metadata carries: applied, and released by no `Unhold`.
pub(crate) struct Holds<'a>(pub(crate) &'a FoldMeta);

impl Holds<'_> {
    /// Whether an active hold forbids trimming through `through`, judged at the
    /// writer's lower clock bound `lower` (T2).
    pub(crate) fn blocks(&self, through: u64, lower: i64) -> bool {
        self.0.log_holds().any(|(_, hold)| blocks_trim(hold.from, hold.until, through, lower))
    }

    pub(crate) fn contains(&self, id: [u8; 16]) -> bool {
        self.0.log_hold(&id).is_some()
    }

    pub(crate) fn ids(&self) -> Vec<[u8; 16]> {
        self.0.log_holds().map(|(id, _)| *id).collect()
    }
}

fn held() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/log-held",
        "An active log hold keeps the positions the trim would remove",
    )
}

impl MultiDatabase {
    /// What forbids trimming the log through `through` under T2 and T3, if anything.
    pub(super) async fn trim_refusal(&self, through: Lsn) -> Result<Option<Anomaly>> {
        let lower = self.keeper_time().await?.lower.0;
        if !self.preserves_store_watch_history(through, lower)? {
            return Ok(Some(store_watch_trim_busy()));
        }
        let state = self.state();
        // Store hold records are not carried by the catalog root, so a live reader keeps its record retained.
        if state.store_holds().has_live_readers(lower) {
            return Ok(Some(store_watch_trim_busy()));
        }
        Ok(state.holds().blocks(through.0, lower).then(held))
    }

    /// Appends a hold on the log positions from `from`, until `until` or its `Unhold`.
    pub async fn hold_log(
        &mut self,
        id: [u8; 16],
        from: Lsn,
        until: Option<Timestamp>,
    ) -> Result<()> {
        self.refresh().await?;
        let tenure = self.authority()?;
        let lower = match until {
            Some(_) => self.keeper_time().await?.lower.0,
            None => i64::MIN,
        };
        let state = self.state();
        if id == [0; 16]
            || state.holds().contains(id)
            || from < state.log_floor
            || from > next(state.head)?
            || until.is_some_and(|until| until.0 <= lower)
        {
            return Err(Anomaly::incorrect(
                "rtdb/log-hold",
                "The hold must be new, live and name a retained position",
            ));
        }
        // Refuses `rtdb/fold-meta-full` before the record is appended, rather than when it is folded.
        let held = LogHeld { from: from.0, until: until.map(|until| until.0) };
        state.transactions.head().meta.apply(FoldMetaEffect::LogHold { id, held, at: next(state.head)?.0 })?;
        self.append_control(
            tenure,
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
    pub fn log_holds(&self) -> Vec<[u8; 16]> {
        self.committed.as_ref().map_or_else(Vec::new, |state| state.holds().ids())
    }

    /// Releases the hold `id` if it is active, and reports whether it was.
    pub async fn release_log_hold(&mut self, id: [u8; 16]) -> Result<bool> {
        self.refresh().await?;
        if !self.state().holds().contains(id) {
            return Ok(false);
        }
        self.unhold_log(id).await.map(|()| true)
    }

    /// Releases the active hold `id`.
    pub async fn unhold_log(&mut self, id: [u8; 16]) -> Result<()> {
        self.refresh().await?;
        let tenure = self.authority()?;
        if !self.state().holds().contains(id) {
            return Err(Anomaly::new(
                AnomalyCategory::NotFound,
                "rtdb/log-hold",
                "No active log hold has this ID",
            ));
        }
        self.append_control(tenure, Record::Unhold { id }).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fold metadata a replay of these holds leaves.
    struct Folded(FoldMeta);

    impl Folded {
        fn new() -> Self { Self(FoldMeta::new([1; 16])) }

        fn hold(&mut self, id: u8, from: u64, until: Option<i64>, at: u64) -> Result<()> {
            self.0 = self.0.apply(FoldMetaEffect::LogHold { id: [id; 16], held: LogHeld { from, until }, at })?;
            Ok(())
        }

        fn unhold(&mut self, id: [u8; 16]) -> Result<()> {
            self.0 = self.0.apply(FoldMetaEffect::LogUnhold { id })?;
            Ok(())
        }

        fn blocks(&self, through: u64, lower: i64) -> bool { Holds(&self.0).blocks(through, lower) }
    }

    #[test]
    fn a_hold_blocks_trims_at_or_past_its_from_until_its_deadline() {
        let mut holds = Folded::new();
        holds.hold(1, 5, Some(100), 6).unwrap();
        assert!(!holds.blocks(4, 0));
        assert!(holds.blocks(5, 99));
        assert!(holds.blocks(9, 99));
        assert!(!holds.blocks(9, 100), "the deadline is exclusive");
        holds.hold(2, 7, None, 8).unwrap();
        assert!(holds.blocks(9, i64::MAX));
        assert!(!holds.blocks(6, i64::MAX));
    }

    #[test]
    fn a_hold_a_folded_witness_has_expired_no_longer_delays_a_trim_whatever_the_writers_clock() {
        let mut holds = Folded::new();
        holds.hold(1, 5, Some(100), 6).unwrap();
        assert!(holds.blocks(9, 0));
        holds.0 = holds.0.apply(FoldMetaEffect::Witnessed { lo: Timestamp(100) }).unwrap();
        assert!(!holds.blocks(9, 0), "the witness pruned the hold, though the writer's own lower bound is behind it");
        assert!(Holds(&holds.0).ids().is_empty());
    }

    /// A log with a floor, random holds, releases, clock steps and trims. Every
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
            let mut holds = Folded::new();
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
                        holds.hold(ids, from, until, head).unwrap();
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
