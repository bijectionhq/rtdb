//! The unborn births that this node found waiting for their caller, for the operator's gauge.

use std::{collections::BTreeMap, sync::Arc};

use logkeeper_effects::WallClock;
use parking_lot::Mutex;
use rtdb_cell_registers::timing::{millis, wall_millis};
use rtdb_store::register::Db;

#[path = "awaited_births_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod awaited_births_step;
use awaited_births_step as step;

/// How long a review counts. The births of a shard that another node took over leave this gauge by it.
const REVIEW_STANDS: std::time::Duration = super::UNBORN_REVIEW.saturating_mul(3);

/// The births that one node tracks at most. Past it the youngest is left out, so the age of the oldest stays right.
const TRACKED: usize = 4096;

struct Awaited {
    asked_millis: i64,
    reviewed_millis: i64,
}

/// What the gauge shows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AwaitedBirthsReading {
    pub births: usize,
    /// How long ago the caller of the oldest one first asked for it.
    pub oldest_age_millis: i64,
}

/// Passive: the `Unbound` timer writes it at every review and the metrics read it. A birth leaves it when a review finds that it
/// no longer waits, or when no review came for `REVIEW_STANDS`.
pub struct AwaitedBirths {
    wall: Arc<dyn WallClock>,
    births: Mutex<BTreeMap<Db, Awaited>>,
}

impl AwaitedBirths {
    pub(crate) fn new(wall: Arc<dyn WallClock>) -> Self { Self { wall, births: Mutex::new(BTreeMap::new()) } }

    /// Records a review of `db`: `asked_micros` is when the caller of a birth that still waits first asked for it.
    pub(crate) fn reviewed(&self, db: Db, asked_micros: Option<i64>) {
        let now = wall_millis(self.wall.as_ref());
        let mut births = self.births.lock();
        births.retain(|id, birth| step::retain_review(*id == db, stands(birth, now)));
        let Some(asked) = asked_micros else { return };
        births.insert(db, Awaited { asked_millis: step::request_millis(asked), reviewed_millis: now });
        if step::needs_eviction(births.len(), TRACKED)
            && let Some(youngest) = births.iter().max_by_key(|(_, birth)| birth.asked_millis).map(|(id, _)| *id)
        {
            births.remove(&youngest);
        }
    }

    pub fn reading(&self) -> AwaitedBirthsReading {
        let now = wall_millis(self.wall.as_ref());
        let births = self.births.lock();
        let ages = births.values().filter(|birth| stands(birth, now)).map(|birth| step::age(now, birth.asked_millis));
        ages.fold(AwaitedBirthsReading::default(), |reading, age| AwaitedBirthsReading {
            births: step::count_birth(reading.births),
            oldest_age_millis: step::oldest(reading.oldest_age_millis, age),
        })
    }
}

fn stands(birth: &Awaited, now: i64) -> bool { step::fresh(step::elapsed(now, birth.reviewed_millis), millis(REVIEW_STANDS)) }

#[cfg(test)]
mod tests {
    use rtdb_effects::manual::FixedWall;
    use uuid::Uuid;

    use super::*;

    const START: i64 = 1_000_000;

    fn db(id: u128) -> Db { Db(Uuid::from_u128(id)) }

    fn at(births: AwaitedBirths, now_millis: i64) -> AwaitedBirths {
        AwaitedBirths { wall: FixedWall::at_micros(now_millis * 1_000), births: births.births }
    }

    #[test]
    fn a_birth_counts_from_its_first_request_until_a_review_finds_that_it_waits_no_more() {
        let births = AwaitedBirths::new(FixedWall::at_micros(START * 1_000));
        assert_eq!(births.reading(), AwaitedBirthsReading::default());
        births.reviewed(db(1), Some((START - 500) * 1_000));
        births.reviewed(db(2), Some((START - 200) * 1_000));
        assert_eq!(births.reading(), AwaitedBirthsReading { births: 2, oldest_age_millis: 500 });
        births.reviewed(db(1), None);
        assert_eq!(births.reading(), AwaitedBirthsReading { births: 1, oldest_age_millis: 200 });
    }

    #[test]
    fn a_birth_that_this_node_no_longer_reviews_leaves_the_gauge() {
        let births = AwaitedBirths::new(FixedWall::at_micros(START * 1_000));
        births.reviewed(db(1), Some(START * 1_000));
        let births = at(births, START + millis(REVIEW_STANDS) - 1);
        assert_eq!(births.reading().births, 1);
        let births = at(births, START + millis(REVIEW_STANDS));
        assert_eq!(births.reading(), AwaitedBirthsReading::default());
    }

    #[test]
    fn request_times_round_down_and_ages_stay_in_range() {
        for micros in [i64::MIN, -1_001, -1_000, -1, 0, 999, 1_000, i64::MAX] {
            assert_eq!(step::request_millis(micros), micros.div_euclid(1_000));
        }
        assert_eq!(step::age(i64::MAX, i64::MIN), i64::MAX);
        assert_eq!(step::age(i64::MIN, i64::MAX), 0);
    }

    #[test]
    fn a_full_gauge_leaves_out_the_youngest() {
        let births = AwaitedBirths::new(FixedWall::at_micros(START * 1_000));
        for id in 0..=TRACKED {
            births.reviewed(db(id as u128), Some((START - id as i64) * 1_000));
        }
        assert_eq!(births.reading(), AwaitedBirthsReading { births: TRACKED, oldest_age_millis: TRACKED as i64 });
    }
}
