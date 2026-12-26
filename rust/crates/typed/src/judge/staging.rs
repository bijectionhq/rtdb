//! What a preparation of indexes does to the stages that a table has.
//!
//! The judge records of every stage whether it is the preparer's own and live, and of every index that begins which stage has
//! its name. [`renewal`] answers from that record alone what becomes of each stage. The stage that another owner holds stays
//! as it is, or the preparation is refused.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A stage that the table has.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct HeldStage {
    pub own: bool,
    pub live: bool,
}

/// The count of rows that a bound begins with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Count {
    /// The committed definition lacks a column that the count reads.
    pub lacks_column: bool,
    /// The position from which an earlier stage of the same bound counts.
    pub seeded: Option<u64>,
}

/// An index that the preparation begins.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Begun {
    /// The stage with its name.
    pub stage: Option<usize>,
    /// Where the index begins a bound.
    pub count: Option<Count>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fate {
    Stays,
    Withdrawn,
    /// The begun index with this number takes its place.
    Renewed(usize),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StageStop {
    /// Another owner holds this stage.
    Held { stage: usize },
    LacksColumn,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Renewal {
    /// Of each held stage, in order.
    pub fates: Vec<Fate>,
    /// Of each begun index, the position from which its bound counts.
    pub seeds: Vec<Option<u64>>,
    /// The begun indexes that take no other stage's place, in order. They follow the held stages.
    pub added: Vec<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn names(begun: Begun, stage: int) -> bool {
    match begun.stage { Some(named) => named as int == stage, None => false }
}

/// Another owner's stage, for as long as its lease runs.
pub(super) open spec fn others(stage: HeldStage) -> bool { stage.live && !stage.own }

pub(super) open spec fn stopped_by(held: Seq<HeldStage>, begun: Begun) -> Option<StageStop> {
    if begun.stage is Some && begun.stage->0 < held.len() && others(held[begun.stage->0 as int]) {
        Some(StageStop::Held { stage: begun.stage->0 })
    } else if begun.count is Some && begun.count->0.lacks_column {
        Some(StageStop::LacksColumn)
    } else {
        None
    }
}

/// A bound that was seeded goes on from there. Any other counts from the position of this preparation.
pub(super) open spec fn seed_of(begun: Begun, position: u64) -> Option<u64> {
    match begun.count {
        None => None,
        Some(count) => match count.seeded { Some(seeded) => Some(seeded), None => Some(position) },
    }
}

/// What becomes of a stage, given the first `n` begun indexes.
pub(super) open spec fn is_fate(withdraws: bool, held: Seq<HeldStage>, begun: Seq<Begun>, n: int, stage: int, fate: Fate) -> bool {
    match fate {
        Fate::Renewed(by) => by < n && names(begun[by as int], stage)
            && forall|later: int| by < later < n ==> !#[trigger] names(begun[later], stage),
        Fate::Withdrawn => withdraws && held[stage].own && forall|i: int| 0 <= i < n ==> !#[trigger] names(begun[i], stage),
        Fate::Stays => !(withdraws && held[stage].own) && forall|i: int| 0 <= i < n ==> !#[trigger] names(begun[i], stage),
    }
}

/// Which of the first `n` begun indexes take the place of none of `stages` stages.
pub(super) open spec fn added_of(begun: Seq<Begun>, stages: nat, n: nat) -> Seq<usize>
    decreases n,
{
    if n == 0 {
        Seq::empty()
    } else {
        let before = added_of(begun, stages, (n - 1) as nat);
        let last = begun[n - 1];
        if last.stage is Some && last.stage->0 < stages { before } else { before.push((n - 1) as usize) }
    }
}

}

/// Why `begun` cannot begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stopped_by(held@, begun)))]
fn stop(held: &[HeldStage], begun: Begun) -> Option<StageStop> {
    if let Some(stage) = begun.stage {
        if stage < held.len() {
            let found = held[stage];
            if found.live && !found.own { return Some(StageStop::Held { stage }); }
        }
    }
    match begun.count {
        Some(count) => if count.lacks_column { Some(StageStop::LacksColumn) } else { None },
        None => None,
    }
}

/// What the preparation at `position` does. `withdraws` says that it asks for the definition that the table has already, which
/// ends the preparer's own stages. A refusal names the first begun index that cannot begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(plan) => {
        &&& forall|i: int| 0 <= i < begun@.len() ==> stopped_by(held@, #[trigger] begun@[i]) is None
        &&& plan.fates@.len() == held@.len()
        &&& forall|stage: int| 0 <= stage < held@.len()
            ==> is_fate(withdraws, held@, begun@, begun@.len() as int, stage, #[trigger] plan.fates@[stage])
        &&& forall|stage: int| 0 <= stage < held@.len() && others(held@[stage]) ==> (#[trigger] plan.fates@[stage]) is Stays
        &&& plan.seeds@.len() == begun@.len()
        &&& forall|i: int| 0 <= i < begun@.len() ==> #[trigger] plan.seeds@[i] == seed_of(begun@[i], position)
        &&& plan.added@ == added_of(begun@, held@.len(), begun@.len())
    },
    Err((at, stop)) => at < begun@.len() && stopped_by(held@, begun@[at as int]) == Some(stop)
        && forall|i: int| 0 <= i < at ==> stopped_by(held@, #[trigger] begun@[i]) is None,
}))]
pub(super) fn renewal(
    withdraws: bool, held: &[HeldStage], begun: &[Begun], position: u64,
) -> Result<Renewal, (usize, StageStop)> {
    let mut fates: Vec<Fate> = Vec::new();
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= held@.len(), fates@.len() == next,
            forall|stage: int| 0 <= stage < next ==> is_fate(withdraws, held@, begun@, 0, stage, #[trigger] fates@[stage]),
            forall|stage: int| 0 <= stage < next && others(held@[stage]) ==> (#[trigger] fates@[stage]) is Stays,
        decreases held@.len() - next,
    ))]
    while next < held.len() {
        fates.push(if withdraws && held[next].own { Fate::Withdrawn } else { Fate::Stays });
        next += 1;
    }
    let mut seeds: Vec<Option<u64>> = Vec::new();
    let mut added: Vec<usize> = Vec::new();
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= begun@.len(), fates@.len() == held@.len(), seeds@.len() == at,
            forall|i: int| 0 <= i < at ==> stopped_by(held@, #[trigger] begun@[i]) is None,
            forall|stage: int| 0 <= stage < held@.len()
                ==> is_fate(withdraws, held@, begun@, at as int, stage, #[trigger] fates@[stage]),
            forall|stage: int| 0 <= stage < held@.len() && others(held@[stage]) ==> (#[trigger] fates@[stage]) is Stays,
            forall|i: int| 0 <= i < at ==> #[trigger] seeds@[i] == seed_of(begun@[i], position),
            added@ == added_of(begun@, held@.len(), at as nat),
        decreases begun@.len() - at,
    ))]
    while at < begun.len() {
        let one = begun[at];
        if let Some(stop) = stop(held, one) { return Err((at, stop)); }
        seeds.push(match one.count {
            None => None,
            Some(count) => match count.seeded { Some(seeded) => Some(seeded), None => Some(position) },
        });
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = fates@; }
        let mut takes_place = false;
        if let Some(stage) = one.stage {
            if stage < fates.len() {
                fates[stage] = Fate::Renewed(at);
                takes_place = true;
            }
        }
        if !takes_place { added.push(at); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|stage: int| 0 <= stage < held@.len()
                implies is_fate(withdraws, held@, begun@, at + 1, stage, #[trigger] fates@[stage]) by {
                assert(is_fate(withdraws, held@, begun@, at as int, stage, before[stage]));
                if !names(begun@[at as int], stage) { assert(fates@[stage] == before[stage]); }
            }
            assert forall|stage: int| 0 <= stage < held@.len() && others(held@[stage])
                implies (#[trigger] fates@[stage]) is Stays by {
                assert(before[stage] is Stays);
                assert(stopped_by(held@, one) is None);
                assert(!names(one, stage));
            }
        }
        at += 1;
    }
    Ok(Renewal { fates, seeds, added })
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: HeldStage = HeldStage { own: true, live: true };
    const OTHER: HeldStage = HeldStage { own: false, live: true };
    const LAPSED: HeldStage = HeldStage { own: false, live: false };

    #[test]
    fn a_stage_is_renewed_by_its_owner_or_after_its_lease_and_every_other_stays() {
        let begun = |stage| Begun { stage, count: None };
        let plan = renewal(false, &[OTHER, OWN, LAPSED], &[begun(Some(2)), begun(None), begun(Some(1))], 7).unwrap();
        assert_eq!(plan.fates, [Fate::Stays, Fate::Renewed(2), Fate::Renewed(0)]);
        assert_eq!((plan.added, plan.seeds), (vec![1], vec![None, None, None]));
        assert_eq!(renewal(false, &[OWN, OTHER], &[begun(Some(0)), begun(Some(1))], 7), Err((1, StageStop::Held { stage: 1 })));
        assert_eq!(renewal(true, &[OTHER, OWN], &[], 7).unwrap().fates, [Fate::Stays, Fate::Withdrawn]);
        let repeated = renewal(true, &[OWN], &[begun(Some(0)), begun(None), begun(Some(0))], 7).unwrap();
        assert_eq!(repeated.fates, [Fate::Renewed(2)]);
        assert_eq!(repeated.added, [1]);
    }

    #[test]
    fn a_bound_counts_on_from_its_seed_and_not_before_its_columns_stand() {
        let count = |lacks_column, seeded| Begun { stage: None, count: Some(Count { lacks_column, seeded }) };
        assert_eq!(renewal(false, &[], &[count(false, Some(3)), count(false, None)], 7).unwrap().seeds, [Some(3), Some(7)]);
        assert_eq!(renewal(false, &[], &[count(true, Some(3))], 7), Err((0, StageStop::LacksColumn)));
        let blocked = Begun { stage: Some(0), ..count(true, None) };
        assert_eq!(renewal(true, &[OTHER], &[blocked], 7), Err((0, StageStop::Held { stage: 0 })));
        assert_eq!(renewal(true, &[LAPSED], &[blocked], 7), Err((0, StageStop::LacksColumn)));
        assert_eq!(renewal(false, &[OTHER], &[count(true, None), blocked], 7), Err((0, StageStop::LacksColumn)));
    }
}
