//! What an erase under a hold owes that hold: which of the versions that it closes are copied, and which count as lost.
//!
//! `erase::hold_cover` gives the versions that the hold is on. The judge records of each whether an erase of a held unit takes
//! it from every hold, whether a version before it has the same copy and whether that copy stands in an earlier record. Each
//! version has one fate, so the numbers that the erase reports add up to the versions under its hold.

#![allow(unexpected_cfgs)]

#[path = "held_account_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod held_account_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A version that the erase closes under the hold.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Covered {
    /// An erase named the held unit of one of its units.
    pub taken: bool,
    /// A version before it, in this batch, has the same copy.
    pub repeated: bool,
    /// Its copy stands already, in a record ahead of the decision.
    pub ahead: bool,
}

/// A unit that the hold is on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct HeldOn {
    /// The hold says that a version carries it.
    pub stands: bool,
    /// A closed version carries it.
    pub carried: bool,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Account {
    /// The versions whose copies this decision puts, in order.
    pub puts: Vec<usize>,
    /// The copies that stand ahead of the decision.
    pub ahead: u64,
    /// The versions under the hold that get no copy.
    pub lost: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) enum Fate { Lost, Repeated, Ahead, Put }

pub(super) open spec fn fate(version: Covered) -> Fate {
    if version.taken {
        Fate::Lost
    } else if version.repeated {
        Fate::Repeated
    } else if version.ahead {
        Fate::Ahead
    } else {
        Fate::Put
    }
}

/// The versions of one fate, by their places, in order.
pub(super) open spec fn of_fate(versions: Seq<Covered>, wanted: Fate) -> Seq<usize>
    decreases versions.len(),
{
    if versions.len() == 0 {
        Seq::empty()
    } else {
        let before = of_fate(versions.drop_last(), wanted);
        if fate(versions.last()) == wanted { before.push((versions.len() - 1) as usize) } else { before }
    }
}

/// Every version has one fate.
pub(super) proof fn each_version_counts_once(versions: Seq<Covered>)
    ensures
        of_fate(versions, Fate::Lost).len() + of_fate(versions, Fate::Repeated).len() + of_fate(versions, Fate::Ahead).len()
            + of_fate(versions, Fate::Put).len() == versions.len(),
    decreases versions.len(),
{
    if versions.len() > 0 { each_version_counts_once(versions.drop_last()); }
}

pub(super) open spec fn owed_copy(versions: Seq<Covered>, at: usize) -> bool {
    &&& at < versions.len()
    &&& !versions[at as int].taken
    &&& !versions[at as int].repeated
    &&& !versions[at as int].ahead
}

/// Every put indexes a present, distinct copy that the batch still owes.
pub(super) proof fn put_has_copy(versions: Seq<Covered>, i: int)
    requires versions.len() <= usize::MAX, 0 <= i < of_fate(versions, Fate::Put).len(),
    ensures owed_copy(versions, of_fate(versions, Fate::Put)[i]),
    decreases versions.len(),
{
    if versions.len() > 0 {
        let prior = versions.drop_last();
        let puts = of_fate(prior, Fate::Put);
        let at = of_fate(versions, Fate::Put)[i] as int;
        if i < puts.len() {
            put_has_copy(prior, i);
            assert(at == puts[i] as int);
            assert(prior[at] == versions[at]);
        } else {
            assert(fate(versions.last()) == Fate::Put);
            assert(at == versions.len() - 1);
            assert(versions[at] == versions.last());
        }
    }
}

/// The places of the units of the hold that no closed version carries, in order. With `standing`, only of those that the hold
/// says stand.
pub(super) open spec fn unmet(units: Seq<HeldOn>, standing: bool) -> Seq<u32>
    decreases units.len(),
{
    if units.len() == 0 {
        Seq::empty()
    } else {
        let before = unmet(units.drop_last(), standing);
        let last = units.last();
        if !last.carried && (last.stands || !standing) { before.push((units.len() - 1) as u32) } else { before }
    }
}

}

/// Accounts for every version under the hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.puts@ == of_fate(versions@, Fate::Put),
    forall|i: int| 0 <= i < out.puts@.len() ==> owed_copy(versions@, #[trigger] out.puts@[i]),
    out.ahead == of_fate(versions@, Fate::Ahead).len(),
    out.lost == of_fate(versions@, Fate::Lost).len(),
    out.puts@.len() + out.ahead + out.lost + of_fate(versions@, Fate::Repeated).len() == versions@.len(),
))]
pub(super) fn account(versions: &[Covered]) -> Account {
    let mut out = Account { puts: Vec::new(), ahead: 0, lost: 0 };
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= versions@.len(), out.ahead <= next, out.lost <= next,
            out.puts@ == of_fate(versions@.take(next as int), Fate::Put),
            out.ahead == of_fate(versions@.take(next as int), Fate::Ahead).len(),
            out.lost == of_fate(versions@.take(next as int), Fate::Lost).len(),
        decreases versions@.len() - next,
    ))]
    while next < versions.len() {
        let version = versions[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = versions@.take(next + 1);
            assert(longer.drop_last() =~= versions@.take(next as int));
            assert(longer.last() == version);
        }
        let fresh = held_account_step::needs_copy(version.taken, version.repeated);
        out.lost = held_account_step::counted(out.lost, version.taken);
        out.ahead = held_account_step::counted(out.ahead, held_account_step::counts_ahead(fresh, version.ahead));
        if held_account_step::needs_put(fresh, version.ahead) { out.puts.push(next); }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(versions@.take(next as int) =~= versions@);
        assert forall|i: int| 0 <= i < out.puts@.len() implies owed_copy(versions@, #[trigger] out.puts@[i]) by {
            put_has_copy(versions@, i);
        }
        each_version_counts_once(versions@);
    }
    out
}

/// The units of the hold that no closed version carries, or the first `most` of those among them that the hold says stand: then
/// the erase is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires most > 0,
    ensures match out {
        Ok(places) => places@ == unmet(units@, false) && unmet(units@, true).len() == 0,
        Err(places) => places@.len() > 0 && places@.len() <= most
            && places@ == unmet(units@, true).take(places@.len() as int)
            && (places@.len() < most ==> places@ == unmet(units@, true)),
    },
))]
#[allow(clippy::cast_possible_truncation, reason = "A hold names far fewer units than a place can number.")]
pub(super) fn met(units: &[HeldOn], most: usize) -> Result<Vec<u32>, Vec<u32>> {
    let mut unfound: Vec<u32> = Vec::new();
    let mut standing: Vec<u32> = Vec::new();
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            most > 0, next <= units@.len(), standing@.len() <= most,
            unfound@ == unmet(units@.take(next as int), false),
            standing@.len() <= unmet(units@.take(next as int), true).len(),
            standing@ == unmet(units@.take(next as int), true).take(standing@.len() as int),
            standing@.len() < most ==> standing@ == unmet(units@.take(next as int), true),
        decreases units@.len() - next,
    ))]
    while next < units.len() {
        let unit = units[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            let longer = units@.take(next + 1);
            assert(longer.drop_last() =~= units@.take(next as int));
            assert(longer.last() == unit);
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = unmet(units@.take(next as int), true);
            let ghost told = standing@;
        }
        if held_account_step::missing(unit.carried) { unfound.push(next as u32); }
        if held_account_step::report_unit(unit.carried, unit.stands, standing.len(), most) {
            standing.push(next as u32);
        }
        next += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            let now = unmet(units@.take(next as int), true);
            assert(now.take(before.len() as int) =~= before);
            if standing@.len() == told.len() {
                assert(now.take(told.len() as int) =~= before.take(told.len() as int));
            } else {
                assert(told == before);
                assert(now.take(standing@.len() as int) =~= now);
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(units@.take(next as int) =~= units@); }
    if standing.len() > 0 { Err(standing) } else { Ok(unfound) }
}

/// Whether the copy of a version carries this unit of its image. The generation of a key that this decision closes stays in the
/// image alone, since the hold takes custody of the copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(generation && closing)))]
// lean-link: hold_cover = RTDB.Erase.HeldCopy.carries
pub(super) fn copy_carries(generation: bool, closing: bool) -> bool { !generation || !closing }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_closing_generation_stays_in_the_image_alone() {
        assert!(copy_carries(false, false));
        assert!(copy_carries(false, true));
        assert!(copy_carries(true, false));
        assert!(!copy_carries(true, true));
    }

    #[test]
    fn each_version_under_the_hold_is_copied_or_lost_once() {
        let version = |taken, repeated, ahead| Covered { taken, repeated, ahead };
        assert_eq!(account(&[
            version(true, true, true), version(false, false, false), version(false, true, false), version(false, false, true),
            version(false, false, false),
        ]), Account { puts: vec![1, 4], ahead: 1, lost: 1 });
    }

    #[test]
    fn a_unit_that_has_to_stand_and_is_met_nowhere_refuses_the_erase() {
        let unit = |stands, carried| HeldOn { stands, carried };
        assert_eq!(met(&[unit(true, true), unit(false, false), unit(false, true), unit(false, false)], 2), Ok(vec![1, 3]));
        assert_eq!(met(&[unit(false, false), unit(true, false), unit(true, false), unit(true, false)], 2), Err(vec![1, 2]));
        assert_eq!(met(&[unit(true, false), unit(true, false)], 1), Err(vec![0]));
        assert_eq!(met(&[], 2), Ok(vec![]));
    }
}
