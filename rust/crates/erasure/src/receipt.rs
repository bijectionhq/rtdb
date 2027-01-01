//! The purge receipt of an erase across its family window (SHARD-v2 R53), settled from durable records alone.
//!
//! Each purge pass reads the current, retained and inherited roots of the issuer's family.
//! Before its first rewrite the pass records members that may hold a unit, members it found clear, and earlier members whose roots are gone.
//! A loss-free work record completes the pass's claim.
//! A disposal judged settled past its regional key leases is recorded as evidence for that member.
//!
//! The receipt reads only those progress records and the erase ledger's entries: never a wake due, never a peer's reply, and
//! never a member's own resolution of the erase. The erase at `e` settles iff
//!
//! - every database its claims name as holding or clear is named, holding or clear, by a completed claim attributed to `e` that
//!   found its staging free of `e`'s units (no staged part carrying one, no protected payload whose key custody is not retired
//!   in both regions), or its settled disposal is recorded;
//! - every database its claims name as retired has its settled disposal recorded;
//! - every keyring punctured at `e`, and at each later position whose rewrite or disposal discharged `e`, is shredded in both regions.
//!
//! A claim is attributed to `e` when it is recorded at `e`'s own position, or at a later position of the same issuer whose
//! erase closes every unit `e` closes: that rewrite removes every version carrying them, so one rewrite discharges several
//! erases. The receipt prefers `e`'s own passes, names every position it settled from, and counts each pass's work once.

use std::collections::{BTreeMap, BTreeSet};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod standing;

use crate::progress::{EraseEvidence, RewriteWork};
use window::{Debt, Member, Way};

/// One erase position of the issuer, as the receipt reads it: the units its erase closes, from its ledger entry, and its
/// progress records.
#[derive(Clone, Copy, Debug)]
pub struct Position<'a> {
    pub units: &'a BTreeSet<[u8; 32]>,
    pub evidence: &'a EraseEvidence,
}

/// How a database of the family window was discharged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Discharge {
    /// The completed claim of the pass `pass`, recorded at the erase position `at`, named it holding: that pass rewrote it.
    Rewritten { at: u64, pass: [u8; 16] },
    /// The completed claim of the pass `pass`, recorded at the erase position `at`, found its live files to hold none of the
    /// erase's units.
    Clear { at: u64, pass: [u8; 16] },
    /// Its settled disposal ended its log at `end`: every file it held is gone.
    Disposed { at: u64, end: u64 },
}

impl Discharge {
    /// The erase position whose progress records hold this evidence.
    pub fn at(&self) -> u64 {
        match *self { Self::Rewritten { at, .. } | Self::Clear { at, .. } | Self::Disposed { at, .. } => at }
    }
}

/// What a purge receipt still owes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owed {
    /// The erase's own progress records were not read.
    Unread,
    /// `database` may hold one of the erase's units in a live file, and no completed claim attributed to the erase names it.
    Rewrite { database: [u8; 16] },
    /// An attributed claim found `database` holding the erase's units in staging or in unretired payload key custody,
    /// and no later evidence discharges it.
    StagingHeld { database: [u8; 16] },
    /// `database` holds no live root, and its settled disposal is not recorded.
    Disposal { database: [u8; 16] },
    /// A keyring punctured at `position` is not yet shredded in the recovery region.
    Shredding { position: u64 },
}

/// A settled purge receipt of one erase.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FamilyReceipt {
    /// The erase positions it settled from: the erase's own, and each later one whose rewrite or disposal discharged it.
    pub positions: BTreeSet<u64>,
    /// Each database of the family window, with what discharged it. Empty where no pass claimed a window, as for an erase
    /// whose window is its issuer alone.
    pub discharged: BTreeMap<[u8; 16], Discharge>,
    /// The passes whose work it counts, by position and pass: every pass of the erase's own, and each later pass that
    /// discharged a database of it.
    pub passes: BTreeSet<(u64, [u8; 16])>,
    /// Their work, each pass counted once.
    pub work: RewriteWork,
}

/// Settles the purge receipt of the erase at `erase` from `positions`, every position of its issuer's ledger at or after it,
/// read from durable records alone; or what it still owes.
pub fn settle(erase: u64, positions: &BTreeMap<u64, Position<'_>>) -> Result<FamilyReceipt, Owed> {
    let Some(own) = positions.get(&erase) else { return Err(Owed::Unread) };
    // The erase's own position first, then each later one whose erase closes every unit this one closes.
    let attributed: Vec<(u64, &EraseEvidence)> = positions.range(erase..)
        .filter(|(at, later)| window::attributed(erase, **at, !own.units.is_empty(), own.units.is_subset(later.units)))
        .map(|(at, later)| (*at, later.evidence))
        .collect();
    let payments = window_payments(own.evidence, &attributed);
    let mut receipt = paid_receipt(erase, own.evidence, &payments)?;
    receipt.work = settled_work(&receipt, positions)?;
    Ok(receipt)
}

/// The first evidence of each kind in ledger order, retained until the window chooses how the member pays.
struct Payment {
    database: [u8; 16],
    retired: bool,
    claimed: Option<Discharge>,
    disposed: Option<Discharge>,
    staged: bool,
}

fn window_payments(window: &EraseEvidence, attributed: &[(u64, &EraseEvidence)]) -> Vec<Payment> {
    let retired = &window.rewrite_retired;
    let named: BTreeSet<[u8; 16]> = window.rewrite_claims.values().chain(window.rewrite_clear.values()).flatten()
        .filter(|database| !retired.contains(*database)).copied().collect();
    retired.iter().map(|database| (*database, true))
        .chain(named.iter().map(|database| (*database, false)))
        .map(|(database, retired)| member_payment(database, retired, attributed)).collect()
}

fn member_payment(database: [u8; 16], retired: bool, attributed: &[(u64, &EraseEvidence)]) -> Payment {
    let claimed = attributed.iter().find_map(|(at, evidence)| completed_claim(*at, evidence, &database));
    let disposed = attributed.iter().find_map(|(at, evidence)| {
        evidence.disposed.get(&database).map(|&end| Discharge::Disposed { at: *at, end })
    });
    let staged = attributed.iter().any(|(_, evidence)| evidence.rewrite_staged.values().any(|staged| staged.contains(&database)));
    Payment { database, retired, claimed, disposed, staged }
}

fn payment_ways(payments: &[Payment]) -> Result<Vec<Way>, Owed> {
    let members: Vec<Member> = payments.iter().map(|payment| Member {
        retired: payment.retired, claimed: payment.claimed.is_some(), disposed: payment.disposed.is_some(), staged: payment.staged,
    }).collect();
    window::discharge(&members).map_err(|(index, debt)| {
        let Some(payment) = payments.get(index) else { return Owed::Unread };
        let database = payment.database;
        match debt {
            Debt::Disposal => Owed::Disposal { database },
            Debt::StagingHeld => Owed::StagingHeld { database },
            Debt::Rewrite => Owed::Rewrite { database },
        }
    })
}

fn paid_receipt(erase: u64, window: &EraseEvidence, payments: &[Payment]) -> Result<FamilyReceipt, Owed> {
    let ways = payment_ways(payments)?;
    let mut receipt = FamilyReceipt { positions: BTreeSet::from([erase]), ..FamilyReceipt::default() };
    // Every pass of the erase's own counts, claimed or not; a later pass counts once it discharged a database of the window.
    receipt.passes = window.swept_by_pass.keys().map(|pass| (erase, *pass)).collect();
    for (payment, way) in payments.iter().zip(ways) {
        let discharge = match way { Way::Claimed => payment.claimed, Way::Disposed => payment.disposed }.ok_or(Owed::Unread)?;
        receipt.positions.insert(discharge.at());
        if let Discharge::Rewritten { at, pass } | Discharge::Clear { at, pass } = discharge {
            receipt.passes.insert((at, pass));
        }
        receipt.discharged.insert(payment.database, discharge);
    }
    Ok(receipt)
}

fn settled_work(receipt: &FamilyReceipt, positions: &BTreeMap<u64, Position<'_>>) -> Result<RewriteWork, Owed> {
    let mut keys: Vec<(u64, bool)> = Vec::with_capacity(receipt.positions.len());
    for at in &receipt.positions {
        keys.push((*at, positions.get(at).ok_or(Owed::Unread)?.evidence.recovery_settled()));
    }
    window::shredded(&keys).map_err(|position| Owed::Shredding { position })?;
    let mut work = RewriteWork::default();
    for (at, pass) in &receipt.passes {
        let evidence = positions.get(at).ok_or(Owed::Unread)?.evidence;
        if let Some(swept) = evidence.swept_by_pass.get(pass) { work = work.add(*swept); }
    }
    Ok(work)
}

/// The discharge of `database` by a completed claim recorded at `at`: one whose pass recorded its work and found the database's
/// staging free of the erase's units, naming it holding or clear.
pub(crate) fn completed_claim(at: u64, evidence: &EraseEvidence, database: &[u8; 16]) -> Option<Discharge> {
    let rewritten = completed_pass(evidence, database, &evidence.rewrite_claims);
    rewritten.map(|pass| Discharge::Rewritten { at, pass }).or_else(|| {
        completed_pass(evidence, database, &evidence.rewrite_clear).map(|pass| Discharge::Clear { at, pass })
    })
}

fn completed_pass(
    evidence: &EraseEvidence, database: &[u8; 16], passes: &BTreeMap<[u8; 16], BTreeSet<[u8; 16]>>,
) -> Option<[u8; 16]> {
    passes.iter().find_map(|(pass, members)| {
        window::member_claim(
            members.contains(database), evidence.swept_by_pass.get(pass).map(|work| work.lost),
            evidence.rewrite_staged.get(pass).is_some_and(|staged| staged.contains(database)),
        ).then_some(*pass)
    })
}

#[cfg(test)]
mod tests {
    use rtdb_keys::names::{KeyringId, LineageId};

    use super::*;

    const ISSUER: [u8; 16] = [1; 16];
    const MEMBER: [u8; 16] = [2; 16];
    const RETIRED: [u8; 16] = [3; 16];

    fn work(patched: u64) -> RewriteWork { RewriteWork { patched, ..RewriteWork::default() } }

    /// The records of a pass `pass` that claimed `owners` holding and `clear` clear, and completed with `patched` files.
    fn claimed(evidence: &mut EraseEvidence, pass: u8, owners: &[[u8; 16]], clear: &[[u8; 16]], patched: Option<u64>) {
        evidence.rewrite_claims.insert([pass; 16], owners.iter().copied().collect());
        if !clear.is_empty() { evidence.rewrite_clear.insert([pass; 16], clear.iter().copied().collect()); }
        if let Some(patched) = patched { evidence.swept_by_pass.insert([pass; 16], work(patched)); }
    }

    fn shredded_in(evidence: &mut EraseEvidence, both: bool) {
        evidence.keyrings.insert(KeyringId { lineage: LineageId([9; 16]), keyring: [9; 16] });
        if both { evidence.recovery_in_step.insert(evidence.keyrings_digest(), 100); }
    }

    fn at<'a>(units: &'a BTreeSet<[u8; 32]>, evidence: &'a EraseEvidence) -> Position<'a> { Position { units, evidence } }

    #[test]
    fn a_receipt_settles_over_two_members_and_a_retired_owner_from_durable_records_alone() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[ISSUER, MEMBER], &[], Some(4));
        evidence.rewrite_retired.insert(RETIRED);
        shredded_in(&mut evidence, true);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Disposal { database: RETIRED }), "the retired owner's disposal is owed");

        evidence.disposed.insert(RETIRED, 33);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.positions, BTreeSet::from([10]));
        assert_eq!(receipt.discharged, BTreeMap::from([
            (ISSUER, Discharge::Rewritten { at: 10, pass: [5; 16] }),
            (MEMBER, Discharge::Rewritten { at: 10, pass: [5; 16] }),
            (RETIRED, Discharge::Disposed { at: 10, end: 33 }),
        ]));
        assert_eq!(receipt.work, work(4));
    }

    #[test]
    fn partial_work_counts_but_cannot_discharge_its_own_or_an_earlier_claim() {
        let units = BTreeSet::from([[7; 32]]);
        let mut first = EraseEvidence::default();
        claimed(&mut first, 5, &[MEMBER], &[], None);
        let mut later = EraseEvidence::default();
        claimed(&mut later, 6, &[MEMBER], &[], Some(2));
        later.swept_by_pass.get_mut(&[6; 16]).unwrap().lost = true;
        let positions = BTreeMap::from([(10, at(&units, &first)), (12, at(&units, &later))]);
        assert_eq!(later.unfinished_rewrites(), BTreeSet::from([[6; 16]]));
        for position in [10, 12] {
            assert_eq!(settle(position, &positions), Err(Owed::Rewrite { database: MEMBER }));
        }
        claimed(&mut later, 7, &[MEMBER], &[], Some(3));
        let positions = BTreeMap::from([(10, at(&units, &first)), (12, at(&units, &later))]);
        assert_eq!(settle(10, &positions).unwrap().work, work(3));
        assert_eq!(settle(12, &positions).unwrap().work.patched, 5);
    }

    #[test]
    fn one_rewrite_discharges_two_erases_and_counts_once_in_each() {
        let (first_units, second_units) = (BTreeSet::from([[7; 32]]), BTreeSet::from([[7; 32], [8; 32]]));
        let mut first = EraseEvidence::default();
        claimed(&mut first, 5, &[MEMBER], &[], None);
        let mut second = EraseEvidence::default();
        claimed(&mut second, 6, &[MEMBER], &[], Some(3));
        claimed(&mut second, 7, &[MEMBER], &[], Some(2));
        let positions = BTreeMap::from([(10, at(&first_units, &first)), (12, at(&second_units, &second))]);

        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.positions, BTreeSet::from([10, 12]), "the receipt names the later position it settled from");
        assert_eq!(receipt.discharged[&MEMBER], Discharge::Rewritten { at: 12, pass: [6; 16] });
        assert_eq!(receipt.passes, BTreeSet::from([(12, [6; 16])]), "only the pass that discharged it is attributed");
        assert_eq!(receipt.work, work(3));
        let second_receipt = settle(12, &positions).unwrap();
        assert_eq!(second_receipt.passes, BTreeSet::from([(12, [6; 16]), (12, [7; 16])]), "each pass counts once in its own erase");
        assert_eq!(second_receipt.work, work(5));

        let narrower = BTreeSet::from([[8; 32]]);
        let positions = BTreeMap::from([(10, at(&first_units, &first)), (12, at(&narrower, &second))]);
        assert_eq!(settle(10, &positions), Err(Owed::Rewrite { database: MEMBER }), "a later erase that leaves a unit open discharges nothing");
        let positions = BTreeMap::from([(8, at(&second_units, &second)), (10, at(&first_units, &first))]);
        assert_eq!(settle(10, &positions), Err(Owed::Rewrite { database: MEMBER }), "an earlier rewrite discharges nothing");
    }

    #[test]
    fn a_later_claim_cannot_discharge_an_erase_that_named_no_units() {
        let mut own = EraseEvidence::default();
        claimed(&mut own, 5, &[MEMBER], &[], None);
        let mut later = EraseEvidence::default();
        claimed(&mut later, 6, &[MEMBER], &[], Some(1));
        let none = BTreeSet::new();
        let other = BTreeSet::from([[7; 32]]);
        let positions = BTreeMap::from([(10, at(&none, &own)), (11, at(&other, &later))]);
        assert_eq!(settle(10, &positions), Err(Owed::Rewrite { database: MEMBER }));
    }

    #[test]
    fn a_missing_rewrite_blocks_settlement() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[ISSUER, MEMBER], &[], None);
        claimed(&mut evidence, 6, &[ISSUER], &[], Some(1));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Rewrite { database: MEMBER }), "the claim naming the member never completed");

        claimed(&mut evidence, 8, &[], &[MEMBER], None);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Rewrite { database: MEMBER }), "an unfinished pass's clear verdict discharges nothing");
        claimed(&mut evidence, 8, &[], &[MEMBER], Some(0));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions).unwrap().discharged[&MEMBER], Discharge::Clear { at: 10, pass: [8; 16] });
    }

    #[test]
    fn a_staged_part_carrying_the_erase_blocks_settlement_until_it_is_discarded_and_its_keys_retired() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[MEMBER], &[], Some(1));
        evidence.rewrite_staged.insert([5; 16], BTreeSet::from([MEMBER]));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::StagingHeld { database: MEMBER }), "the part is still staged, or its key custody held");

        claimed(&mut evidence, 6, &[], &[MEMBER], Some(0));
        evidence.rewrite_staged.insert([6; 16], BTreeSet::from([MEMBER]));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::StagingHeld { database: MEMBER }), "discarded, but its keys not yet retired in both regions");

        claimed(&mut evidence, 7, &[], &[MEMBER], Some(0));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions).unwrap().discharged[&MEMBER], Discharge::Clear { at: 10, pass: [7; 16] },
            "a later pass found the part discarded and its keys retired");
    }

    /// No claim names a lost predecessor. The receipt therefore settles past what it stages, and says nothing of it: the pass
    /// that found the staging refuses, and the purge also waits for the review of the predecessor's images.
    #[test]
    fn a_receipt_does_not_speak_for_a_lost_predecessor_that_still_stages_the_erase() {
        const LOST: [u8; 16] = [4; 16];
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[ISSUER], &[], Some(1));
        evidence.rewrite_staged.insert([5; 16], BTreeSet::from([LOST]));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.discharged.keys().copied().collect::<Vec<_>>(), [ISSUER]);
    }

    #[test]
    fn a_disposed_database_counts_as_settled() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[MEMBER], &[], None);
        evidence.disposed.insert(MEMBER, 21);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.discharged[&MEMBER], Discharge::Disposed { at: 10, end: 21 }, "its files are gone with it");
        assert_eq!(receipt.work, RewriteWork::default());
    }

    #[test]
    fn a_later_disposal_owes_its_own_regional_settlement_without_charging_a_rewrite() {
        let units = BTreeSet::from([[7; 32]]);
        for retired in [false, true] {
            let mut first = EraseEvidence::default();
            if retired { first.rewrite_retired.insert(MEMBER); } else { claimed(&mut first, 1, &[MEMBER], &[], None); }
            let mut later = EraseEvidence::default();
            later.disposed.insert(RETIRED, 33);
            let positions = BTreeMap::from([(10, at(&units, &first)), (12, at(&units, &later))]);
            assert!(settle(10, &positions).is_err());
            later.disposed.insert(MEMBER, 33);
            shredded_in(&mut later, false);
            let positions = BTreeMap::from([(10, at(&units, &first)), (12, at(&units, &later))]);
            assert_eq!(settle(10, &positions), Err(Owed::Shredding { position: 12 }));
            shredded_in(&mut later, true);
            let positions = BTreeMap::from([(10, at(&units, &first)), (12, at(&units, &later))]);
            let receipt = settle(10, &positions).unwrap();
            assert_eq!(receipt.positions, BTreeSet::from([10, 12]));
            assert_eq!(receipt.discharged[&MEMBER], Discharge::Disposed { at: 12, end: 33 });
            assert!(receipt.passes.is_empty());
        }
    }

    #[test]
    fn shredding_in_one_region_only_blocks_settlement() {
        let units = BTreeSet::from([[7; 32]]);
        let mut first = EraseEvidence::default();
        claimed(&mut first, 5, &[MEMBER], &[], Some(1));
        shredded_in(&mut first, false);
        let positions = BTreeMap::from([(10, at(&units, &first))]);
        assert_eq!(settle(10, &positions), Err(Owed::Shredding { position: 10 }), "the recovery region still holds the key");

        let mut own = EraseEvidence::default();
        claimed(&mut own, 4, &[MEMBER], &[], None);
        shredded_in(&mut own, true);
        let positions = BTreeMap::from([(10, at(&units, &own)), (12, at(&units, &first))]);
        assert_eq!(settle(10, &positions), Err(Owed::Shredding { position: 12 }), "the discharging rewrite's keys are owed too");
    }

    #[test]
    fn an_erase_whose_window_is_its_issuer_alone_settles_on_its_own_work_and_shredding() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        evidence.swept_by_pass.insert([5; 16], work(2));
        shredded_in(&mut evidence, true);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert!(receipt.discharged.is_empty());
        assert_eq!(receipt.work, work(2));
        assert_eq!(settle(11, &positions), Err(Owed::Unread));
    }
}
