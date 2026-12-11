//! The purge receipt of an erase across its family window (SHARD-v2 R53), settled from durable records alone.
//!
//! Each purge pass of an erase reads the family window from durable state: every member's newest root (the issuer, its fork
//! family and the shard databases each root lists) and the complete owner inventory their placements name, current and
//! retired. Before its first rewrite it records the window in its rewrite claim: the databases whose live files may hold one of
//! the erase's units (each file's Bloom filter, then its exact unit set, fail-safe), those it found clear, and those that hold
//! no live root any more. Its work record names the same pass, which completes the claim. A disposal it judged settled past
//! its key leases is recorded too.
//!
//! The receipt reads only those progress records and the erase ledger's entries: never a wake due, never a peer's reply, and
//! never a member's own resolution of the erase. The erase at `e` settles iff
//!
//! - every database its claims name as holding or clear is named, holding or clear, by a completed claim attributed to `e` that
//!   found its staging free of `e`'s units (no staged part carrying one, no protected payload whose key custody is not retired
//!   in both regions), or its settled disposal is recorded;
//! - every database its claims name as retired has its settled disposal recorded;
//! - every keyring punctured at `e`, and at each later position whose rewrite discharged `e`, is shredded in both regions;
//! - every database a completed claim names holding among those that await a checkpoint (the placed owners of a window at
//!   N > 1) has a durable root that records the completion's purge frontier (R60 RE5(a)): until then the claim discharges
//!   nothing, since a loss of the owner would hand its successor a root from before the rewrite. A window of no placed
//!   database awaits none, as at N = 1.
//!
//! A claim is attributed to `e` when it is recorded at `e`'s own position, or at a later position of the same issuer whose
//! erase closes every unit `e` closes: that rewrite removes every version carrying them, so one rewrite discharges several
//! erases. The receipt prefers `e`'s own passes, names every position it settled from, and counts each pass's work once.

use std::collections::{BTreeMap, BTreeSet};

use crate::progress::{EraseEvidence, RewriteWork};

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
    Disposed { end: u64 },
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
    /// A completed claim rewrote `database`, a placed owner, and no durable root of it records the rewrite's purge frontier
    /// yet (R60 RE5(a)).
    Checkpoint { database: [u8; 16] },
    /// A keyring punctured at `position` is not yet shredded in the recovery region.
    Shredding { position: u64 },
}

/// A settled purge receipt of one erase.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FamilyReceipt {
    /// The erase positions it settled from: the erase's own, and each later one whose rewrite discharged it.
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
        .filter(|(at, later)| **at == erase || (!own.units.is_empty() && own.units.is_subset(later.units)))
        .map(|(at, later)| (*at, later.evidence))
        .collect();
    let window = own.evidence;
    let retired = &window.rewrite_retired;
    let named: BTreeSet<[u8; 16]> = window.rewrite_claims.values().chain(window.rewrite_clear.values()).flatten()
        .filter(|database| !retired.contains(*database)).copied().collect();
    let disposed = |database: &[u8; 16]| attributed.iter().find_map(|(_, evidence)| evidence.disposed.get(database).copied());

    let mut receipt = FamilyReceipt { positions: BTreeSet::from([erase]), ..FamilyReceipt::default() };
    for database in retired {
        let end = disposed(database).ok_or(Owed::Disposal { database: *database })?;
        receipt.discharged.insert(*database, Discharge::Disposed { end });
    }
    let mut rewrite_owed = None;
    for database in &named {
        let Some(discharge) = attributed.iter().find_map(|(at, evidence)| completed_claim(*at, evidence, database))
            .or_else(|| disposed(database).map(|end| Discharge::Disposed { end })) else {
            if attributed.iter().any(|(_, evidence)| evidence.rewrite_staged.values().any(|staged| staged.contains(database))) {
                return Err(Owed::StagingHeld { database: *database });
            }
            if attributed.iter().any(|(_, evidence)| awaits_checkpoint(evidence, database)) {
                return Err(Owed::Checkpoint { database: *database });
            }
            rewrite_owed.get_or_insert(*database);
            continue;
        };
        receipt.discharged.insert(*database, discharge);
    }
    if let Some(database) = rewrite_owed { return Err(Owed::Rewrite { database }); }

    // Every pass of the erase's own counts, claimed or not; a later pass counts once it discharged a database of the window.
    receipt.passes = window.swept_by_pass.keys().map(|pass| (erase, *pass)).collect();
    for discharge in receipt.discharged.values() {
        if let Discharge::Rewritten { at, pass } | Discharge::Clear { at, pass } = *discharge {
            receipt.positions.insert(at);
            receipt.passes.insert((at, pass));
        }
    }
    for at in &receipt.positions {
        if !positions[at].evidence.recovery_settled() { return Err(Owed::Shredding { position: *at }); }
    }
    receipt.work = receipt.passes.iter()
        .filter_map(|(at, pass)| positions[at].evidence.swept_by_pass.get(pass).copied())
        .fold(RewriteWork::default(), RewriteWork::add);
    Ok(receipt)
}

/// The discharge of `database` by a completed claim recorded at `at`: one whose pass recorded its work and found the database's
/// staging free of the erase's units (SHARD-v2 R53, R37), naming it holding, or clear. A claim that named it holding among the
/// databases that await a checkpoint discharges it only once a durable root of it records the rewrite (R60 RE5(a)).
fn completed_claim(at: u64, evidence: &EraseEvidence, database: &[u8; 16]) -> Option<Discharge> {
    let completed = |pass: &&[u8; 16]| evidence.swept_by_pass.contains_key(*pass)
        && evidence.rewrite_staged.get(*pass).is_none_or(|staged| !staged.contains(database));
    let rooted = |pass: &[u8; 16]| !evidence.awaits_checkpoint(pass, database) || evidence.checkpointed(pass, database);
    let rewritten = evidence.rewrite_claims.iter().filter(|(pass, _)| completed(pass) && rooted(*pass))
        .find(|(_, owners)| owners.contains(database)).map(|(pass, _)| Discharge::Rewritten { at, pass: *pass });
    rewritten.or_else(|| evidence.rewrite_clear.iter().filter(|(pass, _)| completed(pass))
        .find(|(_, clear)| clear.contains(database)).map(|(pass, _)| Discharge::Clear { at, pass: *pass }))
}

/// The placed owners whose rewrite the erase's own records still await a durable root of (R60 RE5(a)): each a completed claim
/// recorded at `at` rewrote among the databases that await a checkpoint, and that no completed claim there discharges. What
/// keeps the erase job's timer armed until a pass witnesses each owner's root.
pub fn awaiting_checkpoints(at: u64, evidence: &EraseEvidence) -> BTreeSet<[u8; 16]> {
    evidence.rewrite_claims.values().flatten().copied().collect::<BTreeSet<_>>().into_iter()
        .filter(|database| awaits_checkpoint(evidence, database) && completed_claim(at, evidence, database).is_none())
        .collect()
}

/// Whether a completed claim of `evidence` rewrote `database` and awaits a durable root of it that records the rewrite
/// (R60 RE5(a)).
fn awaits_checkpoint(evidence: &EraseEvidence, database: &[u8; 16]) -> bool {
    evidence.rewrite_claims.iter().any(|(pass, owners)| owners.contains(database) && evidence.swept_by_pass.contains_key(pass)
        && evidence.awaits_checkpoint(pass, database) && !evidence.checkpointed(pass, database))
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
        if both { evidence.recovery_in_step.insert(evidence.keyrings_digest()); }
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
            (RETIRED, Discharge::Disposed { end: 33 }),
        ]));
        assert_eq!(receipt.work, work(4));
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

    /// R60 RE5(a) (unrun): at N > 1 a completed claim that rewrote a placed owner discharges it only once a durable root of
    /// the owner records the rewrite's purge frontier; the owner's log alone is not enough, and a window of no placed database
    /// awaits nothing, as at N = 1.
    #[test]
    fn a_placed_owners_rewrite_discharges_it_only_once_a_durable_root_records_its_purge_frontier() {
        use rtdb_fold_persisted::ledger::erase_ledger::PurgeMark;
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[ISSUER, MEMBER], &[], Some(2));
        evidence.rewrite_checkpointed.insert([5; 16], BTreeSet::from([ISSUER, MEMBER]));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Checkpoint { database: ISSUER }), "no root records the rewrite yet");
        assert_eq!(awaiting_checkpoints(10, &evidence), BTreeSet::from([ISSUER, MEMBER]), "what keeps the erase job armed");

        let mark = |database| PurgeMark { database, pass: [5; 16], at: 40 };
        evidence.purge_logged.extend([mark(ISSUER), mark(MEMBER)]);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Checkpoint { database: ISSUER }), "a log no durable root covers discharges nothing");

        evidence.purge_checkpointed.insert(mark(ISSUER));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        assert_eq!(settle(10, &positions), Err(Owed::Checkpoint { database: MEMBER }), "each placed owner's own root counts");

        evidence.purge_checkpointed.insert(mark(MEMBER));
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.discharged[&MEMBER], Discharge::Rewritten { at: 10, pass: [5; 16] });
        assert_eq!(receipt.discharged[&ISSUER], Discharge::Rewritten { at: 10, pass: [5; 16] });
        assert!(awaiting_checkpoints(10, &evidence).is_empty());

        let mut unplaced = EraseEvidence::default();
        claimed(&mut unplaced, 5, &[ISSUER, MEMBER], &[], Some(2));
        let positions = BTreeMap::from([(10, at(&units, &unplaced))]);
        assert_eq!(settle(10, &positions).unwrap().discharged[&MEMBER], Discharge::Rewritten { at: 10, pass: [5; 16] },
            "a window of no placed database settles on the completed claim, as before");
    }

    #[test]
    fn a_disposed_database_counts_as_settled() {
        let units = BTreeSet::from([[7; 32]]);
        let mut evidence = EraseEvidence::default();
        claimed(&mut evidence, 5, &[MEMBER], &[], None);
        evidence.disposed.insert(MEMBER, 21);
        let positions = BTreeMap::from([(10, at(&units, &evidence))]);
        let receipt = settle(10, &positions).unwrap();
        assert_eq!(receipt.discharged[&MEMBER], Discharge::Disposed { end: 21 }, "its files are gone with it");
        assert_eq!(receipt.work, RewriteWork::default());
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
