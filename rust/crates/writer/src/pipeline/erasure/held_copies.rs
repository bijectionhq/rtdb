//! Writes the held copies that one record does not carry ahead of their erase, and removes those that no erase kept
//! (`spec/erasure.allium` `HeldCopiesGoAhead`, `UnfinishedCopiesAreRemoved`).
//!
//! The erase stays one decision: its record judges the guards of the request, closes the units and names how many copies stand.
//! Until that record, nothing is erased and no reader is shown a copy. A writer that finds copies without that record in its
//! log removes them before it decides or serves anything. It needs no memory of the writer that stopped.

use std::collections::BTreeSet;

use rtdb_tx::{request::{HeldCopies, HeldCopiesWork}, transact::{GuardedWrite, HeldCopiesAhead}};
use rtdb_typed::{
    erase::{binding::is_system_table, parts::ERASE_PART_BYTES}, judge::held_copy, model::{Row, Value},
    submit::{Branch, EraseUnits, FamilyHoldVersion, Mutation},
};
use rtdb_domain::typed_tables::HELD_IMAGE;
use rtdb_value::{error::{Anomaly, Result}, key_id::{KeyId, held_preparation, is_held_unit}};
use sha2::{Digest as _, Sha256};

use super::{ErasureWork, erasure_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_copies_step;

/// About how many bytes of copies one record takes. An image compresses little, so this leaves the other half of a record to what
/// it carries beside them. An erase with more copies than this writes them ahead of it.
const COPIES_BYTES: u64 = ERASE_PART_BYTES / 2;

/// The copies that a held erase makes, one for each version it captured and each of its operations that reaches it.
struct Copies<'a> {
    erases: Vec<&'a EraseUnits>,
    closing: BTreeSet<Vec<u8>>,
    /// The unit that marks every copy of this preparation.
    mark: Vec<u8>,
}

impl<'a> Copies<'a> {
    /// The copies of the one arm that `request` has, `None` where it holds nothing, has a second arm or guards a read of the
    /// held copies. Which arm is applied is known at the decision alone, and copies ahead of the erase would fail such a
    /// guard. So these batches carry their copies themselves.
    fn of(request: &'a GuardedWrite, mark: Vec<u8>) -> Option<Self> {
        let (_, submit) = request.adapter_submit()?;
        if !erasure_step::may_prepare_copies(
            request.validates_only(), request.guards_held_copies(), submit.selected_ops(Branch::Alternative).is_some(),
        ) { return None; }
        let erases: Vec<_> = submit.selected_ops(Branch::Primary)?.iter()
            .filter_map(|op| match op { Mutation::Erase(erase) => Some(erase), _ => None }).collect();
        let closing = erases.iter().flat_map(|erase| erase.units.iter().cloned()).collect();
        Some(Self { erases: erases.into_iter().filter(|erase| erase.hold.is_some()).collect(), closing, mark })
    }

    /// The copies of `version`, one for each hold of the batch that covers it. None where the batch takes the version from every hold, which its own judgement counts as a loss.
    fn of_version(&self, version: &FamilyHoldVersion) -> Vec<Row> {
        let source = &version.source;
        let Some(image) = source.row.as_ref().filter(|_| !is_system_table(&source.table)) else { return Vec::new() };
        let copies = self.erases.iter().filter(|erase| !erase.units.is_disjoint(&source.units)).filter_map(|erase| erase.hold.as_ref())
            .filter(|hold| hold.covers(&source.table, image)).map(|hold| {
                let mut copy = held_copy(hold, source, image, &self.closing, Some(version.database));
                copy.units.insert(self.mark.clone());
                copy
            }).collect::<Vec<_>>();
        if copies.iter().any(|copy| self.takes_back(copy)) { Vec::new() } else { copies }
    }

    /// Whether the batch takes `copy` from its hold again.
    fn takes_back(&self, copy: &Row) -> bool {
        copy.units.iter().any(|unit| held_copies_step::takes_back(is_held_unit(unit), self.closing.contains(unit)))
    }
}

/// About how many bytes of a record one copy takes: its image, its units with their index entries, and its key's other entries.
fn copy_bytes(copy: &Row) -> u64 {
    let image = match copy.columns.get(HELD_IMAGE) { Some(Value::Binary(image)) => image.len(), _ => 0 };
    let units = copy.units.iter().map(|unit| held_copies_step::unit_bytes(unit.len() as u64)).fold(0, held_copies_step::sum_bytes);
    held_copies_step::copy_bytes(image as u64, units)
}

fn all_bytes(copies: &[Row]) -> u64 { copies.iter().map(copy_bytes).fold(0, held_copies_step::sum_bytes) }

/// The most that the removal of `copy` adds to the ledger ([`rtdb_tx::transact::ResolvedTransact::ledger_subjects`]): its row
/// with its one version, and the posting of each of its units. The entry of a removal costs less than its versions are counted.
fn copy_removal_subjects(copy: &Row) -> usize { held_copies_step::removal_subjects(copy.units.len()) }

/// The copies that a held erase writes ahead of it, before the first of them is written.
pub(in crate::pipeline) struct HeldCopiesPlan {
    /// The unit that marks each of them.
    mark: Vec<u8>,
    /// Of each captured version, in order, whether its copies are among them.
    copied: Vec<bool>,
    removal_subjects: usize,
}

impl HeldCopiesPlan {
    pub(in crate::pipeline) fn copied(&self) -> &[bool] { &self.copied }

    /// The most that taking all of them away again adds to the ledger.
    pub(in crate::pipeline) fn removal_subjects(&self) -> usize { self.removal_subjects }
}

impl ErasureWork<'_> {
    /// The unit that marks the copies of one attempt to erase, by its request, the writer and the head that it judged.
    fn preparation_mark(&self, request: &GuardedWrite) -> Result<Vec<u8>> {
        let member = *self.database.options.database.as_bytes();
        let preparation: [u8; 32] = Sha256::new_with_prefix(b"rtdb/held-preparation/v1\0").chain_update(member)
            .chain_update(request.logical_sha256()?).chain_update(self.database.authority()?.epoch.0.to_be_bytes())
            .chain_update(self.database.durable_transactions()?.head().cut().basis.position().to_be_bytes()).finalize().into();
        Ok(held_preparation(&preparation))
    }

    /// The copies that `request` writes ahead of it, `None` where its own record carries them. Nothing is written yet.
    pub(in crate::pipeline) fn held_copies_plan(&self, request: &GuardedWrite) -> Result<Option<HeldCopiesPlan>> {
        let Some(versions) = request.hold_family() else { return Ok(None) };
        let mark = self.preparation_mark(request)?;
        let Some(copies) = Copies::of(request, mark.clone()) else { return Ok(None) };
        // The entry of the last removal, which can name one copy alone.
        let (mut bytes, mut removal_subjects) = (0u64, 1usize);
        let mut seen = BTreeSet::new();
        let mut copied = Vec::with_capacity(versions.len());
        for version in versions {
            let made = copies.of_version(version);
            copied.push(!made.is_empty());
            for copy in made {
                bytes = held_copies_step::sum_bytes(bytes, copy_bytes(&copy));
                removal_subjects = held_copies_step::with_subjects(removal_subjects, seen.insert(copy.key()), copy_removal_subjects(&copy));
            }
        }
        Ok(erasure_step::copies_need_parts(bytes, COPIES_BYTES).then_some(HeldCopiesPlan { mark, copied, removal_subjects }))
    }

    /// Writes the copies of `plan` ahead of `request` and answers the request that closes them.
    ///
    /// The versions were captured before the first copy, under the family's fence, so no copy is made from a read that a
    /// later record could change. Every attempt writes a preparation of its own. The caller judged the erase and asked for
    /// its room first.
    pub(in crate::pipeline) async fn write_held_copies(&mut self, request: GuardedWrite, plan: HeldCopiesPlan) -> Result<GuardedWrite> {
        let HeldCopiesPlan { mark, copied, .. } = plan;
        let unit = KeyId::of(&mark).0;
        let Some(versions) = request.hold_family() else { return Ok(request) };
        let Some(copies) = Copies::of(&request, mark) else { return Ok(request) };

        let custody_edep = request.custody_edep();
        let (mut seen, mut part) = (BTreeSet::new(), 0);
        let (mut waiting, mut waiting_bytes) = (Vec::new(), 0);
        for (index, version) in versions.iter().enumerate() {
            let last = held_copies_step::is_last(index, versions.len());
            let mut made = copies.of_version(version);
            made.retain(|copy| seen.insert(copy.key()));
            waiting_bytes = held_copies_step::sum_bytes(waiting_bytes, all_bytes(&made));
            waiting.append(&mut made);
            while erasure_step::write_copy_part(!waiting.is_empty(), last, waiting_bytes, COPIES_BYTES) {
                let work = HeldCopiesWork::Write { copies: std::mem::take(&mut waiting), custody_edep };
                // The decision alone answers the caller why, and the copies so far go before it.
                let Some(left) = self.write_one_part(unit, part, work).await? else { return Ok(request) };
                waiting = left;
                waiting_bytes = all_bytes(&waiting);
                part = held_copies_step::next_part(part);
            }
        }
        Ok(request.with_held_copies(HeldCopiesAhead::Written(unit), &copied))
    }

    /// Writes one record of copies and answers those that it left over. `None` where another erase closed the hold, or a unit
    /// that a copy keeps.
    async fn write_one_part(&mut self, unit: [u8; 32], part: u64, work: HeldCopiesWork) -> Result<Option<Vec<Row>>> {
        let member = *self.database.options.database.as_bytes();
        match Box::pin(self.database.writes().apply_held_copies(HeldCopies { member, unit, part, work })).await {
            Ok((_, left)) => Ok(Some(left)),
            Err(refused) if refused.erased_unit().is_some() => Ok(None),
            Err(refused) => Err(refused),
        }
    }

    /// Removes the held copies whose closing record is not in this database's log. Each record names some of them, with its ledger
    /// entry and its mark before the next. The head counts these records, so a writer that opens after a crash goes on after the
    /// last one, and no write, flush or job result is decided before the last copy is gone.
    ///
    /// The register that says so is folded from the log and stored in the root with it. A log that cannot be read opens no head
    /// and no writer, so nothing is removed for want of an answer.
    pub(in crate::pipeline) async fn remove_unfinished_copies(&mut self) -> Result<()> {
        if self.database.seat.phase.writer().is_none() || self.database.durable_transactions()?.head().meta.open_held_copies().is_none() {
            return Ok(());
        }
        let removed = self.remove_open_copies().await;
        if let Err(error) = &removed {
            self.database.options.incidents.record(rtdb_observe::Incident::new(
                crate::incidents::ERASE_PARTS_STALLED_TOTAL, crate::errors::FAMILY_ERASE_UNRESOLVED.name,
                format!("Copies under a retention hold stand without the erase that makes them final, and their removal failed: {error}. No \
                    reader is shown them. The due held_copies of the database tries again, and so does its next write or open"),
            ).with_database(self.database.options.database.to_string()));
        }
        self.database.erasure().report_due().await;
        removed
    }

    async fn remove_open_copies(&mut self) -> Result<()> {
        self.finish_owed_erasure().await?;
        let member = *self.database.options.database.as_bytes();
        let mut next = None;
        while let Some(open) = self.database.durable_transactions()?.head().meta.open_held_copies() {
            let part = open.state.next_removal();
            if !erasure_step::resolution_part_matches(next, part) {
                return Err(Anomaly::from_code(rtdb_tx::errors::HELD_COPIES_UNFINISHED, "The head does not show the last record that removed held copies"));
            }
            let work = HeldCopiesWork::Remove { budget: ERASE_PART_BYTES };
            let (receipt, _) = Box::pin(self.database.writes().apply_held_copies(HeldCopies { member, unit: open.unit, part, work })).await?;
            self.database.retire_staged_payload_keys().await?;
            if receipt.erasure.is_some() {
                self.database.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await?;
                self.refresh_ledgers_now().await?;
            }
            next = Some(held_copies_step::next_part(part));
        }
        self.database.publish_exact_mirror();
        Ok(())
    }
}
