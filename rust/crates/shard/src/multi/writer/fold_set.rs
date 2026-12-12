//! The fold-set check at append and its cascade (SHARD-v2 §5.1 K9, K10, X19, R56).
//!
//! A shard writer decides a batch under a fold set: the family mask its fence read before the grant (the database's own
//! ledger through its masking mark and, for a forked chain, every lineage ledger: the decision's `LedgerMark`), and the
//! closures its copies folded below the grant. Between the decision and the append an erase by unit may close a unit the
//! batch writes: an erase this shard took no part in, whose entry home's ledger writer published meanwhile (a non-participant,
//! learned from the grant's mark), or an erase the family root issued (a fork member, learned from a lineage mark read after
//! the grant arrived). Without a check, a row of the unit would land after the erase's acknowledgement (review break N2).
//!
//! - **K9.** At the append the shard takes the fold set there: the closures its copies folded through the append position,
//!   and the committed family mask read once more where it may have moved, which is where the grant's mark names an entry
//!   of the database's own ledger past the one the decision read, where home does not know its mark, or where the chain is
//!   forked (one batched read per append round). A request writing a unit that fold set closes is refused
//!   [`UNIT_ERASED_SINCE_DECISION`], retryably: its retry decides under the closure and is refused `Erased`. A decision
//!   refuses every unit closed in its own fold set, so a unit the append's fold set closes was closed in between.
//! - **K10.** The refusal cascades through the speculative suffix decided over it: the pipeline drops every decision from
//!   the refused one's version on, which bumps the speculative generation, so no speculative read captured over them is
//!   released; their versions are released, and those requests are decided again. A shard writer streams no `Decided`
//!   frame (the adapter's speculative basis is refused at N > 1), so none is ever confirmed for a withdrawn decision. A
//!   cross-shard transaction decided over a withdrawn write appends its `Refuse` and runs again.
//!
//! The units a decision writes are those of its puts' `_units` cells, the registrations it attaches (K3), and the staged parts
//! a Publish installs (R37). Nothing here runs at N = 1, where no shard writer runs, nor in a database never placed, which is not scoped
//! to the scoped erase, whose erases by unit are gating globals every shard folds before it decides above them (A13).

use std::sync::Arc;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_fold_persisted::{errors::UNIT_ERASED_SINCE_DECISION, history::{AnchorChange, DbHead}};
use rtdb_format::log_record::shard::Share;
use rtdb_tx::transact::{Effect, GuardedWrite, Receipt, ResolvedTransact, TransactionRecord};
use rtdb_typed::submit::{Evidence, Mutation};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, unit_digest::UnitDigest};

use super::{Planned, ShardFrame, ShardWriter};

/// The fold set at an append (K9): the committed family mask as the append reads it, and the closures this shard's copies
/// folded through it.
pub(crate) struct AppendFolds {
    committed: Arc<LineageErasures>,
    copies: Arc<DbHead>,
}

impl AppendFolds {
    /// The fold set of an append whose committed mask is `committed` and whose shard's durable fold metadata is `copies`.
    pub(crate) fn new(committed: Arc<LineageErasures>, copies: Arc<DbHead>) -> Self { Self { committed, copies } }

    /// Whether this fold set closes `unit`.
    pub(crate) fn closes(&self, unit: &[u8; 32]) -> bool {
        self.committed.closes(unit) || self.copies.shard_placement().is_unit_erased(unit)
    }

    /// The first unit `tx` writes that this fold set closes.
    pub(crate) fn closed_in(&self, tx: &ResolvedTransact) -> Option<[u8; 32]> {
        written_units(tx).find(|unit| self.closes(unit))
    }

    /// [`Self::closed_in`] for a decided entry: one that holds no transaction writes no unit.
    pub(crate) fn closed_in_entry(&self, entry: &rtdb_history::Entry) -> Result<Option<[u8; 32]>> {
        let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(entry)? else { return Ok(None) };
        Ok(self.closed_in(&tx))
    }

    /// The first unit a cross-shard transaction writes that this fold set closes: in any participant's share, or in a staged
    /// part `request`'s Publish installs at an owner (R37).
    pub(crate) fn closed_in_xact(&self, shares: &[Share], request: Option<&GuardedWrite>) -> Result<Option<[u8; 32]>> {
        for share in shares {
            let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share.as_ref())?;
            if let Some(unit) = self.closed_in(&tx) {
                return Ok(Some(unit));
            }
        }
        Ok(request.and_then(GuardedWrite::owner_settlements).into_iter().flat_map(|settlements| settlements.values())
            .flat_map(|settlement| settlement.units.iter().map(|unit| unit.0)).find(|unit| self.closes(unit)))
    }
}

/// The units `tx` lands: each put's stored attachments, the units it registers at an anchor and the units it marks at a
/// place (K3), by digest.
pub(crate) fn written_units(tx: &ResolvedTransact) -> impl Iterator<Item = [u8; 32]> + '_ {
    tx.effects().iter().flat_map(|effect| match effect {
        Effect::Put { cells, .. } => rtdb_tx::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()
            .map(|unit| UnitDigest::of(&unit).0).collect::<Vec<_>>(),
        Effect::Marker { unit, .. } => vec![*unit],
        Effect::Anchor { unit, change: AnchorChange::Register { .. } } => vec![unit.digest().0],
        _ => Vec::new(),
    })
}

pub(super) fn is_binding_proposal(request: &GuardedWrite, receipt: &Receipt, digest: &[u8; 32]) -> bool {
    let Some(Evidence::Applied { branch, .. }) = receipt.adapter.as_ref() else { return false; };
    let Some(ops) = request.adapter_submit().and_then(|(_, submit)| submit.selected_ops(*branch)) else { return false; };
    ops.iter().filter_map(|op| match op {
        Mutation::PutBound { bindings, .. } => Some(bindings),
        _ => None,
    }).flatten().any(|binding| binding.intent.unit().anchor().digest().0 == *digest)
}

fn entry_closes_binding(frame: &ShardFrame, digest: &[u8; 32]) -> Result<bool> {
    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&frame.sections)? else { return Ok(false); };
    let request = tx.canonical_request().map(|request| request.decode()).transpose()?;
    Ok(request.is_some_and(|request| is_binding_proposal(&request, tx.receipt(), digest)))
}

/// K9's refusal of a request that writes `unit`, closed between its decision and its append.
pub(super) fn erased_since_decision(unit: &[u8; 32]) -> Anomaly {
    let digest: String = unit.iter().map(|byte| format!("{byte:02x}")).collect();
    Anomaly::from_code(UNIT_ERASED_SINCE_DECISION,
        format!("The unit of digest {digest} the write lands was erased between its decision and its append"))
}

/// K10's answer to a request decided over a request K9 refused: it is decided again, and answered this only where it could
/// not be decided again.
pub(super) fn decided_over_refused() -> Anomaly {
    Anomaly::from_code(UNIT_ERASED_SINCE_DECISION, "The write was decided over a write refused at its append because a unit it lands was erased")
}

impl ShardWriter {
    /// The fold set at this append round (K9), against `decided`, the family mask the round's decisions read, and `granted`,
    /// the grant's mark: `None` in a database that does not scope its erases, which checks nothing. The committed mask is
    /// read again, once, where the grant's mark names an own entry past the one `decided` read, where home does not know
    /// its mark, or where the chain is forked; otherwise it is `decided`.
    pub(super) async fn folds_at_append(&mut self, decided: &Arc<LineageErasures>, granted: Option<Version>) -> Result<Option<AppendFolds>> {
        let copies = Arc::clone(&self.pipeline.durable().head().meta);
        if !copies.shard_placement().scopes_erasure() {
            return Ok(None);
        }
        let read = decided.own_read_through_entry().unwrap_or(0);
        let moved = granted.is_none_or(|marked| marked.0 > read);
        let committed = if moved || self.family.forked() {
            let ancestors = copies.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
            self.family.fence(ancestors).await?.for_write()
        } else {
            Arc::clone(decided)
        };
        Ok(Some(AppendFolds::new(committed, copies)))
    }

    /// K9 and K10 over the frames of one append round, in version order: the first whose transaction writes a unit `folds`
    /// closes is refused, and it and every frame decided above it are withdrawn from the pipeline (the generation moves) and
    /// their versions released; the requests above it are marked to run again ([`Self::rerun_cascaded`]). `planned` holds
    /// the round's answers by request. Answers the frames left to append, the versions released, and whether any was
    /// withdrawn.
    pub(super) fn cascade(
        &mut self, folds: &AppendFolds, frames: Vec<ShardFrame>, mut released: Vec<Version>, planned: &mut [Option<Planned>],
    ) -> Result<(Vec<ShardFrame>, Vec<Version>, bool)> {
        let mut refused = None;
        for frame in &frames {
            if let Some(unit) = folds.closed_in_entry(&frame.sections)? {
                refused = Some((frame.version, unit, entry_closes_binding(frame, &unit)?));
                break;
            }
        }
        let Some((at, unit, binding)) = refused else { return Ok((frames, released, false)) };
        self.pipeline.withdraw_from(at.0);
        let (kept, withdrawn): (Vec<ShardFrame>, Vec<ShardFrame>) = frames.into_iter().partition(|frame| frame.version < at);
        released.extend(withdrawn.iter().map(|frame| frame.version));
        for (index, slot) in planned.iter_mut().enumerate() {
            let Some(Planned::Frame { version, .. }) = slot else { continue };
            if *version < at {
                continue;
            }
            let answer = if *version == at {
                if binding { rtdb_tx::errors::binding_closure(&unit) } else { erased_since_decision(&unit) }
            } else {
                self.cascaded.insert(index);
                decided_over_refused()
            };
            *slot = Some(Planned::Reply(Err(answer)));
        }
        Ok((kept, released, true))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::{
        erase::binding::{BindingIntent, BindingRef, BoundUnit},
        model::TableName,
        submit::{Alternative, AssertionGroup, Branch, Condition, Guard, Head, PutRow, Submit},
    };
    use rtdb_value::{coord::{Cut, DatabaseId, LogCut, LogId}, timestamp::Timestamp};

    #[test]
    fn binding_partb_append_closure_uses_only_the_applied_arm() {
        let unit = BoundUnit::new(1, [1; 16]);
        let row = PutRow {
            id: b"carrier".to_vec(), place: b"place".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        };
        let table = TableName::new("app", "carrier").unwrap();
        let mut literal = row.clone();
        literal.units.insert(unit.bytes());
        let condition = Condition::Guards(AssertionGroup::new(vec![Guard::Absent {
            predicate: rtdb_typed::filter::Predicate {
                table: table.clone(), places: [row.place.clone()].into(), families: Default::default(),
                valid: rtdb_typed::filter::ValidSelect::All, filter: None,
            },
        }]).unwrap());
        let log = LogId::of(DatabaseId([4; 16]));
        let request = GuardedWrite::adapter([5; 32], Submit {
            database_id: log.bytes(), retry_key: vec![6; 16], guards: vec![], within: None,
            ops: vec![Mutation::PutBound {
                table: table.clone(), row, bindings: vec![BindingRef {
                    place: b"binding".to_vec(), subject: [7; 32], intent: BindingIntent::Propose(unit),
                }],
            }],
            alternative: Some(Alternative { condition, on_false: vec![Mutation::Put { table, row: literal }] }),
        });
        let mut receipt = Receipt {
            key: request.key.clone(), basis: Cut::new([4; 16], 1), system_time: Timestamp(10),
            outcome: rtdb_tx::transaction_api::settlement::Outcome::Then, replayed: false,
            erasure: None, adapter: None, reservation_guard: None, xact_opening: None, cancelled_deadlines: vec![], not_after: None,
        };
        let evidence = |branch| Evidence::Applied {
            head: Head { cut: LogCut { log, through: Version(1) }, time: Some(Timestamp(10)) },
            branch, batch_digest: [8; 32], adds: vec![], condition_adds: vec![], row_deadlines: vec![], cancelled: vec![],
            erasures: vec![], fit_denials: vec![], fences: vec![], escrow: None,
        };
        let digest = unit.anchor().digest().0;
        receipt.adapter = Some(evidence(Branch::Primary));
        assert!(is_binding_proposal(&request, &receipt, &digest));
        receipt.adapter = Some(evidence(Branch::Alternative));
        assert!(!is_binding_proposal(&request, &receipt, &digest));
    }
}
