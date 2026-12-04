use logkeeper_contract::{CheckpointEvidence, Head, SegmentRef};
use rtdb_db::{TerminalMode, TerminalReply, WriterSeal};
use rtdb_directory::Db;
use rtdb_directory::registers::terminal::{TerminalCut, TerminalDecision, TerminalRefusal};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place, SuccessorFork};
use crate::wire::TerminalAnswer;

use super::CellLifecycle;

impl CellLifecycle {
    /// `rtdb.adapter.v1.seal_terminal` (TERM-v1) on this node: the decision `decision` for the database `name` binds,
    /// kept on its terminal register and carried out on its head as `Ending::Terminal` with the decision's memo
    /// (`rtdb_db::seal_terminal`). With `replay`, nothing changes: the decision that stands, or none.
    ///
    /// Before it asks, the node parks the database if it writes it, as a pool move does, so the head it checks is exact,
    /// and checks what only RTDB knows, deciding nothing on a refusal:
    /// - that the parked head is the expected cut, position and recorded time, the time absent where no batch at or
    ///   below it assigned one (`HeadMoved` with the head and the time read there);
    /// - that the successor is a direct fork of the database at the expected cut, read from the lineage manifests in the
    ///   domain store wherever the successor is placed (`NotForkedAt` with its actual cut in this database), refusing
    ///   [`decide::TERMINAL_SUCCESSOR_UNRECORDED`] where the manifests list it as a child but its cut is not recorded here.
    ///
    /// A head another node writes is answered `Redirect`, and a pool move's `Elsewhere`, as any act. The seal lands only
    /// if the head is still the cut checked: Logkeeper refuses any other end.
    pub async fn seal_terminal(&self, name: &str, decision: TerminalDecision, replay: bool) -> Result<(Outcome, Option<TerminalAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if replay {
            let reply = rtdb_db::seal_terminal(&self.registers, &self.options.cell, &self.db_log(db), decision, TerminalMode::ReplayOnly, None)
                .await?;
            return Ok((Outcome::Done, Some(self.answer(name, reply).await)));
        }
        let Some(mut current) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
        let mut parked_seal = None;
        if matches!(decide::place(&current, self.options.me), Place::Here) {
            if !self.held.lock().contains_key(&db) { self.wake(db, false).await?; }
            let segment = self.db_log(db).head().await.ok().and_then(|read| decide::parked_segment(&read.value, self.options.me));
            self.park(db).await?;
            let Some(parked) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
            parked_seal = segment.and_then(|segment| sealed_at_park(&segment, &parked.value));
            current = parked;
        }
        match decide::place(&current, self.options.me) {
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool }, None)),
            // Ended in this pool: the terminal register answers the decision that stands, if any.
            Place::Ended { moved: None } => {}
            Place::Here => return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict",
                format!("{name} was woken again before its terminal seal; retry"))),
            Place::Parked { .. } => {
                let through = current.value.recorded().0;
                let recorded = self.cut_time(name, through).await?;
                if through != decision.expected.position || !decide::expected_time_holds(decision.expected.time_micros, recorded) {
                    return Ok((Outcome::Done, Some(TerminalAnswer::HeadMoved { position: through, time_micros: recorded })));
                }
                if let Some(refused) = self.not_forked_at(name, db, &decision).await? {
                    return Ok((Outcome::Done, Some(refused)));
                }
            }
        }
        let reply = rtdb_db::seal_terminal(&self.registers, &self.options.cell, &self.db_log(db), decision, TerminalMode::Order,
            parked_seal.as_ref()).await?;
        Ok((Outcome::Done, Some(self.answer(name, reply).await)))
    }

    /// The exact seal kept for the sealed decision of the database `name` binds ([`rtdb_db::terminal_seal`]); `None` where
    /// none was kept, or the name binds no database here.
    pub async fn terminal_seal(&self, name: &str) -> Result<Option<WriterSeal>> {
        let Ok((db, _)) = self.bound(name).await? else { return Ok(None) };
        rtdb_db::terminal_seal(&self.registers, &self.options.cell, db).await
    }

    /// The successor check of [`Self::seal_terminal`]: `NotForkedAt` unless the lineage manifests record the decision's
    /// successor as a fork of `db` at the expected cut, its cut's time read here where its fork read none.
    async fn not_forked_at(&self, name: &str, db: Db, decision: &TerminalDecision) -> Result<Option<TerminalAnswer>> {
        let birth = self.storage.child_birth(db, decision.successor).await?;
        Ok(match decide::successor_fork(birth, &decision.expected) {
            SuccessorFork::At => None,
            SuccessorFork::NotAt { fork: None } => Some(TerminalAnswer::NotForkedAt { fork_cut: None }),
            SuccessorFork::NotAt { fork: Some((position, as_of)) } => {
                let time_micros = match as_of {
                    Some(as_of) => Some(as_of),
                    None => self.cut_time(name, position).await.ok().flatten(),
                };
                Some(TerminalAnswer::NotForkedAt { fork_cut: Some(TerminalCut { position, time_micros }) })
            }
            SuccessorFork::Unrecorded => return Err(decide::successor_unrecorded(decision.successor)),
        })
    }

    /// `reply` on the wire; a moved head carries the time this node reads at its position, when it reads one.
    async fn answer(&self, name: &str, reply: TerminalReply) -> TerminalAnswer {
        match reply {
            TerminalReply::Sealed(decision) => TerminalAnswer::Sealed(decision),
            TerminalReply::Terminal(decision) => TerminalAnswer::Terminal(decision),
            TerminalReply::Refused(TerminalRefusal::HeadMoved { position }) => {
                TerminalAnswer::HeadMoved { position, time_micros: self.cut_time(name, position).await.ok().flatten() }
            }
            TerminalReply::Refused(TerminalRefusal::NotForkedAt { fork_cut }) => TerminalAnswer::NotForkedAt { fork_cut },
            TerminalReply::Refused(TerminalRefusal::Gone) => TerminalAnswer::Gone,
            TerminalReply::NoDecision => TerminalAnswer::NoDecision,
        }
    }
}

/// The writer's seal at the end its park of `segment` recovered, from the `Cold` head's committed checkpoint, with the
/// segment's genesis: the exact seal of a parked head's cut, which the keepers no longer hold once the park drops the
/// segment.
fn sealed_at_park(segment: &SegmentRef, parked: &Head) -> Option<WriterSeal> {
    match &parked.checkpoint()?.evidence {
        CheckpointEvidence::Committed { genesis, batch_seal } if genesis.id() == segment.id => {
            Some(WriterSeal { genesis: segment.genesis.clone(), seal: Some(*batch_seal) })
        }
        CheckpointEvidence::Committed { .. } | CheckpointEvidence::Sealed { .. } => None,
    }
}
