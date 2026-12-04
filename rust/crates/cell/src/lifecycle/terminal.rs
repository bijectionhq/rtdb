use rtdb_db::{ColdRoot, ForkRoot, TerminalMode, TerminalReply};
use rtdb_directory::Db;
use rtdb_directory::registers::terminal::{TerminalCut, TerminalDecision, TerminalRefusal};
use logkeeper_contract::Head;
use rtdb_types::Result;

use crate::decide::{self, Outcome, Place};
use crate::wire::TerminalAnswer;

use super::CellLifecycle;

impl CellLifecycle {
    /// `rtdb.adapter.v1.seal_terminal` (TERM-v1) on this node: the decision `decision` for the database `name` binds,
    /// kept on its terminal register and carried out on its head as `Ending::Terminal` with the decision's memo
    /// (`rtdb_db::seal_terminal`). With `replay`, nothing changes: the decision that stands, or none.
    ///
    /// Before it asks, the node checks what only RTDB knows, deciding nothing on a refusal:
    /// - the expected cut's recorded time, read at its position when a batch assigned one (`HeadMoved` with the time
    ///   this node reads otherwise);
    /// - that the successor is a direct fork of the database at the expected cut, when its parked head is in this pool
    ///   (`NotForkedAt` with the successor's actual cut in this database otherwise). A successor elsewhere (another pool
    ///   or cell) or awake is not checked here.
    ///
    /// A head another node writes is answered `Redirect`, and a pool move's `Elsewhere`, as any act. After a seal from
    /// `Hot`, this node's writer of the database, whose segment the seal fenced, is dropped.
    pub async fn seal_terminal(&self, name: &str, decision: TerminalDecision, replay: bool) -> Result<(Outcome, Option<TerminalAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if replay {
            let reply = rtdb_db::seal_terminal(&self.registers, &self.options.cell, &self.db_log(db), decision, TerminalMode::ReplayOnly).await?;
            return Ok((Outcome::Done, Some(self.answer(name, reply).await)));
        }
        let Some(current) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
        let place = decide::place(&current, self.options.me);
        match &place {
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer: *writer }, None)),
            Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool: pool.clone() }, None)),
            // Ended in this pool: the terminal register answers the decision that stands, if any.
            Place::Ended { moved: None } => {}
            Place::Here | Place::Parked { .. } => {
                let position = decision.expected.position;
                // The head's position is Logkeeper's to compare; its time is RTDB's, where a batch assigned one.
                if current.value.recorded().0 == position
                    && let Some(recorded) = self.cut_time(name, position).await?
                    && recorded != decision.expected.time_micros
                {
                    return Ok((Outcome::Done, Some(TerminalAnswer::HeadMoved { position, time_micros: Some(recorded) })));
                }
                if let Some(refused) = self.not_forked_at(db, &decision).await? {
                    return Ok((Outcome::Done, Some(refused)));
                }
            }
        }
        let reply = rtdb_db::seal_terminal(&self.registers, &self.options.cell, &self.db_log(db), decision, TerminalMode::Order).await?;
        if matches!(reply, TerminalReply::Sealed(_)) && matches!(place, Place::Here) {
            self.drop_writer(db).await;
        }
        Ok((Outcome::Done, Some(self.answer(name, reply).await)))
    }

    /// The decision's successor as this pool reads it: `NotForkedAt` when its parked head's root is not a fork of `db`
    /// at the expected cut. `None` when it is, or when the successor is not readable here.
    async fn not_forked_at(&self, db: Db, decision: &TerminalDecision) -> Result<Option<TerminalAnswer>> {
        let Ok(Some(successor)) = self.head(decision.successor).await else { return Ok(None) };
        let Head::Cold { root, .. } = &successor.value else { return Ok(None) };
        let Ok(born) = ColdRoot::decode(root) else { return Ok(None) };
        Ok(match born {
            ColdRoot::Fork(ForkRoot { parent, at, .. }) if parent == db.0 && at == decision.expected.position => None,
            ColdRoot::Fork(ForkRoot { parent, at, .. }) if parent == db.0 => {
                let time = self.storage.cold_cut_time(db, at).await.ok().flatten();
                Some(TerminalAnswer::NotForkedAt { fork_cut: time.map(|time_micros| TerminalCut { position: at, time_micros }) })
            }
            _ => Some(TerminalAnswer::NotForkedAt { fork_cut: None }),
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
