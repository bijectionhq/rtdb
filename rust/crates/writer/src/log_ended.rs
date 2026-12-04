//! The witnesses collection takes that a database's log has ended: in a drop, for its disposal, or in a declared loss
//! that names a successor, for the release of its roots.

use logkeeper_contract::{EndCause, Head, Lsn};
use rtdb_directory::{Cell, Db, Registers, registers::terminal::TerminalDropped};
use rtdb_log::terminal::TerminalMemo;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

/// The code of a disposal witness asked of a head that is not a drop's `End`.
pub const NOT_ENDED: &str = "rtdb.multi/not-ended";

/// The code of a loss witness asked of a head that is not a declared loss's `End` naming a successor.
pub const NOT_LOST: &str = "rtdb.multi/not-lost";

/// What a database's drop shows: its head, and for a database a `seal_terminal` decision ended, the `Dropped` its terminal
/// register records. A decision's head alone witnesses no drop.
#[derive(Clone, Copy, Debug)]
pub enum EndWitness<'a> {
    /// A drop's head: the terminal seal with an empty memo.
    Drop(&'a Head),
    /// A `seal_terminal` decision's head, and the drop of that decision its terminal register records.
    Terminal { head: &'a Head, dropped: &'a TerminalDropped },
}

/// Passive: `db`'s log ended at `end` in a drop, as a checked head read it. Only [`LogEnded::checked`] builds one, so
/// no caller can dispose a database whose log has not ended.
///
/// ```compile_fail
/// let ended = rtdb_writer::LogEnded { db: uuid::Uuid::nil(), end: logkeeper_contract::Lsn(0) };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEnded {
    db: Uuid,
    end: Lsn,
}

impl LogEnded {
    /// The witness of `db`'s drop, from `witness`. Refuses [`NOT_ENDED`] for any head other than a drop's or a dropped
    /// decision's: a pool move's database lives on, a declared loss's successor forks from its roots, and a decision
    /// whose database was not dropped stays readable.
    pub fn checked(db: Uuid, witness: EndWitness<'_>) -> Result<Self> {
        match witness {
            EndWitness::Drop(Head::End { end, cause: EndCause::Terminal { memo, .. }, .. }) if memo.is_empty() => {
                Ok(Self { db, end: *end })
            }
            EndWitness::Terminal { head: Head::End { end, cause: EndCause::Terminal { memo, .. }, .. }, dropped }
                if TerminalMemo::decode(memo).is_some_and(|memo| decided(&memo, dropped, *end)) => Ok(Self { db, end: *end }),
            _ => Err(not_ended(db)),
        }
    }

    /// [`LogEnded::checked`] on `head`, `db`'s head as read from its log, reading its terminal register in the same check
    /// when the head is a `seal_terminal` decision's.
    pub async fn read(registers: &Registers, cell: &Cell, db: Uuid, head: &Head) -> Result<Self> {
        let decided = matches!(head, Head::End { cause: EndCause::Terminal { memo, .. }, .. } if !memo.is_empty());
        if !decided {
            return Self::checked(db, EndWitness::Drop(head));
        }
        let dropped = registers.terminals().terminal_dropped(cell, Db(db)).await?.ok_or_else(|| not_ended(db))?;
        Self::checked(db, EndWitness::Terminal { head, dropped: &dropped })
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn end(self) -> Lsn { self.end }
}

/// Passive: `db`'s log ended in a declared loss whose `End` names `successor`, as a checked head read it. Only
/// [`LostEnd::checked`] builds one, so no caller can release a database's roots on its own belief that it was lost.
///
/// ```compile_fail
/// let lost = rtdb_writer::LostEnd { db: uuid::Uuid::nil(), successor: uuid::Uuid::nil() };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LostEnd {
    db: Uuid,
    successor: Uuid,
}

impl LostEnd {
    /// Whether a checked head declares a loss, including a loss with no successor.
    pub fn is_lost(head: &Head) -> bool {
        matches!(head, Head::End { cause: EndCause::Lost { .. }, .. })
    }

    /// The witness of `db`'s declared loss, from `head`, `db`'s head as read from its log. Refuses [`NOT_LOST`] for any
    /// other head, and for a loss that names no successor: nothing then reads the lost database's files in its place.
    pub fn checked(db: Uuid, head: &Head) -> Result<Self> {
        match head {
            Head::End { cause: EndCause::Lost { successor: Some(successor) }, .. } => {
                Ok(Self { db, successor: rtdb_log::address::successor(successor).1 })
            }
            _ => Err(Anomaly::incorrect(NOT_LOST, format!("{db} has not ended in a declared loss naming a successor, so its roots stay"))),
        }
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn successor(self) -> Uuid { self.successor }
}

/// Either witness that a database's log ended for good, on which the erase resolutions it owes are recorded.
#[derive(Clone, Copy, Debug)]
pub enum Ended {
    Dropped(LogEnded),
    Lost(LostEnd),
}

impl Ended {
    pub fn db(self) -> Uuid {
        match self {
            Self::Dropped(ended) => ended.db(),
            Self::Lost(lost) => lost.db(),
        }
    }
}

impl From<LogEnded> for Ended {
    fn from(ended: LogEnded) -> Self { Self::Dropped(ended) }
}

impl From<LostEnd> for Ended {
    fn from(lost: LostEnd) -> Self { Self::Lost(lost) }
}

/// Whether the decision `memo`, ending the head at `end`, is the one `dropped` records.
fn decided(memo: &TerminalMemo, dropped: &TerminalDropped, end: Lsn) -> bool {
    let decision = dropped.decision();
    memo.successor == decision.successor.0 && memo.capture_digest == decision.capture_digest && end.0 == decision.expected.position
}

fn not_ended(db: Uuid) -> Anomaly {
    Anomaly::incorrect(NOT_ENDED, format!("{db} has not ended in a drop, so it is not disposed"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use logkeeper_contract::{DbId, PoolId, RootBasis};
    use rtdb_directory::{
        FileStore,
        registers::terminal::{TerminalCut, TerminalDecision, TerminalRecord},
    };

    use super::*;

    fn end(cause: EndCause) -> Head {
        Head::End { end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) }
    }

    fn terminal(memo: Bytes) -> EndCause {
        EndCause::Terminal { last: None, memo }
    }

    fn decision() -> TerminalDecision {
        TerminalDecision {
            successor: Db(Uuid::from_u128(9)),
            expected: TerminalCut { position: 3, time_micros: Some(30) },
            capture_digest: [7; 32],
        }
    }

    fn decided_head() -> Head {
        let memo = TerminalMemo { successor: decision().successor.0, capture_digest: decision().capture_digest };
        end(terminal(memo.encode().bytes().clone()))
    }

    #[test]
    fn only_a_drops_end_witnesses_a_disposal() {
        let db = Uuid::from_u128(1);
        let dropped = end(terminal(Bytes::new()));
        assert_eq!(LogEnded::checked(db, EndWitness::Drop(&dropped)).map(|ended| (ended.db(), ended.end())).unwrap(), (db, Lsn(3)));
        let cold = Head::Cold { root: Bytes::new(), through: Lsn(3), chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0) };
        let other = (PoolId::new("other").unwrap(), DbId(db.as_u128()));
        let moved = end(EndCause::Moved { to: other.clone() });
        let lost = end(EndCause::Lost { successor: Some(other) });
        for head in [cold, moved, lost, end(EndCause::Lost { successor: None }), decided_head()] {
            assert_eq!(LogEnded::checked(db, EndWitness::Drop(&head)).unwrap_err().code, NOT_ENDED, "{head:?}");
        }
    }

    #[test]
    fn only_a_declared_loss_naming_a_successor_witnesses_a_release() {
        let db = Uuid::from_u128(1);
        let successor = Uuid::from_u128(2);
        let named = rtdb_log::address::successor_ref(PoolId::new("pool").unwrap(), successor);
        let lost = LostEnd::checked(db, &end(EndCause::Lost { successor: Some(named.clone()) })).unwrap();
        assert_eq!((lost.db(), lost.successor()), (db, successor));
        let cold = Head::Cold { root: Bytes::new(), through: Lsn(3), chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0) };
        for head in [cold, end(EndCause::Lost { successor: None }), end(EndCause::Moved { to: named }), end(terminal(Bytes::new())), decided_head()] {
            assert_eq!(LostEnd::checked(db, &head).unwrap_err().code, NOT_LOST, "{head:?}");
        }
    }

    #[tokio::test]
    async fn a_terminally_sealed_database_is_disposed_only_after_its_drop() {
        let registers = Registers::new(Arc::new(FileStore::in_memory()));
        let cell = Cell::new("cell");
        let db = Uuid::from_u128(1);
        let head = decided_head();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code, NOT_ENDED, "no register");
        registers.terminals().put_terminal(&cell, Db(db), None, &TerminalRecord::Sealed(decision())).await.unwrap();
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap_err().code, NOT_ENDED, "sealed, never dropped");
        let dropped = registers.terminals().drop_terminal(&cell, Db(db)).await.unwrap().expect("a sealed decision drops");
        assert_eq!(LogEnded::read(&registers, &cell, db, &head).await.unwrap().end(), Lsn(3));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &head, dropped: &dropped }).unwrap().end(), Lsn(3));
        let other = end(terminal(TerminalMemo { successor: Uuid::from_u128(10), capture_digest: [7; 32] }.encode().bytes().clone()));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &other, dropped: &dropped }).unwrap_err().code, NOT_ENDED,
            "a drop of one decision witnesses no other");
        let drop_head = end(terminal(Bytes::new()));
        assert_eq!(LogEnded::checked(db, EndWitness::Terminal { head: &drop_head, dropped: &dropped }).unwrap_err().code, NOT_ENDED);
    }
}
