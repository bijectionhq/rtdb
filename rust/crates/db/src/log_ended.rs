//! The witness a disposal takes that the database's log ended in a drop.

use logkeeper_contract::{EndCause, Head, Lsn};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

/// The code of a disposal witness asked of a head that is not a drop's `End`.
pub const NOT_ENDED: &str = "rtdb.multi/not-ended";

/// Passive: `db`'s log ended at `end` in a drop, as a checked head read it. Only [`LogEnded::checked`] builds one, so
/// no caller can dispose a database whose log has not ended.
///
/// ```compile_fail
/// let ended = rtdb_db::LogEnded { db: uuid::Uuid::nil(), end: logkeeper_contract::Lsn(0) };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEnded {
    db: Uuid,
    end: Lsn,
}

impl LogEnded {
    /// The witness of `db`'s drop, from `head`, its head as read from its register: a drop is the terminal seal with an
    /// empty memo. Refuses [`NOT_ENDED`] for any other head: a pool move's database lives on, a declared loss's
    /// successor forks from its roots, and a terminal seal carrying a memo is a `seal_terminal` decision, whose
    /// database stays readable until it is dropped.
    pub fn checked(db: Uuid, head: &Head) -> Result<Self> {
        match head {
            Head::End { end, cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty() => Ok(Self { db, end: *end }),
            _ => Err(Anomaly::incorrect(NOT_ENDED, format!("{db} has not ended in a drop, so it is not disposed"))),
        }
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn end(self) -> Lsn { self.end }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{DbId, PoolId, RootBasis};

    use super::*;

    fn end(cause: EndCause) -> Head {
        Head::End { end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) }
    }

    fn terminal(memo: &'static [u8]) -> EndCause {
        EndCause::Terminal { last: None, memo: Bytes::from_static(memo) }
    }

    #[test]
    fn only_a_drops_end_witnesses_a_disposal() {
        let db = Uuid::from_u128(1);
        assert_eq!(LogEnded::checked(db, &end(terminal(b""))).map(|ended| (ended.db(), ended.end())).unwrap(), (db, Lsn(3)));
        let cold = Head::Cold { root: Bytes::new(), through: Lsn(3), chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0) };
        let other = (PoolId::new("other").unwrap(), DbId(db.as_u128()));
        let moved = end(EndCause::Moved { to: other.clone() });
        let lost = end(EndCause::Lost { successor: Some(other) });
        let decided = end(terminal(b"\x01successor-and-capture"));
        for head in [cold, moved, lost, end(EndCause::Lost { successor: None }), decided] {
            assert_eq!(LogEnded::checked(db, &head).unwrap_err().code, NOT_ENDED, "{head:?}");
        }
    }
}
