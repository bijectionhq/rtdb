use logkeeper_contract::{EndCause, Head};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// The code of a loss witness asked of a head that is not a declared loss's `End` naming a successor.
pub const NOT_LOST: &str = "rtdb.multi/not-lost";

/// Passive: `db`'s log ended in a declared loss whose `End` names `successor`, as a checked head read it. Only
/// [`LostEnd::checked`] builds one, so no caller can release a database's roots on its own belief that it was lost.
///
/// ```compile_fail
/// let lost = rtdb_types::lost_end::LostEnd { db: uuid::Uuid::nil(), successor: uuid::Uuid::nil(), end: 0 };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LostEnd {
    db: Uuid,
    successor: Uuid,
    end: u64,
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
            Head::End { end, cause: EndCause::Lost { successor: Some(successor) }, .. } => {
                Ok(Self { db, successor: crate::log_address::successor(successor).1, end: end.0 })
            }
            _ => Err(Anomaly::incorrect(NOT_LOST, format!("{db} has not ended in a declared loss naming a successor, so its roots stay"))),
        }
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn successor(self) -> Uuid { self.successor }

    pub fn end(self) -> u64 { self.end }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{PoolId, Lsn, RootBasis};
    use crate::terminal_memo::TerminalMemo;

    use super::*;

    fn end(cause: EndCause) -> Head {
        Head::End { end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) }
    }

    fn terminal(memo: Bytes) -> EndCause {
        EndCause::Terminal { last: None, memo }
    }

    fn decided_head() -> Head {
        let memo = TerminalMemo { successor: Uuid::from_u128(9), capture_digest: [7; 32] };
        end(terminal(memo.encode().bytes().clone()))
    }

    #[test]
    fn only_a_declared_loss_naming_a_successor_witnesses_a_release() {
        let db = Uuid::from_u128(1);
        let successor = Uuid::from_u128(2);
        let named = crate::log_address::successor_ref(PoolId::new("pool").unwrap(), successor);
        let lost = LostEnd::checked(db, &end(EndCause::Lost { successor: Some(named.clone()) })).unwrap();
        assert_eq!((lost.db(), lost.successor()), (db, successor));
        let cold = Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(3), chain: [0; 32], last_masking: Lsn(0) }, root: Bytes::new(), basis: RootBasis::Empty });
        for head in [cold, end(EndCause::Lost { successor: None }), end(EndCause::Moved { to: named }), end(terminal(Bytes::new())), decided_head()] {
            assert_eq!(LostEnd::checked(db, &head).unwrap_err().code, NOT_LOST, "{head:?}");
        }
    }

}
