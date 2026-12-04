//! The witness a disposal takes that the database's log ended in a drop.

use rtdb_logkeeper::{Lsn, log::Head};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

/// The code of a disposal witness asked of a head that is not a drop's `End`.
pub const NOT_ENDED: &str = "rtdb.multi/not-ended";

/// Passive: `db`'s log ended at `end` in a drop, as a checked head read it. Only [`LogEnded::checked`] builds one, so
/// no caller can dispose a database whose log has not ended.
///
/// ```compile_fail
/// let ended = rtdb_db::LogEnded { db: uuid::Uuid::nil(), end: rtdb_logkeeper::Lsn(0) };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogEnded {
    db: Uuid,
    end: Lsn,
}

impl LogEnded {
    /// The witness of `db`'s drop, from `head`, its head as read from its register: refuses [`NOT_ENDED`] for any head
    /// other than an `End` naming no successor and no loss, since a pool move's database lives on and a declared
    /// loss's successor forks from its roots.
    pub fn checked(db: Uuid, head: &Head) -> Result<Self> {
        match head {
            Head::End { end, successor: None, lost: false, .. } => Ok(Self { db, end: *end }),
            _ => Err(Anomaly::incorrect(NOT_ENDED, format!("{db} has not ended in a drop, so it is not disposed"))),
        }
    }

    pub fn db(self) -> Uuid { self.db }

    pub fn end(self) -> Lsn { self.end }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_logkeeper::log::{PoolId, DbId, RootBasis};

    use super::*;

    fn end(successor: Option<(PoolId, DbId)>, lost: bool) -> Head {
        Head::End {
            end: Lsn(3), root: Some(Bytes::new()), chain: [0; 32], basis: RootBasis::Empty, successor, lost, last_masking: Lsn(0),
        }
    }

    #[test]
    fn only_a_drops_end_witnesses_a_disposal() {
        let db = Uuid::from_u128(1);
        assert_eq!(LogEnded::checked(db, &end(None, false)).map(|ended| (ended.db(), ended.end())).unwrap(), (db, Lsn(3)));
        let cold = Head::Cold { root: Bytes::new(), through: Lsn(3), chain: [0; 32], basis: RootBasis::Empty, last_masking: Lsn(0) };
        let moved = end(Some((PoolId::new("other").unwrap(), DbId(db))), false);
        for head in [cold, moved, end(None, true)] {
            assert_eq!(LogEnded::checked(db, &head).unwrap_err().code, NOT_ENDED, "{head:?}");
        }
    }
}
