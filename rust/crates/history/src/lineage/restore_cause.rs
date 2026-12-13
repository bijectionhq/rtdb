//! Why a restore of a database of more than one shard happened (SHARD-v2 R60 L6, L7, S7): the sibling section of the entry's
//! [`Restored`](super::Restored) that names every cause of the one procedure that fixed its cut, and the owners with a write in
//! the interval it undid.
//!
//! It is a section of its own family, never a field of `Restored`: the `Restored` family's schema id is the digest of its file,
//! so a field there would change the id of every restore a database of one shard writes. A database of one shard writes no
//! `RestoreCause`, so its bytes stay what they were.

use prost::Message;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::schema::{Schema, SchemaId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    proto,
    schemas::RESTORE_CAUSE_ID,
};

/// The lazy family that records why a placed database restored.
pub use crate::schemas::RESTORE_CAUSE_NAME;

/// One cause of a restore in place of a database of shards.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "cause", rename_all = "snake_case")]
pub enum Cause {
    /// The operator's restore to the system time `to_micros`.
    Restore { to_micros: i64 },
    /// The owner `shard` was declared lost while home survived (R60 §2): its stream lived in `lost` and continues in
    /// `successor` from the durable root at `frontier`.
    OwnerLost { shard: u32, lost: Uuid, successor: Uuid, frontier: u64 },
}

/// The causes of the restore whose `Restored` the same entry carries, in the order they joined the procedure (L7), and the owners
/// whose stream holds a version in its undone interval.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreCause {
    pub causes: Vec<Cause>,
    #[serde(default)]
    pub undone_owners: Vec<u32>,
}

impl Schema for RestoreCause {
    const NAME: &'static str = RESTORE_CAUSE_NAME;
    const ID: SchemaId = RESTORE_CAUSE_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        if self.causes.is_empty() {
            return Err(invalid("A restore cause section names at least one cause"));
        }
        let causes = self.causes.iter().map(|cause| proto::RestoreCauseEntry {
            cause: Some(match *cause {
                Cause::Restore { to_micros } => proto::restore_cause_entry::Cause::Restore(proto::RestoreToTime { to_micros: Some(to_micros) }),
                Cause::OwnerLost { shard, lost, successor, frontier } => proto::restore_cause_entry::Cause::OwnerLost(proto::RestoreOwnerLost {
                    shard: Some(shard),
                    lost: Some(lost.as_bytes().to_vec()),
                    successor: Some(successor.as_bytes().to_vec()),
                    frontier: Some(frontier),
                }),
            }),
        }).collect();
        Ok(proto::RestoreCause { causes, undone_owners: self.undone_owners.clone() }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let message = proto::RestoreCause::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        let causes = message.causes.into_iter().map(|entry| match entry.cause {
            Some(proto::restore_cause_entry::Cause::Restore(restore)) => Ok(Cause::Restore {
                to_micros: restore.to_micros.ok_or_else(|| invalid("A restore cause names the time it restored to"))?,
            }),
            Some(proto::restore_cause_entry::Cause::OwnerLost(lost)) => Ok(Cause::OwnerLost {
                shard: lost.shard.ok_or_else(|| invalid("An owner-lost cause names its shard"))?,
                lost: uuid(lost.lost, "lost database")?,
                successor: uuid(lost.successor, "successor database")?,
                frontier: lost.frontier.ok_or_else(|| invalid("An owner-lost cause names its durable frontier"))?,
            }),
            None => Err(invalid("A restore cause entry names no cause")),
        }).collect::<Result<Vec<_>>>()?;
        if causes.is_empty() {
            return Err(invalid("A restore cause section names at least one cause"));
        }
        Ok(Self { causes, undone_owners: message.undone_owners })
    }
}

fn uuid(bytes: Option<Vec<u8>>, what: &str) -> Result<Uuid> {
    bytes.and_then(|bytes| <[u8; 16]>::try_from(bytes).ok()).map(Uuid::from_bytes)
        .ok_or_else(|| invalid(format!("An owner-lost cause requires a 16-byte {what} id")))
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESTORE, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_cause_round_trips_every_cause_and_the_undone_owners() {
        let cause = RestoreCause {
            causes: vec![
                Cause::OwnerLost { shard: 2, lost: Uuid::from_u128(7), successor: Uuid::from_u128(8), frontier: 40 },
                Cause::Restore { to_micros: -5 },
            ],
            undone_owners: vec![0, 2],
        };
        assert_eq!(RestoreCause::try_decode(&cause.encode().unwrap()).unwrap(), cause);
    }

    #[test]
    fn a_restore_cause_without_a_cause_is_refused() {
        assert!(RestoreCause::default().encode().is_err());
        assert!(RestoreCause::try_decode(&proto::RestoreCause { causes: Vec::new(), undone_owners: vec![1] }.encode_to_vec()).is_err());
        let malformed = proto::RestoreCause {
            causes: vec![proto::RestoreCauseEntry { cause: Some(proto::restore_cause_entry::Cause::OwnerLost(proto::RestoreOwnerLost {
                shard: Some(1), lost: Some(vec![1; 3]), successor: Some(vec![2; 16]), frontier: Some(4),
            })) }],
            undone_owners: Vec::new(),
        };
        assert!(RestoreCause::try_decode(&malformed.encode_to_vec()).is_err());
    }

    #[test]
    fn the_restored_family_keeps_its_schema_beside_the_cause() {
        assert_ne!(<RestoreCause as Schema>::ID, <super::super::Restored as Schema>::ID);
        assert_eq!(<RestoreCause as Schema>::NAME, "rtdb.history.RestoreCause");
        assert_eq!(<super::super::Restored as Schema>::NAME, "rtdb.history.Restored");
    }
}
