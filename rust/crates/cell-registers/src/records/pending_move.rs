//! The move that holds a database between two pools.
//!
//! The log alone says which pool owns it: the source until the destination adopts it. This record names the one move that may
//! make the destination do so. It keeps the ends of the database and the changes of its history away until the move is over.
use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::MoveAuthority;

#[path = "pending_move_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pending_move_step;
use pending_move_step::{self as step, Admission, Begin};
pub(super) use pending_move_step::WriterRequest;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingMove {
    pub source: Pool,
    pub destination: Pool,
    pub authority: MoveAuthority,
    /// The end of the parked log that moves.
    pub through: u64,
}

impl PendingMove {
    /// The one identity of a move that `authority` admits.
    pub fn id(&self) -> Uuid {
        match &self.authority {
            MoveAuthority::Route(proof) => proof.destination(),
        }
    }

    /// Whether `asked` is the order that this move carries out. An order does not name the end of the log.
    pub fn is_order_of(&self, asked: &Self) -> bool {
        step::same_move_order(self.source == asked.source, self.destination == asked.destination, self.authority == asked.authority)
    }

    /// Whether `next` can be recorded over `held`. `false` where it stands.
    pub(super) fn begins(db: Db, held: Option<&Self>, next: &Self, ended: bool) -> Result<bool> {
        match step::begin(held.is_some(), held == Some(next), ended, next.source == next.destination) {
            Begin::Stands => Ok(false),
            Begin::Open => Ok(true),
            Begin::Other => Err(moving(db)),
            Begin::Refused => Err(Anomaly::from_code(
                crate::standing::errors::STANDING_STATE, format!("{db} has ended or is in the pool already"),
            )),
        }
    }

    pub(super) fn require_event(db: Db, held: Option<&Self>, ends: bool) -> Result<()> {
        if step::takes_event(held.is_some(), ends) { Ok(()) } else { Err(moving(db)) }
    }

    pub(super) fn require_writer(db: Db, held: Option<&Self>, request: WriterRequest) -> Result<()> {
        match step::writer_admission(held.is_some(), request) {
            Admission::Resuming => Err(crate::standing::StandingRefusal::InvalidState { expected: "a completed Resume" }.into_anomaly()),
            Admission::Moving => Err(moving(db)),
            Admission::Admit => Ok(()),
        }
    }
}

pub(super) fn moving(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::MOVING, format!("{db} is moving to another pool"))
}

#[cfg(test)]
mod tests {
    use super::step::{Admission, Begin, WriterRequest, begin, takes_event, writer_admission};

    #[test]
    fn one_move_holds_a_parked_database_until_it_is_over() {
        assert_eq!(begin(false, false, false, false), Begin::Open);
        assert_eq!(begin(true, true, false, false), Begin::Stands);
        assert_eq!(begin(true, false, false, false), Begin::Other);
        for (ended, same_pool) in [(true, false), (false, true)] {
            assert_eq!(begin(false, false, ended, same_pool), Begin::Refused);
        }
        assert!(!takes_event(true, true) && takes_event(true, false) && takes_event(false, true));
        assert_eq!(writer_admission(true, WriterRequest::Open { resuming: false }), Admission::Moving);
        assert_eq!(writer_admission(false, WriterRequest::Open { resuming: false }), Admission::Admit);
    }

    #[test]
    fn a_resume_blocks_an_ordinary_opening_and_a_move_blocks_every_one() {
        assert_eq!(writer_admission(false, WriterRequest::Open { resuming: true }), Admission::Resuming);
        assert_eq!(writer_admission(true, WriterRequest::Open { resuming: true }), Admission::Resuming);
        assert_eq!(writer_admission(false, WriterRequest::CompleteResume), Admission::Admit);
        assert_eq!(writer_admission(true, WriterRequest::CompleteResume), Admission::Moving);
    }
}
