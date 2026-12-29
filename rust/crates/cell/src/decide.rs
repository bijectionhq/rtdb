//! The lifecycle's decisions (SPEC r4 §3.3): each takes what an act read (a standing and its log, the writer this node holds, the
//! operator's evidence, a refusal) and answers what the act does next.
//!
//! Nothing here reads or writes a register, a log or storage. [`crate::lifecycle::acts::LifecycleActs`] is the act: it takes
//! the database's turn, reads, asks here, and executes the answer (the timers, the standing, the name, the writer).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod succession;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wake_step;

use std::time::Duration;

use rtdb_store::register::{Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use rtdb_cell_records::outcome::Outcome;

use self::succession::{Stand, stand};
use crate::tenure::Permit;
use self::wake_step::{HeadAt, RefusedStep, WakeStep, refused_step, wake_step};
pub use self::wake_step::keeps_writer;
use crate::observed::Observed;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decide_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
mod quiet_window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod terminal_step;
pub use quiet_window::QuietWindow;

/// The operator's evidence for a declared loss (SPEC r4 §3.3, §9 Q11): the lost keepers' instances are terminated, so
/// their disks cannot return. Never produced automatically. The backend judges the loss itself, and this records the word on
/// which RTDB asked it to.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossEvidence {
    /// The lost keepers. A keeper's id lives and dies with its disk and key, so a named keeper never answers again.
    /// Stored as hexadecimal text: serde cannot hold an integer above 64 bits while it chooses the variant of an untagged enum.
    #[serde(with = "keeper_ids")]
    pub keepers: Vec<u128>,
    /// The terminated instances, as the cloud names them.
    pub terminated: Vec<String>,
    /// The operator's statement of how the termination was established, recorded with the end.
    pub statement: String,
    /// The operator confirmed the termination, not just the loss of contact.
    pub confirmed: bool,
}

mod keeper_ids {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(ids: &[u128], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(ids.iter().map(|id| format!("{id:032x}")))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u128>, D::Error> {
        Vec::<String>::deserialize(deserializer)?.iter()
            .map(|id| u128::from_str_radix(id, 16).map_err(D::Error::custom))
            .collect()
    }
}

impl LossEvidence {
    /// Parses the operator's hexadecimal keeper identifiers.
    pub fn from_operator(
        keepers: Vec<String>, terminated: Vec<String>, statement: String, confirmed: bool,
    ) -> Result<Self> {
        let keepers = keepers.into_iter().map(|hex| {
            u128::from_str_radix(&hex, 16).map_err(|_| {
                Anomaly::from_code(rtdb_cell_registers::errors::LOSS_EVIDENCE, format!("Malformed keeper id {hex}"))
            })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Self { keepers, terminated, statement, confirmed })
    }

    /// Confirmed, naming distinct keepers and their terminated instances, with a statement. Whether the log is lost without the
    /// keepers is the backend's to say.
    pub fn is_complete(&self) -> bool {
        let stated = evidence_step::Stated {
            confirmed: self.confirmed, instances: !self.terminated.is_empty(), grounds: !self.statement.trim().is_empty(),
        };
        evidence_step::complete(stated, &self.keepers)
    }
}

// -------------------------------------------------------------------------------------------------
// Where a database leaves an act

/// Where a database leaves an act of this node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Place {
    /// Ended. `moved` is the pool that a move took it to; a dropped or lost database names none.
    Ended { moved: Option<Pool> },
    /// Another node has the seat, and this is its key.
    Writer([u8; 32]),
    /// This node has the seat: the act runs on its writer.
    Here,
    Parked { version: u64 },
    /// A writer opened the log and has no seat. It acknowledged nothing, so anybody may take over.
    Unseated { version: u64 },
}

impl Place {
    fn tag(&self) -> decide_step::PlaceTag {
        match self {
            Self::Ended { moved: None } => decide_step::PlaceTag::EndedNoMove,
            Self::Ended { moved: Some(_) } => decide_step::PlaceTag::EndedMoved,
            Self::Writer(_) => decide_step::PlaceTag::Writer,
            Self::Here => decide_step::PlaceTag::Here,
            Self::Parked { .. } => decide_step::PlaceTag::Parked,
            Self::Unseated { .. } => decide_step::PlaceTag::Unseated,
        }
    }

    fn at(&self) -> HeadAt {
        match decide_step::place_head_at(self.tag()) {
            decide_step::HeadAtTag::Ended => HeadAt::Ended,
            decide_step::HeadAtTag::OtherPool => HeadAt::OtherPool,
            decide_step::HeadAtTag::OtherWriter => HeadAt::OtherWriter,
            decide_step::HeadAtTag::Here => HeadAt::Here,
            decide_step::HeadAtTag::Parked => HeadAt::Parked,
        }
    }
}

/// Where `observed` leaves an act of the node that advertises `me`. `None` where the database left this pool, and then
/// [`ControlRecords::departure`](rtdb_cell_registers::records::ControlRecords::departure) says where it went.
pub fn place(observed: &Observed, me: &[u8; 32]) -> Option<Place> {
    let writer = observed.writer().map(|writer| writer.key);
    Some(match (stand(!observed.left(), observed.stage(), writer.as_ref() == Some(me)), writer) {
        (Stand::Elsewhere, _) => return None,
        (Stand::Ended, _) => Place::Ended { moved: None },
        (Stand::Here, _) => Place::Here,
        (Stand::Parked, _) => Place::Parked { version: observed.version() },
        (Stand::Other, Some(writer)) => Place::Writer(writer),
        (Stand::Other, None) => Place::Unseated { version: observed.version() },
    })
}

// -------------------------------------------------------------------------------------------------
// Wake, failover, handoff

/// What a wake does with the database it read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wake {
    /// Nothing to open: answer this.
    Answer(Outcome<Db, Pool>),
    /// Open a writer: over a parked log, over a log whose writer has no seat, over this node's own earlier writer, or over
    /// another one that the wake's basis lets it replace.
    Seal,
}

/// `permit` is what the wake's basis establishes about the writer in the standing at `version`. The seat judges it again
/// (`tenure::SealOver::admit`) against the standing that it replaces.
pub fn wake(place: &Place, version: u64, permit: Permit) -> Wake {
    let (is_writer, reaches) = match place {
        Place::Writer(writer) => (true, permit.reaches(version, writer)),
        _ => (false, false),
    };
    let reached = decide_step::wake_permit_reaches(is_writer, reaches);
    match (wake_step(place.at(), reached), place) {
        (WakeStep::Elsewhere, Place::Ended { moved: Some(pool) }) => Wake::Answer(Outcome::Elsewhere { pool: pool.clone() }),
        // Dropped, or a declared loss, whose successor is a new database of this pool that the name binds.
        (WakeStep::Gone | WakeStep::Elsewhere, _) => Wake::Answer(Outcome::Gone),
        (WakeStep::Redirect, Place::Writer(writer)) => Wake::Answer(Outcome::Redirect { writer: *writer }),
        (WakeStep::Redirect | WakeStep::Seal, _) => Wake::Seal,
    }
}

/// What a wake does after the log refused its writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WakeRefused {
    /// Another waker won, or the writer was refused over a parked or ended log: read the database again.
    Again,
    /// Another node's writer is alive (S1). Send the request to it.
    Answer(Outcome<Db, Pool>),
    /// The wake fails with the refusal, which is none of the lifecycle.
    Fail,
}

/// After a writer over `place` was refused `error`, definitely. A standing that moved is read again by the act before it reaches
/// here, and a write whose outcome is unknown is no refusal.
pub fn wake_refused(error: &Anomaly, place: &Place) -> WakeRefused {
    match (refused_step(place.at(), error.is_not_here()), place) {
        (RefusedStep::Redirect, Place::Writer(writer)) => WakeRefused::Answer(Outcome::Redirect { writer: *writer }),
        (RefusedStep::Again, _) => WakeRefused::Again,
        (RefusedStep::Fail | RefusedStep::Redirect, _) => WakeRefused::Fail,
    }
}

// -------------------------------------------------------------------------------------------------
// Terminal seal (TERM-v1)

pub fn successor_unrecorded(successor: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_SUCCESSOR_UNRECORDED, format!(
        "The cut of {successor}, which this database forked, is not recorded in this domain; retry once it is readable here"))
}

// -------------------------------------------------------------------------------------------------
// Declared loss

pub fn check_loss_evidence(evidence: &LossEvidence) -> Result<()> {
    if evidence.is_complete() { return Ok(()); }
    Err(Anomaly::from_code(rtdb_cell_registers::errors::LOSS_UNCONFIRMED, "A declared loss needs the operator's confirmation that the lost keepers are terminated, \
         naming each once, their instances and how the termination was established. It ends the lost log for good. Once \
         it is on record what was lost, the keys of the rest are destroyed and an encrypted copy cannot be read"))
}

/// What an operator reads who declares a loss once more after it finished: the name then leads to the healthy successor.
const LOSS_MAY_BE_FINISHED: &str = "If an earlier declaration of this loss already finished, the name now leads to its successor and \
    there is nothing left to declare. To see that outcome, repeat the earlier declaration with its own retry key";

/// A declared loss of `db` was recorded for the standing at `expected`, which the one at `found` has replaced.
pub fn loss_superseded(db: Db, expected: u64, found: u64) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::LIFECYCLE_CONFLICT, format!(
        "This retry key declares the loss of {db} at head version {expected}, and the head is now at version {found}. Nothing was \
         declared. If the database is still lost, declare the loss again under a new retry key",
    ))
}

/// The refusal of a declaration over a loss that is recorded with another decision. An End never changes, and neither does
/// the plan of a retry key, so no repeat succeeds.
pub fn loss_decided(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::LOSS_DECIDED, format!(
        "The loss of {db} is already recorded with another successor or statement. This call declared nothing, and no repeat of it can",
    ))
}

pub fn not_lost(name: &str, db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::LOSS_REFUTED, format!(
        "{name} ({db}) was not lost: it is parked, or its keepers answer. Nothing was declared, and the name still binds the same database. {LOSS_MAY_BE_FINISHED}",
    ))
}

#[cfg(test)]
mod tests;
