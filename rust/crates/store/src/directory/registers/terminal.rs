//! `terminal/<cell>/<db>`: the `seal_terminal` decision of one database (TERM-v1), and its later drop.
//!
//! A CAS register written by the node serving the lifecycle operation:
//! - `Deciding` is written before the seal reaches Logkeeper, so a decider that stops mid-seal leaves the decision
//!   visible to its retry;
//! - a refusal moves `Deciding → Refused`, kept as the audit of the attempt, and an ordered retry may move `Refused →
//!   Deciding` again;
//! - a seal moves `Deciding → Sealed`, which never changes but to `Dropped` when the sealed database is dropped;
//! - `Dropped` never changes.
//!
//! A replay answers the decision only from `Sealed` or `Dropped`, and `NoDecision` from anything else. The drop is a
//! later lifecycle step of the sealed database: it changes neither the decision nor what a replay answers.
//!
//! `terminal-seal/<cell>/<db>` keeps the decision's evidence, create-only, before the register moves to `Sealed`.

use serde::{Deserialize, Serialize};

use super::{SEAL_REGISTER_FORMAT, cas_at, component, read_at};
use crate::register::{Cell, Db, Pool, RegisterStore, Tagged};
use crate::{PutOutcome, Tag};

use logkeeper_contract::{EndCause, Head};
use rtdb_log::{fence_backed::FenceBacked, terminal_memo::TerminalMemo};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

const TERMINAL_REGISTER_FORMAT: u32 = 6;

/// A position in the database's history and its optional cut time.
/// At a restore marker the time is the restore cap, if present.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalCut {
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalSource {
    pub database: Db,
    pub cut: TerminalCut,
}

/// One `seal_terminal` request, as the decision it asks for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalDecision {
    pub cause: TerminalCause,
    pub expected: TerminalCut,
    pub capture_digest: [u8; 32],
    pub retain_for: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalCause {
    Successor(Db),
    Split { children: Vec<(Db, [u8; 32])>, source: Option<TerminalSource> },
}

impl TerminalDecision {
    pub fn successor(successor: Db, expected: TerminalCut, capture_digest: [u8; 32]) -> Self {
        Self { cause: TerminalCause::Successor(successor), expected, capture_digest, retain_for: 0 }
    }

    pub fn memo(&self) -> Option<TerminalMemo> {
        let TerminalCause::Successor(successor) = &self.cause else { return None };
        Some(TerminalMemo { successor: successor.0, capture_digest: self.capture_digest })
    }

    pub fn matches_head(&self, head: &Head) -> bool {
        let Head::End { end, cause, .. } = head else { return false };
        if end.0 != self.expected.position { return false; }
        match (&self.cause, cause) {
            (TerminalCause::Successor(_), EndCause::Terminal { memo, .. }) =>
                self.memo().is_some_and(|expected| expected.encode().bytes() == memo),
            (TerminalCause::Split { children, .. }, EndCause::Split { successors, .. }) =>
                successors.len() == children.len() && successors.iter().zip(children).all(|((db, held_digest), (child, asked_digest))|
                    db.db.0 == child.0.as_u128() && held_digest == asked_digest),
            _ => false,
        }
    }
}

/// Why an attempt at a decision changed nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalRefusal {
    /// The database's head is not the expected cut: it is at `position`.
    HeadMoved { position: u64 },
    /// The successor is not a direct fork of the database at the expected cut.
    NotForkedAt { fork_cut: Option<TerminalCut> },
    /// The database was dropped, moved or lost before any decision.
    Gone,
    Ended,
}

/// The scope and state of `terminal/<cell>/<db>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedTerminalRecord {
    pub pool: Pool,
    pub name: String,
    pub record: TerminalRecord,
    pub retain_until: Option<Timestamp>,
}

impl ScopedTerminalRecord {
    fn check_retention(&self) -> Result<()> {
        let held = self.record.replay().is_some_and(|decision| decision.retain_for > 0);
        if held != self.retain_until.is_some() {
            return Err(Anomaly::fault("rtdb/terminal-register", "The terminal decision and retention deadline disagree"));
        }
        Ok(())
    }

    fn dropped(&self) -> Option<TerminalDropped> {
        match &self.record {
            TerminalRecord::Dropped(decision) => Some(TerminalDropped { decision: decision.clone(), retain_until: self.retain_until }),
            _ => None,
        }
    }
}

/// The state of a terminal decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalRecord {
    Deciding(TerminalDecision),
    Refused { decision: TerminalDecision, refusal: TerminalRefusal },
    Sealed(TerminalDecision),
    Dropped(TerminalDecision),
}

/// The evidence retained for a positive-cut terminal decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalEvidence {
    /// The writer seal and its segment genesis, encoded as `WriterSeal::bytes`.
    Exact(Vec<u8>),
    /// The decision's parked epoch and chain, with the checkpoint read from the parked-seal register.
    FenceBacked { writer_epoch: u64, chain: [u8; 32], parked: FenceBacked },
}

/// What an ordered request may do against the register as it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Begin {
    /// Write `Deciding(decision)` over what was observed, then seal.
    Decide,
    /// The same decision is already being decided: seal again, the CAS on the head admits one winner.
    Resume,
    /// Another decider is deciding another decision: retry later.
    Busy,
    /// A decision stands: this one when it is the same, another otherwise.
    Stands(TerminalDecision),
}

/// The drop of a terminally sealed database, as its register records it, which a disposal of a sealed database requires
/// besides its head. Only a read or a write of the register gives one ([`TerminalRegisters::terminal_dropped`],
/// [`TerminalRegisters::drop_terminal`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TerminalDropped {
    decision: TerminalDecision,
    retain_until: Option<Timestamp>,
}

impl TerminalDropped {
    pub fn decision(&self) -> &TerminalDecision { &self.decision }

    pub fn retain_until(&self) -> Option<Timestamp> { self.retain_until }
}

impl TerminalRecord {
    pub fn begin(current: Option<&TerminalRecord>, decision: &TerminalDecision) -> Begin {
        match current {
            None | Some(TerminalRecord::Refused { .. }) => Begin::Decide,
            Some(TerminalRecord::Deciding(deciding)) if deciding == decision => Begin::Resume,
            Some(TerminalRecord::Deciding(_)) => Begin::Busy,
            Some(TerminalRecord::Sealed(sealed) | TerminalRecord::Dropped(sealed)) => Begin::Stands(sealed.clone()),
        }
    }

    /// The decision a replay answers: only a sealed one.
    pub fn replay(&self) -> Option<&TerminalDecision> {
        match self {
            TerminalRecord::Sealed(sealed) | TerminalRecord::Dropped(sealed) => Some(sealed),
            TerminalRecord::Deciding(_) | TerminalRecord::Refused { .. } => None,
        }
    }

    /// `Deciding → Sealed`; `None` from any other state.
    pub fn sealed(&self) -> Option<TerminalRecord> {
        match self {
            TerminalRecord::Deciding(decision) => Some(TerminalRecord::Sealed(decision.clone())),
            _ => None,
        }
    }

    /// `Deciding → Refused`; `None` from any other state.
    pub fn refused(&self, refusal: TerminalRefusal) -> Option<TerminalRecord> {
        match self {
            TerminalRecord::Deciding(decision) => Some(TerminalRecord::Refused { decision: decision.clone(), refusal }),
            _ => None,
        }
    }

    /// `Sealed → Dropped`, and `Dropped` again; `None` before a seal.
    pub fn dropping(&self) -> Option<TerminalRecord> {
        match self {
            TerminalRecord::Sealed(decision) | TerminalRecord::Dropped(decision) => Some(TerminalRecord::Dropped(decision.clone())),
            TerminalRecord::Deciding(_) | TerminalRecord::Refused { .. } => None,
        }
    }
}

pub struct TerminalRegisters<'a> {
    pub(super) store: &'a RegisterStore,
}

impl TerminalRegisters<'_> {
    pub fn terminal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("terminal/{cell}/{db}"))
    }

    /// `db`'s terminal register, as the serving node last wrote it.
    pub async fn terminal(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<ScopedTerminalRecord>>> {
        let record = read_at::<ScopedTerminalRecord>(self.store, &Self::terminal_key(cell, db)?, TERMINAL_REGISTER_FORMAT).await?;
        if let Some(record) = &record { record.value.check_retention()?; }
        Ok(record)
    }

    /// The drop `db`'s terminal register records, read now; `None` unless it records one.
    pub async fn terminal_dropped(&self, cell: &Cell, db: Db) -> Result<Option<TerminalDropped>> {
        Ok(self.terminal(cell, db).await?.and_then(|record| record.value.dropped()))
    }

    /// Records the drop of a terminally sealed database (`Sealed → Dropped`) and answers its witness; `None` when the
    /// register holds no sealed decision. A conflicting write refuses: the next attempt re-reads.
    pub async fn drop_terminal(&self, cell: &Cell, db: Db) -> Result<Option<TerminalDropped>> {
        let Some(current) = self.terminal(cell, db).await? else { return Ok(None) };
        let Some(dropping) = current.value.record.dropping() else { return Ok(None) };
        if current.value.record == dropping { return Ok(current.value.dropped()); }
        let record = ScopedTerminalRecord { record: dropping, ..current.value };
        match self.put_terminal(cell, db, Some(&current.tag), &record).await? {
            PutOutcome::Applied(_) => {}
            PutOutcome::Conflict => return Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, crate::register::OUTCOME_UNKNOWN, "The terminal register moved under a drop; retry")),
        }
        Ok(record.dropped())
    }

    /// The serving node's CAS on `terminal/<cell>/<db>` (absent `observed`: create-only).
    pub async fn put_terminal(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &ScopedTerminalRecord) -> Result<PutOutcome> {
        record.check_retention()?;
        cas_at(self.store, &Self::terminal_key(cell, db)?, observed, record, TERMINAL_REGISTER_FORMAT).await
    }

    pub fn terminal_seal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("terminal-seal/{cell}/{db}"))
    }

    /// The seal kept for `db`'s decision, if one was.
    pub async fn terminal_seal(&self, cell: &Cell, db: Db) -> Result<Option<TerminalEvidence>> {
        Ok(read_at::<TerminalEvidence>(self.store, &Self::terminal_seal_key(cell, db)?, SEAL_REGISTER_FORMAT).await?.map(|kept| kept.value))
    }

    /// Keeps `seal` for `db`'s decision, create-only: a racing decider's kept seal stands.
    pub async fn keep_terminal_seal(&self, cell: &Cell, db: Db, seal: &TerminalEvidence) -> Result<PutOutcome> {
        cas_at(self.store, &Self::terminal_seal_key(cell, db)?, None, seal, SEAL_REGISTER_FORMAT).await
    }

    pub async fn forget_decision(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::terminal_key(cell, db)?).await
    }

    pub async fn forget_seal(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&Self::terminal_seal_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_old_terminal_seal_format_is_refused() {
        let old = br#"{"format":1,"value":{"sealed":[1]}}"#;
        assert_eq!(crate::register::decode_envelope::<TerminalEvidence>(SEAL_REGISTER_FORMAT, old).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn the_terminal_register_refuses_the_single_successor_format() {
        let old = serde_json::json!({"format": 1, "value": {"Sealed": {
            "successor": uuid::Uuid::from_u128(1), "expected": {"position": 0, "time_micros": null}, "capture_digest": vec![7; 32],
        }}}).to_string();
        assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn the_terminal_register_refuses_a_decision_without_its_original_scope() {
        let old = crate::register::encode_envelope(2, &TerminalRecord::Sealed(decision(1))).unwrap();
        assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &old).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn the_terminal_register_refuses_the_plain_split_filter_format() {
        let old = serde_json::json!({"format": 3, "value": {
            "pool": "p", "name": "orders",
            "record": {"Sealed": {
                "cause": {"Split": {"children": [[uuid::Uuid::from_u128(2), {"Prefix": [97]}]]}},
                "expected": {"position": 4, "time_micros": 40}, "capture_digest": vec![7; 32],
            }},
        }}).to_string();
        assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn the_terminal_register_refuses_format_four_without_a_split_source() {
        let old = serde_json::json!({"format": 4, "value": {
            "pool": "p", "name": "orders",
            "record": {"Sealed": {
                "cause": {"Split": {"children": [[uuid::Uuid::from_u128(2), vec![5; 32]]]}},
                "expected": {"position": 4, "time_micros": 40}, "capture_digest": vec![7; 32],
            }},
        }}).to_string();
        assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    fn decision(successor: u128) -> TerminalDecision {
        TerminalDecision::successor(Db(uuid::Uuid::from_u128(successor)), TerminalCut { position: 4, time_micros: Some(40) }, [7; 32])
    }

    #[test]
    fn the_terminal_register_refuses_the_format_without_retention() {
        let old = serde_json::json!({"format": 5, "value": {
            "pool": "p", "name": "orders",
            "record": {"Sealed": {
                "cause": {"Successor": uuid::Uuid::from_u128(2)},
                "expected": {"position": 4, "time_micros": 40}, "capture_digest": vec![7; 32],
            }},
        }}).to_string();
        assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_refused_decision_stays_retryable_and_a_sealed_one_never_changes_but_to_dropped() {
        let ours = decision(1);
        assert_eq!(TerminalRecord::begin(None, &ours), Begin::Decide);
        let deciding = TerminalRecord::Deciding(ours.clone());
        assert_eq!(TerminalRecord::begin(Some(&deciding), &ours), Begin::Resume);
        assert_eq!(TerminalRecord::begin(Some(&deciding), &decision(2)), Begin::Busy);
        let refused = deciding.refused(TerminalRefusal::Gone).unwrap();
        assert_eq!(refused.replay(), None, "a refused key replays NoDecision");
        assert_eq!(TerminalRecord::begin(Some(&refused), &decision(2)), Begin::Decide, "an ordered retry decides afresh");
        let sealed = deciding.sealed().unwrap();
        assert_eq!(sealed.replay(), Some(&ours));
        assert_eq!(sealed.refused(TerminalRefusal::Gone), None);
        assert_eq!(sealed.sealed(), None);
        assert_eq!(TerminalRecord::begin(Some(&sealed), &decision(2)), Begin::Stands(ours.clone()));
        let dropped = sealed.dropping().unwrap();
        assert_eq!(dropped.dropping(), Some(dropped.clone()));
        assert_eq!(TerminalRecord::begin(Some(&dropped), &ours), Begin::Stands(ours.clone()));
        assert_eq!(dropped.replay(), Some(&ours), "a replay after the drop answers the seal");
        assert_eq!(deciding.dropping(), None);
    }

    #[test]
    fn a_terminal_record_round_trips_through_its_register_format() {
        for record in [
            TerminalRecord::Deciding(decision(1)),
            TerminalRecord::Refused { decision: decision(1), refusal: TerminalRefusal::HeadMoved { position: 5 } },
            TerminalRecord::Sealed(decision(1)),
            TerminalRecord::Dropped(decision(1)),
            TerminalRecord::Sealed(TerminalDecision {
                cause: TerminalCause::Split {
                    children: vec![(Db(uuid::Uuid::from_u128(2)), [5; 32])],
                    source: Some(TerminalSource {
                        database: Db(uuid::Uuid::from_u128(3)),
                        cut: TerminalCut { position: 2, time_micros: Some(20) },
                    }),
                },
                ..decision(1)
            }),
        ] {
            let scoped = ScopedTerminalRecord { pool: Pool::new("p"), name: "orders".into(), record, retain_until: None };
            let bytes = crate::register::encode_envelope(TERMINAL_REGISTER_FORMAT, &scoped).unwrap();
            assert_eq!(crate::register::decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &bytes).unwrap(), scoped);
        }
    }
}
