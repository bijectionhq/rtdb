//! Historical terminal decisions and seal evidence.
//!
//! `DatabaseLog::seal_terminal_at` selects the evidence for terminal Ends.
//! It applies Logkeeper's seal law at the exact predecessor and retains its quorum judgment for Hot loss.
//! `terminal/<db>` supplies historical evidence to retained reads and disposal.
//! The terminal register port opens that record. After proven disposal it forgets the record and its `terminal-seal/<db>`.

#[path = "terminal_register_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_register_step;
use terminal_register_step as step;

use logkeeper_proto::{Head, Versioned};
use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};
use rtdb_store::register::{Cell, Db, Pool, RegisterStore, RemovableRegister, Tagged};
use rtdb_storage_encoding::coord::TerminalCut;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use crate::{ended::{HeadEnd, ReadEnd}, terminal_memo::TerminalMemo};

const TERMINAL_REGISTER_FORMAT: u32 = 6;

const TERMINAL: RegisterFamily = RegisterFamily::new(
    GrantClass::CellMutable, WriteDiscipline::CasThenDelete, rtdb_register_schema::register_owner!(), "terminal", TERMINAL_REGISTER_FORMAT,
);
const SEAL: RegisterFamily = RegisterFamily::new(
    GrantClass::CellMutable, WriteDiscipline::CreateThenDelete, rtdb_register_schema::register_owner!(), "terminal-seal", 1,
);

#[cfg(any(test, feature = "test-fixtures"))]
pub fn fixture_decisions(store: &RegisterStore) -> RemovableRegister<ScopedTerminalRecord> {
    store.removable(rtdb_store::removable_family!(TERMINAL))
}

/// One `seal_terminal` request, as the decision it asks for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalDecision {
    pub cause: TerminalCause,
    pub expected: TerminalCut,
    pub capture_digest: [u8; 32],
    pub retain_for: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TerminalCause {
    Successor(Db),
}

impl TerminalDecision {
    pub fn successor(successor: Db, expected: TerminalCut, capture_digest: [u8; 32]) -> Self {
        let (successor, expected, capture_digest, retain_for) = step::successor_terms(successor, expected, capture_digest);
        Self { cause: TerminalCause::Successor(successor), expected, capture_digest, retain_for }
    }

    pub fn memo(&self) -> Option<TerminalMemo> {
        let next = match &self.cause {
            TerminalCause::Successor(db) => Some(db.0),
        };
        step::memo_parts(next, self.capture_digest).map(|(successor, capture_digest)| TerminalMemo { successor, capture_digest })
    }

    /// The head must record this successor and capture at the requested position.
    /// A damaged head is the end of no decision.
    pub fn matches_head(&self, head: &Versioned<Head>) -> bool {
        let TerminalCause::Successor(db) = &self.cause;
        let recorded = match ReadEnd::of(head) {
            Ok(Some(ReadEnd { end: HeadEnd::Decided(memo), cut, .. })) =>
                Some((cut.through.0, memo.successor.as_u128(), memo.capture_digest)),
            _ => None,
        };
        step::matches_decision(self.expected.position, db.0.as_u128(), self.capture_digest, recorded)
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

/// The scope and state of `terminal/<db>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedTerminalRecord {
    pub pool: Pool,
    pub name: String,
    pub record: TerminalRecord,
    pub retain_until: Option<Timestamp>,
}

impl ScopedTerminalRecord {
    fn check_retention(&self) -> Result<()> {
        let retain_for = self.record.replay().map(|decision| decision.retain_for);
        if !crate::ended::drop_read::keeps_its_deadline(retain_for, self.retain_until.is_some()) {
            return Err(Anomaly::from_code(crate::errors::TERMINAL_REGISTER, "The terminal decision and retention deadline disagree"));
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

/// A historical drop record of a terminally sealed database, opened by
/// [`TerminalRegisters::terminal_dropped`] and checked against the End for disposal.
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
    /// The decision a replay answers: only a sealed one.
    pub fn replay(&self) -> Option<&TerminalDecision> {
        match self {
            TerminalRecord::Sealed(sealed) | TerminalRecord::Dropped(sealed) => Some(sealed),
            TerminalRecord::Deciding(_) | TerminalRecord::Refused { .. } => None,
        }
    }
}

pub struct TerminalRegisters<'a> {
    store: &'a RegisterStore,
}

impl<'a> TerminalRegisters<'a> {
    pub fn new(store: &'a RegisterStore) -> Self { Self { store } }

    pub fn terminal_key(cell: &Cell, db: Db) -> Result<RegisterKey> {
        TERMINAL.key(cell.as_str(), &[&db.to_string()])
    }

    /// `db`'s historical terminal register and its recorded retention terms.
    pub async fn terminal(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<ScopedTerminalRecord>>> {
        let record = self.store.family::<ScopedTerminalRecord>(TERMINAL).read(&Self::terminal_key(cell, db)?).await?;
        let Some(record) = record else { return Ok(None); };
        let check = record.value.check_retention();
        step::checked_record(record, check)
    }

    /// The drop `db`'s terminal register records, read now; `None` unless it records one.
    pub async fn terminal_dropped(&self, cell: &Cell, db: Db) -> Result<Option<TerminalDropped>> {
        Ok(step::drop_witness(self.terminal(cell, db).await?.map(|record| record.value.dropped())))
    }

    pub fn terminal_seal_key(cell: &Cell, db: Db) -> Result<RegisterKey> {
        SEAL.key(cell.as_str(), &[&db.to_string()])
    }

    pub async fn forget_decision(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.removable::<ScopedTerminalRecord>(rtdb_store::removable_family!(TERMINAL)).delete(&Self::terminal_key(cell, db)?).await
    }

    pub async fn forget_seal(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.removable::<()>(rtdb_store::removable_family!(SEAL)).delete(&Self::terminal_seal_key(cell, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::register::{decode_envelope, encode_envelope};

    #[test]
    fn the_terminal_register_refuses_the_single_successor_format() {
        let old = serde_json::json!({"format": 1, "value": {"Sealed": {
            "successor": uuid::Uuid::from_u128(1), "expected": {"position": 0, "time_micros": null}, "capture_digest": vec![7; 32],
        }}}).to_string();
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code.name,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn the_terminal_register_refuses_a_decision_without_its_original_scope() {
        let old = encode_envelope(rtdb_effects::system::entropy().as_ref(), 2, &TerminalRecord::Sealed(decision(1))).unwrap();
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &old).unwrap_err().code.name,
            "rtdb.directory/format-unsupported");
    }

    fn decision(successor: u128) -> TerminalDecision {
        TerminalDecision::successor(Db(uuid::Uuid::from_u128(successor)), TerminalCut { position: 4, time_micros: Some(40) }, [7; 32])
    }

    #[test]
    fn a_terminal_head_must_match_the_cut_successor_and_capture() {
        use crate::ended::fixtures::closed_at;

        let expected = decision(1);
        let memo = expected.memo().unwrap();
        let head = closed_at(4, memo.encode().bytes());
        assert!(expected.matches_head(&head));
        assert!(!decision(2).matches_head(&head));
        assert!(!expected.matches_head(&closed_at(5, memo.encode().bytes())));
        let other = TerminalMemo { capture_digest: [8; 32], ..memo };
        assert!(!expected.matches_head(&closed_at(4, other.encode().bytes())));
        assert!(!expected.matches_head(&closed_at(4, b"")));
        assert!(!expected.matches_head(&closed_at(4, b"damaged")));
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
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code.name,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn historical_replay_uses_only_sealed_and_dropped_records() {
        let sealed = decision(1);
        let pending = TerminalRecord::Deciding(sealed.clone());
        let refused = TerminalRecord::Refused { decision: sealed.clone(), refusal: TerminalRefusal::Gone };
        let dropped = TerminalRecord::Dropped(sealed.clone());
        assert_eq!(pending.replay(), None);
        assert_eq!(refused.replay(), None);
        assert_eq!(TerminalRecord::Sealed(sealed.clone()).replay(), Some(&sealed));
        assert_eq!(dropped.replay(), Some(&sealed));
    }

    #[test]
    fn a_terminal_record_round_trips_through_its_register_format() {
        for record in [
            TerminalRecord::Deciding(decision(1)),
            TerminalRecord::Refused { decision: decision(1), refusal: TerminalRefusal::HeadMoved { position: 5 } },
            TerminalRecord::Sealed(decision(1)),
            TerminalRecord::Dropped(decision(1)),
        ] {
            let scoped = ScopedTerminalRecord { pool: Pool::new("p"), name: "orders".into(), record, retain_until: None };
            let bytes = encode_envelope(rtdb_effects::system::entropy().as_ref(), TERMINAL_REGISTER_FORMAT, &scoped).unwrap();
            assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &bytes).unwrap(), scoped);
        }
    }
}
