//! Shared register access and the retained records of the original terminal protocol.
//!
//! `DatabaseLog::seal_terminal_at` selects the evidence for terminal Ends.
//! It applies Logkeeper's seal law at the exact predecessor and retains its quorum judgment for Hot loss.
//! `terminal/<cell>/<db>` supplies historical evidence to retained reads and disposal.
//! The terminal register port opens that record. After proven disposal it forgets the record and its `terminal-seal/<cell>/<db>`.

#[path = "terminal_register_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_register_step;
use terminal_register_step as step;

use logkeeper_contract::{Head, Versioned};
use rtdb_blob::RegisterSpace;
use rtdb_store::register::{
    CasOutcome, Cell, Db, Expected, Pool, RecordPlace, RegisterStore, RemovableRoot, Tagged, WriteDiscipline, check_component, decode_envelope, encode_envelope,
};
use rtdb_value::{coord::TerminalCut, error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{ended::{HeadEnd, ReadEnd}, terminal_memo::TerminalMemo};

const TERMINAL_REGISTER_FORMAT: u32 = 6;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;

pub fn component(what: &str, value: &str) -> Result<()> {
    if !step::single_component(value.as_bytes()) {
        return Err(Anomaly::from_code(rtdb_store::errors::KEY, format!("A {what} cannot contain '/'")));
    }
    check_component(value)
}

pub async fn read<T: DeserializeOwned>(store: &RegisterStore, key: &str) -> Result<Option<Tagged<T>>> {
    read_at(store, key, FORMAT).await
}

pub async fn read_at<T: DeserializeOwned>(store: &RegisterStore, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    let record = store.get_tagged(key).await?.map(|(bytes, tag)| {
        decode_envelope(format, &bytes).map(|value| Tagged { value, tag })
    });
    step::decoded(record)
}

/// Where a record of this module's format stands, for [`RegisterStore::exchange`]. A disposal may delete such a record, so a
/// read-back proves as little as that allows.
pub fn place(key: &str) -> RecordPlace<'_> { RecordPlace { key, format: FORMAT, discipline: WriteDiscipline::CasThenDelete } }

pub async fn cas<T: Serialize>(store: &RegisterStore, expected: Expected<'_>, value: &T) -> Result<CasOutcome> {
    cas_at(store, expected, value, FORMAT).await
}

pub async fn cas_at<T: Serialize>(store: &RegisterStore, expected: Expected<'_>, value: &T, format: u32) -> Result<CasOutcome> {
    store.cas(expected, encode_envelope(format, value)?).await
}

/// Shared records accessed by the cell, writer and fold.
#[derive(Clone)]
pub struct Registers {
    store: RegisterStore,
}

impl Registers {
    pub fn new(space: RegisterSpace) -> Self { Self::on(RegisterStore::new(space)) }

    /// The registers of a fresh in-memory provider leaf.
    pub fn in_memory() -> Self { Self::on(RegisterStore::in_memory()) }

    pub fn on(store: RegisterStore) -> Self { Self { store } }

    pub fn objects(&self) -> &RegisterStore { &self.store }

    pub fn terminals(&self) -> TerminalRegisters<'_> {
        TerminalRegisters { store: &self.store }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalSource {
    pub database: Db,
    pub cut: TerminalCut,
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
    Split { children: Vec<(Db, [u8; 32])>, source: Option<TerminalSource> },
}

impl TerminalDecision {
    pub fn successor(successor: Db, expected: TerminalCut, capture_digest: [u8; 32]) -> Self {
        let (successor, expected, capture_digest, retain_for) = step::successor_terms(successor, expected, capture_digest);
        Self { cause: TerminalCause::Successor(successor), expected, capture_digest, retain_for }
    }

    pub fn memo(&self) -> Option<TerminalMemo> {
        let next = match &self.cause {
            TerminalCause::Successor(db) => Some(db.0),
            TerminalCause::Split { .. } => None,
        };
        step::memo_parts(next, self.capture_digest).map(|(successor, capture_digest)| TerminalMemo { successor, capture_digest })
    }

    /// Whether `head` is the end that this decision asked for. A successor continues the log position that it expects.
    /// The children of a split fork a version, and the parent's own records can stand between it and the end. A damaged head is
    /// the end of no decision.
    pub fn matches_head(&self, head: &Versioned<Head>) -> bool {
        let Ok(Some(ReadEnd { end, cut, .. })) = ReadEnd::of(head) else { return false };
        match (&self.cause, end) {
            (TerminalCause::Successor(_), HeadEnd::Decided(memo)) =>
                cut.through.0 == self.expected.position && self.memo() == Some(memo),
            (TerminalCause::Split { children, .. }, HeadEnd::Split { children: ended }) =>
                ended.len() == children.len() && ended.iter().zip(children).all(|(child, (asked, asked_digest))|
                    child.successor.db == asked.0 && child.filter == *asked_digest),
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

const TERMINALS: RemovableRoot = RemovableRoot::new("terminal/");
const TERMINAL_SEALS: RemovableRoot = RemovableRoot::new("terminal-seal/");

fn register_key(cell: &Cell, db: Db, seal: bool) -> Result<String> {
    component("cell", cell.as_str())?;
    let root = step::key_root(seal, "terminal", "terminal-seal");
    Ok(format!("{root}/{cell}/{db}"))
}

impl TerminalRegisters<'_> {
    pub fn terminal_key(cell: &Cell, db: Db) -> Result<String> {
        register_key(cell, db, false)
    }

    /// `db`'s historical terminal register and its recorded retention terms.
    pub async fn terminal(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<ScopedTerminalRecord>>> {
        let record = read_at::<ScopedTerminalRecord>(self.store, &Self::terminal_key(cell, db)?, TERMINAL_REGISTER_FORMAT).await?;
        let Some(record) = record else { return Ok(None); };
        let check = record.value.check_retention();
        step::checked_record(record, check)
    }

    /// The drop `db`'s terminal register records, read now; `None` unless it records one.
    pub async fn terminal_dropped(&self, cell: &Cell, db: Db) -> Result<Option<TerminalDropped>> {
        Ok(step::drop_witness(self.terminal(cell, db).await?.map(|record| record.value.dropped())))
    }

    pub fn terminal_seal_key(cell: &Cell, db: Db) -> Result<String> {
        register_key(cell, db, true)
    }

    pub async fn forget_decision(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&TERMINALS.removable_key(&Self::terminal_key(cell, db)?)?).await
    }

    pub async fn forget_seal(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(&TERMINAL_SEALS.removable_key(&Self::terminal_seal_key(cell, db)?)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let old = encode_envelope(2, &TerminalRecord::Sealed(decision(1))).unwrap();
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &old).unwrap_err().code.name,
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
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code.name,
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
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code.name,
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
        assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, old.as_bytes()).unwrap_err().code.name,
            "rtdb.directory/format-unsupported");
    }

    #[test]
    fn only_a_successor_ends_at_the_position_that_its_order_expects() {
        use crate::ended::fixtures::{closed_at, lost, split_at};

        let successor = decision(2);
        let memo = successor.memo().unwrap().encode();
        assert!(successor.matches_head(&closed_at(4, memo.bytes())));
        assert!(!successor.matches_head(&closed_at(5, memo.bytes())));
        assert!(!decision(3).matches_head(&closed_at(4, memo.bytes())));
        assert!(!successor.matches_head(&closed_at(4, b"")), "a drop is no decision");

        let split = |children: &[(u128, [u8; 32])]| TerminalDecision {
            cause: TerminalCause::Split {
                children: children.iter().map(|(db, digest)| (Db(uuid::Uuid::from_u128(*db)), *digest)).collect(), source: None,
            },
            ..decision(1)
        };
        let named = [(2, [5; 32]), (3, [6; 32])];
        assert!(split(&named).matches_head(&split_at(4, &named)));
        assert!(split(&named).matches_head(&split_at(9, &named)), "the parent parked past the version its children fork");
        for other in [[(2, [5; 32]), (3, [5; 32])], [(2, [5; 32]), (4, [6; 32])]] {
            assert!(!split(&other).matches_head(&split_at(4, &named)));
        }
        assert!(!successor.matches_head(&split_at(4, &named)));
        assert!(!successor.matches_head(&lost(Some(2))));
        let mut damaged = split_at(4, &named);
        damaged.annex = bytes::Bytes::new();
        assert!(!split(&named).matches_head(&damaged));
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
            let bytes = encode_envelope(TERMINAL_REGISTER_FORMAT, &scoped).unwrap();
            assert_eq!(decode_envelope::<ScopedTerminalRecord>(TERMINAL_REGISTER_FORMAT, &bytes).unwrap(), scoped);
        }
    }
}
