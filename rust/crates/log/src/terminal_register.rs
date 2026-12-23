//! Shared register access and the retained records of the original terminal protocol.
//!
//! `DatabaseLog::seal_terminal_at` selects the evidence for terminal Ends.
//! It applies Logkeeper's seal law at the exact predecessor and retains its quorum judgment for Hot loss.
//! `terminal/<cell>/<db>` and `terminal-seal/<cell>/<db>` supply historical evidence to retained reads and disposal.
//! The terminal register port opens those records and forgets them after proven disposal.

use logkeeper_contract::{EndCause, Head};
use rtdb_blob::{RegisterSpace, Tag};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool, RegisterStore, Tagged, check_component, decode_envelope, encode_envelope};
use rtdb_value::{coord::TerminalCut, error::{Anomaly, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{fence_backed::FenceBacked, terminal_memo::TerminalMemo};

const TERMINAL_REGISTER_FORMAT: u32 = 6;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;
const SEAL_REGISTER_FORMAT: u32 = 2;

pub fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::from_code(rtdb_store::errors::KEY, format!("A {what} cannot contain '/'")));
    }
    check_component(value)
}

pub async fn read<T: DeserializeOwned>(store: &RegisterStore, key: &str) -> Result<Option<Tagged<T>>> {
    read_at(store, key, FORMAT).await
}

pub async fn read_at<T: DeserializeOwned>(store: &RegisterStore, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    match store.get_tagged(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode_envelope(format, &bytes)?, tag })),
    }
}

pub async fn cas<T: Serialize>(store: &RegisterStore, key: &str, observed: Option<&Tag>, value: &T) -> Result<CasOutcome> {
    cas_at(store, key, observed, value, FORMAT).await
}

pub async fn cas_at<T: Serialize>(store: &RegisterStore, key: &str, observed: Option<&Tag>, value: &T, format: u32) -> Result<CasOutcome> {
    store.cas(key, observed, encode_envelope(format, value)?).await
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

    /// Whether `head` is the end that this decision asked for. A successor continues the log position that it expects.
    /// The children of a split fork a version, and the parent's own records can stand between it and the end.
    pub fn matches_head(&self, head: &Head) -> bool {
        let Head::End { end, cause, .. } = head else { return false };
        match (&self.cause, cause) {
            (TerminalCause::Successor(_), EndCause::Terminal { memo, .. }) =>
                end.0 == self.expected.position && self.memo().is_some_and(|expected| expected.encode().bytes() == memo),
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

/// The evidence retained for a positive-cut terminal decision.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TerminalEvidence {
    /// The writer seal and its segment genesis, encoded as `WriterSeal::bytes`.
    Exact(Vec<u8>),
    /// The decision's parked epoch and chain, with the checkpoint read from the parked-seal register.
    FenceBacked { writer_epoch: u64, chain: [u8; 32], parked: FenceBacked },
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

impl TerminalRegisters<'_> {
    pub fn terminal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("terminal/{cell}/{db}"))
    }

    /// `db`'s historical terminal register and its recorded retention terms.
    pub async fn terminal(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<ScopedTerminalRecord>>> {
        let record = read_at::<ScopedTerminalRecord>(self.store, &Self::terminal_key(cell, db)?, TERMINAL_REGISTER_FORMAT).await?;
        if let Some(record) = &record { record.value.check_retention()?; }
        Ok(record)
    }

    /// The drop `db`'s terminal register records, read now; `None` unless it records one.
    pub async fn terminal_dropped(&self, cell: &Cell, db: Db) -> Result<Option<TerminalDropped>> {
        Ok(self.terminal(cell, db).await?.and_then(|record| record.value.dropped()))
    }

    pub fn terminal_seal_key(cell: &Cell, db: Db) -> Result<String> {
        component("cell", cell.as_str())?;
        Ok(format!("terminal-seal/{cell}/{db}"))
    }

    /// The seal kept for `db`'s decision, if one was.
    pub async fn terminal_seal(&self, cell: &Cell, db: Db) -> Result<Option<TerminalEvidence>> {
        Ok(read_at::<TerminalEvidence>(self.store, &Self::terminal_seal_key(cell, db)?, SEAL_REGISTER_FORMAT).await?.map(|kept| kept.value))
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
        assert_eq!(decode_envelope::<TerminalEvidence>(SEAL_REGISTER_FORMAT, old).unwrap_err().code.name,
            "rtdb.directory/format-unsupported");
    }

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
        use logkeeper_contract::{CellId, DbId, DbRef, Lsn, RootBasis};

        let end = |at, cause| Head::End { end: Lsn(at), root: None, chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) };
        let successor = decision(2);
        let memo = successor.memo().unwrap().encode().bytes().clone();
        let terminal = |at| end(at, EndCause::Terminal { last: None, held: None, memo: memo.clone() });
        assert!(successor.matches_head(&terminal(4)));
        assert!(!successor.matches_head(&terminal(5)));

        let child = |id: u128| DbRef { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool"), db: DbId(id) };
        let named = |digest| (Db(uuid::Uuid::from_u128(2)), digest);
        let split = TerminalDecision { cause: TerminalCause::Split { children: vec![named([5; 32])], source: None }, ..decision(1) };
        let ended = |at| end(at, EndCause::Split { successors: vec![(child(2), [5; 32])] });
        assert!(split.matches_head(&ended(4)));
        assert!(split.matches_head(&ended(9)), "the parent parked past the version its children fork");
        let other = TerminalDecision { cause: TerminalCause::Split { children: vec![named([6; 32])], source: None }, ..decision(1) };
        assert!(!other.matches_head(&ended(4)));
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
