//! A look at the head of one database that asks no pool and no node.
//!
//! A signed end says what a pool states. Whoever deletes on it also reads the End on the head with credentials of its own, and
//! this is that look: one read of one object, decoded and checked as the servers of RTDB do it. [`look_at_birth`] takes the signed
//! birth from the same object, for an operator of the storage domain who has to show whose database an id is.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod look_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod told_end;

mod registers;

use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::{DbRef, PoolId, Scope}};
use rtdb_log::ended::HeadEnd;
use rtdb_log::sealed_frame::SealedBirth;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use look_step::{BirthKind, EndKindTag, ReportKindTag};
use told_end::{EndKind, EndPlace, EndRead, HeadLook, NamedPlace, OwnLook, exit_code, own_look, read_end};

/// How a database ended, as its classified End says.
pub fn read_head_end(end: &HeadEnd) -> EndRead {
    read_end(match end {
        HeadEnd::Dropped => EndKind::Terminal { named: false },
        HeadEnd::Decided(_) => EndKind::Terminal { named: true },
        HeadEnd::Lost { successor } => EndKind::Lost { succeeded: successor.is_some() },
    })
}

/// The database whose head is looked at.
#[derive(Clone, Debug)]
pub struct AskedHead(DbRef);

impl AskedHead {
    /// `domain` is the storage domain of the pool of the database. A move stays in it.
    pub fn new(cell: &str, domain: &str, database: DatabaseId) -> Result<Self> {
        let invalid = |what: &str, name: &str| Anomaly::from_code(errors::DATABASE_ID, format!("{name} is not the name of a {what}"));
        let scope = Scope {
            cell: CellName::try_from(cell.to_owned()).map_err(|_| invalid("cell", cell))?,
            // The key and the check of a head name no pool, because the head says which one holds it.
            pool: PoolId::new(
                DomainName::try_from(domain.to_owned()).map_err(|_| invalid("storage domain", domain))?,
                PoolName::try_from("any".to_owned())?,
            ),
        };
        Ok(Self(scope.db(database.uuid())))
    }

    pub fn database(&self) -> &DbRef { &self.0 }
}

/// What a look found. It serializes for a program that acts on it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
pub enum HeadReport {
    Ended {
        kind: ReportedKind,
        /// The database that continues a lost one, as the End names it.
        #[serde(skip_serializing_if = "Option::is_none")]
        successor: Option<Uuid>,
        head_version: u64,
        position: u64,
        /// Whether the End stands at the version and position that the caller named. `true` where it named none.
        as_named: bool,
        /// The [`EndOrder`](rtdb_domain::end_order::EndOrder) that made the End, in hexadecimal. A signed statement names the
        /// same one. Absent where no drop order ended the database.
        #[serde(skip_serializing_if = "Option::is_none")]
        order: Option<String>,
    },
    Living,
    /// The id was retired before any birth.
    NeverBorn,
    /// Nothing is known, and least of all an end.
    Unreadable { because: String },
}

/// The kind of an end as the head alone tells it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReportedKind {
    /// Dropped, discarded or expired. The head does not say when. An ordered drop shows which order it was.
    Dropped,
    /// Other databases carry the data on.
    Ended,
    Lost,
    /// The End names no kind.
    NotStated,
}

/// A report and the exit code of a program that prints it. Zero stands only for an End at the named place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Looked {
    pub report: HeadReport,
    pub exit_code: u8,
}

/// The end and its coordinates must come from the same observation.
/// A damaged annex or a different database is a failed read.
pub enum DurableRoot {
    Unborn,
    Settled { at: EndPlace, end: Option<HeadEnd>, order: Option<String> },
}

/// A caller supplies its own authority to inspect one database.
pub trait HeadReader: Sync {
    fn root(&self, asked: &AskedHead) -> impl std::future::Future<Output = std::result::Result<DurableRoot, String>> + Send;
    fn birth(&self, asked: &AskedHead) -> impl std::future::Future<Output = BirthLook> + Send;
}

pub async fn look(reader: &(impl HeadReader + ?Sized), asked: &AskedHead, named: NamedPlace) -> Looked {
    report(reader.root(asked).await, named)
}

/// What a look for the signed birth of a database found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthLook {
    /// The birth as the first writer of the database signed it. Its seal was checked, and that its segment and a created birth
    /// itself name the asked database. Whose key signed it is for the reader to judge.
    Signed(Box<SealedBirth>),
    /// The database stands, and no writer has signed its birth yet.
    Unsigned,
    /// The id was retired before any birth.
    NeverBorn,
    /// Nothing is known.
    Unreadable { because: String },
}

impl BirthLook {
    /// The exit code of a program that prints the birth. Zero stands only for a signed one.
    pub fn exit_code(&self) -> u8 {
        let kind = match self {
            Self::Signed(_) => BirthKind::Signed,
            Self::Unsigned => BirthKind::Unsigned,
            Self::NeverBorn => BirthKind::NeverBorn,
            Self::Unreadable { .. } => BirthKind::Unreadable,
        };
        look_step::birth_exit_code(kind)
    }
}

pub async fn look_at_birth(reader: &(impl HeadReader + ?Sized), asked: &AskedHead) -> BirthLook {
    reader.birth(asked).await
}

fn head_look_and_place(shown: &std::result::Result<DurableRoot, String>) -> (HeadLook, EndPlace) {
    let zero = EndPlace { head_version: 0, position: 0 };
    match shown {
        Err(_) => (HeadLook::Unread, zero),
        Ok(DurableRoot::Unborn) => (HeadLook::Unborn, zero),
        Ok(DurableRoot::Settled { at, end, .. }) => (HeadLook::Read(end.as_ref().map_or(EndRead::Silent, read_head_end)), *at),
    }
}

fn reported_kind(end: EndRead) -> ReportedKind {
    let tag = match end {
        EndRead::Silent => EndKindTag::Silent,
        EndRead::Dropped => EndKindTag::Dropped,
        EndRead::Ended => EndKindTag::Ended,
        EndRead::Lost => EndKindTag::Lost,
        EndRead::Unexplained => EndKindTag::Unexplained,
    };
    match look_step::reported_kind_tag(tag) {
        ReportKindTag::Dropped => ReportedKind::Dropped,
        ReportKindTag::Ended => ReportedKind::Ended,
        ReportKindTag::Lost => ReportedKind::Lost,
        ReportKindTag::NotStated => ReportedKind::NotStated,
    }
}

fn ended_report(kind: EndRead, shown: std::result::Result<DurableRoot, String>, at: EndPlace, as_named: bool) -> HeadReport {
    let (successor, order) = match shown {
        Ok(DurableRoot::Settled { end: Some(HeadEnd::Lost { successor }), order, .. }) => (successor.map(|successor| successor.db), order),
        Ok(DurableRoot::Settled { order, .. }) => (None, order),
        Ok(DurableRoot::Unborn) | Err(_) => (None, None),
    };
    HeadReport::Ended {
        kind: reported_kind(kind),
        successor,
        head_version: at.head_version,
        position: at.position,
        as_named,
        order,
    }
}

fn report(shown: std::result::Result<DurableRoot, String>, named: NamedPlace) -> Looked {
    let (look, at) = head_look_and_place(&shown);
    let answer = own_look(look, at, named);
    let report = match answer {
        OwnLook::Ended(end) => ended_report(end, shown, at, true),
        OwnLook::EndedElsewhere(end) => ended_report(end, shown, at, false),
        OwnLook::Living => HeadReport::Living,
        OwnLook::NeverBorn => HeadReport::NeverBorn,
        OwnLook::Unreadable => HeadReport::Unreadable {
            because: match shown { Err(because) => because, Ok(_) => "There is no head".to_owned() },
        },
    };
    Looked { report, exit_code: exit_code(answer) }
}

#[cfg(test)]
mod tests {
    use rtdb_log::succession::Successor;

    use super::*;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    fn successor(n: u128) -> Successor { Successor { pool: asked(n).0.pool, db: Uuid::from_u128(n) } }

    fn dropped() -> std::result::Result<DurableRoot, String> { settled(HeadEnd::Dropped) }

    fn settled(end: HeadEnd) -> std::result::Result<DurableRoot, String> {
        Ok(DurableRoot::Settled { at: EndPlace { head_version: 4, position: 9 }, end: Some(end), order: None })
    }

    #[test]
    fn an_end_is_reported_with_its_kind_and_a_lost_one_with_its_successor() {
        assert_eq!(report(dropped(), NamedPlace::default()), Looked { exit_code: 0, report: HeadReport::Ended {
            kind: ReportedKind::Dropped, successor: None, head_version: 4, position: 9, as_named: true, order: None,
        } });
        let at = EndPlace { head_version: 4, position: 9 };
        let lost = |successor| ended_report(read_head_end(&HeadEnd::Lost { successor: Option::clone(&successor) }), settled(HeadEnd::Lost { successor }), at, true);
        assert_eq!(serde_json::to_value(lost(Some(successor(8)))).unwrap(), serde_json::json!({
            "answer": "ended", "kind": "lost", "successor": "00000000-0000-0000-0000-000000000008",
            "head_version": 4, "position": 9, "as_named": true,
        }));
        assert!(matches!(lost(None), HeadReport::Ended { kind: ReportedKind::NotStated, successor: None, .. }));
    }

    #[test]
    fn an_end_at_another_place_than_the_named_one_does_not_exit_with_zero() {
        let named = |head_version, position| report(dropped(), NamedPlace { head_version, position }).exit_code;
        assert_eq!([named(Some(4), Some(9)), named(Some(4), None), named(None, Some(9))], [0; 3]);
        assert_eq!([named(Some(5), Some(9)), named(Some(4), Some(8)), named(None, Some(8))], [12; 3]);
    }

    #[test]
    fn only_a_terminal_root_can_confirm_an_end() {
        let named = NamedPlace::default();
        let living = DurableRoot::Settled { at: EndPlace { head_version: 4, position: 9 }, end: None, order: None };
        assert_eq!(report(Ok(living), named).report, HeadReport::Living);
        assert_eq!(report(Ok(DurableRoot::Unborn), named).report, HeadReport::NeverBorn);
        assert_eq!(report(Err("unavailable".into()), named).exit_code, 13);
        assert!(AskedHead::new("cell", "a/b", DatabaseId([1; 16])).is_err());
    }
}
