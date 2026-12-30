//! A look at the standing of one database that asks no pool and no node.
//!
//! A signed end says what a pool states. Whoever deletes on it also reads the recorded end with credentials of its own, and
//! this is that look. A [`HeadReader`] reads the standing record of the cell beside the state of the log, and this module decides
//! what that says. [`look_at_birth`] takes the birth evidence from the same record, for an operator of the storage domain who
//! has to show whose database an id is.

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod look_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod told_end;

use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::{DbRef, PoolId, Scope}};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};

use look_step::BirthKind;
pub use told_end::ReportedKind;
use told_end::{EndKind, EndPlace, EndRead, NamedPlace, OwnLook, RootRead, exit_code, own_look, read_end};

/// The end that the standing of a database records. A closed or lost log alone never says why it ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeadEnd {
    Dropped,
    /// Another database carries the data on.
    Decided,
    Lost { successor: Option<DatabaseId> },
}

/// How a database ended, as its recorded end says.
pub fn read_head_end(end: &HeadEnd) -> EndRead {
    read_end(match end {
        HeadEnd::Dropped => EndKind::Terminal { named: false },
        HeadEnd::Decided => EndKind::Terminal { named: true },
        HeadEnd::Lost { successor } => EndKind::Lost { succeeded: successor.is_some() },
    })
}

/// The database whose standing is looked at.
#[derive(Clone, Debug)]
pub struct AskedHead(DbRef);

impl AskedHead {
    /// `domain` is the storage domain of the pool of the database.
    pub fn new(cell: &str, domain: &str, database: DatabaseId) -> Result<Self> {
        let invalid = |what: &str, name: &str| Anomaly::from_code(errors::DATABASE_ID, format!("{name} is not the name of a {what}"));
        let scope = Scope {
            cell: CellName::try_from(cell.to_owned()).map_err(|_| invalid("cell", cell))?,
            // A look names no pool, because the standing says which one holds the database.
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
        #[serde(skip_serializing_if = "Option::is_none", serialize_with = "serialize_successor")]
        successor: Option<DatabaseId>,
        /// The revision of the standing record.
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

fn serialize_successor<S: serde::Serializer>(id: &Option<DatabaseId>, serializer: S) -> std::result::Result<S::Ok, S::Error> {
    serde::Serialize::serialize(&id.map(DatabaseId::uuid), serializer)
}

/// A report and the exit code of a program that prints it. Zero stands only for an End at the named place.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Looked {
    pub report: HeadReport,
    pub exit_code: u8,
}

/// The end and its coordinates must come from the same observation.
/// A damaged record, one of a different database, or one that contradicts the log is a failed read.
pub enum SeenHead {
    Unborn,
    Settled { at: EndPlace, end: Option<HeadEnd>, order: Option<String> },
}

/// A caller supplies its own authority to inspect one database.
pub trait HeadReader: Sync {
    fn root(&self, asked: &AskedHead) -> impl std::future::Future<Output = std::result::Result<SeenHead, String>> + Send;
    fn birth(&self, asked: &AskedHead) -> impl std::future::Future<Output = BirthLook> + Send;
}

pub async fn look(reader: &(impl HeadReader + ?Sized), asked: &AskedHead, named: NamedPlace) -> Looked {
    report(reader.root(asked).await, named)
}

/// What a look for the signed birth of a database found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthLook {
    /// The birth evidence that the standing keeps. The reader checked that it belongs to the asked database.
    Signed(Box<[u8]>),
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

fn root_read(shown: std::result::Result<SeenHead, String>) -> RootRead<DatabaseId, String, String> {
    match shown {
        Err(because) => RootRead::Unread(because),
        Ok(SeenHead::Unborn) => RootRead::Unborn,
        Ok(SeenHead::Settled { at, end, order }) => {
            let read = end.as_ref().map_or(EndRead::Silent, read_head_end);
            let successor = match end {
                Some(HeadEnd::Lost { successor }) => successor,
                Some(HeadEnd::Dropped | HeadEnd::Decided) | None => None,
            };
            RootRead::Settled { at, end: read, successor, order }
        }
    }
}

fn report(shown: std::result::Result<SeenHead, String>, named: NamedPlace) -> Looked {
    let answer = own_look(root_read(shown), named);
    let exit_code = exit_code(&answer);
    let report = match answer {
        OwnLook::Ended { kind, at, as_named, successor, order } => HeadReport::Ended {
            kind, successor, head_version: at.head_version, position: at.position, as_named, order,
        },
        OwnLook::Living => HeadReport::Living,
        OwnLook::NeverBorn => HeadReport::NeverBorn,
        OwnLook::Unreadable(because) => HeadReport::Unreadable { because },
    };
    Looked { report, exit_code }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    fn successor(n: u128) -> DatabaseId { DatabaseId(n.to_be_bytes()) }

    fn dropped() -> std::result::Result<SeenHead, String> { settled(HeadEnd::Dropped) }

    fn settled(end: HeadEnd) -> std::result::Result<SeenHead, String> {
        Ok(SeenHead::Settled { at: EndPlace { head_version: 4, position: 9 }, end: Some(end), order: None })
    }

    #[test]
    fn only_a_recorded_drop_is_printed_as_dropped() {
        let kinds = [EndRead::Dropped, EndRead::Ended, EndRead::Lost, EndRead::Unexplained, EndRead::Silent];
        assert_eq!(serde_json::to_value(kinds.map(told_end::reported_kind)).unwrap(),
            serde_json::json!(["dropped", "ended", "lost", "not_stated", "not_stated"]));
    }

    #[test]
    fn an_end_is_reported_with_its_kind_and_a_lost_one_with_its_successor() {
        assert_eq!(report(dropped(), NamedPlace::default()), Looked { exit_code: 0, report: HeadReport::Ended {
            kind: ReportedKind::Dropped, successor: None, head_version: 4, position: 9, as_named: true, order: None,
        } });
        let lost = |successor| report(settled(HeadEnd::Lost { successor }), NamedPlace::default()).report;
        assert_eq!(serde_json::to_value(lost(Some(successor(8)))).unwrap(), serde_json::json!({
            "answer": "ended", "kind": "lost", "successor": "00000000-0000-0000-0000-000000000008",
            "head_version": 4, "position": 9, "as_named": true,
        }));
        assert!(matches!(lost(None), HeadReport::Ended { kind: ReportedKind::NotStated, successor: None, .. }));
    }

    #[test]
    fn a_mismatch_preserves_the_observed_place_and_order_and_a_failed_read_keeps_its_reason() {
        let root = SeenHead::Settled {
            at: EndPlace { head_version: 7, position: 11 },
            end: Some(HeadEnd::Dropped),
            order: Some("abc0".into()),
        };
        let named = NamedPlace { head_version: Some(8), position: Some(11) };
        assert_eq!(report(Ok(root), named), Looked { exit_code: 12, report: HeadReport::Ended {
            kind: ReportedKind::Dropped, successor: None, head_version: 7, position: 11, as_named: false, order: Some("abc0".into()),
        } });
        assert_eq!(report(Err("denied".into()), named), Looked {
            exit_code: 13, report: HeadReport::Unreadable { because: "denied".into() },
        });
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
        let living = SeenHead::Settled { at: EndPlace { head_version: 4, position: 9 }, end: None, order: None };
        assert_eq!(report(Ok(living), named).report, HeadReport::Living);
        assert_eq!(report(Ok(SeenHead::Unborn), named).report, HeadReport::NeverBorn);
        assert_eq!(report(Err("unavailable".into()), named).exit_code, 13);
        assert!(AskedHead::new("cell", "a/b", DatabaseId([1; 16])).is_err());
    }

    #[test]
    fn only_a_signed_birth_exits_with_zero() {
        let looks = [
            BirthLook::Signed(Box::from(&b"birth"[..])), BirthLook::Unsigned, BirthLook::NeverBorn,
            BirthLook::Unreadable { because: "denied".into() },
        ];
        assert_eq!(looks.map(|look| look.exit_code()), [0, 10, 11, 13]);
    }
}
