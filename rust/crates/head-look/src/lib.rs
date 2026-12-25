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
pub mod told_end;

use logkeeper::{Objects, RegisterError, locator::head_key};
use logkeeper_contract::{CellId, DbId, DbRef, DomainId, EndCause, Head, PoolId, PoolName, Refusal, UnbornFenceReceipt, Versioned};
use rtdb_log::{head_annex::HeadAnnex, sealed_frame::SealedBirth};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use uuid::Uuid;

use told_end::{EndKind, EndPlace, EndRead, HeadLook, NamedPlace, OwnLook, exit_code, own_look, read_end};

/// How the database of `head` ended, as the End on it says.
pub fn end_of(head: &Head) -> EndRead {
    match head {
        Head::End { cause, .. } => read_cause(cause),
        Head::Hot { .. } | Head::Cold(..) => EndRead::Silent,
    }
}

/// How a database ended, as the cause of its End says.
pub fn read_cause(cause: &EndCause) -> EndRead {
    read_end(match cause {
        EndCause::Terminal { memo, .. } => EndKind::Terminal { named: !memo.is_empty() },
        EndCause::Split { .. } => EndKind::Split,
        EndCause::Lost { successor } => EndKind::Lost { succeeded: successor.is_some() },
    })
}

/// The database whose head is looked at.
#[derive(Clone, Debug)]
pub struct AskedHead(DbRef);

impl AskedHead {
    /// `domain` is the storage domain of the pool of the database. A move stays in it.
    pub fn new(cell: &str, domain: &str, database: DatabaseId) -> Result<Self> {
        let invalid = |what: &str, name: &str| Anomaly::from_code(errors::DATABASE_ID, format!("{name} is not the name of a {what}"));
        Ok(Self(DbRef {
            cell: CellId::new(cell).ok_or_else(|| invalid("cell", cell))?,
            // The key and the check of a head name no pool, because the head says which one holds it.
            pool: PoolId::new(
                DomainId::new(domain).ok_or_else(|| invalid("storage domain", domain))?,
                PoolName::new("any").ok_or_else(|| invalid("pool", "any"))?,
            ),
            db: DbId(database.uuid().as_u128()),
        }))
    }

    /// The one object that is read: `head/<domain>/<hh>/<database>` in the bucket of the registers.
    pub fn key(&self) -> String { head_key(&self.0) }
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
        /// The [`EndOrder`](rtdb_value::end_order::EndOrder) that made the End, in hexadecimal. A signed statement names the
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

/// Reads the head of `asked` once from `objects`, the bucket of the cell's registers.
pub async fn look(objects: &dyn Objects, asked: &AskedHead, named: NamedPlace) -> Looked {
    let found = match objects.get(&asked.key()).await {
        Ok(Some((bytes, _))) => read(asked, &bytes),
        Ok(None) => Err(NO_OBJECT.to_owned()),
        Err(error) => Err(unread(&error)),
    };
    report(found, named)
}

const NO_OBJECT: &str = "The store holds no such object";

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
        match self {
            Self::Signed(_) => 0,
            Self::Unsigned => 10,
            Self::NeverBorn => 11,
            Self::Unreadable { .. } => 13,
        }
    }
}

/// Reads the head of `asked` once from `objects` and answers the signed birth in it, and nothing else that the head holds. The
/// birth stays on a head that ended.
pub async fn look_at_birth(objects: &dyn Objects, asked: &AskedHead) -> BirthLook {
    match objects.get(&asked.key()).await {
        Ok(Some((bytes, _))) => read_birth(asked, &bytes),
        Ok(None) => BirthLook::Unreadable { because: NO_OBJECT.to_owned() },
        Err(error) => BirthLook::Unreadable { because: unread(&error) },
    }
}

fn read_birth(asked: &AskedHead, bytes: &[u8]) -> BirthLook {
    let damaged = match rtdb_log::scoped_head::decode_written_birth(&asked.0, bytes) {
        Ok(Some(birth)) if names_another(&birth, asked) => true,
        Ok(Some(birth)) => return BirthLook::Signed(Box::new(birth)),
        Ok(None) => false,
        // It is whole, and this build can't read it.
        Err(Refusal::JudgeRefused { code, detail }) => return BirthLook::Unreadable { because: format!("{code}: {detail}") },
        Err(_) => true,
    };
    // Without a birth only the head itself names the database.
    match read(asked, bytes) {
        Ok(Found::Unborn) => BirthLook::NeverBorn,
        Ok(Found::Settled(_)) if damaged =>
            BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
        Ok(Found::Settled(_)) => BirthLook::Unsigned,
        Err(because) => BirthLook::Unreadable { because },
    }
}

/// Whether the birth that the header states is the creation of another database than the asked one.
fn names_another(birth: &SealedBirth, asked: &AskedHead) -> bool {
    birth.created().is_some_and(|(created, _)| created.0 != asked.0.db.0.to_be_bytes())
}

fn unread(error: &RegisterError) -> String {
    match error {
        RegisterError::Denied { .. } =>
            "The store refused the read. Without the right to list it refuses a missing object in the same way".to_owned(),
        RegisterError::Busy | RegisterError::Ambiguous => "The store did not answer. Try again".to_owned(),
        // The text of the store names its own requests and hosts, and is no answer to print.
        RegisterError::Lost | RegisterError::Failed(_) | RegisterError::Refused { .. } | RegisterError::Unprovisioned { .. } =>
            "The store answered with an error that says nothing about the object. Check the bucket, the region and the endpoint"
                .to_owned(),
    }
}

/// What stands under the head of a database.
enum Found {
    Unborn,
    Settled(Versioned<Head>),
}

fn read(asked: &AskedHead, bytes: &[u8]) -> std::result::Result<Found, String> {
    let foreign = || "The object names another cell, storage domain or database".to_owned();
    if let Some(receipt) = UnbornFenceReceipt::decode(bytes) {
        return if receipt.child.same_database(&asked.0) { Ok(Found::Unborn) } else { Err(foreign()) };
    }
    let record = rtdb_log::scoped_head::decode_head_record(bytes)
        .ok_or("The object is damaged, has a format that this build does not know, or carries a restore under way")?;
    if !record.db.same_database(&asked.0) { return Err(foreign()); }
    Ok(Found::Settled(record.into()))
}

fn report(found: std::result::Result<Found, String>, named: NamedPlace) -> Looked {
    // An annex that cannot be read could hide the order, so nothing is told of such a head.
    let (found, order) = match found {
        Ok(Found::Settled(head)) => match HeadAnnex::decode(&head.annex) {
            Some(annex) => (Ok(Found::Settled(head)), annex.end_order),
            None => (Err("The annex of the head is damaged or has a format that this build does not know".to_owned()), None),
        },
        found => (found, None),
    };
    let (look, at) = match &found {
        Err(_) => (HeadLook::Unread, None),
        Ok(Found::Unborn) => (HeadLook::Unborn, None),
        Ok(Found::Settled(head)) => (
            HeadLook::Read(end_of(&head.value)),
            Some(EndPlace { head_version: head.version.0, position: head.value.recorded().0 }),
        ),
    };
    let at = at.unwrap_or(EndPlace { head_version: 0, position: 0 });
    let answer = own_look(look, at, named);
    let ended = |end: EndRead, as_named: bool| HeadReport::Ended {
        kind: match end {
            EndRead::Dropped => ReportedKind::Dropped,
            EndRead::Ended => ReportedKind::Ended,
            EndRead::Lost => ReportedKind::Lost,
            EndRead::Unexplained | EndRead::Silent => ReportedKind::NotStated,
        },
        successor: match &found {
            Ok(Found::Settled(Versioned { value: Head::End { cause: EndCause::Lost { successor: Some((_, successor)) }, .. }, .. })) =>
                Some(Uuid::from_u128(successor.0)),
            _ => None,
        },
        head_version: at.head_version, position: at.position, as_named,
        order: order.map(|order| rtdb_value::ordered_hex::hex_bytes(order.bytes())),
    };
    let report = match answer {
        OwnLook::Ended(end) => ended(end, true),
        OwnLook::EndedElsewhere(end) => ended(end, false),
        OwnLook::Living => HeadReport::Living,
        OwnLook::NeverBorn => HeadReport::NeverBorn,
        OwnLook::Unreadable => HeadReport::Unreadable { because: found.err().unwrap_or_else(|| "There is no head".to_owned()) },
    };
    Looked { report, exit_code: exit_code(answer) }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{FeedKey, HeadVersion, Lsn, RootBasis};

    use super::*;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    fn ended(cause: EndCause) -> std::result::Result<Found, String> {
        let value = Head::End { end: Lsn(9), root: None, chain: [0; 32], basis: RootBasis::Empty, cause, last_masking: Lsn(0) };
        Ok(Found::Settled(Versioned { value, version: HeadVersion(4), annex: Bytes::new(), pool: asked(7).0.pool }))
    }

    #[test]
    fn an_end_is_reported_with_its_kind_and_a_lost_one_with_its_successor() {
        let dropped = report(ended(EndCause::Terminal { last: None, held: None, memo: Bytes::new() }), NamedPlace::default());
        assert_eq!(dropped, Looked { exit_code: 0, report: HeadReport::Ended {
            kind: ReportedKind::Dropped, successor: None, head_version: 4, position: 9, as_named: true, order: None,
        } });
        let heir = Some((asked(8).0.pool, DbId(8)));
        let lost = report(ended(EndCause::Lost { successor: heir }), NamedPlace::default());
        assert_eq!(serde_json::to_value(&lost.report).unwrap(), serde_json::json!({
            "answer": "ended", "kind": "lost", "successor": "00000000-0000-0000-0000-000000000008",
            "head_version": 4, "position": 9, "as_named": true,
        }));
        let silent = report(ended(EndCause::Lost { successor: None }), NamedPlace::default());
        assert!(matches!(silent.report, HeadReport::Ended { kind: ReportedKind::NotStated, successor: None, .. }));
    }

    #[test]
    fn an_end_at_another_place_than_the_named_one_does_not_exit_with_zero() {
        let end = || ended(EndCause::Terminal { last: None, held: None, memo: Bytes::new() });
        let named = |head_version, position| report(end(), NamedPlace { head_version, position }).exit_code;
        assert_eq!([named(Some(4), Some(9)), named(Some(4), None), named(None, Some(9))], [0; 3]);
        assert_eq!([named(Some(5), Some(9)), named(Some(4), Some(8)), named(None, Some(8))], [12; 3]);
    }

    #[test]
    fn what_cannot_be_read_or_names_another_database_is_no_end() {
        let fence = |n: u128| UnbornFenceReceipt {
            child: asked(n).0, feed_key: FeedKey::new(b"key".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.bytes();
        let look = |bytes: &[u8]| report(read(&asked(7), bytes), NamedPlace::default());
        assert_eq!(look(&fence(7)), Looked { report: HeadReport::NeverBorn, exit_code: 11 });
        for bytes in [fence(8), Vec::new(), b"rtdb/head-current/v9".to_vec()] {
            let looked = look(&bytes);
            assert!(matches!(looked.report, HeadReport::Unreadable { .. }), "{looked:?}");
            assert_eq!(looked.exit_code, 13);
        }
        assert!(!unread(&RegisterError::Failed("host-7".into())).contains("host-7"));
        for error in [RegisterError::Busy, RegisterError::Failed("x".into())] {
            assert_eq!(report(Err(unread(&error)), NamedPlace::default()).exit_code, 13);
        }
    }

    #[test]
    fn only_a_signed_birth_of_the_asked_database_exits_with_zero() {
        let fence = |n: u128| UnbornFenceReceipt {
            child: asked(n).0, feed_key: FeedKey::new(b"key".to_vec()).unwrap(), reservation: [1; 32], decision: [2; 32],
        }.bytes();
        assert_eq!(read_birth(&asked(7), &fence(7)), BirthLook::NeverBorn);
        for bytes in [fence(8), Vec::new(), b"rtdb/head-current/v9".to_vec()] {
            let looked = read_birth(&asked(7), &bytes);
            assert!(matches!(looked, BirthLook::Unreadable { .. }), "{looked:?}");
            assert_eq!(looked.exit_code(), 13);
        }
        assert_eq!([BirthLook::Unsigned.exit_code(), BirthLook::NeverBorn.exit_code()], [10, 11]);
    }

    #[test]
    fn the_key_names_the_storage_domain_and_the_database() {
        assert_eq!(asked(7).key(), format!("head/domain/{}/{:032x}", &asked(7).key()[12..14], 7));
        assert!(AskedHead::new("cell", "a/b", DatabaseId([1; 16])).is_err());
    }
}
