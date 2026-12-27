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

use logkeeper::{Objects, RegisterError, locator::head_key};
use logkeeper_contract::{Head, ReadResult, Refusal, Versioned};
use rtdb_domain::{names::{CellName, DomainName, PoolName}, placement::{DbRef, PoolId, Scope}};
use rtdb_log::ended::{HeadEnd, head_end};
use rtdb_log::head_annex::HeadAnnex;
use rtdb_log::log_address;
use rtdb_log::sealed_frame::SealedBirth;
use rtdb_frame_evidence::unborn::UnbornFenceReceipt;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use uuid::Uuid;

use look_step::{BirthDecode, BirthKind, BirthResolution, EndKindTag, HeadState, ReportKindTag};
use told_end::{EndKind, EndPlace, EndRead, HeadLook, NamedPlace, OwnLook, exit_code, own_look, read_end};

/// How the database of `head` ended, as the End and the succession on it say. It refuses a head whose annex cannot be read,
/// because the annex says whether other databases carry the data on.
pub fn end_of(head: &Versioned<Head>) -> ReadResult<EndRead> {
    Ok(head_end(head)?.as_ref().map_or(EndRead::Silent, read_head_end))
}

/// How a database ended, as its classified End says.
pub fn read_head_end(end: &HeadEnd) -> EndRead {
    read_end(match end {
        HeadEnd::Dropped => EndKind::Terminal { named: false },
        HeadEnd::Decided(_) => EndKind::Terminal { named: true },
        HeadEnd::Split { .. } => EndKind::Split,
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

    /// The one object that is read: `head/<domain>/<hh>/<database>` in the bucket of the registers.
    pub fn key(&self) -> String { head_key(&log_address::log_ref(&self.0)) }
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
        let kind = match self {
            Self::Signed(_) => BirthKind::Signed,
            Self::Unsigned => BirthKind::Unsigned,
            Self::NeverBorn => BirthKind::NeverBorn,
            Self::Unreadable { .. } => BirthKind::Unreadable,
        };
        look_step::birth_exit_code(kind)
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

fn decode_birth_step(asked: &AskedHead, bytes: &[u8]) -> (Option<SealedBirth>, Option<String>, BirthDecode) {
    match rtdb_log::scoped_head::decode_written_birth(&asked.0, bytes) {
        Ok(Some(birth)) if names_another(&birth, asked) => (None, None, BirthDecode::SignedForeign),
        Ok(Some(birth)) => (Some(birth), None, BirthDecode::SignedOwn),
        Ok(None) => (None, None, BirthDecode::Absent),
        // It is whole, and this build can't read it.
        Err(Refusal::JudgeRefused { code, detail }) => (None, Some(format!("{code}: {detail}")), BirthDecode::JudgeRefused),
        Err(_) => (None, None, BirthDecode::OtherError),
    }
}

fn finish_immediate_birth(decision: BirthResolution, birth: Option<SealedBirth>, refusal: Option<String>) -> BirthLook {
    match (decision, birth, refusal) {
        (BirthResolution::ReturnSigned, Some(birth), _) => BirthLook::Signed(Box::new(birth)),
        (BirthResolution::ReturnJudgeRefused, _, Some(because)) => BirthLook::Unreadable { because },
        _ => BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
    }
}

fn finish_fallback_birth(decision: BirthResolution, head_read: std::result::Result<Found, String>) -> BirthLook {
    match decision {
        BirthResolution::ReturnNeverBorn => BirthLook::NeverBorn,
        BirthResolution::ReturnUnsigned => BirthLook::Unsigned,
        BirthResolution::ReturnDamaged =>
            BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
        BirthResolution::ReturnHeadError => match head_read {
            Err(because) => BirthLook::Unreadable { because },
            Ok(_) => BirthLook::Unreadable { because: "There is no head".to_owned() },
        },
        BirthResolution::ReturnSigned | BirthResolution::ReturnJudgeRefused =>
            BirthLook::Unreadable { because: "The birth on the head is damaged or is that of another database".to_owned() },
    }
}

fn read_birth(asked: &AskedHead, bytes: &[u8]) -> BirthLook {
    let (birth, refusal, decoded) = decode_birth_step(asked, bytes);
    if let Some(decision) = look_step::birth_decode_immediate(decoded) {
        return finish_immediate_birth(decision, birth, refusal);
    }
    let damaged = look_step::birth_decode_damaged(decoded);
    // Without a birth only the head itself names the database.
    let head_read = read(asked, bytes);
    let state = match &head_read {
        Ok(Found::Unborn) => HeadState::Unborn,
        Ok(Found::Settled(_)) => HeadState::Settled,
        Err(_) => HeadState::Unreadable,
    };
    finish_fallback_birth(look_step::birth_fallback_resolution(damaged, state), head_read)
}

/// Whether the birth that the header states is the creation of another database than the asked one.
fn names_another(birth: &SealedBirth, asked: &AskedHead) -> bool {
    look_step::birth_names_other(birth.created().map(|(created, _)| created.0 == *asked.0.db.as_bytes()))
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
    let record = rtdb_log::scoped_head::decode_public_head(bytes)
        .ok_or("The object is damaged or has a format that this build does not know")?;
    if !log_address::names(&record.log_ref, &asked.0) { return Err(foreign()); }
    Ok(Found::Settled(record.into()))
}

/// What a report tells of a head.
enum Shown {
    Unborn,
    Settled { at: EndPlace, end: Option<HeadEnd>, order: Option<String> },
}

/// An annex that cannot be read could hide the order or the successors, so nothing is told of such a head.
fn shown(found: Found) -> std::result::Result<Shown, String> {
    let Found::Settled(head) = found else { return Ok(Shown::Unborn) };
    let damaged = || "The annex of the head is damaged or has a format that this build does not know".to_owned();
    let annex = HeadAnnex::decode(&head.annex);
    if !look_step::annex_required_ok(true, annex.is_some()) { return Err(damaged()); }
    Ok(Shown::Settled {
        at: EndPlace { head_version: head.version.0, position: head.value.recorded().0 },
        end: head_end(&head).map_err(|_| damaged())?,
        order: annex.and_then(|annex| annex.end_order).map(|order| rtdb_value::ordered_hex::hex_bytes(order.bytes())),
    })
}

fn head_look_and_place(shown: &std::result::Result<Shown, String>) -> (HeadLook, EndPlace) {
    let zero = EndPlace { head_version: 0, position: 0 };
    match shown {
        Err(_) => (HeadLook::Unread, zero),
        Ok(Shown::Unborn) => (HeadLook::Unborn, zero),
        Ok(Shown::Settled { at, end, .. }) => (HeadLook::Read(end.as_ref().map_or(EndRead::Silent, read_head_end)), *at),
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

fn ended_report(kind: EndRead, shown: std::result::Result<Shown, String>, at: EndPlace, as_named: bool) -> HeadReport {
    let (successor, order) = match shown {
        Ok(Shown::Settled { end: Some(HeadEnd::Lost { successor }), order, .. }) => (successor.map(|successor| successor.db), order),
        Ok(Shown::Settled { order, .. }) => (None, order),
        Ok(Shown::Unborn) | Err(_) => (None, None),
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

fn report(found: std::result::Result<Found, String>, named: NamedPlace) -> Looked {
    let shown = found.and_then(shown);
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
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, EndCause, FeedKey, HeadVersion, Lsn, SealedCut};
    use rtdb_log::{EvidenceDigest, head_annex::Control, succession::{SplitChild, Succession, Successor}};

    use super::*;

    fn asked(n: u128) -> AskedHead { AskedHead::new("cell", "domain", DatabaseId(n.to_be_bytes())).unwrap() }

    fn successor(n: u128) -> Successor { Successor { pool: asked(n).0.pool, db: Uuid::from_u128(n) } }

    fn closed(memo: Bytes, succession: Option<Succession>) -> Versioned<Head> {
        let control = Some(Control::Terminal { digest: EvidenceDigest::stored([8; 32]) });
        Versioned {
            value: Head::Ended {
                cut: SealedCut { through: Lsn(9), chain: [0; 32], opaque_root_digest: [0; 32] },
                cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo },
            },
            version: HeadVersion(4),
            annex: HeadAnnex { control, succession, ..HeadAnnex::default() }.encode().unwrap(),
            owner: log_address::group_id(&asked(7).0.pool),
        }
    }

    fn dropped() -> std::result::Result<Found, String> { Ok(Found::Settled(closed(Bytes::new(), None))) }

    fn settled(end: HeadEnd) -> std::result::Result<Shown, String> {
        Ok(Shown::Settled { at: EndPlace { head_version: 4, position: 9 }, end: Some(end), order: None })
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
    fn a_split_is_never_reported_as_a_drop() {
        let children = [8, 9].map(|child| SplitChild { successor: successor(child), filter: [1; 32] }).to_vec();
        let split = closed(Bytes::from_static(b"rtdb/split-end/v1\0"), Some(Succession::Split { children }));
        assert_eq!(end_of(&split).unwrap(), EndRead::Ended);
        let unread = Versioned { annex: Bytes::from_static(b"damaged"), ..split };
        assert!(end_of(&unread).is_err());
        let looked = report(Ok(Found::Settled(unread)), NamedPlace::default());
        assert!(matches!(looked, Looked { report: HeadReport::Unreadable { .. }, exit_code: 13 }), "{looked:?}");
    }

    #[test]
    fn an_end_at_another_place_than_the_named_one_does_not_exit_with_zero() {
        let named = |head_version, position| report(dropped(), NamedPlace { head_version, position }).exit_code;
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
