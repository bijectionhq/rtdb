#[path = "count_contributors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod count_contributors_step;
use count_contributors_step as step;

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible};

use rtdb_index::projection::VersionId;
use rtdb_storage_encoding::read_token::{AnswerReadToken, TokenPayload};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

use rtdb_schema::model::{Row, Value};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ascent;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame;
pub mod row;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod value_bytes;

use row::Projected;
pub(crate) use value_bytes::{shown_columns, shown_value};

pub use cursor::{PAGE_OCCURRENCES, Position, admits_page};
/// The most frame bytes one page carries. The transport's framing and [`Page::next`] are outside it.
pub const PAGE_BYTES: usize = 1 << 20;

/// The existing authenticated held-answer pair, with a metadata projection and the position after which to resume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Request {
    pub witness: crate::replay::QueryWitness,
    pub columns: BTreeSet<String>,
    /// Absent for the first page. Echo [`Page::next`] thereafter.
    pub after: Option<Position>,
}

impl Position {
    /// Whether a row sorts strictly after this position.
    pub fn precedes(&self, row: &Row) -> bool {
        cursor::precedes(&self.key, self.valid_from, &row.key(), row.valid.from)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Occurrence {
    pub version: VersionId,
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contributor {
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub label: Option<Vec<u8>>,
    pub units: BTreeSet<Vec<u8>>,
    pub valid: rtdb_schema::model::ValidTime,
    pub columns: BTreeMap<String, Value>,
    /// Only a retained committed input can authorize strict occurrence reuse.
    pub occurrence: Option<Occurrence>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub contributors: Vec<Contributor>,
    /// Present while contributors remain after this page.
    pub next: Option<Position>,
    /// The exact bytes of this page's [`frames`], as its budget was charged.
    pub charge: u64,
}

/// The bytes of a page's frames, when both page limits admit all of them.
fn framed<B: AsRef<[u8]>>(frames: &[B]) -> Option<u64> {
    cursor::whole(frames, PAGE_BYTES as u64, |frame| Ok::<_, Infallible>(step::frame_bytes(frame.as_ref())))
}

/// The page as it leaves the process, one frame for each contributor. A page whose frames are not
/// exactly the bytes it was charged refuses.
pub fn frames(page: &Page) -> Result<Vec<Vec<u8>>> {
    let frames = page.contributors.iter().map(|contributor| Projected::from(contributor).encode())
        .collect::<Option<Vec<_>>>().ok_or_else(AnswerReadToken::invalid)?;
    if framed(&frames) != Some(page.charge) { return Err(AnswerReadToken::invalid()); }
    Ok(frames)
}

/// Open the frames of a received page under the limits its sender filled. Nothing is decoded from
/// a page over either limit.
pub fn open<B: AsRef<[u8]>>(frames: &[B], next: Option<Position>) -> Result<Page> {
    let charge = framed(frames).ok_or_else(AnswerReadToken::invalid)?;
    let contributors = step::decode_frames(frames, |frame| row::open(frame.as_ref())).ok_or_else(AnswerReadToken::invalid)?;
    Ok(Page { contributors, next, charge })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::ValidTime;

    fn row(place: &[u8], id: &[u8], from: i64) -> Row {
        Row {
            key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() }, units: BTreeSet::new(),
            valid: ValidTime::new(from, None).unwrap(), expires: None, columns: BTreeMap::new(),
        }
    }

    fn at(row: &Row, delivered: u64) -> Position {
        Position { key: row.key(), valid_from: row.valid.from, delivered }
    }

    #[test]
    fn a_full_prefix_needs_one_more_occurrence_before_the_walk_stops() {
        assert!(!step::settled_lookahead(PAGE_OCCURRENCES - 1, 1, PAGE_OCCURRENCES));
        assert!(step::settled_lookahead(PAGE_OCCURRENCES - 1, 2, PAGE_OCCURRENCES));
        assert!(step::settled_lookahead(usize::MAX, 1, usize::MAX));
        assert!(!step::selected_commit(true, true, true));
        assert!(step::needs_continuation(false, 1, 1));
        assert!(!step::cursor_address(1, 0));
    }

    #[test]
    fn a_terminal_count_cannot_hide_a_duplicate_or_a_cursor_regression() {
        let earlier = row(&[3], &[4], -2);
        let later = row(&[3], &[4], -1);
        let project = |r: &&Row| (r.key(), r.valid.from);
        for pair in [[&earlier, &earlier], [&later, &earlier]] {
            assert!(matches!(cursor::finish(2, 0, None, &pair, false, project), cursor::End::Invalid));
        }
        let cursor::End::More(key, from, delivered) = cursor::finish(2, 0, None, &[&earlier], true, project) else {
            panic!("the earlier valid start must leave a successor");
        };
        assert_eq!((&key, from, delivered), (&earlier.key(), -2, 1));
        let prior = Some((key.as_slice(), from));
        assert!(matches!(cursor::finish(2, delivered, prior, &[&earlier], false, project), cursor::End::Invalid));
        assert!(matches!(cursor::finish(2, delivered, prior, &[&later], false, project), cursor::End::Complete));
    }

    #[test]
    fn projected_pages_echo_the_entire_sender_position() {
        let first = row(&[3], &[4], -2);
        let last = row(&[3], &[4], -1);
        let other = row(&[3], &[5], -2);
        let project = |r: &&Row| (r.key(), r.valid.from);
        let after = at(&first, 1);
        assert!(admits_page(2, None, &[&first], Some(&after), project));
        assert!(admits_page(2, Some(&after), &[&last], None, project));
        assert!(!admits_page(2, Some(&after), &[&first], None, project));
        assert!(!admits_page(2, None, &[&first], None, project));
        for wrong in [at(&last, 1), at(&other, 1), at(&first, 2)] {
            assert!(!admits_page(2, None, &[&first], Some(&wrong), project));
        }
    }

    #[test]
    fn contributors_share_one_page_budget_and_can_spend_the_last_byte() {
        let remaining = cursor::spend(PAGE_BYTES as u64, PAGE_BYTES as u64 - 1).unwrap();
        assert_eq!(cursor::spend(remaining, 2), None);
        assert_eq!(cursor::spend(remaining, 1), Some(0));
        assert_eq!(cursor::spend(0, 1), None);
        assert_eq!(cursor::spend(u64::MAX, u64::MAX), Some(0));
    }

    #[test]
    fn measurement_stops_at_the_first_unaffordable_occurrence_or_the_row_cap() {
        let cost = |size: &u64| if *size == u64::MAX { Err("measurement") } else { Ok(*size) };
        assert_eq!(cursor::fill(&[], 3, cost), Ok(Some((0, 0))));
        assert_eq!(cursor::fill(&[4, u64::MAX], 3, cost), Ok(None));
        assert_eq!(cursor::fill(&[1, 2, 0, 1, u64::MAX], 3, cost), Ok(Some((3, 3))));
        assert_eq!(cursor::fill(&[1, u64::MAX], 3, cost), Err("measurement"));
        let mut capped = vec![0; PAGE_OCCURRENCES];
        capped.push(u64::MAX);
        assert_eq!(cursor::fill(&capped, 0, cost), Ok(Some((PAGE_OCCURRENCES, 0))));
    }

    fn every_value() -> BTreeMap<String, Value> {
        use rtdb_schema::model::{F32, F64};
        let nested = BTreeMap::from([("text".into(), Value::Utf8("inner".into())), ("flag".into(), Value::Bool(true))]);
        [
            Value::Null, Value::Bool(false), Value::Int64(i64::MIN), Value::Float64(F64(-0.0)), Value::Timestamp(-1),
            Value::Decimal { scale: 2, unscaled: -12_345 }, Value::Point { lon: F64(2.5), lat: F64(-0.0) },
            Value::Utf8("caf\u{e9}".into()), Value::Binary(vec![0, 255]), Value::Id(vec![7]), Value::Geometry(vec![1, 2, 3]),
            Value::Vector(vec![F32(1.5), F32(-0.0)]), Value::List(vec![Value::Int64(1), Value::Int64(2)]), Value::Struct(nested),
        ].into_iter().enumerate().map(|(number, value)| (format!("c{number:02}"), value)).collect()
    }

    fn contributor(columns: BTreeMap<String, Value>, occurrence: Option<Occurrence>) -> Contributor {
        Contributor {
            id: vec![4], place: vec![3], label: Some(vec![9, 9]), units: BTreeSet::from([vec![1], vec![1, 2]]),
            valid: ValidTime::new(-2, Some(5)).unwrap(), columns, occurrence,
        }
    }

    fn occurrence() -> Occurrence {
        Occurrence { version: VersionId { iid: [1; 16], system_from: 4, version: 5, ordinal: 3 }, database: Some([2; 16]), position: 5 }
    }

    #[test]
    fn a_page_one_byte_from_its_charge_never_leaves() {
        let built = contributor(every_value(), Some(occurrence()));
        let charge = Projected::from(&built).charge().unwrap();
        let page = |charge| Page { contributors: vec![built.clone(), built.clone()], next: None, charge };
        assert!(frames(&page(2 * charge)).is_ok());
        assert!(frames(&page(2 * charge - 1)).is_err());
        assert!(frames(&page(2 * charge + 1)).is_err());
    }

    #[test]
    fn a_received_page_opens_only_whole_canonical_frames_within_both_limits() {
        let built = contributor(every_value(), Some(occurrence()));
        let frame = Projected::from(&built).encode().unwrap();
        assert_eq!(row::open(&frame), Some(built));
        for end in 0..frame.len() { assert_eq!(row::open(&frame[..end]), None); }
        let mut trailing = frame.clone();
        trailing.push(0);
        assert_eq!(row::open(&trailing), None);

        let unit = |unit: &[u8]| [&(unit.len() as u64).to_be_bytes()[..], unit].concat();
        let exchanged = |frame: &[u8], first: &[u8], second: &[u8]| {
            let (written, other) = ([first, second].concat(), [second, first].concat());
            let at = frame.windows(written.len()).position(|part| part == written).unwrap();
            [&frame[..at], &other, &frame[at + other.len()..]].concat()
        };
        let mut two = contributor(BTreeMap::from([("a".into(), Value::Null), ("b".into(), Value::Null)]), None);
        two.units = BTreeSet::from([vec![1], vec![2]]);
        let frame = Projected::from(&two).encode().unwrap();
        assert_eq!(row::open(&frame), Some(two));
        assert_eq!(row::open(&exchanged(&frame, &unit(&[1]), &unit(&[2]))), None);
        let field = |name: &[u8]| [&unit(name)[..], &[0]].concat();
        assert_eq!(row::open(&exchanged(&frame, &field(b"a"), &field(b"b"))), None);
        let fields = Value::Struct(BTreeMap::from([("a".into(), Value::Bool(false)), ("b".into(), Value::Bool(false))]));
        let frame = Projected::from(&contributor(BTreeMap::from([("body".into(), fields)]), None)).encode().unwrap();
        let field = |name: &[u8]| [&unit(name)[..], &[1, 0]].concat();
        assert_eq!(row::open(&exchanged(&frame, &field(b"a"), &field(b"b"))), None);

        let least = Projected::from(&contributor(BTreeMap::new(), None)).encode().unwrap();
        assert!(open(&vec![least.clone(); PAGE_OCCURRENCES], None).is_ok());
        assert!(open(&vec![least; PAGE_OCCURRENCES + 1], None).is_err());
        assert!(open(&[vec![0; PAGE_BYTES + 1]], None).is_err());
        let null = |value| Projected::from(&contributor(BTreeMap::from([("body".into(), value)]), None)).encode().unwrap();
        assert!(row::open(&null(Value::Null)).is_some());
        assert_eq!(row::open(&null(Value::List(vec![Value::Null]))), None);
    }

    #[test]
    fn count_progress_cannot_wrap_or_continue_after_completion() {
        assert_eq!(cursor::through(0, 0, 0, false), Some(0));
        assert_eq!(cursor::through(2, 0, 0, true), None);
        assert_eq!(cursor::through(2, 0, 1, false), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 2, false), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 1, true), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 1, false), Some(u64::MAX));
    }
}
