//! Verdicts on a single observation. The runner owns the saved marks and supplies their values.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use rtdb_client_api::{
    Applied,
    ChangeEvent,
    ChangePage,
    Described,
    Feed,
    ReadAt,
    Rejection,
    Version,
    changes::{ChangeAction, ChangeGroup, RowChange},
    query::{Answer, FusedHit, Group, RankedPage, Shape},
    submit::{Head, Refusal},
};
use rtdb_schema::model::F64;
use crate::{Change, ClientDecision, Decision, Expected, ReadAnswer, Receipt};

/// Disjoint vector scopes keep the same retry ordinal in different vectors independent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == (prefix@ + scope@).push(ordinal),
))]
pub(crate) fn fixture_key(prefix: &[u8; 8], scope: [u8; 8], ordinal: u8) -> Vec<u8> {
    let mut key = Vec::with_capacity(17);
    key.extend_from_slice(prefix);
    key.extend_from_slice(&scope);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= prefix@ + scope@); }
    key.push(ordinal);
    key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> *decision is Applied,
))]
pub(crate) fn setup_applied(decision: &ClientDecision) -> bool {
    matches!(decision, ClientDecision::Applied(_))
}

pub(crate) enum Submission<'a> {
    Applied(Applied),
    Validated(Head),
    Refused(Rejection, &'a Refusal),
}

/// Both a fresh write and a replay must supply the applied receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (decision, *expected) {
        (ClientDecision::Applied(value), Expected::Applied { .. } | Expected::Replay(_)) =>
            out == Ok(Submission::Applied(value)),
        (ClientDecision::Validated { head }, Expected::Validated) =>
            out == Ok(Submission::Validated(head)),
        (ClientDecision::Refused { refusal, .. }, Expected::Refused(reason)) =>
            out matches Ok(Submission::Refused(actual, wanted)) && actual == refusal && *wanted == reason,
        _ => out matches Err(other) && *other == decision,
    },
))]
pub(crate) fn submission(decision: ClientDecision, expected: &Expected) -> Result<Submission<'_>, Box<ClientDecision>> {
    match (decision, expected) {
        (ClientDecision::Applied(value), Expected::Applied { .. } | Expected::Replay(_)) => Ok(Submission::Applied(value)),
        (ClientDecision::Validated { head }, Expected::Validated) => Ok(Submission::Validated(head)),
        (ClientDecision::Refused { refusal, .. }, Expected::Refused(reason)) => Ok(Submission::Refused(refusal, reason)),
        (other, _) => Err(Box::new(other)),
    }
}

/// A key collision is distinguishable from other conflicts even when the class agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_class && occupied == expected,
))]
pub(crate) fn public_refusal(same_class: bool, occupied: bool, expected: bool) -> bool {
    occupied == expected && same_class
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *decision {
        Decision::Applied(receipt) => Some(receipt.position),
        Decision::Validated | Decision::Refused(_) => None,
    },
))]
pub fn applied_position(decision: &Decision) -> Option<u64> {
    match decision {
        Decision::Applied(Receipt { position, .. }) => Some(*position),
        Decision::Validated | Decision::Refused(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *decision {
        Decision::Refused(reason) => out matches Some(cause) && *cause == reason,
        _ => out.is_none(),
    },
))]
pub(crate) fn refusal_payload(decision: &Decision) -> Option<&Refusal> {
    match decision {
        Decision::Refused(cause) => Some(cause),
        Decision::Applied(_) | Decision::Validated => None,
    }
}

/// All zeroes stand for the missing identity in an uncovered stage.
#[allow(clippy::indexing_slicing, reason = "The loop condition bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exists|i: int| 0 <= i < 32 && #[trigger] digest@[i] != 0,
))]
pub(crate) fn named_digest(digest: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, digest@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] digest@[i] == 0,
        decreases 32 - at,
    ))]
    while at < digest.len() {
        if digest[at] != 0 { return true; }
        at += 1;
    }
    false
}

/// A named stage has a real identity and at least one owner, even before coverage grows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owners > 0 && declared == expected
        && (exists|i: int| 0 <= i < 32 && #[trigger] identity@[i] != 0),
))]
pub(crate) fn stage_identity(identity: &[u8; 32], owners: u32, declared: i64, expected: i64) -> bool {
    declared == expected && owners != 0 && named_digest(identity)
}

/// An assertion can report a moved generation only in the absence of a competing version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == wanted && competitor.is_none(),
))]
pub(crate) fn moved_generation(guard: usize, competitor: Option<u64>, wanted: usize) -> bool {
    competitor.is_none() && guard == wanted
}

/// A fixture may leave the competitor unspecified, but an ordinary failed assertion must name one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == wanted && actual.is_some()
        && (expected.is_none() || actual == expected),
))]
pub(crate) fn failed_guard(guard: usize, actual: Option<u64>, wanted: usize, expected: Option<u64>) -> bool {
    match (actual, expected) {
        (Some(at), Some(target)) => guard == wanted && at == target,
        (Some(_), None) => guard == wanted,
        (None, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mutation == wanted && owners > 0 && missing > 0,
))]
pub(crate) fn building(mutation: usize, wanted: usize, owners: u32, missing: u64) -> bool {
    mutation == wanted && owners != 0 && missing != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> guard == wanted && predecessor >= minimum,
))]
pub(crate) fn future_basis(guard: usize, wanted: usize, predecessor: u64, minimum: u64) -> bool {
    guard == wanted && minimum <= predecessor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (uncovered || same_identity) && current.0 >= previous.0
        && current.1 <= previous.1 && current.2 == previous.2,
))]
pub(crate) fn progressed(
    uncovered: bool, same_identity: bool, previous: (u64, u64, u32), current: (u64, u64, u32),
) -> bool {
    (same_identity || uncovered) && previous.0 <= current.0
        && previous.1 >= current.1 && previous.2 == current.2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> requested.is_none() || requested == Some(position),
))]
pub(crate) fn at_cut(requested: Option<u64>, position: u64) -> bool {
    match requested {
        Some(cut) => position == cut,
        None => true,
    }
}

/// Redemption starts from the original count, never from another contributor page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> *answer == ReadAnswer::Count(count) && observed == requested && !page,
))]
pub(crate) fn count_origin(answer: &ReadAnswer, count: u64, observed: u64, requested: u64, page: bool) -> bool {
    matches!(answer, ReadAnswer::Count(n) if *n == count) && observed == requested && !page
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !more && returned == expected,
))]
pub(crate) fn contributor_page(more: bool, returned: usize, expected: usize) -> bool {
    returned == expected && !more
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match witness {
        Some(bytes) => if bytes@.len() > 0 { Some(bytes) } else { None },
        None => None,
    },
))]
pub(crate) fn sealed_witness(witness: Option<Vec<u8>>) -> Option<Vec<u8>> {
    match witness {
        Some(bytes) if !bytes.is_empty() => Some(bytes),
        _ => None,
    }
}

/// A saved receipt requires that exact version, including when its position is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cut {
        None => ReadAt::Head,
        Some(position) => ReadAt::Exact(Version(position)),
    },
))]
pub(crate) fn read_at(cut: Option<u64>) -> ReadAt {
    match cut {
        Some(at) => ReadAt::Exact(Version(at)),
        None => ReadAt::Head,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*expected matches Expected::Read(ReadAnswer::InvalidQuery)),
))]
pub(crate) fn expects_invalid_query(expected: &Expected) -> bool {
    matches!(expected, Expected::Read(ReadAnswer::InvalidQuery))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answers@.len() == 1 { Some(answers@[0]) } else { None },
))]
pub(crate) fn single_answer<T>(answers: Vec<T>) -> Option<T> {
    let mut slots = answers;
    if slots.len() == 1 { slots.pop() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> after.0 < through.0,
))]
pub(crate) fn changes_pending(after: Version, through: Version) -> bool {
    through.0 > after.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match feed {
        Feed::Page(received) => Some(received),
        Feed::Restored(_) | Feed::Expired(_) => None,
    },
))]
pub(crate) fn change_page(feed: Feed) -> Option<ChangePage> {
    match feed {
        Feed::Page(page) => Some(page),
        Feed::Restored(_) | Feed::Expired(_) => None,
    }
}

/// A one-commit page can advance past the last requested version without contributing events.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> commits@.len() > 1,
        out matches Some(events) ==> (
            if commits@.len() == 1 && commits@[0].at.0 <= through.0 {
                events == commits@[0].events
            } else {
                events@.len() == 0
            }
        ),
))]
pub(crate) fn window_events<T>(commits: Vec<ChangeGroup<T>>, through: Version) -> Option<Vec<T>> {
    if commits.len() > 1 { return None; }
    let mut page = commits;
    match page.pop() {
        Some(group) if group.at.0 <= through.0 => Some(group.events),
        _ => Some(Vec::new()),
    }
}

/// The public feed carries images but supplies no native transition count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match event {
        ChangeEvent::Row { change: row, .. } => Some(Change {
            matched: None, place: row.place, id: row.id, before: row.before, action: row.action,
        }),
        ChangeEvent::ErasedRange { .. } | ChangeEvent::Unnamed { .. } => None,
    },
))]
pub(crate) fn row_change(event: ChangeEvent) -> Option<Change> {
    match event {
        ChangeEvent::Row { change: RowChange { place, id, before, action, .. }, .. } => {
            Some(Change { matched: None, place, id, before, action })
        }
        ChangeEvent::ErasedRange { .. } | ChangeEvent::Unnamed { .. } => None,
    }
}

/// Only final pages and standalone answers can represent an entire fixture read.
pub(crate) enum WholeAnswer<R> {
    Rows(Vec<R>),
    Ranked(Vec<(R, F64)>),
    Nearest(Vec<(R, F64)>),
    Fused(Vec<(FusedHit<R>, F64)>),
    Count(u64),
    Groups(Vec<Group>),
    Total { count: u64, sums: Vec<i128> },
    Described(Described),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match answer {
        Answer::Rows { rows, resume: None } => out == Ok(WholeAnswer::Rows(rows)),
        Answer::Ranked(RankedPage { rows, resume: None, .. }) => out == Ok(WholeAnswer::Ranked(rows)),
        Answer::Nearest { page: RankedPage { rows, resume: None, .. }, .. } => out == Ok(WholeAnswer::Nearest(rows)),
        Answer::Fused { page: RankedPage { rows, resume: None, .. }, .. } => out == Ok(WholeAnswer::Fused(rows)),
        Answer::Count(n) => out == Ok(WholeAnswer::Count(n)),
        Answer::Groups(groups) => out == Ok(WholeAnswer::Groups(groups)),
        Answer::Total { count, sums } => out == Ok(WholeAnswer::Total { count, sums }),
        Answer::Described(def) => out == Ok(WholeAnswer::Described(def)),
        _ => out matches Err(other) && *other == answer,
    },
))]
pub(crate) fn whole_answer<R, C, D>(answer: Answer<R, C, D>) -> Result<WholeAnswer<R>, Box<Answer<R, C, D>>> {
    match answer {
        Answer::Rows { rows, resume: None } => Ok(WholeAnswer::Rows(rows)),
        Answer::Ranked(RankedPage { rows, resume: None, .. }) => Ok(WholeAnswer::Ranked(rows)),
        Answer::Nearest { page: RankedPage { rows, resume: None, .. }, .. } => Ok(WholeAnswer::Nearest(rows)),
        Answer::Fused { page: RankedPage { rows, resume: None, .. }, .. } => Ok(WholeAnswer::Fused(rows)),
        Answer::Count(n) => Ok(WholeAnswer::Count(n)),
        Answer::Groups(groups) => Ok(WholeAnswer::Groups(groups)),
        Answer::Total { count, sums } => Ok(WholeAnswer::Total { count, sums }),
        Answer::Described(def) => Ok(WholeAnswer::Described(def)),
        other => Err(Box::new(other)),
    }
}

/// Cell fixtures omit the answer tag, so the query determines it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(*expected is Rows) || match *shape {
        Shape::Rows { .. } | Shape::PrimaryRows { .. } => *answer is Rows,
        Shape::Text { .. } | Shape::Spatial { .. } => *answer is Ranked,
        Shape::Vector { .. } => *answer is Nearest,
        Shape::Fuse { .. } => *answer is Fused,
        _ => false,
    },
))]
pub(crate) fn row_shape(expected: &Expected, shape: &Shape, answer: &ReadAnswer) -> bool {
    if !matches!(expected, Expected::Rows { .. }) { return true; }
    matches!((shape, answer),
        (Shape::Rows { .. } | Shape::PrimaryRows { .. }, ReadAnswer::Rows(_))
        | (Shape::Text { .. } | Shape::Spatial { .. }, ReadAnswer::Ranked(_))
        | (Shape::Vector { .. }, ReadAnswer::Nearest(_))
        | (Shape::Fuse { .. }, ReadAnswer::Fused(_)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match equal { Some(same) => same, None => expected_null },
))]
pub(crate) fn cell(equal: Option<bool>, expected_null: bool) -> bool {
    equal.unwrap_or(expected_null)
}

/// Only a put supplies a new image alongside the prior images.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match *action {
        ChangeAction::Put(image) => out matches Some(row) && *row == image,
        _ => out.is_none(),
    },
))]
pub(crate) fn after_image<Image>(action: &ChangeAction<Image>) -> Option<&Image> {
    match action {
        ChangeAction::Put(row) => Some(row),
        ChangeAction::InstantSeries(_) | ChangeAction::Touched | ChangeAction::Delete
        | ChangeAction::Erased | ChangeAction::ErasedAddress | ChangeAction::Schema => None,
    }
}

/// An image-only fixture tolerates absent evidence, never contradictory evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!required || provided == expected) && match provided {
        None => true,
        Some(n) => n == before && ((n == 0 && (*action is Put))
            || (n == 1 && ((*action is Put) || (*action is Delete)))),
    },
))]
pub(crate) fn transition(
    action: &ChangeAction, before: usize, provided: Option<u32>, expected: Option<u32>, required: bool,
) -> bool {
    if required && provided != expected { return false; }
    match provided {
        None => true,
        Some(n) => n <= 1 && n as usize == before
            && (matches!(action, ChangeAction::Put(_)) || (matches!(action, ChangeAction::Delete) && n == 1)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> floor < requested,
        out matches Some(at) ==> at == floor,
))]
pub(crate) fn clamp_at(floor: u64, requested: u64) -> Option<u64> {
    if floor < requested { Some(floor) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floor == birth && birth < requested && clamp == Some((birth, true)),
))]
pub(crate) fn pinned_floor(floor: u64, requested: u64, birth: u64, clamp: Option<(u64, bool)>) -> bool {
    match clamp {
        Some((at, true)) => floor == birth && clamp_at(floor, requested) == Some(at),
        Some((_, false)) | None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum EventKind {
    InstantSeries,
    Put,
    Touched,
    Delete,
    Erased,
    ErasedAddress,
    Schema,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventKind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            EventKind::Put => *action is Put,
            EventKind::Touched => *action is Touched,
            EventKind::Delete => *action is Delete,
            EventKind::Erased => *action is Erased,
            EventKind::ErasedAddress => *action is ErasedAddress,
            EventKind::InstantSeries => *action is InstantSeries,
            EventKind::Schema => *action is Schema,
        },
    ))]
    pub(crate) fn of(action: &ChangeAction) -> Self {
        match action {
            ChangeAction::Put(_) => Self::Put,
            ChangeAction::Touched => Self::Touched,
            ChangeAction::Delete => Self::Delete,
            ChangeAction::Erased => Self::Erased,
            ChangeAction::ErasedAddress => Self::ErasedAddress,
            ChangeAction::InstantSeries(_) => Self::InstantSeries,
            ChangeAction::Schema => Self::Schema,
        }
    }
}
