//! Pure, self-contained decision steps for adapter submission judgement,
//! history-window checking, and readable-window basis retirement.
//!
//! Kept free of `sha2`, `serde`, `bytes`, and crate-internal imports so Verus
//! can mount this file directly via `#[path]`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The window's inclusive lower bound, if it has one.
pub open spec fn window_lower(window: WindowBounds) -> Option<i64> {
    match window {
        WindowBounds::NotBefore(not_before) => Some(not_before),
        WindowBounds::Before(_) => None,
        WindowBounds::Between { not_before, before: _ } => Some(not_before),
    }
}

/// The window's exclusive upper bound, if it has one.
pub open spec fn window_upper(window: WindowBounds) -> Option<i64> {
    match window {
        WindowBounds::NotBefore(_) => None,
        WindowBounds::Before(before) => Some(before),
        WindowBounds::Between { not_before: _, before } => Some(before),
    }
}

pub open spec fn below_window(window: WindowBounds, assigned: i64) -> bool {
    match window_lower(window) {
        Some(lower) => assigned < lower,
        None => false,
    }
}

pub open spec fn past_window(window: WindowBounds, assigned: i64) -> bool {
    match window_upper(window) {
        Some(upper) => upper <= assigned,
        None => false,
    }
}

/// `[not_before, before)`: below the lower bound is `Early`, otherwise at or past the upper bound is `Late`.
pub open spec fn window_verdict(window: WindowBounds, assigned: i64) -> Result<(), WindowViolation> {
    if below_window(window, assigned) {
        Err(WindowViolation::Early)
    } else if past_window(window, assigned) {
        Err(WindowViolation::Late)
    } else {
        Ok(())
    }
}

/// No window admits every time; a window admits exactly the times its verdict admits.
pub open spec fn within_verdict(within: Option<WindowBounds>, assigned: i64) -> WindowDecision {
    match within {
        None => WindowDecision::Admitted,
        Some(window) => match window_verdict(window, assigned) {
            Ok(()) => WindowDecision::Admitted,
            Err(side) => WindowDecision::Outside(side),
        },
    }
}

pub open spec fn agrees(retained: Option<[u8; 32]>, requested: [u8; 32]) -> bool {
    match retained {
        None => false,
        Some(bytes) => bytes@ =~= requested@,
    }
}

/// The single receipt rule over `(principal, retry_key)`.
pub open spec fn receipt_rule<R>(receipt: ReceiptState<R>) -> ReceiptStep<R> {
    match receipt {
        ReceiptState::Absent => ReceiptStep::Proceed,
        ReceiptState::Redacted { position } => ReceiptStep::RetryUnverifiable { position },
        ReceiptState::Expired => ReceiptStep::KeyExpired,
        ReceiptState::Comparable { retained, requested, recorded } =>
            if agrees(retained, requested) { ReceiptStep::Replay(recorded) } else { ReceiptStep::KeyConflict },
    }
}

/// A guard check that refuses at once, in guard order, before any conflict is weighed.
pub open spec fn immediate(check: GuardCheck) -> bool {
    match check {
        GuardCheck::BasisAfterPredecessor { predecessor: _ } => true,
        GuardCheck::BasisRetired { floor: _ } => true,
        GuardCheck::EvidenceUnavailable => true,
        GuardCheck::Passed => false,
        GuardCheck::Conflict { at: _ } => false,
    }
}

/// `checks[index]` is the first immediate refusal.
pub open spec fn first_immediate(checks: Seq<GuardCheck>, index: int) -> bool {
    0 <= index < checks.len() && immediate(checks[index])
        && forall|earlier: int| 0 <= earlier < index ==> !immediate(#[trigger] checks[earlier])
}

/// `(at, guard)` orders no later than `check` at `index`, by conflict position and then guard index.
pub open spec fn no_later_than(check: GuardCheck, at: u64, guard: int, index: int) -> bool {
    match check {
        GuardCheck::Conflict { at: other } => at < other || (at == other && guard <= index),
        _ => true,
    }
}

/// `checks[guard]` is the earliest conflict, by conflict position and then guard index.
pub open spec fn earliest_conflict_at(checks: Seq<GuardCheck>, guard: int) -> bool {
    0 <= guard < checks.len() && match checks[guard] {
        GuardCheck::Conflict { at } =>
            forall|index: int| 0 <= index < checks.len() ==> no_later_than(#[trigger] checks[index], at, guard, index),
        _ => false,
    }
}

/// `head_time - window`, saturated to `i64`.
pub open spec fn saturated(value: int) -> int {
    if value < i64::MIN as int {
        i64::MIN as int
    } else if value > i64::MAX as int {
        i64::MAX as int
    } else {
        value
    }
}

}

/// Which side of a history window an assigned history time fell outside.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum WindowViolation {
    Early,
    Late,
}

/// Bounds of a non-empty half-open history window `[not_before, before)`.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum WindowBounds {
    NotBefore(i64),
    Before(i64),
    Between { not_before: i64, before: i64 },
}

/// Whether `(not_before, before)` defines a non-empty half-open window `[not_before, before)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (not_before < before),
))]
pub fn valid_between(not_before: i64, before: i64) -> bool {
    not_before < before
}

/// Judges an assigned history time `assigned` against `window`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window_verdict(window, assigned),
))]
pub fn judge_window(window: WindowBounds, assigned: i64) -> Result<(), WindowViolation> {
    match window {
        WindowBounds::NotBefore(not_before) => {
            if assigned < not_before {
                Err(WindowViolation::Early)
            } else {
                Ok(())
            }
        }
        WindowBounds::Before(before) => {
            if assigned >= before {
                Err(WindowViolation::Late)
            } else {
                Ok(())
            }
        }
        WindowBounds::Between { not_before, before } => {
            if assigned < not_before {
                Err(WindowViolation::Early)
            } else if assigned >= before {
                Err(WindowViolation::Late)
            } else {
                Ok(())
            }
        }
    }
}

/// Result of evaluating an optional history window on an assigned history time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum WindowDecision {
    Admitted,
    Outside(WindowViolation),
}

/// Evaluates `within` against `assigned` before guard evaluation and branch selection.
///
/// `WindowDecision::Outside(side)` short-circuits to a receipted refusal with no guard
/// evaluation and no alternative arm selected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within_verdict(within, assigned),
))]
pub fn judge_within(within: Option<WindowBounds>, assigned: i64) -> WindowDecision {
    match within {
        Some(window) => match judge_window(window, assigned) {
            Ok(()) => WindowDecision::Admitted,
            Err(side) => WindowDecision::Outside(side),
        },
        None => WindowDecision::Admitted,
    }
}

/// Only a live, vacant slot may spend a reservation or settle fresh placements.
/// Occupancy conveys no permission to disclose the retained answer.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum RetryRoute {
    Expired,
    Retained,
    Fresh,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Fresh) == (!expired && !occupied),
        (out is Retained) == (!expired && occupied),
        (out is Expired) == expired,
))]
pub fn retry_route(expired: bool, occupied: bool) -> RetryRoute {
    if expired {
        RetryRoute::Expired
    } else if occupied {
        RetryRoute::Retained
    } else {
        RetryRoute::Fresh
    }
}

/// Retained receipt state for `(principal, retry_key)` at the predecessor.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Eq, PartialEq))]
pub enum ReceiptState<R> {
    Absent,
    Redacted { position: u64 },
    Expired,
    /// An inline receipt has no retained Publish intent, but still occupies its slot.
    Comparable { retained: Option<[u8; 32]>, requested: [u8; 32], recorded: R },
}

/// Decision of the single receipt rule over `(principal, retry_key)`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Eq, PartialEq))]
pub enum ReceiptStep<R> {
    Proceed,
    Replay(R),
    RetryUnverifiable { position: u64 },
    KeyExpired,
    KeyConflict,
}

/// Compare the ordered commitment bytes of a retained body, including the final byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(retained, requested),
))]
pub fn same_commitment(retained: Option<[u8; 32]>, requested: [u8; 32]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(bytes) = retained {
            if bytes@ =~= requested@ { assert(bytes =~= requested); }
        }
    }
    retained == Some(requested)
}

/// Applies the single receipt rule over `(principal, retry_key)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == receipt_rule(receipt),
))]
pub fn decide_receipt<R>(receipt: ReceiptState<R>) -> ReceiptStep<R> {
    match receipt {
        ReceiptState::Absent => ReceiptStep::Proceed,
        ReceiptState::Redacted { position } => ReceiptStep::RetryUnverifiable { position },
        ReceiptState::Expired => ReceiptStep::KeyExpired,
        ReceiptState::Comparable {
            retained,
            requested,
            recorded,
        } => {
            if same_commitment(retained, requested) {
                ReceiptStep::Replay(recorded)
            } else {
                ReceiptStep::KeyConflict
            }
        }
    }
}

/// Computes the next log position after `head_through`, refusing when the head's time is
/// already `i64::MAX` (`Timestamp::MAX`) or when `head_through` overflows `u64`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if head_time == Some(i64::MAX) {
        None
    } else if head_through < u64::MAX {
        Some((head_through + 1) as u64)
    } else {
        None
    }),
))]
pub fn next_position(head_through: u64, head_time: Option<i64>) -> Option<u64> {
    if head_time == Some(i64::MAX) {
        return None;
    }
    head_through.checked_add(1)
}

/// Per-guard evaluation outcome against one ordered predecessor.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum GuardCheck {
    Passed,
    Conflict { at: u64 },
    BasisAfterPredecessor { predecessor: u64 },
    BasisRetired { floor: u64 },
    EvidenceUnavailable,
}

/// Refusal produced while folding primary guard checks.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum GuardRefusal {
    BasisAfterPredecessor { guard: usize, predecessor: u64 },
    BasisRetired { guard: usize, floor: u64 },
    EvidenceUnavailable,
    AssertFailed { guard: usize, competitor: u64 },
}

/// Checks whether an `Unchanged` guard's `since` position is at or below `predecessor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) <==> (since <= predecessor),
        (out is Err) ==> (out == Err::<(), u64>(predecessor)),
))]
pub fn check_unchanged_basis(predecessor: u64, since: u64) -> Result<(), u64> {
    if predecessor < since {
        Err(predecessor)
    } else {
        Ok(())
    }
}

/// A new row takes the requested deadline. A live row keeps its lifetime
/// unless an explicit deadline extends it. Some(None) means a live row without expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match opening {
        None => out == requested,
        Some(None) => out == None,
        Some(Some(old)) => match requested {
            Some(end) => out == Some(if old < end { end } else { old }),
            None => out == Some(old),
        },
    },
))]
pub(super) fn counter_expiry(opening: Option<Option<i64>>, requested: Option<i64>) -> Option<i64> {
    match opening {
        None => requested,
        Some(None) => None,
        Some(Some(old)) => match requested {
            Some(end) if old < end => Some(end),
            _ => Some(old),
        },
    }
}

/// Only images in (since, through] can be inspected. A future image invalidates the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == None) <==> (through < at),
        (out == Some(true)) <==> (since < at && at <= through),
        (out == Some(false)) <==> (at <= since && at <= through),
))]
pub fn image_in_window(since: u64, through: u64, at: u64) -> Option<bool> {
    if at > through { None } else { Some(since < at) }
}

/// Whether some row matches. Every row is asked, also after a match, so a row the caller may not read refuses the
/// decision wherever it lies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < rows@.len() ==> #[trigger] call_requires(matches, (&rows@[i],)),
    ensures
        out == Ok::<bool, E>(false) ==> forall|i: int| 0 <= i < rows@.len()
            ==> #[trigger] call_ensures(matches, (&rows@[i],), Ok::<bool, E>(false)),
        out == Ok::<bool, E>(true) ==> exists|i: int| 0 <= i < rows@.len()
            && #[trigger] call_ensures(matches, (&rows@[i],), Ok::<bool, E>(true)),
))]
pub fn any_matches<T, E, Matches: Fn(&T) -> Result<bool, E>>(rows: &[T], matches: Matches) -> Result<bool, E> {
    let mut found = false;
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= rows@.len(),
            forall|i: int| 0 <= i < rows@.len() ==> #[trigger] call_requires(matches, (&rows@[i],)),
            !found ==> forall|i: int| 0 <= i < index ==> #[trigger] call_ensures(matches, (&rows@[i],), Ok::<bool, E>(false)),
            found ==> exists|i: int| 0 <= i < index && #[trigger] call_ensures(matches, (&rows@[i],), Ok::<bool, E>(true)),
        decreases rows@.len() - index,
    ))]
    while index < rows.len() {
        match matches(&rows[index]) {
            Ok(true) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(call_ensures(matches, (&rows@[index as int],), Ok::<bool, E>(true))); }
                found = true;
            }
            Ok(false) => {}
            Err(refused) => return Err(refused),
        }
        index += 1;
    }
    Ok(found)
}

/// The first position in `(since, through]` at which an image the guard selects changed. Images at or before `since` are
/// not asked. `Err(None)` when an image lies after `through`: the evidence is not of this predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        positions@.len() == images@.len(),
        forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(at, (&images@[i],)),
        forall|i: int, reply: u64| 0 <= i < images@.len() && #[trigger] call_ensures(at, (&images@[i],), reply)
            ==> reply == positions@[i],
        forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(selects, (&images@[i],)),
    ensures
        out matches Ok(first) ==> forall|i: int| 0 <= i < images@.len() ==> (#[trigger] positions@[i]) <= through
            && (since < positions@[i] && (first matches Some(first) ==> positions@[i] < first)
                ==> call_ensures(selects, (&images@[i],), Ok::<bool, E>(false))),
        out matches Ok(Some(first)) ==> since < first <= through && exists|i: int| 0 <= i < images@.len()
            && (#[trigger] positions@[i]) == first && call_ensures(selects, (&images@[i],), Ok::<bool, E>(true)),
))]
pub fn first_change<T, E, At: Fn(&T) -> u64, Selects: Fn(&T) -> Result<bool, E>>(
    images: &[T], since: u64, through: u64, at: At, selects: Selects,
    #[cfg(verus_keep_ghost)] positions: Ghost<Seq<u64>>,
) -> Result<Option<u64>, Option<E>> {
    let mut first: Option<u64> = None;
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= images@.len(),
            positions@.len() == images@.len(),
            forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(at, (&images@[i],)),
            forall|i: int, reply: u64| 0 <= i < images@.len() && #[trigger] call_ensures(at, (&images@[i],), reply)
                ==> reply == positions@[i],
            forall|i: int| 0 <= i < images@.len() ==> #[trigger] call_requires(selects, (&images@[i],)),
            forall|i: int| 0 <= i < index ==> (#[trigger] positions@[i]) <= through
                && (since < positions@[i] && (first matches Some(first) ==> positions@[i] < first)
                    ==> call_ensures(selects, (&images@[i],), Ok::<bool, E>(false))),
            first matches Some(first) ==> since < first <= through && exists|i: int| 0 <= i < index
                && (#[trigger] positions@[i]) == first && call_ensures(selects, (&images@[i],), Ok::<bool, E>(true)),
        decreases images@.len() - index,
    ))]
    while index < images.len() {
        let position = at(&images[index]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(position == positions@[index as int]); }
        match image_in_window(since, through, position) {
            None => return Err(None),
            Some(false) => {}
            Some(true) => match selects(&images[index]) {
                Err(refused) => return Err(Some(refused)),
                Ok(false) => {}
                Ok(true) => {
                    let earlier = match first {
                        Some(first) => first <= position,
                        None => false,
                    };
                    if !earlier { first = Some(position); }
                }
            },
        }
        index += 1;
    }
    Ok(first)
}

/// What an `unchanged` guard finds between its basis and the predecessor. Only [`unchanged_conflict`] makes one.
#[derive(Clone, Copy)]
struct Observed {
    /// The first change of the registry that selects the guard's places.
    registry: Option<u64>,
    /// A change of the whole table: a drop, a restore or a schema change.
    wholesale: Option<u64>,
    /// An erase that removed a selected image.
    redacted: Option<u64>,
    /// The first change of a selected image ([`first_change`]).
    image: Option<u64>,
    /// A selected row of the basis expired by the commit's time.
    expired: bool,
    /// A selected row entered or left the present between the basis and the commit's time.
    moved: bool,
}

/// What the predecessor shows an `unchanged` guard of the time after its basis.
pub struct Shown<'a, T, R, S> {
    /// The first change of the registry that selects the guard's places.
    pub registry: Option<u64>,
    /// A change of the whole table: a drop, a restore or a schema change.
    pub wholesale: Option<u64>,
    /// An erase that removed a selected image.
    pub redacted: Option<u64>,
    /// The images of every change at the guard's places.
    pub images: &'a [T],
    /// The rows of the basis there that can expire.
    pub expiring: &'a [R],
    /// The stored versions there, for a guard of the present.
    pub stored: &'a [S],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn none_after(at: Option<u64>, since: u64) -> bool { at matches Some(change) ==> change <= since }

/// Nothing the guard names changed after `since`.
pub open spec fn saw_nothing(
    registry: Option<u64>, wholesale: Option<u64>, redacted: Option<u64>, image: Option<u64>, expired: bool, moved: bool, since: u64,
) -> bool {
    &&& registry is None
    &&& image is None
    &&& none_after(wholesale, since)
    &&& none_after(redacted, since)
    &&& !expired
    &&& !moved
}

impl Observed {
    spec fn holds(self, since: u64) -> bool {
        saw_nothing(self.registry, self.wholesale, self.redacted, self.image, self.expired, self.moved, since)
    }
}

/// None of `rows` is `picked`. Lean `RTDB.Transaction.GuardAnswers.NonePicked`.
pub open spec fn none_picked<R>(rows: spec_fn(R) -> bool, picked: spec_fn(R) -> bool) -> bool {
    forall|row: R| #[trigger] rows(row) ==> !picked(row)
}

/// `asks` answers `picked` for every row, or refuses.
pub open spec fn decides<R, E, Asks: Fn(&R) -> Result<bool, E>>(asks: Asks, picked: spec_fn(R) -> bool) -> bool {
    &&& forall|row: R| #[trigger] call_requires(asks, (&row,))
    &&& forall|row: R, answer: bool| #[trigger] call_ensures(asks, (&row,), Ok::<bool, E>(answer)) ==> answer == picked(row)
}

}

/// The earlier of two optional positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match (left, right) {
        (Some(a), Some(b)) => Some(if b < a { b } else { a }),
        (Some(a), None) => Some(a),
        (None, right) => right,
    }),
))]
fn earlier(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (Some(a), Some(b)) => Some(if b < a { b } else { a }),
        (Some(a), None) => Some(a),
        (None, right) => right,
    }
}

impl Observed {
    /// The first conflict, or `None` exactly when nothing the guard names changed after `since`. A row that expired or
    /// moved without a write conflicts at the predecessor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out is None <==> self.holds(since),
    ))]
    fn first_conflict(self, since: u64, predecessor: u64) -> Option<u64> {
        let wholesale = match self.wholesale {
            Some(at) if since < at => Some(at),
            _ => None,
        };
        let redacted = match self.redacted {
            Some(at) if since < at => Some(at),
            _ => None,
        };
        let unwritten = if self.expired || self.moved { Some(predecessor) } else { None };
        earlier(earlier(earlier(self.image, wholesale), earlier(self.registry, redacted)), unwritten)
    }
}

/// Judges an `unchanged` guard from what its predecessor shows: the first conflict, or `None` only when no selected image
/// changed after `since`, no selected row of the basis expired, none entered or left the present, no erase removed a
/// selected image and neither the table nor the registry changed. `Err(None)` when the evidence is not of this predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|image: T| #[trigger] call_requires(at, (&image,)),
        forall|image: T, reply: u64| #[trigger] call_ensures(at, (&image,), reply) ==> reply == position@(image),
        decides(selects, selected@),
        decides(expires, expired@),
        decides(moves, moved@),
    ensures out == Ok::<Option<u64>, Option<E>>(None) ==> {
        &&& none_picked(|image: T| shown.images@.contains(image) && since < position@(image), selected@)
        &&& none_picked(|row: R| shown.expiring@.contains(row), expired@)
        &&& none_picked(|row: S| shown.stored@.contains(row), moved@)
        &&& saw_nothing(shown.registry, shown.wholesale, shown.redacted, None, false, false, since)
    },
))]
pub fn unchanged_conflict<T, R, S, E, At, Selects, Expires, Moves>(
    shown: Shown<'_, T, R, S>, since: u64, predecessor: u64, at: At, selects: Selects, expires: Expires, moves: Moves,
    #[cfg(verus_keep_ghost)] position: Ghost<spec_fn(T) -> u64>,
    #[cfg(verus_keep_ghost)] selected: Ghost<spec_fn(T) -> bool>,
    #[cfg(verus_keep_ghost)] expired: Ghost<spec_fn(R) -> bool>,
    #[cfg(verus_keep_ghost)] moved: Ghost<spec_fn(S) -> bool>,
) -> Result<Option<u64>, Option<E>>
where
    At: Fn(&T) -> u64,
    Selects: Fn(&T) -> Result<bool, E>,
    Expires: Fn(&R) -> Result<bool, E>,
    Moves: Fn(&S) -> Result<bool, E>,
{
    let changed = first_change(
        shown.images, since, predecessor, at, selects,
        #[cfg(verus_keep_ghost)] Ghost(shown.images@.map_values(position@)),
    );
    let image = match changed {
        Ok(image) => image,
        Err(refused) => return Err(refused),
    };
    let some_expired = match any_matches(shown.expiring, expires) {
        Ok(found) => found,
        Err(refused) => return Err(Some(refused)),
    };
    let some_moved = match any_matches(shown.stored, moves) {
        Ok(found) => found,
        Err(refused) => return Err(Some(refused)),
    };
    let observed = Observed {
        registry: shown.registry, wholesale: shown.wholesale, redacted: shown.redacted,
        image, expired: some_expired, moved: some_moved,
    };
    let conflict = observed.first_conflict(since, predecessor);
    #[cfg(verus_keep_ghost)]
    proof! {
        if conflict is None {
            assert forall|image: T| shown.images@.contains(image) && since < position@(image) implies !#[trigger] selected@(image) by {
                let i = choose|i: int| 0 <= i < shown.images@.len() && #[trigger] shown.images@[i] == image;
                assert(shown.images@.map_values(position@)[i] == position@(image));
                assert(call_ensures(selects, (&shown.images@[i],), Ok::<bool, E>(false)));
            }
            assert forall|row: R| shown.expiring@.contains(row) implies !#[trigger] expired@(row) by {
                let i = choose|i: int| 0 <= i < shown.expiring@.len() && #[trigger] shown.expiring@[i] == row;
                assert(call_ensures(expires, (&shown.expiring@[i],), Ok::<bool, E>(false)));
            }
            assert forall|row: S| shown.stored@.contains(row) implies !#[trigger] moved@(row) by {
                let i = choose|i: int| 0 <= i < shown.stored@.len() && #[trigger] shown.stored@[i] == row;
                assert(call_ensures(moves, (&shown.stored@[i],), Ok::<bool, E>(false)));
            }
        }
    }
    Ok(conflict)
}

/// Combines one guard conflict `(at, index)` into the earliest conflict seen so far, breaking
/// ties by lower guard index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match current {
        None => (at, index),
        Some((best_at, best_index)) =>
            if at < best_at || (at == best_at && index < best_index) { (at, index) } else { (best_at, best_index) },
    }),
))]
pub fn earliest_conflict(current: Option<(u64, usize)>, at: u64, index: usize) -> (u64, usize) {
    match current {
        None => (at, index),
        Some((best_at, best_index)) => {
            if at < best_at || (at == best_at && index < best_index) {
                (at, index)
            } else {
                (best_at, best_index)
            }
        }
    }
}

/// Folds per-guard check results for the primary guards in guard order.
///
/// Immediate errors (`BasisAfterPredecessor`, `BasisRetired`, `EvidenceUnavailable`) refuse in
/// guard order; otherwise the guard with the earliest conflicting `(at, index)` refuses
/// `AssertFailed { guard, competitor }`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Ok(()) => forall|index: int| 0 <= index < checks@.len() ==> (#[trigger] checks@[index]) is Passed,
            Err(GuardRefusal::BasisAfterPredecessor { guard, predecessor }) =>
                first_immediate(checks@, guard as int)
                    && checks@[guard as int] == (GuardCheck::BasisAfterPredecessor { predecessor }),
            Err(GuardRefusal::BasisRetired { guard, floor }) =>
                first_immediate(checks@, guard as int) && checks@[guard as int] == (GuardCheck::BasisRetired { floor }),
            Err(GuardRefusal::EvidenceUnavailable) =>
                exists|index: int| first_immediate(checks@, index) && (#[trigger] checks@[index]) is EvidenceUnavailable,
            Err(GuardRefusal::AssertFailed { guard, competitor }) =>
                (forall|index: int| 0 <= index < checks@.len() ==> !immediate(#[trigger] checks@[index]))
                    && earliest_conflict_at(checks@, guard as int)
                    && checks@[guard as int] == (GuardCheck::Conflict { at: competitor }),
        },
))]
pub fn fold_guards(checks: &[GuardCheck]) -> Result<(), GuardRefusal> {
    let mut first_conflict: Option<(u64, usize)> = None;
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        index <= checks@.len(),
        forall|earlier: int| 0 <= earlier < index ==> !immediate(#[trigger] checks@[earlier]),
        match first_conflict {
            None => forall|earlier: int| 0 <= earlier < index ==> (#[trigger] checks@[earlier]) is Passed,
            Some((at, guard)) => guard < index && checks@[guard as int] == (GuardCheck::Conflict { at })
                && forall|earlier: int| 0 <= earlier < index
                    ==> no_later_than(#[trigger] checks@[earlier], at, guard as int, earlier),
        },
        decreases checks@.len() - index,
    ))]
    while index < checks.len() {
        match checks[index] {
            GuardCheck::Passed => {}
            GuardCheck::Conflict { at } => {
                first_conflict = Some(earliest_conflict(first_conflict, at, index));
            }
            GuardCheck::BasisAfterPredecessor { predecessor } => {
                return Err(GuardRefusal::BasisAfterPredecessor {
                    guard: index,
                    predecessor,
                });
            }
            GuardCheck::BasisRetired { floor } => {
                return Err(GuardRefusal::BasisRetired { guard: index, floor });
            }
            GuardCheck::EvidenceUnavailable => {
                return Err(GuardRefusal::EvidenceUnavailable);
            }
        }
        index += 1;
    }
    match first_conflict {
        Some((competitor, guard)) => Err(GuardRefusal::AssertFailed { guard, competitor }),
        None => Ok(()),
    }
}

/// One row's history, taken oldest first and split at a basis: the events of the basis, then the edits after it with their
/// positions. An event of the basis after an edit is refused, and so is an edit before the last one. So the rows that
/// `earlier` shows are those of the basis, and `edits` are in the order in which they were made.
pub struct Walk<B, E> {
    earlier: Vec<B>,
    edits: Vec<(u64, E)>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<B, E> Walk<B, E> {
    pub closed spec fn basis(self) -> Seq<B> { self.earlier@ }
    pub closed spec fn made(self) -> Seq<(u64, E)> { self.edits@ }
}

pub open spec fn in_order<E>(edits: Seq<(u64, E)>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < edits.len() ==> (#[trigger] edits[i]).0 <= (#[trigger] edits[j]).0
}

}

impl<B, E> Walk<B, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.basis() == Seq::<B>::empty(), out.made() == Seq::<(u64, E)>::empty(), in_order(out.made()),
    ))]
    pub fn begin() -> Self { Self { earlier: Vec::new(), edits: Vec::new() } }

    /// Takes an event of the basis or earlier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            final(self).made() == old(self).made(),
            out == (old(self).made().len() == 0),
            final(self).basis() == (if out { old(self).basis().push(event) } else { old(self).basis() }),
    ))]
    #[must_use]
    pub fn keep(&mut self, event: B) -> bool {
        if self.edits.len() != 0 { return false; }
        self.earlier.push(event);
        true
    }

    /// Takes an edit after the basis.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_order(old(self).made()),
        ensures
            in_order(final(self).made()),
            final(self).basis() == old(self).basis(),
            out == (old(self).made().len() == 0 || old(self).made().last().0 <= at),
            final(self).made() == (if out { old(self).made().push((at, edit)) } else { old(self).made() }),
    ))]
    #[must_use]
    pub fn edit(&mut self, at: u64, edit: E) -> bool {
        let count = self.edits.len();
        if count != 0 && self.edits[count - 1].0 > at { return false; }
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = self.edits@.push((at, edit));
            assert forall|i: int, j: int| 0 <= i <= j < next.len() implies (#[trigger] next[i]).0 <= (#[trigger] next[j]).0 by {
                if j == count && i < count { assert(self.edits@[i].0 <= self.edits@[count - 1].0); }
                else if j < count { assert(self.edits@[i].0 <= self.edits@[j].0); }
            }
        }
        self.edits.push((at, edit));
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires in_order(self.made()),
        ensures out.0@ == self.basis(), out.1@ == self.made(), in_order(out.1@),
    ))]
    pub fn split(self) -> (Vec<B>, Vec<(u64, E)>) { (self.earlier, self.edits) }
}

/// Whether a row the change index names after the basis is judged by its images: `edited` where an event after the basis
/// changed it, `erased` where an erase after the basis reaches one of its versions. `Some(false)` drops it, and only a
/// version from before the table's current generation, which no read shows, explains that. `None` means nothing read
/// explains the entry, so its change is unknown and the guard refuses.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> edited || erased,
        out == Some(false) <==> !edited && !erased && superseded,
))]
pub fn explained(edited: bool, erased: bool, superseded: bool) -> Option<bool> {
    if edited || erased { Some(true) }
    else if superseded { Some(false) }
    else { None }
}

/// The basis to read again from, where the history after `since` can no longer be told: the predecessor judged, `head`,
/// after which nothing changed. It is newer than the one the guard named, so a request that follows it makes progress and
/// the unchanged request is never told to try again. `None` where the guard already names the head: then no basis helps,
/// and the evidence itself is unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(basis) => since < basis && basis == head,
        None => head <= since,
    },
))]
pub fn newer_basis(since: u64, head: u64) -> Option<u64> {
    if since < head { Some(head) } else { None }
}

/// Whether an `Unchanged` guard's basis `since` (at history time `time_at_since`) has retired
/// outside `window` relative to `head_time`.
///
/// Genesis (`since == 0`) never retires; a positive `since` retires iff
/// `time_at_since < head_time.saturating_sub(window)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (since != 0 && (time_at_since as int) < saturated(head_time as int - window as int)),
))]
pub fn retired_basis(since: u64, time_at_since: i64, head_time: i64, window: i64) -> bool {
    if since == 0 {
        return false;
    }
    let cutoff = match head_time.checked_sub(window) {
        Some(cutoff) => cutoff,
        None => {
            if window >= 0 {
                i64::MIN
            } else {
                i64::MAX
            }
        }
    };
    time_at_since < cutoff
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_guard_whose_history_is_gone_is_told_a_newer_basis_or_none() {
        assert_eq!(newer_basis(3, 7), Some(7));
        assert_eq!(newer_basis(7, 7), None);
        assert_eq!(newer_basis(8, 7), None);
    }

    #[test]
    fn valid_between_requires_strictly_ordered_bounds() {
        assert!(!valid_between(10, 10));
        assert!(!valid_between(11, 10));
        assert!(valid_between(10, 11));
        assert!(valid_between(i64::MIN, i64::MAX));
        assert!(!valid_between(i64::MAX, i64::MIN));
    }

    #[test]
    fn judge_window_and_judge_within_enforce_half_open_bounds() {
        assert_eq!(judge_within(None, 0), WindowDecision::Admitted);
        assert_eq!(
            judge_window(WindowBounds::NotBefore(100), 99),
            Err(WindowViolation::Early)
        );
        assert_eq!(judge_window(WindowBounds::NotBefore(100), 100), Ok(()));
        assert_eq!(judge_window(WindowBounds::Before(100), 99), Ok(()));
        assert_eq!(
            judge_window(WindowBounds::Before(100), 100),
            Err(WindowViolation::Late)
        );
        let between = WindowBounds::Between {
            not_before: 100,
            before: 200,
        };
        assert_eq!(
            judge_within(Some(between), 99),
            WindowDecision::Outside(WindowViolation::Early)
        );
        assert_eq!(judge_within(Some(between), 100), WindowDecision::Admitted);
        assert_eq!(judge_within(Some(between), 199), WindowDecision::Admitted);
        assert_eq!(
            judge_within(Some(between), 200),
            WindowDecision::Outside(WindowViolation::Late)
        );
    }

    #[test]
    fn decide_receipt_covers_every_retained_state() {
        assert_eq!(decide_receipt::<u32>(ReceiptState::Absent), ReceiptStep::Proceed);
        assert_eq!(
            decide_receipt::<u32>(ReceiptState::Redacted { position: 7 }),
            ReceiptStep::RetryUnverifiable { position: 7 }
        );
        assert_eq!(
            decide_receipt::<u32>(ReceiptState::Expired),
            ReceiptStep::KeyExpired
        );
        assert_eq!(
            decide_receipt(ReceiptState::Comparable {
                retained: Some([1; 32]),
                requested: [1; 32],
                recorded: 42u32,
            }),
            ReceiptStep::Replay(42)
        );
        assert_eq!(
            decide_receipt(ReceiptState::Comparable {
                retained: Some([1; 32]),
                requested: [2; 32],
                recorded: 42u32,
            }),
            ReceiptStep::KeyConflict
        );
    }

    #[test]
    fn next_position_refuses_max_time_and_position_overflow() {
        assert_eq!(next_position(0, None), Some(1));
        assert_eq!(next_position(5, Some(100)), Some(6));
        assert_eq!(next_position(5, Some(i64::MAX)), None);
        assert_eq!(next_position(u64::MAX, Some(100)), None);
    }

    #[test]
    fn guard_basis_and_fold_select_earliest_conflict_or_first_error() {
        assert_eq!(image_in_window(3, 5, 3), Some(false));
        assert_eq!(image_in_window(3, 5, 5), Some(true));
        assert_eq!(image_in_window(3, 5, 6), None);

        let mut walk = Walk::begin();
        assert!(walk.keep('a') && walk.keep('b') && walk.edit(4, 'c') && walk.edit(4, 'd') && walk.edit(5, 'e'));
        assert!(!walk.keep('f') && !walk.edit(3, 'g'));
        assert_eq!(walk.split(), (vec!['a', 'b'], vec![(4, 'c'), (4, 'd'), (5, 'e')]));
        assert_eq!(check_unchanged_basis(5, 5), Ok(()));
        assert_eq!(check_unchanged_basis(5, 4), Ok(()));
        assert_eq!(check_unchanged_basis(5, 6), Err(5));

        assert_eq!(fold_guards(&[]), Ok(()));
        assert_eq!(fold_guards(&[GuardCheck::Passed, GuardCheck::Passed]), Ok(()));
        assert_eq!(
            fold_guards(&[
                GuardCheck::Conflict { at: 4 },
                GuardCheck::Conflict { at: 2 },
                GuardCheck::Conflict { at: 2 },
            ]),
            Err(GuardRefusal::AssertFailed { guard: 1, competitor: 2 })
        );
        assert_eq!(
            fold_guards(&[
                GuardCheck::Conflict { at: 4 },
                GuardCheck::BasisRetired { floor: 3 },
            ]),
            Err(GuardRefusal::BasisRetired { guard: 1, floor: 3 })
        );
        assert_eq!(
            fold_guards(&[GuardCheck::BasisAfterPredecessor { predecessor: 5 }]),
            Err(GuardRefusal::BasisAfterPredecessor {
                guard: 0,
                predecessor: 5,
            })
        );
        assert_eq!(
            fold_guards(&[GuardCheck::EvidenceUnavailable]),
            Err(GuardRefusal::EvidenceUnavailable)
        );
    }

    #[test]
    fn retired_basis_checks_positive_since_against_saturating_readable_window() {
        assert!(!retired_basis(0, i64::MIN, 1_000, 100));
        assert!(retired_basis(1, 899, 1_000, 100));
        assert!(!retired_basis(1, 900, 1_000, 100));
        assert!(!retired_basis(1, 950, 1_000, 100));
        assert!(!retired_basis(1, i64::MIN, i64::MIN + 5, 100));
        assert!(retired_basis(1, i64::MAX - 1, i64::MAX, -1));
    }
}
