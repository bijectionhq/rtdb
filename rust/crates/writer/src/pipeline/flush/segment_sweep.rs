//! The order in which a writer lets its older segments go, without its reads and writes.
//!
//! Where a segment below the tail was purged already, the writer first walks down to it. It writes each segment that it
//! passes into the journal, so none is forgotten. At the purged segment it may delete the older keys, which no walk reaches
//! any more. Otherwise the journal's segments go one by one, oldest first, and the writer's own tail goes last. The first
//! segment that does not go ends the pass, so no newer one goes before it, and a later pass starts there again.
//! `verification/verus/segment_sweep` mounts this file.

#![allow(unexpected_cfgs)]

use super::drop_scope::{JournalledDrop, JournalledKey, journalled_drop, owed_outside};
use rtdb_effects::plan::{Next, Plan};
#[cfg(verus_keep_ghost)]
use {rtdb_effects::plan::contract::{Law, leads}, vstd::prelude::*};

/// How many segments one pass walks down at most. Each step takes calls to the key homes, so no real log is this long, and a
/// chain that leads back to itself ends here.
pub const LONGEST_WALK: usize = 1 << 20;

/// The positions that one segment holds.
#[derive(Clone, Copy)]
pub struct Span {
    pub segment: u128,
    pub base: u64,
    pub end: u64,
}

/// What stands below the oldest segment that the walk reached.
#[derive(Clone, Copy)]
pub enum Below {
    /// The log begins there, or nobody could say what stands there.
    Nothing,
    /// The key homes destroyed its key. `opened` says that its genesis is still known, so the walk can go on.
    Gone { span: Span, opened: bool },
    /// Its genesis is known and its key was not destroyed.
    Kept(Span),
    /// Its key was not destroyed, and its genesis is not known.
    Unresolved(Span),
}

/// What the search for a segment's description found.
#[derive(Clone, Copy)]
pub enum Description {
    /// The description of this very segment.
    Own,
    /// Whoever was asked answered, and nobody describes this segment. Its key may be destroyed since it was asked for.
    Absent,
    /// Nobody answered, or the answer can't be trusted. This says nothing about the segment.
    Unread,
}

/// One row of the journal of the drops.
#[derive(Clone, Copy)]
pub struct Row {
    pub span: Span,
    pub settled: bool,
    /// The writer's own tail lists it.
    pub in_tail: bool,
}

/// What the run asks for.
pub enum Ask {
    /// Say what stands below the oldest segment that the walk reached.
    Look,
    /// Write into the journal that the segment owes a drop.
    Journal(Span),
    /// Settle the row of a segment whose key is destroyed.
    Settle(Span),
    /// Make this segment the oldest one that the walk reached.
    Descend(Span),
    /// Say whether the journal shows that every segment through this one is settled.
    Tiled(Span),
    /// Delete the keys below this purged segment, if the head, the archive and the root allow it.
    Clear(Span),
    /// Read the journal, oldest first.
    List,
    /// Say what the key homes hold for the segment.
    Key(Span),
    /// Find the description of the segment.
    Describe(Span, JournalledDrop),
    /// Drop the segment that was described last.
    Send(Span),
    /// Follow a key that a home destroyed already, or that nobody describes any more. This sends no drop.
    Follow(Span),
    /// Drop the older segments of the writer's own tail.
    Tail,
}

pub enum Told<E> {
    /// The answer to [`Ask::Journal`], [`Ask::Settle`], [`Ask::Descend`] and [`Ask::Tail`].
    Done,
    Below(Below),
    Tiled(bool),
    /// Whether the keys below the purged segment may be deleted. The deletion has begun then.
    Cleared(bool),
    Rows(Vec<Row>),
    /// `walked`, `parked` and `in_checkpoint` say who knows the segment, as [`journalled_drop`] takes them.
    Key { key: JournalledKey, walked: bool, parked: bool, in_checkpoint: bool },
    Described(Description),
    /// Whether the segment's key is destroyed in every home.
    Went(bool),
    Failed(E),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Pass {
    /// The deletion of the keys below a purged segment has begun, and nothing else was dropped.
    Clearing,
    /// The pass is over. `whole` says that every segment that the journal still owed went.
    Over { whole: bool },
}

pub enum Refusal<E> {
    Failed(E),
    /// The rows of the journal were not given oldest first.
    Disordered,
    /// An answer belongs to another step.
    Stray,
}

enum Stage {
    Looking { spare: usize },
    Journalling { spare: usize, below: Below },
    Settling { spare: usize, below: Below },
    Descending { spare: usize, span: Span },
    Tiling { barrier: Span },
    Clearing { barrier: Span },
    Listing,
    Reading { rows: Vec<Row>, at: usize },
    Describing { rows: Vec<Row>, at: usize },
    Sending { rows: Vec<Row>, at: usize },
    Following { rows: Vec<Row>, at: usize },
    Ending { rows: Vec<Row> },
}

/// One pass over the older segments, waiting for one answer. No record past `limit` goes. `tail` says that the writer's own
/// tail has a segment to drop.
pub struct SegmentSweep {
    limit: u64,
    tail: bool,
    stage: Stage,
}

type End<E> = Result<Pass, Refusal<E>>;
type Step<E> = Next<Ask, SegmentSweep, End<E>>;

#[cfg(verus_keep_ghost)]
verus! {

// The facts about the key homes, the journal and the log at hand. They have no definition, so whatever is proved holds for
// every history.

/// The segment's key is destroyed in every home.
pub uninterp spec fn gone(segment: u128) -> bool;
/// The journal has a row for the segment.
pub uninterp spec fn journalled(span: Span) -> bool;
/// The journal showed these rows, and no other.
pub uninterp spec fn listed(rows: Seq<Row>) -> bool;
/// A home held the segment's key when it was asked.
pub uninterp spec fn live(segment: u128) -> bool;
/// The description that the writer holds is the one of this segment.
pub uninterp spec fn described(span: Span) -> bool;
/// A home no longer held the segment's key when it was asked.
pub uninterp spec fn going(segment: u128) -> bool;
/// Whoever was asked answered, and nobody describes the segment.
pub uninterp spec fn undescribed(span: Span) -> bool;
/// The head, the archive and the root allowed that every older key below the segment goes.
pub uninterp spec fn cleared(barrier: Span) -> bool;

/// The journal still owes the drop of `row`, and nobody needs its records.
pub open spec fn owes(row: Row, limit: u64) -> bool { !row.settled && !row.in_tail && row.span.end <= limit }

pub open spec fn oldest_first(rows: Seq<Row>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==> (#[trigger] rows[i]).span.base <= (#[trigger] rows[j]).span.base
}

/// Of the first `count` rows, each one that was owed went.
pub open spec fn went(rows: Seq<Row>, count: int, limit: u64) -> bool {
    forall|i: int| 0 <= i < count && owes(#[trigger] rows[i], limit) ==> gone(rows[i].span.segment)
}

/// The row at `at` is the one whose turn it is.
pub open spec fn turn(rows: Seq<Row>, at: int, limit: u64) -> bool {
    &&& 0 <= at < rows.len()
    &&& listed(rows) && oldest_first(rows) && went(rows, at, limit)
    &&& owes(rows[at], limit)
}

pub open spec fn span_of(below: Below) -> Option<Span> {
    match below {
        Below::Nothing => None,
        Below::Gone { span, .. } | Below::Kept(span) | Below::Unresolved(span) => Some(span),
    }
}

pub open spec fn answered<E>(ask: Ask, told: Told<E>) -> bool {
    match (ask, told) {
        (_, Told::Failed(_)) => true,
        (Ask::Look, Told::Below(below)) => below matches Below::Gone { span, .. } ==> gone(span.segment),
        (Ask::Journal(span), Told::Done) => journalled(span),
        (Ask::Settle(_), Told::Done) => true,
        (Ask::Descend(_), Told::Done) => true,
        (Ask::Tiled(_), Told::Tiled(_)) => true,
        (Ask::Clear(barrier), Told::Cleared(yes)) => yes ==> cleared(barrier),
        (Ask::List, Told::Rows(rows)) => listed(rows@),
        (Ask::Key(span), Told::Key { key, .. }) =>
            (key is Live ==> live(span.segment)) && (key is Destroyed ==> going(span.segment)),
        (Ask::Describe(span, _), Told::Described(found)) =>
            (found is Own ==> described(span)) && (found is Absent ==> undescribed(span)),
        (Ask::Send(span), Told::Went(yes)) => yes ==> gone(span.segment),
        (Ask::Follow(span), Told::Went(yes)) => yes ==> gone(span.segment),
        (Ask::Tail, Told::Done) => true,
        _ => false,
    }
}

impl SegmentSweep {
    /// The run waits for the answer to `ask`, and what `ask` stands on is known.
    pub closed spec fn asks(self, ask: Ask) -> bool {
        match (self.stage, ask) {
            (Stage::Looking { .. }, Ask::Look) => true,
            (Stage::Journalling { below, .. }, Ask::Journal(span)) =>
                span_of(below) == Some(span) && (below is Gone ==> gone(span.segment)),
            (Stage::Settling { below, .. }, Ask::Settle(span)) =>
                below is Gone && span_of(below) == Some(span) && gone(span.segment) && journalled(span),
            (Stage::Descending { span, .. }, Ask::Descend(asked)) => asked == span && journalled(span),
            (Stage::Tiling { barrier }, Ask::Tiled(span)) => span == barrier && gone(span.segment) && journalled(span),
            (Stage::Clearing { barrier }, Ask::Clear(span)) => span == barrier && gone(span.segment) && journalled(span),
            (Stage::Listing, Ask::List) => true,
            (Stage::Reading { rows, at }, Ask::Key(span)) => turn(rows@, at as int, self.limit) && span == rows@[at as int].span,
            (Stage::Describing { rows, at }, Ask::Describe(span, _)) =>
                turn(rows@, at as int, self.limit) && span == rows@[at as int].span && live(span.segment),
            (Stage::Sending { rows, at }, Ask::Send(span)) =>
                turn(rows@, at as int, self.limit) && span == rows@[at as int].span && live(span.segment) && described(span),
            (Stage::Following { rows, at }, Ask::Follow(span)) =>
                turn(rows@, at as int, self.limit) && span == rows@[at as int].span && (going(span.segment) || undescribed(span)),
            (Stage::Ending { rows }, Ask::Tail) =>
                self.tail && listed(rows@) && went(rows@, rows@.len() as int, self.limit),
            _ => false,
        }
    }

    pub closed spec fn drops_through(self) -> u64 { self.limit }

    pub closed spec fn rest(self) -> (nat, nat) {
        match self.stage {
            Stage::Looking { spare } => (spare as nat + 3, 3),
            Stage::Journalling { spare, .. } => (spare as nat + 3, 2),
            Stage::Settling { spare, .. } => (spare as nat + 3, 1),
            Stage::Descending { spare, .. } => (spare as nat + 3, 0),
            Stage::Tiling { .. } => (2, 1),
            Stage::Clearing { .. } => (2, 0),
            Stage::Listing => (1, 0),
            Stage::Reading { rows, at } => (0, ahead(rows@, at) + 3),
            Stage::Describing { rows, at } => (0, ahead(rows@, at) + 2),
            Stage::Sending { rows, at } => (0, ahead(rows@, at) + 1),
            Stage::Following { rows, at } => (0, ahead(rows@, at) + 1),
            Stage::Ending { .. } => (0, 0),
        }
    }
}

/// Four for each row from `at` on.
pub open spec fn ahead(rows: Seq<Row>, at: usize) -> nat {
    if at < rows.len() { (4 * (rows.len() - at)) as nat } else { 0 }
}

impl<E> Law<Ask, Told<E>, Result<Pass, Refusal<E>>> for SegmentSweep {
    /// The last position whose records may go.
    type Goal = u64;

    open spec fn goal(&self) -> u64 { self.drops_through() }

    open spec fn awaits(&self, request: Ask) -> bool { self.asks(request) }

    open spec fn answers(request: Ask, answer: Told<E>) -> bool { answered(request, answer) }

    open spec fn meets(limit: u64, end: Result<Pass, Refusal<E>>) -> bool {
        match end {
            Ok(Pass::Clearing) => exists|barrier: Span| #[trigger] cleared(barrier) && journalled(barrier) && gone(barrier.segment),
            Ok(Pass::Over { whole }) => whole ==> exists|rows: Seq<Row>| #[trigger] listed(rows) && went(rows, rows.len() as int, limit),
            Err(refusal) => !(refusal is Stray),
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

/// A drop is sent only for a segment of the journal whose records nobody needs, whose key lives, and whose description is its
/// own. Each older segment that the journal still owed is gone by then.
pub proof fn an_older_segment_goes_first(run: SegmentSweep, span: Span)
    requires run.asks(Ask::Send(span)),
    ensures
        span.end <= run.drops_through(), live(span.segment), described(span),
        exists|rows: Seq<Row>, at: int| {
            &&& #[trigger] turn(rows, at, run.drops_through())
            &&& rows[at].span == span
            &&& forall|i: int| 0 <= i < rows.len() && owes(#[trigger] rows[i], run.drops_through()) && rows[i].span.base < span.base
                ==> gone(rows[i].span.segment)
        },
{
    match run.stage {
        Stage::Sending { rows, at } => {
            assert(turn(rows@, at as int, run.limit));
            assert forall|i: int| 0 <= i < rows@.len() && owes(#[trigger] rows@[i], run.limit) && rows@[i].span.base < span.base
                implies gone(rows@[i].span.segment) by
            {
                if i > at { assert(rows@[at as int].span.base <= rows@[i].span.base); }
            }
        }
        _ => {}
    }
}

/// A key is followed only where a home had destroyed it, or where nobody describes the segment. A search that got no
/// answer is neither, and ends the pass.
pub proof fn a_failed_read_is_not_an_absence(run: SegmentSweep, span: Span)
    requires run.asks(Ask::Follow(span)),
    ensures going(span.segment) || undescribed(span),
{
}

/// The writer's own tail, which is newer than every segment of the journal outside it, goes last.
pub proof fn the_tail_goes_last(run: SegmentSweep)
    requires run.asks(Ask::Tail),
    ensures exists|rows: Seq<Row>| #[trigger] listed(rows) && went(rows, rows.len() as int, run.drops_through()),
{
}

/// The walk leaves no segment behind that the journal does not know, so a later pass finds it without the walk.
pub proof fn the_walk_forgets_no_segment(run: SegmentSweep, span: Span)
    requires run.asks(Ask::Descend(span)) || run.asks(Ask::Clear(span)),
    ensures journalled(span),
{
}

/// The keys below a segment are deleted only where that segment is purged itself.
pub proof fn only_a_purged_segment_clears_what_is_below(run: SegmentSweep, barrier: Span)
    requires run.asks(Ask::Clear(barrier)),
    ensures gone(barrier.segment),
{
}

}

/// `purged` says that the segment below the tail may be purged and that the journal does not show every older one settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures leads::<Ask, Told<E>, Result<Pass, Refusal<E>>, SegmentSweep>(out, limit),
))]
pub fn begin<E>(limit: u64, purged: bool, tail: bool) -> Step<E> {
    if purged {
        Next::Ask(Ask::Look, SegmentSweep { limit, tail, stage: Stage::Looking { spare: LONGEST_WALK } })
    } else {
        Next::Ask(Ask::List, SegmentSweep { limit, tail, stage: Stage::Listing })
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == oldest_first(rows@)))]
fn in_order(rows: &Vec<Row>) -> bool {
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at,
            at <= rows@.len() || at == 1,
            forall|i: int, j: int| 0 <= i < j < at && j < rows@.len()
                ==> (#[trigger] rows@[i]).span.base <= (#[trigger] rows@[j]).span.base,
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        if rows[at - 1].span.base > rows[at].span.base { return false; }
        at += 1;
    }
    true
}

/// Goes on with the first row from `from` on that is owed, and after the last one with the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        from <= rows@.len() && listed(rows@) && oldest_first(rows@) && went(rows@, from as int, limit)
            ==> leads::<Ask, Told<E>, Result<Pass, Refusal<E>>, SegmentSweep>(out, limit),
        out matches Next::Ask(_, run) ==> run.rest().0 == 0 && run.rest().1 <= ahead(rows@, from) + 3,
        from >= rows@.len() ==> (out matches Next::Ask(_, run) ==> run.rest().1 == 0),
))]
fn next_owed<E>(rows: Vec<Row>, from: usize, limit: u64, tail: bool) -> Step<E> {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at,
            at <= rows@.len() || at == from,
            went(rows@, from as int, limit) ==> went(rows@, at as int, limit),
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let row = rows[at];
        if owed_outside(row.settled, row.in_tail, row.span.end, limit) {
            return Next::Ask(Ask::Key(row.span), SegmentSweep { limit, tail, stage: Stage::Reading { rows, at } });
        }
        at += 1;
    }
    if tail {
        Next::Ask(Ask::Tail, SegmentSweep { limit, tail, stage: Stage::Ending { rows } })
    } else {
        Next::Done(Ok(Pass::Over { whole: true }))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Plan<Ask, Told<E>, Result<Pass, Refusal<E>>> for SegmentSweep {
    fn step(self, answer: Told<E>) -> Step<E> {
        let SegmentSweep { limit, tail, stage } = self;
        let over = Next::Done(Ok(Pass::Over { whole: false }));
        match (stage, answer) {
            (Stage::Looking { spare }, Told::Below(below)) => match below {
                Below::Nothing => Next::Ask(Ask::List, SegmentSweep { limit, tail, stage: Stage::Listing }),
                Below::Gone { span, .. } | Below::Kept(span) | Below::Unresolved(span) =>
                    Next::Ask(Ask::Journal(span), SegmentSweep { limit, tail, stage: Stage::Journalling { spare, below } }),
            },
            (Stage::Journalling { spare, below }, Told::Done) => match below {
                Below::Gone { span, .. } =>
                    Next::Ask(Ask::Settle(span), SegmentSweep { limit, tail, stage: Stage::Settling { spare, below } }),
                Below::Kept(span) =>
                    Next::Ask(Ask::Descend(span), SegmentSweep { limit, tail, stage: Stage::Descending { spare, span } }),
                Below::Unresolved(_) | Below::Nothing => over,
            },
            (Stage::Settling { spare, below }, Told::Done) => match below {
                Below::Gone { span, opened: true } =>
                    Next::Ask(Ask::Descend(span), SegmentSweep { limit, tail, stage: Stage::Descending { spare, span } }),
                Below::Gone { span, opened: false } =>
                    Next::Ask(Ask::Tiled(span), SegmentSweep { limit, tail, stage: Stage::Tiling { barrier: span } }),
                _ => over,
            },
            (Stage::Descending { spare, .. }, Told::Done) => if spare == 0 { over } else {
                Next::Ask(Ask::Look, SegmentSweep { limit, tail, stage: Stage::Looking { spare: spare - 1 } })
            },
            (Stage::Tiling { barrier }, Told::Tiled(tiled)) => if tiled {
                Next::Ask(Ask::List, SegmentSweep { limit, tail, stage: Stage::Listing })
            } else {
                Next::Ask(Ask::Clear(barrier), SegmentSweep { limit, tail, stage: Stage::Clearing { barrier } })
            },
            (Stage::Clearing { .. }, Told::Cleared(yes)) => if yes { Next::Done(Ok(Pass::Clearing)) } else { over },
            (Stage::Listing, Told::Rows(rows)) =>
                if in_order(&rows) { next_owed(rows, 0, limit, tail) } else { Next::Done(Err(Refusal::Disordered)) },
            (Stage::Reading { rows, at }, Told::Key { key, walked, parked, in_checkpoint }) => {
                if at >= rows.len() { return Next::Done(Err(Refusal::Stray)); }
                let span = rows[at].span;
                match journalled_drop(key, walked, parked, in_checkpoint) {
                    JournalledDrop::Stop => over,
                    JournalledDrop::Follow =>
                        Next::Ask(Ask::Follow(span), SegmentSweep { limit, tail, stage: Stage::Following { rows, at } }),
                    how => Next::Ask(Ask::Describe(span, how), SegmentSweep { limit, tail, stage: Stage::Describing { rows, at } }),
                }
            }
            (Stage::Describing { rows, at }, Told::Described(found)) => {
                if at >= rows.len() { return Next::Done(Err(Refusal::Stray)); }
                let span = rows[at].span;
                match found {
                    Description::Own =>
                        Next::Ask(Ask::Send(span), SegmentSweep { limit, tail, stage: Stage::Sending { rows, at } }),
                    Description::Absent =>
                        Next::Ask(Ask::Follow(span), SegmentSweep { limit, tail, stage: Stage::Following { rows, at } }),
                    // The segment stays, and a later pass asks again.
                    Description::Unread => over,
                }
            }
            (Stage::Sending { rows, at } | Stage::Following { rows, at }, Told::Went(yes)) => {
                if at >= rows.len() { return Next::Done(Err(Refusal::Stray)); }
                if yes { next_owed(rows, at + 1, limit, tail) } else { over }
            }
            (Stage::Ending { .. }, Told::Done) => Next::Done(Ok(Pass::Over { whole: true })),
            (_, Told::Failed(why)) => Next::Done(Err(Refusal::Failed(why))),
            _ => Next::Done(Err(Refusal::Stray)),
        }
    }
}

/// What a drop below the newest root rests on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Rest {
    /// The newest root, which the register calls published.
    Root,
    /// The seal of the park that this writer woke from, before it published a root of its own.
    Seal,
    /// Nothing, so no segment goes.
    Nothing,
}

/// `published` says of the writer's newest covered root whether the register calls it published, and `sealed` of the park's
/// checkpoint whether the register selects it. Each is absent where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Root <==> published == Some(true),
        out is Seal <==> published is None && sealed == Some(true),
))]
pub fn rests_on(published: Option<bool>, sealed: Option<bool>) -> Rest {
    match (published, sealed) {
        (Some(true), _) => Rest::Root,
        (None, Some(true)) => Rest::Seal,
        _ => Rest::Nothing,
    }
}

/// Whether an earlier deletion below a purged segment goes on: only for the same writer, on the same segment and under the
/// same root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_writer && same_segment && same_root)))]
pub fn goes_on(same_writer: bool, same_segment: bool, same_root: bool) -> bool { same_writer && same_segment && same_root }

/// Whether a description is the one of the journal's segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (segment == span.segment && same_database && base == span.base)))]
pub fn describes(span: Span, segment: u128, same_database: bool, base: u64) -> bool {
    segment == span.segment && same_database && base == span.base
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs a pass over `rows`, whose keys all live, and answers what was sent, in order. `stuck` does not go, and nobody
    /// answers for the description of `unread`.
    fn sent(rows: Vec<Row>, tail: bool, stuck: Option<u128>, unread: Option<u128>) -> (Vec<Option<u128>>, Pass) {
        let mut sent = Vec::new();
        let mut next: Step<()> = begin(20, false, tail);
        loop {
            let (ask, run) = match next {
                Next::Ask(ask, run) => (ask, run),
                Next::Done(end) => return (sent, end.ok().expect("a pass without a failure")),
            };
            next = run.step(match ask {
                Ask::List => Told::Rows(rows.clone()),
                Ask::Key(_) => Told::Key { key: JournalledKey::Live, walked: false, parked: false, in_checkpoint: false },
                Ask::Describe(span, _) =>
                    Told::Described(if Some(span.segment) == unread { Description::Unread } else { Description::Own }),
                Ask::Send(span) => { sent.push(Some(span.segment)); Told::Went(Some(span.segment) != stuck) }
                Ask::Tail => { sent.push(None); Told::Done }
                _ => Told::Failed(()),
            });
        }
    }

    #[test]
    fn a_segment_that_stays_holds_back_every_newer_one() {
        let row = |segment: u128, base, end| Row { span: Span { segment, base, end }, settled: false, in_tail: false };
        let rows = vec![row(1, 1, 5), row(2, 6, 10), row(3, 11, 30)];
        assert_eq!(sent(rows.clone(), true, None, None), (vec![Some(1), Some(2), None], Pass::Over { whole: true }));
        assert_eq!(sent(rows.clone(), true, Some(1), None), (vec![Some(1)], Pass::Over { whole: false }));
        assert_eq!(sent(rows, true, None, Some(2)), (vec![Some(1)], Pass::Over { whole: false }), "a failed read is no absence");
    }

    #[test]
    fn a_walk_that_never_ends_is_given_up() {
        let mut next: Step<()> = begin(20, true, true);
        let span = Span { segment: 1, base: 1, end: 0 };
        let mut looks = 0usize;
        loop {
            let (ask, run) = match next {
                Next::Ask(ask, run) => (ask, run),
                Next::Done(end) => break assert!(matches!(end, Ok(Pass::Over { whole: false }))),
            };
            next = run.step(if matches!(ask, Ask::Look) { looks += 1; Told::Below(Below::Kept(span)) } else { Told::Done });
        }
        assert_eq!(looks, LONGEST_WALK + 1);
    }
}

pub(super) enum WalkAction {
    Look,
    Journal(Span),
    Settle(Span),
    Descend,
    Tiled(Span),
    Clear(Span),
}

pub(super) enum JournalAction {
    List,
    Key(Span),
    Describe(Span, JournalledDrop),
    Send(Span),
    Follow(Span),
}

pub(super) enum SweepWork {
    Walk(WalkAction),
    Journal(JournalAction),
    Tail,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match ask {
        Ask::Look => SweepWork::Walk(WalkAction::Look),
        Ask::Journal(span) => SweepWork::Walk(WalkAction::Journal(span)),
        Ask::Settle(span) => SweepWork::Walk(WalkAction::Settle(span)),
        Ask::Descend(_) => SweepWork::Walk(WalkAction::Descend),
        Ask::Tiled(span) => SweepWork::Walk(WalkAction::Tiled(span)),
        Ask::Clear(span) => SweepWork::Walk(WalkAction::Clear(span)),
        Ask::List => SweepWork::Journal(JournalAction::List),
        Ask::Key(span) => SweepWork::Journal(JournalAction::Key(span)),
        Ask::Describe(span, how) => SweepWork::Journal(JournalAction::Describe(span, how)),
        Ask::Send(span) => SweepWork::Journal(JournalAction::Send(span)),
        Ask::Follow(span) => SweepWork::Journal(JournalAction::Follow(span)),
        Ask::Tail => SweepWork::Tail,
    },
))]
pub(super) fn sweep_work(ask: Ask) -> SweepWork {
    use SweepWork as Work;

    match ask {
        Ask::Look => Work::Walk(WalkAction::Look),
        Ask::Journal(span) => Work::Walk(WalkAction::Journal(span)),
        Ask::Settle(span) => Work::Walk(WalkAction::Settle(span)),
        Ask::Descend(_) => Work::Walk(WalkAction::Descend),
        Ask::Tiled(span) => Work::Walk(WalkAction::Tiled(span)),
        Ask::Clear(span) => Work::Walk(WalkAction::Clear(span)),
        Ask::List => Work::Journal(JournalAction::List),
        Ask::Key(span) => Work::Journal(JournalAction::Key(span)),
        Ask::Describe(span, how) => Work::Journal(JournalAction::Describe(span, how)),
        Ask::Send(span) => Work::Journal(JournalAction::Send(span)),
        Ask::Follow(span) => Work::Journal(JournalAction::Follow(span)),
        Ask::Tail => Work::Tail,
    }
}

/// A successful read establishes ownership only for this database and the exact segment and base.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match observed {
        Some((segment, same_database, base)) =>
            if segment == span.segment && same_database && base == span.base { Description::Own } else { Description::Absent },
        None => Description::Absent,
    },
))]
pub(super) fn observed_description(span: Span, observed: Option<(u128, bool, u64)>) -> Description {
    match observed {
        Some((segment, same_database, base)) => {
            if describes(span, segment, same_database, base) { Description::Own } else { Description::Absent }
        }
        None => Description::Absent,
    }
}
