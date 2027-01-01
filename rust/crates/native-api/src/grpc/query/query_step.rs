//! What a native query asks for, which page of its answer it gets and when that page's token lapses.
//!
//! `verification/verus/w19_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many rows a page of the answer holds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageRows {
    /// The query names no page and gets the whole answer.
    Whole,
    Rows(u64),
    /// The limit is not one that Capabilities name.
    Outside,
}

/// Who seals the claim of a tracked query.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimSource {
    Untracked,
    /// The token issuer of the database seals it.
    Issuer,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StatementIdentity {
    Missing,
    ByName,
    DatabaseId(usize),
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReadPoint {
    Current,
    AsOf,
    Position,
    Speculative,
}

/// A position belongs to a single database.
/// Current and as-of reads resolve a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((point is Position && identity == StatementIdentity::DatabaseId(16))
        || ((point is Current || point is AsOf) && identity is ByName)),
))]
pub(super) fn admits_selection(identity: StatementIdentity, point: ReadPoint) -> bool {
    match identity {
        StatementIdentity::Missing => false,
        StatementIdentity::ByName => matches!(point, ReadPoint::Current | ReadPoint::AsOf),
        StatementIdentity::DatabaseId(bytes) => bytes == 16 && matches!(point, ReadPoint::Position),
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn least(one: int, other: int) -> int { if one <= other { one } else { other } }

/// When a token that lives for `ttl` microseconds from `now` lapses. The last instant stands for every later one.
pub open spec fn lapse(now: int, ttl: int) -> int { least(now + least(ttl, i64::MAX as int), i64::MAX as int) }

/// The clock that a statement reads at.
pub open spec fn clock_of(exact: bool, cut: i64, clock: i64) -> i64 { if exact { cut } else { clock } }

}

/// A typed refusal takes precedence over the transport code after a deadline.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LateStatus<T> {
    Typed(T),
    BareCancellation,
    Unchanged,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is BareCancellation) <==> (typed is None && cancelled),
    (out is Unchanged) <==> (typed is None && !cancelled),
    match typed {
        Some(error) => out == LateStatus::Typed(error),
        None => !(out is Typed),
    },
))]
pub(super) fn late_status<T>(typed: Option<T>, cancelled: bool) -> LateStatus<T> {
    match typed {
        Some(error) => LateStatus::Typed(error),
        None => if cancelled { LateStatus::BareCancellation } else { LateStatus::Unchanged },
    }
}

/// Whether a batch of parameters is one row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows != 1))]
pub(super) fn is_single_row(rows: usize) -> bool {
    rows == 1
}

/// Even an unchanged target can have a replacement read handle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!same_target || !same_read),
))]
pub(super) fn same_enrollment(same_target: bool, same_read: bool) -> bool {
    same_target && same_read
}

/// Only an unrestricted reader may ask a replica for a fixed read without tracking, holds, progress or rank proofs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unrestricted && fixed && !tracks && !holds && !observes && !ranked),
))]
pub(super) fn serves_exact_read(unrestricted: bool, fixed: bool, tracks: bool, holds: bool, observes: bool, ranked: bool) -> bool {
    unrestricted && fixed && !tracks && !holds && !observes && !ranked
}

/// Whether a query that needs a clear rank input is refused: it has to track an exact read of every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!clear || (tracks && exact)),
))]
pub(super) fn lacks_clear_input(clear: bool, tracks: bool, exact: bool) -> bool {
    clear && (!tracks || !exact)
}

/// Whether a query needs the token authority of its database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!tracks && !paged)))]
pub(super) fn needs_tokens(tracks: bool, paged: bool) -> bool {
    tracks || paged
}

/// The rows of a page that asks for `limit`, of which Capabilities allow `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Whole <==> limit is None,
        limit matches Some(rows) ==> (1 <= rows <= most ==> out == PageRows::Rows(rows as u64)),
        limit matches Some(rows) ==> (!(1 <= rows <= most) ==> out is Outside),
))]
pub(super) fn page_rows(limit: Option<u32>, most: u32) -> PageRows {
    match limit {
        None => PageRows::Whole,
        Some(rows) => if 1 <= rows && rows <= most { PageRows::Rows(rows as u64) } else { PageRows::Outside },
    }
}

/// Whether a page goes on from a token, by the bytes of the token.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> token == 0))]
pub(super) fn resumes(token: usize) -> bool {
    token > 0
}

/// Whether a statement reads at the time of its cut: the first page of a query at an exact basis does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (exactly && !continued)))]
pub(super) fn reads_at_cut(continued: bool, exactly: bool) -> bool {
    !continued && exactly
}

/// The clock that a statement reads at, in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clock_of(exact, cut, clock)))]
pub(super) fn statement_clock(exact: bool, cut: i64, clock: i64) -> i64 {
    if exact { cut } else { clock }
}

/// When the token of a page lapses, in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lapse(now as int, ttl as int)))]
pub(super) fn token_lapse(now: i64, ttl: u128) -> i64 {
    let ttl = if ttl <= i64::MAX as u128 { ttl as i64 } else { i64::MAX };
    if now <= i64::MAX - ttl { now + ttl } else { i64::MAX }
}

/// Where the page after this one begins. None where no offset reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        offset + sent <= u64::MAX ==> out == Some((offset + sent) as u64),
        offset + sent > u64::MAX ==> out is None,
))]
pub(super) fn next_offset(offset: u64, sent: u64) -> Option<u64> {
    if sent <= u64::MAX - offset { Some(offset + sent) } else { None }
}

/// Whether the rows before a page came in another order than they were sent. `same` compares the two, once the batch that
/// arrives at the page was read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(false)))]
pub(super) fn order_changed(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}

/// Whether the answer is cut into pages, by the rows that it may hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> limit == u64::MAX))]
pub(super) fn is_paged(limit: u64) -> bool {
    limit != u64::MAX
}

/// Whether the answer ended before the rows of the page began.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> unskipped == 0))]
pub(super) fn ends_early(unskipped: u64) -> bool {
    unskipped > 0
}

/// Who seals the claim of a query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Untracked <==> !tracks,
        out is Issuer <==> (tracks),
))]
pub(super) fn claim_source(tracks: bool) -> ClaimSource {
    if !tracks {
        ClaimSource::Untracked
    } else {
        ClaimSource::Issuer
    }
}

/// Progress visible in a catalog query trailer.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Progress {
    Hidden,
    Basis,
    Position,
}

/// A restricted reader may only ask for untracked, unpaged latest rows without a position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (!unrestricted && (track || paged || observe || !latest)),
    out == Some(Progress::Hidden) <==> (!unrestricted && !track && !paged && !observe && latest),
    out == Some(Progress::Basis) <==> (unrestricted && !observe),
    out == Some(Progress::Position) <==> (unrestricted && observe),
))]
pub(super) fn query_progress(unrestricted: bool, track: bool, paged: bool, observe: bool, latest: bool) -> Option<Progress> {
    if unrestricted {
        if observe { Some(Progress::Position) } else { Some(Progress::Basis) }
    } else if latest && !track && !paged && !observe {
        Some(Progress::Hidden)
    } else {
        None
    }
}

/// A hidden basis hides its timestamp as well as its applied position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    progress is Hidden ==> out == (None::<B>, 0i64, None::<u64>),
    !(progress is Hidden) ==> out.0 == Some(basis) && out.1 == system,
    out.2 == if progress is Position { Some(position) } else { None },
))]
pub(super) fn trailer_progress<B>(
    progress: Progress, basis: B, system: i64, position: u64,
) -> (Option<B>, i64, Option<u64>) {
    match progress {
        Progress::Hidden => (None, 0, None),
        Progress::Basis => (Some(basis), system, None),
        Progress::Position => (Some(basis), system, Some(position)),
    }
}

/// Every frame names the page's database exactly when the trailer reveals the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (*basis) is None ==> out is None,
    (*basis) is Some ==> out == Some(database),
))]
pub(super) fn frame_identity<B>(basis: &Option<B>, database: [u8; 16]) -> Option<[u8; 16]> {
    if basis.is_some() { Some(database) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum ReadStart<P, S> { Resume(P), Linearizable, Stated(S) }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures page matches Some(token) ==> out == ReadStart::Resume(token),
        page == None && selector == None ==> out is Linearizable,
        selector matches Some(point) ==> (page == None ==> out == ReadStart::Stated(point)),
))]
pub(super) fn read_start<P, S>(page: Option<P>, selector: Option<S>) -> ReadStart<P, S> {
    match page {
        Some(token) => ReadStart::Resume(token),
        None => match selector {
            Some(point) => ReadStart::Stated(point),
            None => ReadStart::Linearizable,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (clear == Some(true), position, ranked == Some(true)),
))]
pub(super) fn fingerprint_flags(clear: Option<bool>, position: bool, ranked: Option<bool>) -> (bool, bool, bool) {
    (matches!(clear, Some(true)), position, matches!(ranked, Some(true)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures recorded == None ==> out == minimum,
        recorded matches Some(time) ==> out == time,
))]
pub(super) fn recorded_cut(recorded: Option<i64>, minimum: i64) -> i64 {
    match recorded { Some(time) => time, None => minimum }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frames == Some(0usize),
))]
pub(super) fn pause_after_batch(frames: Option<usize>) -> bool {
    matches!(frames, Some(0))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if discard > 0 { tracking } else { None },
))]
pub(super) fn digest_prefix<T>(tracking: Option<T>, discard: u64) -> Option<T> {
    if discard != 0 { tracking } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> skip == 0,
))]
pub(super) fn page_end(skip: u64) -> Option<()> {
    if ends_early(skip) { None } else { Some(()) }
}
