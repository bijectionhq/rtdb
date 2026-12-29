//! What one row's history shows at only one of a guard's basis and its predecessor.
//!
//! A guard on an old read is judged from these slices alone. The history is read once, with what each erase after the basis
//! left of every version, and both cuts are taken from it: the slices of the basis by the timeline that every reader folds
//! ([`Timeline`]), and the slices the later edits moved by [`moved`]. An erase makes no edit, so where one took a version
//! that the basis shows, every slice of the basis is an image.

#![allow(unexpected_cfgs)]

use super::moves::{Change, Source, moved};
use super::timeline::{Edit, Timeline};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::{held, inside, separate};
#[cfg(verus_keep_ghost)]
use super::moves::{an_unmet_slice_stays, basis_slice, disjoint, met, recorded, shows, whole_run, Slice};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the erases a history was read under leave of one version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: unchanged_guard
pub enum Left {
    Whole,
    /// It still hides what it overlaid, and shows nothing.
    Empty,
    /// It is gone, with every older version of its row.
    Nothing,
}

/// One version of a row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: unchanged_guard
pub struct Past {
    pub lo: i64,
    pub hi: i64,
    /// It held a row at the basis, or put one after it, and the row is live at the time of the basis.
    pub shows: bool,
    /// An erase of the whole row defines every instant, whatever its bounds.
    pub erases: bool,
    /// What is left of it at the predecessor.
    pub left: Left,
}

/// A slice of valid time that shows the version at `version`, counted from the oldest.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: unchanged_guard
pub struct Span {
    pub lo: i64,
    pub hi: i64,
    pub version: usize,
}

/// A slice that changed, and the position of the change.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: unchanged_guard
pub struct Image {
    pub slice: Span,
    pub at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.Defines
pub open spec fn defines(past: Past, at: int) -> bool { past.erases || (past.lo <= at && at < past.hi) }

/// What two erases of one version leave together.
// lean-link: unchanged_guard = RTDB.System.Compose.StoredHistory.joined
pub open spec fn joined(first: Left, second: Left) -> Left {
    if first == Left::Nothing || second == Left::Nothing { Left::Nothing }
    else if first == Left::Empty || second == Left::Empty { Left::Empty }
    else { Left::Whole }
}

// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.Puts
pub open spec fn puts(past: Past) -> bool { past.shows && !past.erases }

/// Of the first `count` versions, the one at `version` is the newest that defines the instant, and it shows a row.
/// Lean `RTDB.Transaction.RowHistory.OnTop`.
// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.OnTop
pub open spec fn on_top(history: Seq<Past>, count: int, version: int, at: int) -> bool {
    &&& 0 <= version && version < count && count <= history.len()
    &&& puts(history[version])
    &&& defines(history[version], at)
    &&& forall|newer: int| version < newer && newer < count ==> !defines(#[trigger] history[newer], at)
}

/// At the predecessor the version shows its row at the instant: no erase took it, and no newer version that is left defines
/// the instant. Lean `RowHistory.Stands`.
// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.Stands
pub open spec fn stands(history: Seq<Past>, version: int, at: int) -> bool {
    &&& 0 <= version && version < history.len()
    &&& puts(history[version])
    &&& history[version].left == Left::Whole
    &&& defines(history[version], at)
    &&& forall|newer: int| version < newer && newer < history.len() && (#[trigger] history[newer]).left != Left::Nothing
        ==> !defines(history[newer], at)
}

/// The slice is a whole run of instants at which the basis shows its version. Lean `RowHistory.AtBasis`.
// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.AtBasis
pub open spec fn at_basis(history: Seq<Past>, basis: int, slice: Span) -> bool {
    &&& slice.lo < slice.hi
    &&& forall|at: int| slice.lo <= at && at < slice.hi ==> #[trigger] on_top(history, basis, slice.version as int, at)
    &&& !on_top(history, basis, slice.version as int, slice.lo - 1)
    &&& !on_top(history, basis, slice.version as int, slice.hi as int)
}

/// The slice is a whole run of instants at which the predecessor shows its version. Lean `RowHistory.AtHead`.
// lean-link: unchanged_guard = RTDB.Transaction.RowHistory.AtHead
pub open spec fn at_head(history: Seq<Past>, slice: Span) -> bool {
    &&& slice.lo < slice.hi
    &&& forall|at: int| slice.lo <= at && at < slice.hi ==> #[trigger] stands(history, slice.version as int, at)
    &&& !stands(history, slice.version as int, slice.lo - 1)
    &&& !stands(history, slice.version as int, slice.hi as int)
}

/// The slice is an image of a change after `since`.
// lean-link: unchanged_guard
pub open spec fn pictured(images: Seq<Image>, since: u64, slice: Span) -> bool {
    exists|j: int| 0 <= j && j < images.len() && (#[trigger] images[j]).slice == slice && since < images[j].at
}

/// A version that is gone took every older one with it.
pub open spec fn layered(history: Seq<Past>, from: int) -> bool {
    forall|older: int, newer: int| from <= older < newer < history.len() && (#[trigger] history[newer]).left == Left::Nothing
        && puts(#[trigger] history[older]) ==> history[older].left != Left::Whole
}

/// A slice of the basis and the version that it shows.
spec fn has(spans: Seq<(i64, i64)>, owners: Seq<usize>, span: (i64, i64), owner: usize) -> bool {
    exists|k: int| 0 <= k < spans.len() && #[trigger] spans[k] == span && owners[k] == owner
}

spec fn owned(spans: Seq<(i64, i64)>, owners: Seq<usize>, at: int, owner: usize) -> bool {
    exists|k: int| 0 <= k < spans.len() && #[trigger] inside(spans[k], at) && owners[k] == owner
}

/// The slices of the versions from `from` that the basis shows, in ascending order.
spec fn sliced(history: Seq<Past>, basis: int, from: int, spans: Seq<(i64, i64)>, owners: Seq<usize>) -> bool {
    &&& spans.len() == owners.len()
    &&& disjoint(spans)
    &&& forall|at: int, owner: usize| #[trigger] owned(spans, owners, at, owner)
        == (from <= owner && on_top(history, basis, owner as int, at))
    &&& forall|span: (i64, i64), owner: usize| #[trigger] has(spans, owners, span, owner)
        ==> at_basis(history, basis, Span { lo: span.0, hi: span.1, version: owner })
}

spec fn change_of(past: Past) -> Change {
    Change {
        lo: if past.erases { i64::MIN } else { past.lo },
        hi: if past.erases { i64::MAX } else { past.hi },
        puts: puts(past),
    }
}

spec fn changes_of(history: Seq<Past>, basis: int, changes: Seq<Change>) -> bool {
    &&& basis + changes.len() == history.len()
    &&& forall|k: int| 0 <= k < changes.len() ==> #[trigger] changes[k] == change_of(history[basis + k])
}

/// The version whose row the slice shows.
spec fn version_of(source: Source, owners: Seq<usize>, basis: int) -> int {
    match source { Source::Basis(i) => owners[i as int] as int, Source::Put(k) => basis + k }
}

/// After the first `count` edits, a put shows its row exactly where it is on top.
proof fn a_put_shows_where_it_is_on_top(
    history: Seq<Past>, basis: int, spans: Seq<(i64, i64)>, changes: Seq<Change>, count: int, k: usize, at: int,
)
    requires
        0 <= basis,
        changes_of(history, basis, changes),
        0 <= count <= changes.len() <= usize::MAX,
    ensures shows(spans, changes, count, at, Source::Put(k)) == on_top(history, basis + count, basis + k, at),
    decreases count,
{
    reveal(shows);
    if count > 0 {
        a_put_shows_where_it_is_on_top(history, basis, spans, changes, count - 1, k, at);
        let last = basis + count - 1;
        assert(changes[count - 1] == change_of(history[last]));
        let before = on_top(history, last, basis + k, at);
        let after = on_top(history, basis + count, basis + k, at);
        if basis + k == last {
            assert(k == (count - 1) as usize);
            assert(!before);
            assert(after == (puts(history[last]) && defines(history[last], at)));
        } else if after {
            assert(!defines(history[last], at));
            assert(before);
        } else if before && !defines(history[last], at) {
            assert(after);
        }
    }
}

/// After the first `count` edits, a slice of the basis shows its row exactly where its version is on top of it.
proof fn a_slice_shows_where_its_version_is_on_top(
    history: Seq<Past>, basis: int, spans: Seq<(i64, i64)>, owners: Seq<usize>, changes: Seq<Change>, count: int, i: usize,
    at: int,
)
    requires
        0 <= basis,
        sliced(history, basis, 0, spans, owners),
        changes_of(history, basis, changes),
        0 <= count <= changes.len() <= usize::MAX,
        i < spans.len(),
    ensures
        shows(spans, changes, count, at, Source::Basis(i))
            == (inside(spans[i as int], at) && on_top(history, basis + count, owners[i as int] as int, at)),
    decreases count,
{
    reveal(shows);
    let owner = owners[i as int];
    assert(has(spans, owners, spans[i as int], owner));
    let first = Span { lo: spans[i as int].0, hi: spans[i as int].1, version: owner };
    assert(at_basis(history, basis, first));
    assert(on_top(history, basis, owner as int, first.lo as int));
    assert(owner < basis);
    if count == 0 {
        if inside(spans[i as int], at) { assert(on_top(history, basis, owner as int, at)); }
    } else {
        a_slice_shows_where_its_version_is_on_top(history, basis, spans, owners, changes, count - 1, i, at);
        let last = basis + count - 1;
        assert(changes[count - 1] == change_of(history[last]));
        let before = on_top(history, last, owner as int, at);
        let after = on_top(history, basis + count, owner as int, at);
        if after {
            assert(!defines(history[last], at));
            assert(before);
        } else if before && !defines(history[last], at) {
            assert(after);
        }
    }
}

/// A version on top of the whole history is on top of the basis, where the basis has it.
proof fn on_top_of_the_basis(history: Seq<Past>, basis: int, version: int, at: int)
    requires on_top(history, history.len() as int, version, at), version < basis <= history.len(),
    ensures on_top(history, basis, version, at),
{
}

/// A version that no erase took stands exactly where it is on top.
proof fn a_whole_version_stands_on_top(history: Seq<Past>, version: int, at: int)
    requires
        layered(history, 0),
        0 <= version < history.len(),
        history[version].left == Left::Whole,
    ensures stands(history, version, at) == on_top(history, history.len() as int, version, at),
{
    if stands(history, version, at) {
        assert forall|newer: int| version < newer && newer < history.len() implies !defines(#[trigger] history[newer], at) by {
            if history[newer].left == Left::Nothing { assert(puts(history[version])); }
        }
    }
}

/// A run of the basis is one of its slices.
proof fn a_run_is_a_slice(history: Seq<Past>, basis: int, spans: Seq<(i64, i64)>, owners: Seq<usize>, slice: Span) -> (k: int)
    requires
        sliced(history, basis, 0, spans, owners),
        at_basis(history, basis, slice),
    ensures 0 <= k < spans.len(), spans[k] == (slice.lo, slice.hi), owners[k] == slice.version,
{
    let version = slice.version;
    assert(on_top(history, basis, version as int, slice.lo as int));
    assert(owned(spans, owners, slice.lo as int, version));
    let k = choose|k: int| 0 <= k < spans.len() && #[trigger] inside(spans[k], slice.lo as int) && owners[k] == version;
    let span = spans[k];
    assert(has(spans, owners, span, version));
    let own = Span { lo: span.0, hi: span.1, version };
    assert(at_basis(history, basis, own));
    if span.0 < slice.lo { assert(on_top(history, basis, version as int, slice.lo - 1)); }
    if slice.hi < span.1 { assert(on_top(history, basis, version as int, slice.hi as int)); }
    if span.1 < slice.hi { assert(on_top(history, basis, version as int, span.1 as int)); }
    k
}

/// A slice of the head whose version no erase took is a whole run of what the edits leave of the basis.
proof fn a_slice_of_the_head_is_a_run(
    history: Seq<Past>, basis: int, spans: Seq<(i64, i64)>, owners: Seq<usize>, changes: Seq<Change>, slice: Span,
) -> (source: Source)
    requires
        0 <= basis <= history.len(),
        layered(history, 0),
        sliced(history, basis, 0, spans, owners),
        spans.len() <= usize::MAX,
        changes_of(history, basis, changes),
        changes.len() <= usize::MAX,
        at_head(history, slice),
    ensures
        whole_run(spans, changes, Slice { lo: slice.lo, hi: slice.hi, source }),
        source matches Source::Basis(i) ==> i < spans.len(),
        source matches Source::Put(k) ==> k < changes.len(),
        version_of(source, owners, basis) == slice.version,
{
    let version = slice.version as int;
    let count = changes.len() as int;
    let all = history.len() as int;
    assert(stands(history, version, slice.lo as int));
    a_whole_version_stands_on_top(history, version, slice.lo - 1);
    a_whole_version_stands_on_top(history, version, slice.hi as int);
    assert forall|at: int| slice.lo <= at < slice.hi implies #[trigger] on_top(history, all, version, at) by {
        assert(stands(history, version, at));
        a_whole_version_stands_on_top(history, version, at);
    }
    if version >= basis {
        let k = (version - basis) as usize;
        let source = Source::Put(k);
        assert forall|at: int| slice.lo <= at < slice.hi implies #[trigger] shows(spans, changes, count, at, source) by {
            assert(on_top(history, all, version, at));
            a_put_shows_where_it_is_on_top(history, basis, spans, changes, count, k, at);
        }
        a_put_shows_where_it_is_on_top(history, basis, spans, changes, count, k, slice.lo - 1);
        a_put_shows_where_it_is_on_top(history, basis, spans, changes, count, k, slice.hi as int);
        source
    } else {
        let owner = slice.version;
        assert(on_top(history, all, version, slice.lo as int));
        on_top_of_the_basis(history, basis, version, slice.lo as int);
        assert(owned(spans, owners, slice.lo as int, owner));
        let k = choose|k: int| 0 <= k < spans.len() && #[trigger] inside(spans[k], slice.lo as int) && owners[k] == owner;
        let span = spans[k];
        assert(has(spans, owners, span, owner));
        assert(at_basis(history, basis, Span { lo: span.0, hi: span.1, version: owner }));
        if span.1 < slice.hi {
            assert(on_top(history, all, version, span.1 as int));
            on_top_of_the_basis(history, basis, version, span.1 as int);
        }
        let i = k as usize;
        let source = Source::Basis(i);
        assert forall|at: int| slice.lo <= at < slice.hi implies #[trigger] shows(spans, changes, count, at, source) by {
            assert(on_top(history, all, version, at));
            assert(inside(span, at));
            a_slice_shows_where_its_version_is_on_top(history, basis, spans, owners, changes, count, i, at);
        }
        a_slice_shows_where_its_version_is_on_top(history, basis, spans, owners, changes, count, i, slice.lo - 1);
        a_slice_shows_where_its_version_is_on_top(history, basis, spans, owners, changes, count, i, slice.hi as int);
        source
    }
}

/// A slice of the basis that no edit met, of a version that no erase took, is shown by the head.
proof fn an_untouched_slice_is_at_the_head(
    history: Seq<Past>, basis: int, spans: Seq<(i64, i64)>, owners: Seq<usize>, changes: Seq<Change>, k: int,
)
    requires
        0 <= basis <= history.len(),
        layered(history, 0),
        sliced(history, basis, 0, spans, owners),
        spans.len() <= usize::MAX,
        changes_of(history, basis, changes),
        changes.len() <= usize::MAX,
        0 <= k < spans.len(),
        !met(spans[k], changes, changes.len() as int),
        history[owners[k] as int].left == Left::Whole,
    ensures at_head(history, Span { lo: spans[k].0, hi: spans[k].1, version: owners[k] }),
{
    let owner = owners[k];
    let version = owner as int;
    let count = changes.len() as int;
    let slice = Span { lo: spans[k].0, hi: spans[k].1, version: owner };
    let source = Source::Basis(k as usize);
    assert(has(spans, owners, spans[k], owner));
    assert(at_basis(history, basis, slice));
    assert(on_top(history, basis, version, slice.lo as int));
    an_unmet_slice_stays(spans, changes, k);
    assert(basis_slice(spans, k) == Slice { lo: slice.lo, hi: slice.hi, source });
    assert forall|at: int| slice.lo <= at && at < slice.hi implies #[trigger] stands(history, version, at) by {
        assert(shows(spans, changes, count, at, source));
        a_slice_shows_where_its_version_is_on_top(history, basis, spans, owners, changes, count, k as usize, at);
        a_whole_version_stands_on_top(history, version, at);
    }
    a_whole_version_stands_on_top(history, version, slice.lo - 1);
    if stands(history, version, slice.lo - 1) { on_top_of_the_basis(history, basis, version, slice.lo - 1); }
    a_whole_version_stands_on_top(history, version, slice.hi as int);
    if stands(history, version, slice.hi as int) { on_top_of_the_basis(history, basis, version, slice.hi as int); }
}

}

/// Whether the erases of a version are all told: what is left of it now is what the basis left, or what an erase after the
/// basis did.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (now == joined(basis, later)),
))]
pub fn told(basis: Left, later: Left, now: Left) -> bool {
    match (basis, later) {
        (Left::Nothing, _) | (_, Left::Nothing) => matches!(now, Left::Nothing),
        (Left::Empty, _) | (_, Left::Empty) => matches!(now, Left::Empty),
        (Left::Whole, Left::Whole) => matches!(now, Left::Whole),
    }
}

/// Puts a slice among the ascending ones, none of which it overlaps.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires
        old(spans)@.len() == old(owners)@.len(),
        disjoint(old(spans)@),
        span.0 < span.1,
        forall|k: int| 0 <= k < old(spans)@.len() ==> (#[trigger] old(spans)@[k]).1 <= span.0 || span.1 <= old(spans)@[k].0,
    ensures
        final(spans)@.len() == final(owners)@.len(),
        disjoint(final(spans)@),
        forall|at: int, v: usize| #[trigger] owned(final(spans)@, final(owners)@, at, v)
            == (owned(old(spans)@, old(owners)@, at, v) || (v == owner && inside(span, at))),
        forall|other: (i64, i64), v: usize| #[trigger] has(final(spans)@, final(owners)@, other, v)
            ==> has(old(spans)@, old(owners)@, other, v) || (v == owner && other == span),
))]
fn place(spans: &mut Vec<(i64, i64)>, owners: &mut Vec<usize>, span: (i64, i64), owner: usize) {
    let mut index: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost had = spans@;
        let ghost named = owners@;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= spans@.len(),
            spans@ == had,
            owners@ == named,
            span.0 < span.1,
            disjoint(had),
            forall|k: int| 0 <= k < had.len() ==> (#[trigger] had[k]).1 <= span.0 || span.1 <= had[k].0,
            forall|k: int| 0 <= k < index ==> (#[trigger] had[k]).1 <= span.0,
        ensures
            index <= had.len(),
            index < had.len() ==> span.0 <= had[index as int].0,
        decreases spans@.len() - index,
    ))]
    while index < spans.len() && spans[index].0 < span.0 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(had[index as int].1 <= span.0); }
        index += 1;
    }
    spans.insert(index, span);
    owners.insert(index, owner);
    #[cfg(verus_keep_ghost)]
    proof! {
        let next = spans@;
        let names = owners@;
        assert(next[index as int] == span && names[index as int] == owner);
        assert forall|k: int| 0 <= k < index implies #[trigger] next[k] == had[k] && names[k] == named[k] by {}
        assert forall|k: int| index < k < next.len() implies #[trigger] next[k] == had[k - 1] && names[k] == named[k - 1] by {}
        assert forall|k: int| index <= k < had.len() implies span.1 <= (#[trigger] had[k]).0 by {
            assert(had[k].0 < had[k].1);
            if k > index {
                assert(had[index as int].0 < had[index as int].1);
                assert(had[index as int].1 <= had[k].0);
            }
        }
        assert(disjoint(next)) by {
            assert forall|i: int| 0 <= i < next.len() implies (#[trigger] next[i]).0 < next[i].1 by {
                if i < index { assert(next[i] == had[i]); } else if i > index { assert(next[i] == had[i - 1]); }
            }
            assert forall|i: int, j: int| 0 <= i < j < next.len() implies (#[trigger] next[i]).1 <= (#[trigger] next[j]).0 by {
                if j < index {
                    assert(next[i] == had[i] && next[j] == had[j]);
                } else if j == index {
                    assert(next[i] == had[i]);
                } else {
                    assert(next[j] == had[j - 1]);
                    if i < index { assert(next[i] == had[i]); }
                    else if i > index { assert(next[i] == had[i - 1]); }
                }
            }
        }
        assert forall|at: int, v: usize| #[trigger] owned(next, names, at, v)
            == (owned(had, named, at, v) || (v == owner && inside(span, at))) by {
            if owned(had, named, at, v) {
                let k = choose|k: int| 0 <= k < had.len() && #[trigger] inside(had[k], at) && named[k] == v;
                if k < index { assert(next[k] == had[k]); assert(inside(next[k], at) && names[k] == v); }
                else { assert(next[k + 1] == had[k]); assert(inside(next[k + 1], at) && names[k + 1] == v); }
            }
            if v == owner && inside(span, at) { assert(inside(next[index as int], at)); }
            if owned(next, names, at, v) {
                let k = choose|k: int| 0 <= k < next.len() && #[trigger] inside(next[k], at) && names[k] == v;
                if k < index { assert(inside(had[k], at) && named[k] == v); }
                else if k > index { assert(next[k] == had[k - 1]); assert(inside(had[k - 1], at) && named[k - 1] == v); }
            }
        }
        assert forall|other: (i64, i64), v: usize| #[trigger] has(next, names, other, v)
            implies has(had, named, other, v) || (v == owner && other == span) by {
            let k = choose|k: int| 0 <= k < next.len() && #[trigger] next[k] == other && names[k] == v;
            if k < index { assert(had[k] == other && named[k] == v); }
            else if k > index { assert(had[k - 1] == other && named[k - 1] == v); }
        }
    }
}

/// The slices that the first `basis` versions show, ascending, and the version of each.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires basis <= history@.len(),
    ensures sliced(history@, basis as int, 0, out.0@, out.1@),
))]
fn slices_at(history: &[Past], basis: usize) -> (Vec<(i64, i64)>, Vec<usize>) {
    let mut timeline = Timeline::new();
    let mut spans: Vec<(i64, i64)> = Vec::new();
    let mut owners: Vec<usize> = Vec::new();
    let mut index = basis;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= basis <= history@.len(),
            timeline.wf(),
            forall|at: int| #[trigger] timeline.taken(at)
                == (exists|w: int| index <= w < basis && defines(#[trigger] history@[w], at)),
            sliced(history@, basis as int, index as int, spans@, owners@),
        decreases index,
    ))]
    while index > 0 {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost past = history@;
            let ghost end = basis as int;
            let ghost older = timeline;
        }
        index -= 1;
        let version = history[index];
        let slices = timeline.take(Edit { lo: version.lo, hi: version.hi, shows: version.shows, erases: version.erases });
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| #[trigger] timeline.taken(at)
                == (exists|w: int| index <= w < basis && defines(#[trigger] past[w], at)) by {
                assert(timeline.taken(at) == (older.taken(at) || defines(past[index as int], at)));
                if older.taken(at) {
                    let w = choose|w: int| index + 1 <= w < basis && defines(#[trigger] past[w], at);
                    assert(defines(past[w], at));
                }
            }
            assert forall|at: int| #[trigger] held(slices@, at) == on_top(past, end, index as int, at) by {
                if on_top(past, end, index as int, at) && older.taken(at) {
                    let w = choose|w: int| index + 1 <= w < basis && defines(#[trigger] past[w], at);
                    assert(!defines(past[w], at));
                }
                if held(slices@, at) {
                    assert forall|newer: int| index < newer && newer < end implies !defines(#[trigger] past[newer], at) by {
                        if defines(past[newer], at) { assert(older.taken(at)); }
                    }
                }
            }
        }
        let mut next: usize = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int, owner: usize| #[trigger] owned(spans@, owners@, at, owner)
                == ((index < owner && on_top(past, end, owner as int, at))
                    || (owner == index && held(slices@.subrange(0, 0), at))) by {}
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= slices@.len(),
                index < basis <= history@.len(),
                past == history@,
                end == basis,
                separate(slices@),
                spans@.len() == owners@.len(),
                disjoint(spans@),
                forall|at: int| #[trigger] held(slices@, at) == on_top(past, end, index as int, at),
                forall|at: int, owner: usize| #[trigger] owned(spans@, owners@, at, owner)
                    == ((index < owner && on_top(past, end, owner as int, at))
                        || (owner == index && held(slices@.subrange(0, next as int), at))),
                forall|span: (i64, i64), owner: usize| #[trigger] has(spans@, owners@, span, owner)
                    ==> at_basis(past, end, Span { lo: span.0, hi: span.1, version: owner }),
            decreases slices@.len() - next,
        ))]
        while next < slices.len() {
            let span = slices[next];
            #[cfg(verus_keep_ghost)]
            proof_decl! {
                let ghost before = spans@;
                let ghost named = owners@;
                let ghost taken = slices@.subrange(0, next as int);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(slices@[next as int].0 < slices@[next as int].1);
                assert forall|k: int| 0 <= k < before.len() implies (#[trigger] before[k]).1 <= span.0 || span.1 <= before[k].0 by {
                    if span.0 < before[k].1 && before[k].0 < span.1 {
                        let at = if span.0 < before[k].0 { before[k].0 as int } else { span.0 as int };
                        let owner = named[k];
                        assert(before[k].0 < before[k].1);
                        assert(inside(before[k], at));
                        assert(owned(before, named, at, owner));
                        assert(inside(slices@[next as int], at));
                        assert(held(slices@, at));
                        assert(on_top(past, end, index as int, at));
                        if index < owner {
                            assert(on_top(past, end, owner as int, at));
                            assert(!defines(past[owner as int], at));
                        } else {
                            let m = choose|m: int| 0 <= m < taken.len() && #[trigger] inside(taken[m], at);
                            assert(taken[m] == slices@[m]);
                            assert(slices@[m].1 < slices@[next as int].0);
                        }
                    }
                }
                let own = Span { lo: span.0, hi: span.1, version: index };
                assert(at_basis(past, end, own)) by {
                    assert forall|at: int| own.lo <= at && at < own.hi implies #[trigger] on_top(past, end, index as int, at) by {
                        assert(inside(slices@[next as int], at));
                        assert(held(slices@, at));
                    }
                    if on_top(past, end, index as int, own.lo - 1) {
                        assert(held(slices@, own.lo - 1));
                        let m = choose|m: int| 0 <= m < slices@.len() && #[trigger] inside(slices@[m], own.lo - 1);
                        if m < next { assert(slices@[m].1 < slices@[next as int].0); }
                        if m > next { assert(slices@[next as int].1 < slices@[m].0); }
                    }
                    if on_top(past, end, index as int, own.hi as int) {
                        assert(held(slices@, own.hi as int));
                        let m = choose|m: int| 0 <= m < slices@.len() && #[trigger] inside(slices@[m], own.hi as int);
                        if m < next { assert(slices@[m].1 < slices@[next as int].0); }
                        if m > next { assert(slices@[next as int].1 < slices@[m].0); }
                    }
                }
            }
            place(&mut spans, &mut owners, span, index);
            #[cfg(verus_keep_ghost)]
            proof! {
                let more = slices@.subrange(0, next + 1);
                assert forall|at: int| #[trigger] held(more, at) == (held(taken, at) || inside(span, at)) by {
                    if held(taken, at) {
                        let m = choose|m: int| 0 <= m < taken.len() && #[trigger] inside(taken[m], at);
                        assert(more[m] == taken[m]);
                        assert(inside(more[m], at));
                    }
                    if inside(span, at) { assert(more[next as int] == span); assert(inside(more[next as int], at)); }
                    if held(more, at) {
                        let m = choose|m: int| 0 <= m < more.len() && #[trigger] inside(more[m], at);
                        if m < next { assert(taken[m] == more[m]); assert(inside(taken[m], at)); }
                    }
                }
            }
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(slices@.subrange(0, next as int) =~= slices@);
            assert forall|at: int, owner: usize| #[trigger] owned(spans@, owners@, at, owner)
                == (index <= owner && on_top(past, end, owner as int, at)) by {
                if owner == index { assert(held(slices@, at) == on_top(past, end, index as int, at)); }
            }
        }
    }
    (spans, owners)
}

/// The edits after the basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires basis <= history@.len(),
    ensures changes_of(history@, basis as int, out@),
))]
fn changes_after(history: &[Past], basis: usize) -> Vec<Change> {
    let mut out: Vec<Change> = Vec::new();
    let mut index = basis;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            basis <= index <= history@.len(),
            out@.len() == index - basis,
            forall|k: int| 0 <= k < out@.len() ==> #[trigger] out@[k] == change_of(history@[basis + k]),
        decreases history@.len() - index,
    ))]
    while index < history.len() {
        let past = history[index];
        out.push(Change {
            lo: if past.erases { i64::MIN } else { past.lo },
            hi: if past.erases { i64::MAX } else { past.hi },
            puts: past.shows && !past.erases,
        });
        index += 1;
    }
    out
}

/// Whether no version that is gone left an older one behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> layered(history@, 0),
))]
fn is_layered(history: &[Past]) -> bool {
    let mut gone = false;
    let mut index = history.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= history@.len(),
            layered(history@, index as int),
            !gone ==> forall|newer: int| index <= newer < history@.len() ==> (#[trigger] history@[newer]).left != Left::Nothing,
        decreases index,
    ))]
    while index > 0 {
        index -= 1;
        let past = history[index];
        match past.left {
            Left::Nothing => gone = true,
            Left::Empty => {}
            Left::Whole => if gone && past.shows && !past.erases { return false; },
        }
    }
    true
}

/// Whether an erase after the basis took a version that the basis has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires basis <= history@.len(),
    ensures !out ==> forall|v: int| 0 <= v < basis && puts(#[trigger] history@[v]) ==> history@[v].left == Left::Whole,
))]
fn lost_one(history: &[Past], basis: usize) -> bool {
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= basis <= history@.len(),
            forall|v: int| 0 <= v < index && puts(#[trigger] history@[v]) ==> history@[v].left == Left::Whole,
        decreases basis - index,
    ))]
    while index < basis {
        let past = history[index];
        if past.shows && !past.erases {
            match past.left {
                Left::Whole => {}
                Left::Empty | Left::Nothing => return true,
            }
        }
        index += 1;
    }
    false
}

/// The slices of `history`, oldest version first, that are shown at only one of its two ends: after its first `basis`
/// versions, or after all of them with what the erases left. `None` where a version is gone and an older one is not: no
/// erase leaves that, so the masks are not of this history. `None` too where a change has no position after `since`:
/// `positions` holds those of the versions after the basis, and `erased` that of the first erase after it.
///
/// So a filter that selects no image selects the same slices of the row at both ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(images) ==> {
        &&& basis <= history@.len()
        &&& forall|slice: Span| #[trigger] at_basis(history@, basis as int, slice) && !at_head(history@, slice)
            ==> pictured(images@, since, slice)
        &&& forall|slice: Span| #[trigger] at_head(history@, slice) && !at_basis(history@, basis as int, slice)
            ==> pictured(images@, since, slice)
        &&& forall|j: int| 0 <= j < images@.len() ==> since < (#[trigger] images@[j]).at
    },
))]
pub fn row_changes(history: &[Past], basis: usize, positions: &[u64], erased: Option<u64>, since: u64) -> Option<Vec<Image>> {
    if basis > history.len() || !is_layered(history) { return None; }
    let (spans, owners) = slices_at(history, basis);
    let changes = changes_after(history, basis);
    let edited = moved(&spans, &changes);
    let mut images: Vec<Image> = Vec::new();
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= edited@.len(),
            spans@.len() == owners@.len(),
            changes_of(history@, basis as int, changes@),
            history@.len() <= usize::MAX,
            images@.len() == index,
            forall|j: int| 0 <= j < index ==> since < (#[trigger] images@[j]).at,
            forall|j: int| 0 <= j < index ==> (#[trigger] images@[j]).slice.lo == edited@[j].slice.lo
                && images@[j].slice.hi == edited@[j].slice.hi
                && images@[j].slice.version == version_of(edited@[j].slice.source, owners@, basis as int),
        decreases edited@.len() - index,
    ))]
    while index < edited.len() {
        let found = edited[index];
        let version = match found.slice.source {
            Source::Basis(i) => {
                if i >= owners.len() { return None; }
                owners[i]
            }
            Source::Put(k) => {
                if k >= changes.len() { return None; }
                basis + k
            }
        };
        if found.edit >= positions.len() { return None; }
        let at = positions[found.edit];
        if at <= since { return None; }
        images.push(Image { slice: Span { lo: found.slice.lo, hi: found.slice.hi, version }, at });
        index += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost by_edits = images@; }
    let lost = lost_one(history, basis);
    if lost {
        let at = match erased {
            Some(at) if since < at => at,
            _ => return None,
        };
        let mut next: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= spans@.len(),
                spans@.len() == owners@.len(),
                images@.len() == by_edits.len() + next,
                since < at,
                forall|j: int| 0 <= j < images@.len() ==> since < (#[trigger] images@[j]).at,
                forall|j: int| 0 <= j < by_edits.len() ==> #[trigger] images@[j] == by_edits[j],
                forall|j: int| by_edits.len() <= j < by_edits.len() + next ==> (#[trigger] images@[j]).slice
                    == (Span { lo: spans@[j - by_edits.len()].0, hi: spans@[j - by_edits.len()].1, version: owners@[j - by_edits.len()] }),
            decreases spans@.len() - next,
        ))]
        while next < spans.len() {
            let (lo, hi) = spans[next];
            images.push(Image { slice: Span { lo, hi, version: owners[next] }, at });
            next += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = history@;
        let end = basis as int;
        let count = changes@.len() as int;
        assert(spans.len() <= usize::MAX && changes.len() <= usize::MAX);
        assert(forall|j: int| 0 <= j < images@.len() ==> since < (#[trigger] images@[j]).at);
        assert forall|slice: Slice| #[trigger] recorded(edited@, slice, count) implies
            pictured(images@, since, Span { lo: slice.lo, hi: slice.hi, version: version_of(slice.source, owners@, end) as usize }) by {
            let j = choose|j: int| 0 <= j < edited@.len() && (#[trigger] edited@[j]).slice == slice && edited@[j].edit < count;
            assert(by_edits[j].slice.version == version_of(slice.source, owners@, end));
            assert(images@[j] == by_edits[j]);
        }
        assert forall|slice: Span| #[trigger] at_basis(all, end, slice) && !at_head(all, slice) implies pictured(images@, since, slice) by {
            let k = a_run_is_a_slice(all, end, spans@, owners@, slice);
            assert(on_top(all, end, slice.version as int, slice.lo as int));
            if lost {
                assert(images@[by_edits.len() + k].slice == slice);
            } else {
                assert(puts(all[slice.version as int]));
                assert(all[slice.version as int].left == Left::Whole);
                if !met(spans@[k], changes@, count) {
                    an_untouched_slice_is_at_the_head(all, end, spans@, owners@, changes@, k);
                    assert(slice == Span { lo: spans@[k].0, hi: spans@[k].1, version: owners@[k] });
                }
                assert(met(spans@[k], changes@, count));
                assert(recorded(edited@, basis_slice(spans@, k), count));
            }
        }
        assert forall|slice: Span| #[trigger] at_head(all, slice) && !at_basis(all, end, slice) implies pictured(images@, since, slice) by {
            let source = a_slice_of_the_head_is_a_run(all, end, spans@, owners@, changes@, slice);
            let run = Slice { lo: slice.lo, hi: slice.hi, source };
            assert(whole_run(spans@, changes@, run));
            if !recorded(edited@, run, count) {
                match source {
                    Source::Basis(i) => {
                        assert(run == basis_slice(spans@, i as int));
                        assert(has(spans@, owners@, spans@[i as int], owners@[i as int]));
                        assert(slice == Span { lo: spans@[i as int].0, hi: spans@[i as int].1, version: owners@[i as int] });
                    }
                    Source::Put(_) => { assert(false); }
                }
            }
        }
    }
    Some(images)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    /// The runs of instants that show one version, by brute force over a small range.
    fn runs(history: &[Past], hidden: impl Fn(&Past) -> bool, shows: impl Fn(&Past) -> bool) -> Vec<Span> {
        let mut out: Vec<Span> = Vec::new();
        for at in 0..40 {
            let top = history.iter().rposition(|past| !hidden(past) && (past.erases || (past.lo <= at && at < past.hi)));
            let Some(version) = top.filter(|&version| !history[version].erases && shows(&history[version])) else { continue };
            match out.last_mut() {
                Some(last) if last.hi == at && last.version == version => last.hi = at + 1,
                _ => out.push(Span { lo: at, hi: at + 1, version }),
            }
        }
        out
    }

    #[test]
    fn every_slice_that_a_row_lost_or_gained_is_an_image() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: u64| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % bound) as i64 };
        for _ in 0..8_000 {
            let mut history: Vec<Past> = (0..1 + next(8)).map(|_| {
                let lo = next(28);
                Past { lo, hi: lo + next(9), shows: next(4) > 0, erases: next(12) == 0, left: if next(9) == 0 { Left::Empty } else { Left::Whole } }
            }).collect();
            if next(3) == 0 {
                let gone = next(history.len() as u64 + 1) as usize;
                for past in history[..gone].iter_mut().filter(|past| !past.erases) { past.left = Left::Nothing; }
            }
            let basis = next(history.len() as u64 + 1) as usize;
            let images = row_changes(&history, basis, &(basis..history.len()).map(|at| at as u64 + 1).collect::<Vec<_>>(), Some(1), 0)
                .expect("an erase takes every older version");
            let old = runs(&history[..basis], |_| false, |past| past.shows);
            let new = runs(&history, |past| past.left == Left::Nothing, |past| past.shows && past.left == Left::Whole);
            for slice in old.iter().filter(|slice| !new.contains(slice)).chain(new.iter().filter(|slice| !old.contains(slice))) {
                assert!(images.iter().any(|image| image.slice == *slice), "{slice:?} of {history:?} at {basis}");
            }
        }
    }

    #[test]
    fn a_history_whose_erase_left_an_older_version_is_refused() {
        let past = |left| Past { lo: 0, hi: 9, shows: true, erases: false, left };
        let told_changes = |history: &[Past]| row_changes(history, 1, &[5], Some(6), 4);
        assert!(told_changes(&[past(Left::Whole), past(Left::Nothing)]).is_none());
        assert!(told_changes(&[past(Left::Nothing), past(Left::Whole)]).is_some());
        assert!(told_changes(&[past(Left::Empty), past(Left::Nothing)]).is_some());
    }

    #[test]
    fn a_change_without_a_position_after_the_basis_is_refused() {
        let past = |left| Past { lo: 0, hi: 9, shows: true, erases: false, left };
        let edited = [past(Left::Whole), past(Left::Whole)];
        assert_eq!(row_changes(&edited, 1, &[5], None, 4).unwrap().iter().map(|image| image.at).collect::<Vec<_>>(), [5, 5]);
        assert!(row_changes(&edited, 1, &[4], None, 4).is_none());
        assert!(row_changes(&edited, 1, &[], None, 4).is_none());
        assert!(row_changes(&edited, 3, &[5], None, 4).is_none());
        let erased = [past(Left::Empty)];
        assert!(row_changes(&erased, 1, &[], None, 4).is_none());
        assert_eq!(row_changes(&erased, 1, &[], Some(6), 4).unwrap(), [Image { slice: Span { lo: 0, hi: 9, version: 0 }, at: 6 }]);
    }

    #[test]
    fn an_erase_after_the_basis_is_told_once_it_accounts_for_what_is_left() {
        assert!(told(Left::Whole, Left::Empty, Left::Empty));
        assert!(told(Left::Empty, Left::Nothing, Left::Nothing));
        assert!(!told(Left::Whole, Left::Whole, Left::Nothing));
        assert!(!told(Left::Empty, Left::Empty, Left::Nothing));
        assert!(!told(Left::Nothing, Left::Whole, Left::Whole));
    }
}
