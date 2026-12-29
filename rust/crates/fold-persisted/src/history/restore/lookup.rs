//! The search over the restores of a database: the compact records of the evicted ones, then the whole ones.
//!
//! Every question about them is one [`Asked`], and one search answers all, from the newest restore back. Neither the choice
//! nor what is reported of the restore can tell where whole records give way to compact ones.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::{RestoreLink, UndoneSpan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::interval::{clear, covers, wins};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use rtdb_history::basis::{clear, covers, wins};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::chain::Named;
#[cfg(verus_keep_ghost)]
use super::chain::{named_seq, projects, total_named, total_named_projects};

/// Which restores a reader looks for.
#[derive(Clone, Copy)]
pub enum Asked {
    /// Those that undid this version.
    Undone(u64),
    /// Those whose marker is at or below this version.
    MarkedBy(u64),
    /// Those whose marker lies above this version.
    MarkedAfter(u64),
    /// Those whose cap is this version, below their marker.
    RestoredTo(u64),
    /// Those whose cap a history cut at this version reaches.
    ReachedBy(u64),
    /// Those that can have undone a version between the two.
    Within { first: u64, through: u64 },
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Asked {
    /// Every restore there is.
    pub const ANY: Self = Self::MarkedBy(u64::MAX);
}

#[cfg(verus_keep_ghost)]
verus! {

impl Asked {
    pub open spec fn picks(self, span: UndoneSpan) -> bool {
        match self {
            Asked::Undone(version) => covers(span, version),
            Asked::MarkedBy(version) => span.marker <= version,
            Asked::MarkedAfter(version) => version < span.marker,
            Asked::RestoredTo(version) => span.cap == version && version < span.marker,
            Asked::ReachedBy(cut) => span.cap <= cut,
            Asked::Within { first, through } => span.cap < through && first < span.marker,
        }
    }
}

pub open spec fn spans(rows: Seq<Named>) -> Seq<UndoneSpan> {
    rows.map_values(|link: Named| UndoneSpan { cap: link.1.cap.0, marker: link.1.marker.0 })
}

/// None from `from` on is asked for.
pub open spec fn unpicked(history: Seq<UndoneSpan>, asked: Asked, from: int) -> bool {
    forall|i: int| from <= i < history.len() ==> !asked.picks(#[trigger] history[i])
}

/// No marker lies above `top`.
pub open spec fn topped(history: Seq<UndoneSpan>, top: Option<u64>) -> bool {
    forall|i: int| 0 <= i < history.len() ==> within((#[trigger] history[i]).marker, top)
}

pub open spec fn within(marker: u64, top: Option<u64>) -> bool { top is Some && marker <= top->0 }

/// A restore has this marker.
pub open spec fn marks(history: Seq<UndoneSpan>, marker: u64) -> bool {
    exists|i: int| 0 <= i < history.len() && (#[trigger] history[i]).marker == marker
}

/// `i` is the newest that is asked for.
pub open spec fn chosen(history: Seq<UndoneSpan>, asked: Asked, i: int) -> bool {
    &&& 0 <= i < history.len()
    &&& asked.picks(history[i])
    &&& unpicked(history, asked, i + 1)
}

/// The newest of a joined history is the newest whole one, and else the newest compact one.
proof fn joined(first: Seq<Named>, last: Seq<Named>, asked: Asked)
    ensures
        unpicked(spans(first + last), asked, 0)
            <==> unpicked(spans(first), asked, 0) && unpicked(spans(last), asked, 0),
        forall|i: int| #[trigger] chosen(spans(first + last), asked, i) ==> {
            if i < first.len() {
                chosen(spans(first), asked, i) && unpicked(spans(last), asked, 0)
            } else {
                chosen(spans(last), asked, i - first.len())
            }
        },
{
    let a = spans(first);
    let b = spans(last);
    let full = spans(first + last);
    assert(full =~= a + b);
    if unpicked(full, asked, 0) {
        assert forall|i: int| 0 <= i < a.len() implies !asked.picks(#[trigger] a[i]) by { assert(full[i] == a[i]); }
        assert forall|i: int| 0 <= i < b.len() implies !asked.picks(#[trigger] b[i]) by {
            assert(full[a.len() + i] == b[i]);
        }
    } else {
        let i = choose|i: int| 0 <= i < full.len() && asked.picks(#[trigger] full[i]);
        if i < a.len() { assert(full[i] == a[i]); } else { assert(full[i] == b[i - a.len()]); }
    }
    assert forall|i: int| #[trigger] chosen(full, asked, i) implies {
        if i < first.len() {
            chosen(a, asked, i) && unpicked(b, asked, 0)
        } else {
            chosen(b, asked, i - first.len())
        }
    } by {
        if i < a.len() {
            assert(full[i] == a[i]);
            assert forall|j: int| i < j < a.len() implies !asked.picks(#[trigger] a[j]) by { assert(full[j] == a[j]); }
            assert forall|j: int| 0 <= j < b.len() implies !asked.picks(#[trigger] b[j]) by {
                assert(full[a.len() + j] == b[j]);
            }
        } else {
            let at = i - a.len();
            assert(full[i] == b[at]);
            assert forall|j: int| at < j < b.len() implies !asked.picks(#[trigger] b[j]) by {
                assert(full[a.len() + j] == b[j]);
            }
        }
    }
}

/// To ask for the restores that undid a version is the search of read admission.
proof fn undone_is_covered(history: Seq<UndoneSpan>, version: u64)
    ensures
        unpicked(history, Asked::Undone(version), 0) <==> clear(history, version, 0),
        forall|i: int| #[trigger] wins(history, version, i) ==> chosen(history, Asked::Undone(version), i),
{
    let asked = Asked::Undone(version);
    assert forall|i: int| 0 <= i < history.len() implies
        asked.picks(#[trigger] history[i]) == covers(history[i], version) by {}
    assert forall|i: int| #[trigger] wins(history, version, i) implies chosen(history, asked, i) by {
        assert forall|j: int| i + 1 <= j < history.len() implies !asked.picks(#[trigger] history[j]) by {
            assert(!covers(history[j], version));
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.picks(span)))]
    pub fn holds(self, span: UndoneSpan) -> bool {
        match self {
            Asked::Undone(version) => span.contains(version),
            Asked::MarkedBy(version) => span.marker <= version,
            Asked::MarkedAfter(version) => version < span.marker,
            Asked::RestoredTo(version) => span.cap == version && version < span.marker,
            Asked::ReachedBy(cut) => span.reaches(cut),
            Asked::Within { first, through } => span.cap < through && first < span.marker,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(rows): Ghost<Seq<Named>>
    requires projects(records@, project, rows),
    ensures
        out is None <==> unpicked(spans(rows), asked, 0),
        forall|i: int| #[trigger] chosen(spans(rows), asked, i) ==> out == Some(rows[i].1),
        out is None ==> forall|j: int| 0 <= j < records@.len() ==> #[trigger] call_ensures(project, (&records@[j],), rows[j]),
        out is Some ==> exists|i: int| 0 <= i < records@.len() && #[trigger] chosen(spans(rows), asked, i)
            && out == Some(rows[i].1)
            && forall|j: int| i <= j < records@.len() ==> #[trigger] call_ensures(project, (&records@[j],), rows[j]),
))]
fn scan<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: &'a [E], project: Project, asked: Asked,
) -> Option<RestoreLink> {
    let mut i = records.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= records@.len(),
            projects(records@, project, rows),
            unpicked(spans(rows), asked, i as int),
            forall|j: int| i <= j < records@.len() ==> #[trigger] call_ensures(project, (&records@[j],), rows[j]),
        decreases i,
    ))]
    while i > 0 {
        i -= 1;
        let link = project(&records[i]).1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(spans(rows)[i as int] == (UndoneSpan { cap: link.cap.0, marker: link.marker.0 })); }
        if asked.holds(link.span()) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(chosen(spans(rows), asked, i as int));
                assert(forall|j: int| i <= j < records@.len() ==> #[trigger] call_ensures(project, (&records@[j],), rows[j]));
            }
            return Some(link);
        }
    }
    None
}

#[cfg(verus_keep_ghost)]
verus! {

/// The restores of one line, the newest first: the cap of each one stood when it was done, and its marker is the highest yet.
pub open spec fn one_line(history: Seq<UndoneSpan>) -> bool {
    forall|i: int, j: int| 0 <= i < j < history.len() ==> {
        &&& (#[trigger] history[j]).marker <= (#[trigger] history[i]).marker
        &&& !covers(history[j], history[i].cap)
    }
}

/// An inherited restore undid `version` and left a cap that the birth cut of this database reaches.
pub open spec fn undone_at_birth(span: UndoneSpan, version: u64, birth: u64) -> bool {
    covers(span, version) && span.cap <= birth
}

}

/// The newest restore before the birth of this database that undid `version` and whose cap this database holds, which is
/// where a birth at the cut `birth` reaches it. No inherited restore undid that cap, so a reader that goes on there is answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(span) => {
            &&& undone_at_birth(span, version, birth)
            &&& inherited@.contains(span)
            &&& one_line(inherited@) ==> clear(inherited@, span.cap, 0)
        },
        None => forall|i: int| 0 <= i < inherited@.len() ==> !undone_at_birth(#[trigger] inherited@[i], version, birth),
    },
))]
pub(super) fn before_birth(inherited: &[UndoneSpan], version: u64, birth: u64) -> Option<UndoneSpan> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= inherited@.len(),
            forall|j: int| 0 <= j < i ==> !undone_at_birth(#[trigger] inherited@[j], version, birth),
        decreases inherited@.len() - i,
    ))]
    while i < inherited.len() {
        let span = inherited[i];
        if span.contains(version) && span.reaches(birth) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(inherited@[i as int] == span);
                if one_line(inherited@) {
                    assert forall|j: int| 0 <= j < inherited@.len() implies !covers(#[trigger] inherited@[j], span.cap) by {
                        // A newer one that covered the cap would cover the version as well.
                        if j < i { assert(inherited@[i as int].marker <= inherited@[j].marker); }
                    }
                }
            }
            return Some(span);
        }
        i += 1;
    }
    None
}

/// The newest restore that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_named(compact@, older), total_named(full@, recent),
    ensures
        out is None <==> unpicked(spans(named_seq(compact@, older) + named_seq(full@, recent)), asked, 0),
        forall|i: int| #[trigger] chosen(spans(named_seq(compact@, older) + named_seq(full@, recent)), asked, i)
            ==> out == Some((named_seq(compact@, older) + named_seq(full@, recent))[i].1),
        asked matches Asked::Undone(version) ==> {
            &&& out is None <==> clear(spans(named_seq(compact@, older) + named_seq(full@, recent)), version, 0)
            &&& forall|i: int| #[trigger] wins(spans(named_seq(compact@, older) + named_seq(full@, recent)), version, i)
                ==> out == Some((named_seq(compact@, older) + named_seq(full@, recent))[i].1)
        },
        forall|f2: Seq<Named>, l2: Seq<Named>|
            #[trigger] projects(compact@, older, f2) && #[trigger] projects(full@, recent, l2) ==> {
            &&& out is None <==> unpicked(spans(f2 + l2), asked, 0)
            &&& forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) ==> out == Some((f2 + l2)[i].1)
            &&& asked matches Asked::Undone(version) ==> {
                &&& out is None <==> clear(spans(f2 + l2), version, 0)
                &&& forall|i: int| #[trigger] wins(spans(f2 + l2), version, i) ==> out == Some((f2 + l2)[i].1)
            }
        },
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
pub(super) fn newest<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named, Recent: Fn(&'b B) -> Named>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent, asked: Asked,
) -> Option<RestoreLink> {
    #[cfg(verus_keep_ghost)]
    let first: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(compact@, older)));
    #[cfg(verus_keep_ghost)]
    let last: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(full@, recent)));
    #[cfg(verus_keep_ghost)]
    proof! {
        total_named_projects(compact@, older);
        total_named_projects(full@, recent);
        joined(first@, last@, asked);
        if let Asked::Undone(version) = asked { undone_is_covered(spans(first@ + last@), version); }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { last }
    let whole = scan(full, recent, asked);
    if whole.is_some() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let k = choose|k: int| 0 <= k < full@.len() && #[trigger] chosen(spans(last@), asked, k)
                && whole == Some(last@[k].1)
                && forall|j: int| k <= j < full@.len() ==> #[trigger] call_ensures(recent, (&full@[j],), last@[j]);
            assert forall|f2: Seq<Named>, l2: Seq<Named>|
                #[trigger] projects(compact@, older, f2) && #[trigger] projects(full@, recent, l2) implies {
                &&& whole is None <==> unpicked(spans(f2 + l2), asked, 0)
                &&& forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) ==> whole == Some((f2 + l2)[i].1)
                &&& asked matches Asked::Undone(version) ==> {
                    &&& whole is None <==> clear(spans(f2 + l2), version, 0)
                    &&& forall|i: int| #[trigger] wins(spans(f2 + l2), version, i) ==> whole == Some((f2 + l2)[i].1)
                }
            } by {
                joined(f2, l2, asked);
                if let Asked::Undone(version) = asked { undone_is_covered(spans(f2 + l2), version); }
                assert(chosen(spans(l2), asked, k)) by {
                    assert(call_ensures(recent, (&full@[k],), last@[k]));
                    assert(l2[k] == last@[k]);
                    assert forall|j: int| k + 1 <= j < l2.len() implies !asked.picks(#[trigger] spans(l2)[j]) by {
                        assert(call_ensures(recent, (&full@[j],), last@[j]));
                        assert(l2[j] == last@[j]);
                        assert(!asked.picks(spans(last@)[j]));
                    }
                }
                assert(spans(f2 + l2) =~= spans(f2) + spans(l2));
                assert(chosen(spans(f2 + l2), asked, f2.len() + k)) by {
                    assert(spans(f2 + l2)[f2.len() + k] == spans(l2)[k]);
                    assert forall|j: int| f2.len() + k + 1 <= j < (f2 + l2).len() implies !asked.picks(#[trigger] spans(f2 + l2)[j]) by {
                        assert(spans(f2 + l2)[j] == spans(l2)[j - f2.len()]);
                    }
                }
                assert(call_ensures(recent, (&full@[k],), last@[k]));
                assert(l2[k] == last@[k]);
                assert((f2 + l2)[f2.len() + k] == l2[k]);
                assert(asked.picks(spans(f2 + l2)[f2.len() + k]));
                assert(whole == Some((f2 + l2)[f2.len() + k].1));
                assert forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) implies i == f2.len() + k by {
                    if i < f2.len() + k { assert(!asked.picks(spans(f2 + l2)[f2.len() + k])); }
                    if i > f2.len() + k { assert(!asked.picks(spans(f2 + l2)[i])); }
                }
                if let Asked::Undone(version) = asked {
                    assert(covers(spans(f2 + l2)[f2.len() + k], version));
                    assert(!clear(spans(f2 + l2), version, 0));
                }
            }
        }
        return whole;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { first }
    let out = scan(compact, older, asked);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|f2: Seq<Named>, l2: Seq<Named>|
            #[trigger] projects(compact@, older, f2) && #[trigger] projects(full@, recent, l2) implies {
            &&& out is None <==> unpicked(spans(f2 + l2), asked, 0)
            &&& forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) ==> out == Some((f2 + l2)[i].1)
            &&& asked matches Asked::Undone(version) ==> {
                &&& out is None <==> clear(spans(f2 + l2), version, 0)
                &&& forall|i: int| #[trigger] wins(spans(f2 + l2), version, i) ==> out == Some((f2 + l2)[i].1)
            }
        } by {
            joined(f2, l2, asked);
            if let Asked::Undone(version) = asked { undone_is_covered(spans(f2 + l2), version); }
            assert(l2 =~= last@) by {
                assert forall|j: int| 0 <= j < full@.len() implies l2[j] == last@[j] by {
                    assert(call_ensures(recent, (&full@[j],), last@[j]));
                }
            }
            if out is None {
                assert(f2 =~= first@) by {
                    assert forall|j: int| 0 <= j < compact@.len() implies f2[j] == first@[j] by {
                        assert(call_ensures(older, (&compact@[j],), first@[j]));
                    }
                }
                assert(f2 + l2 =~= first@ + last@);
                assert(unpicked(spans(f2 + l2), asked, 0));
                assert forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) implies false by {
                    assert(!asked.picks(spans(f2 + l2)[i]));
                }
                if let Asked::Undone(version) = asked {
                    assert(clear(spans(f2 + l2), version, 0));
                    assert forall|i: int| #[trigger] wins(spans(f2 + l2), version, i) implies false by {
                        assert(chosen(spans(f2 + l2), asked, i));
                    }
                }
            } else {
                let k = choose|k: int| 0 <= k < compact@.len() && #[trigger] chosen(spans(first@), asked, k)
                    && out == Some(first@[k].1)
                    && forall|j: int| k <= j < compact@.len() ==> #[trigger] call_ensures(older, (&compact@[j],), first@[j]);
                assert(chosen(spans(f2), asked, k)) by {
                    assert(call_ensures(older, (&compact@[k],), first@[k]));
                    assert(f2[k] == first@[k]);
                    assert forall|j: int| k + 1 <= j < f2.len() implies !asked.picks(#[trigger] spans(f2)[j]) by {
                        assert(call_ensures(older, (&compact@[j],), first@[j]));
                        assert(f2[j] == first@[j]);
                        assert(!asked.picks(spans(first@)[j]));
                    }
                }
                assert(spans(f2 + l2) =~= spans(f2) + spans(l2));
                assert(chosen(spans(f2 + l2), asked, k)) by {
                    assert(spans(f2 + l2)[k] == spans(f2)[k]);
                    assert forall|j: int| k + 1 <= j < (f2 + l2).len() implies !asked.picks(#[trigger] spans(f2 + l2)[j]) by {
                        if j < f2.len() {
                            assert(spans(f2 + l2)[j] == spans(f2)[j]);
                        } else {
                            assert(spans(f2 + l2)[j] == spans(l2)[j - f2.len()]);
                            assert(spans(l2)[j - f2.len()] == spans(last@)[j - f2.len()]);
                        }
                    }
                }
                assert(call_ensures(older, (&compact@[k],), first@[k]));
                assert(f2[k] == first@[k]);
                assert(asked.picks(spans(f2 + l2)[k]));
                assert((f2 + l2)[k] == f2[k]);
                assert(out == Some((f2 + l2)[k].1));
                assert forall|i: int| #[trigger] chosen(spans(f2 + l2), asked, i) implies i == k by {
                    if i < k { assert(!asked.picks(spans(f2 + l2)[k])); }
                    if i > k { assert(!asked.picks(spans(f2 + l2)[i])); }
                }
                if let Asked::Undone(version) = asked {
                    assert(covers(spans(f2 + l2)[k], version));
                    assert(!clear(spans(f2 + l2), version, 0));
                }
            }
        }
    }
    out
}

/// The highest of `least` and the markers of the records.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(rows): Ghost<Seq<Named>>
    requires projects(records@, project, rows),
    ensures
        topped(spans(rows), out),
        least is Some ==> out is Some && least->0 <= out->0,
        out is Some ==> out == least || marks(spans(rows), out->0),
))]
fn highest<'a, E: 'a, Project: Fn(&'a E) -> Named>(
    records: &'a [E], project: Project, least: Option<u64>,
) -> Option<u64> {
    let mut top = least;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= records@.len(),
            projects(records@, project, rows),
            forall|j: int| 0 <= j < i ==> within((#[trigger] spans(rows)[j]).marker, top),
            least is Some ==> top is Some && least->0 <= top->0,
            top is Some ==> top == least || marks(spans(rows), top->0),
        decreases records@.len() - i,
    ))]
    while i < records.len() {
        let marker = project(&records[i]).1.marker.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(spans(rows)[i as int].marker == marker);
            assert(marks(spans(rows), marker));
        }
        let higher = match top { Some(top) => top < marker, None => true };
        if higher { top = Some(marker); }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(spans(rows).len() == i);
    }
    top
}

/// The marker of the newest restore, here or in the history before the birth. No restore of either has a higher one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_named(compact@, older), total_named(full@, recent),
    ensures
        topped(spans(named_seq(compact@, older)), out),
        topped(spans(named_seq(full@, recent)), out),
        inherited is Some ==> out is Some && inherited->0.marker <= out->0,
        out is Some ==> marks(spans(named_seq(compact@, older)), out->0) || marks(spans(named_seq(full@, recent)), out->0)
            || (inherited is Some && inherited->0.marker == out->0),
))]
pub(super) fn last_undo<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named, Recent: Fn(&'b B) -> Named>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent, inherited: Option<UndoneSpan>,
) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    let first: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(compact@, older)));
    #[cfg(verus_keep_ghost)]
    let last: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(full@, recent)));
    #[cfg(verus_keep_ghost)]
    proof! {
        total_named_projects(compact@, older);
        total_named_projects(full@, recent);
    }
    let born = match inherited { Some(span) => Some(span.marker), None => None };
    #[cfg(verus_keep_ghost)]
    proof_with! { first }
    let evicted = highest(compact, older, born);
    #[cfg(verus_keep_ghost)]
    proof_with! { last }
    highest(full, recent, evicted)
}

/// Whether a restore that is asked for was done, here or in the history before the birth. The inherited ones add masks and
/// hide none of this database's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_named(compact@, older), total_named(full@, recent),
    ensures
        out == (!unpicked(spans(named_seq(compact@, older) + named_seq(full@, recent)), asked, 0) || !unpicked(inherited@, asked, 0)),
        asked matches Asked::Undone(version) ==>
            out == (!clear(spans(named_seq(compact@, older) + named_seq(full@, recent)), version, 0) || !clear(inherited@, version, 0)),
        forall|first: Seq<Named>, last: Seq<Named>|
            #[trigger] projects(compact@, older, first) && #[trigger] projects(full@, recent, last) ==> {
            &&& out == (!unpicked(spans(first + last), asked, 0) || !unpicked(inherited@, asked, 0))
            &&& asked matches Asked::Undone(version) ==>
                out == (!clear(spans(first + last), version, 0) || !clear(inherited@, version, 0))
        },
))]
pub(super) fn done<'a, 'b, A: 'a, B: 'b, Older: Fn(&'a A) -> Named, Recent: Fn(&'b B) -> Named>(
    compact: &'a [A], full: &'b [B], older: Older, recent: Recent, inherited: &[UndoneSpan], asked: Asked,
) -> bool {
    #[cfg(verus_keep_ghost)]
    let first: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(compact@, older)));
    #[cfg(verus_keep_ghost)]
    let last: Ghost<Seq<Named>> = verus_exec_expr!(Ghost(named_seq(full@, recent)));
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Asked::Undone(version) = asked {
            undone_is_covered(spans(first@ + last@), version);
            undone_is_covered(inherited@, version);
        }
    }
    let own = newest(compact, full, older, recent, asked);
    if own.is_some() { return true; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= inherited@.len(),
            forall|j: int| 0 <= j < i ==> !asked.picks(#[trigger] inherited@[j]),
        decreases inherited@.len() - i,
    ))]
    while i < inherited.len() {
        if asked.holds(inherited[i]) { return true; }
        i += 1;
    }
    false
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::Version;

    fn link(cap: u64, marker: u64) -> RestoreLink {
        RestoreLink { cap: Version(cap), cap_time: None, marker: Version(marker), marker_commit: None }
    }

    const NAMED: fn(&RestoreLink) -> Named = |link| (None, *link);

    fn found(asked: Asked) -> Option<u64> {
        newest(&[link(2, 5), link(1, 7)], &[link(7, 9), link(8, 12)], NAMED, NAMED, asked).map(|link| link.marker.0)
    }

    #[test]
    fn one_search_finds_the_newest_restore_across_compact_and_whole_records() {
        for (version, marker) in [(1, None), (3, Some(7)), (7, None), (8, Some(9)), (9, Some(12)), (12, None)] {
            assert_eq!(found(Asked::Undone(version)), marker, "{version}");
        }
        for (version, marker) in [(4, None), (5, Some(5)), (8, Some(7)), (9, Some(9)), (12, Some(12))] {
            assert_eq!(found(Asked::MarkedBy(version)), marker, "{version}");
        }
        assert_eq!((found(Asked::ReachedBy(0)), found(Asked::ReachedBy(1)), found(Asked::ReachedBy(7))), (None, Some(7), Some(9)));
        assert_eq!(found(Asked::ANY), Some(12));
        assert_eq!((found(Asked::MarkedAfter(11)), found(Asked::MarkedAfter(12))), (Some(12), None));
        assert_eq!((found(Asked::RestoredTo(7)), found(Asked::RestoredTo(2)), found(Asked::RestoredTo(3))), (Some(9), Some(5), None));
        assert_eq!(found(Asked::Within { first: 12, through: 20 }), None);
        assert_eq!(found(Asked::Within { first: 3, through: 7 }), Some(7));
    }

    #[test]
    fn the_last_undo_is_the_highest_marker_of_the_own_and_the_inherited_restores() {
        let last = |compact: &[RestoreLink], full: &[RestoreLink], inherited: Option<u64>| {
            last_undo(compact, full, NAMED, NAMED, inherited.map(|marker| UndoneSpan { cap: 1, marker }))
        };
        assert_eq!(last(&[link(2, 5)], &[link(7, 9)], None), Some(9));
        assert_eq!(last(&[link(2, 5)], &[], Some(4)), Some(5));
        assert_eq!(last(&[link(2, 5)], &[link(7, 9)], Some(23)), Some(23));
        assert_eq!(last(&[], &[], Some(3)), Some(3));
        assert_eq!(last(&[], &[], None), None);
    }

    #[test]
    fn an_inherited_restore_adds_its_own_versions_only() {
        let inherited = [UndoneSpan { cap: 20, marker: 23 }];
        let done = |asked| done(&[link(2, 5)], &[link(7, 9)], NAMED, NAMED, &inherited, asked);
        assert!(done(Asked::Undone(3)) && done(Asked::Undone(8)) && done(Asked::Undone(21)));
        assert!(!done(Asked::Undone(6)) && !done(Asked::Undone(20)) && !done(Asked::Undone(23)));
        assert!(done(Asked::Within { first: 10, through: 21 }) && !done(Asked::Within { first: 9, through: 20 }));
    }

    #[test]
    fn a_restore_before_the_birth_is_named_where_the_birth_cut_reaches_its_cap() {
        let inherited = [UndoneSpan { cap: 3, marker: 13 }, UndoneSpan { cap: 5, marker: 10 }];
        let named = |version, birth| before_birth(&inherited, version, birth).map(|span| (span.cap, span.marker));
        for version in [4, 7, 12] { assert_eq!(named(version, 14), Some((3, 13)), "{version}"); }
        assert_eq!(named(7, 3), Some((3, 13)));
        assert_eq!(named(7, 2), None, "the birth cut lies below each cap");
        for version in [3, 13, 14] { assert_eq!(named(version, 14), None, "{version}"); }
    }
}
