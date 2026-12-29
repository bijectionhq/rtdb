//! The versions that restores undid, searched once for each version that a checkpoint names.
//!
//! Restores nest, and a database inherits intervals from its ancestors, so the spans come in any order and may overlap.
//! [`UndoneVersions`] keeps them by their caps, each marker raised to the highest one before it. The last span that starts
//! below a version then answers for all of them. The Verus area `undone_versions` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_history::basis::UndoneSpan;
use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UndoneVersions {
    spans: Vec<UndoneSpan>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `span` starts below `from` and ends above `to`.
pub open spec fn reaching(span: UndoneSpan, from: u64, to: u64) -> bool { span.cap < from && to < span.marker }

/// Some span starts below `from` and ends above `to`.
pub open spec fn reached(spans: Seq<UndoneSpan>, from: u64, to: u64) -> bool {
    exists|i: int| 0 <= i < spans.len() && #[trigger] reaching(spans[i], from, to)
}

/// Neither caps nor markers fall.
pub open spec fn climbing(spans: Seq<UndoneSpan>) -> bool {
    forall|i: int, j: int| 0 <= i < j < spans.len()
        ==> (#[trigger] spans[i]).cap <= (#[trigger] spans[j]).cap && spans[i].marker <= spans[j].marker
}

/// `after` is `before` with `span` at `at` and each marker below it raised to its own.
pub open spec fn raised(before: Seq<UndoneSpan>, span: UndoneSpan, at: int, after: Seq<UndoneSpan>) -> bool {
    &&& 0 <= at <= before.len()
    &&& after.len() == before.len() + 1
    &&& after[at] == span
    &&& forall|i: int| 0 <= i < at ==> #[trigger] after[i] == before[i]
    &&& forall|i: int| at < i < after.len() ==> (#[trigger] after[i]) == (UndoneSpan {
            cap: before[i - 1].cap,
            marker: if before[i - 1].marker < span.marker { span.marker } else { before[i - 1].marker },
        })
}

/// Raising the markers after a span adds only versions that the span undoes itself.
proof fn raised_reaches(before: Seq<UndoneSpan>, span: UndoneSpan, at: int, after: Seq<UndoneSpan>)
    requires
        climbing(before),
        raised(before, span, at, after),
        forall|i: int| 0 <= i < at ==> (#[trigger] before[i]).cap <= span.cap && before[i].marker <= span.marker,
        forall|i: int| at <= i < before.len() ==> span.cap <= (#[trigger] before[i]).cap,
    ensures
        climbing(after),
        forall|from: u64, to: u64| #[trigger] reached(after, from, to)
            == (reached(before, from, to) || reaching(span, from, to)),
{
    assert forall|i: int, j: int| 0 <= i < j < after.len() implies
        (#[trigger] after[i]).cap <= (#[trigger] after[j]).cap && after[i].marker <= after[j].marker by {
        if i < at { assert(after[i] == before[i]); }
        if j < at { assert(after[j] == before[j]); }
        if i > at { assert(before[i - 1].cap <= before[j - 1].cap && before[i - 1].marker <= before[j - 1].marker); }
        if i < at && at < j { assert(before[i].cap <= before[j - 1].cap && before[i].marker <= before[j - 1].marker); }
    }
    assert forall|from: u64, to: u64| #[trigger] reached(after, from, to)
        == (reached(before, from, to) || reaching(span, from, to)) by {
        if reached(after, from, to) {
            let i = choose|i: int| 0 <= i < after.len() && #[trigger] reaching(after[i], from, to);
            if i < at {
                assert(reaching(before[i], from, to));
            } else if i > at {
                assert(reaching(before[i - 1], from, to) || reaching(span, from, to));
            }
        }
        if reached(before, from, to) {
            let i = choose|i: int| 0 <= i < before.len() && #[trigger] reaching(before[i], from, to);
            if i < at {
                assert(after[i] == before[i]);
                assert(reaching(after[i], from, to));
            } else {
                assert(after[i + 1].cap == before[i].cap && before[i].marker <= after[i + 1].marker);
                assert(reaching(after[i + 1], from, to));
            }
        }
        if reaching(span, from, to) { assert(reaching(after[at], from, to)); }
    }
}

impl UndoneVersions {
    pub closed spec fn view(self) -> Seq<UndoneSpan> { self.spans@ }

    pub open spec fn wf(self) -> bool { climbing(self.view()) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for UndoneVersions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wf(), out.view().len() == 0))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl UndoneVersions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wf(), out.view().len() == 0))]
    pub fn new() -> Self { Self { spans: Vec::new() } }

    /// How many spans start below `from`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out <= self.view().len(),
            forall|i: int| 0 <= i < self.view().len() ==> ((#[trigger] self.view()[i]).cap < from <==> i < out),
    ))]
    fn starting_below(&self, from: u64) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < self.spans@.len() && (#[trigger] self.spans@[j]).cap < from
                implies (#[trigger] self.spans@[i]).cap < from by {}
        }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (span.cap < from)))]
            |span: &UndoneSpan| -> bool { span.cap < from }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|span: UndoneSpan| span.cap < from) }
        let count = cut::partition_point(self.spans.as_slice(), test);
        count
    }

    /// Adds what one restore undid.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            forall|from: u64, to: u64| #[trigger] reached(final(self).view(), from, to)
                == (reached(old(self).view(), from, to) || reaching(span, from, to)),
    ))]
    pub fn enter(&mut self, span: UndoneSpan) {
        let at = self.starting_below(span.cap);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.spans@; }
        if at > 0 && span.marker <= self.spans[at - 1].marker {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|from: u64, to: u64| #[trigger] reached(before, from, to)
                    == (reached(before, from, to) || reaching(span, from, to)) by {
                    if reaching(span, from, to) { assert(reaching(before[at - 1], from, to)); }
                }
            }
            return;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at implies
                (#[trigger] before[i]).cap <= span.cap && before[i].marker <= span.marker by {
                if i < at - 1 { assert(before[i].marker <= before[at - 1].marker); }
            }
        }
        self.spans.insert(at, span);
        #[cfg(verus_keep_ghost)]
        proof! { assert(at < self.spans.len()); }
        let mut next = at + 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| at < i < self.spans@.len() implies #[trigger] self.spans@[i] == before[i - 1] by {}
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < next <= self.spans@.len(),
                at <= before.len(),
                self.spans@.len() == before.len() + 1,
                self.spans@[at as int] == span,
                forall|i: int| 0 <= i < at ==> #[trigger] self.spans@[i] == before[i],
                forall|i: int| at < i < next ==> (#[trigger] before[i - 1]).marker < span.marker,
                forall|i: int| at < i < next ==> #[trigger] self.spans@[i] == (UndoneSpan { cap: before[i - 1].cap, marker: span.marker }),
                forall|i: int| next <= i < self.spans@.len() ==> #[trigger] self.spans@[i] == before[i - 1],
            decreases self.spans@.len() - next,
        ))]
        while next < self.spans.len() && self.spans[next].marker < span.marker {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost prev = self.spans@; }
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.spans@[next as int] == before[next - 1]); }
            let cap = self.spans[next].cap;
            self.spans[next] = UndoneSpan { cap, marker: span.marker };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| at < i < next + 1 implies before[i - 1].marker < span.marker
                    && #[trigger] self.spans@[i] == (UndoneSpan { cap: before[i - 1].cap, marker: span.marker }) by {
                    if i < next {
                        assert(prev[i] == (UndoneSpan { cap: before[i - 1].cap, marker: span.marker }));
                    }
                }
            }
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let after = self.spans@;
            assert forall|i: int| at < i < after.len() implies (#[trigger] after[i]) == (UndoneSpan {
                cap: before[i - 1].cap,
                marker: if before[i - 1].marker < span.marker { span.marker } else { before[i - 1].marker },
            }) by {
                if next <= i {
                    assert(after[next as int] == before[next - 1]);
                    if next < i { assert(before[next - 1].marker <= before[i - 1].marker); }
                }
            }
            raised_reaches(before, span, at as int, after);
        }
    }

    /// Whether some restore undid a version above `to` and below its own record, from a cap below `from`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == reached(self.view(), from, to),
    ))]
    pub fn reach(&self, from: u64, to: u64) -> bool {
        let count = self.starting_below(from);
        #[cfg(verus_keep_ghost)]
        proof! {
            if reached(self.view(), from, to) {
                let i = choose|i: int| 0 <= i < self.view().len() && #[trigger] reaching(self.view()[i], from, to);
                assert(i < count);
                if i < count - 1 { assert(self.view()[i].marker <= self.view()[count - 1].marker); }
            } else if count > 0 {
                assert(!reaching(self.view()[count - 1], from, to));
            }
        }
        count > 0 && to < self.spans[count - 1].marker
    }

    /// Whether a restore undid `version`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out == reached(self.view(), version, version),
    ))]
    pub fn undid(&self, version: u64) -> bool { self.reach(version, version) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn default_undoes_nothing_until_the_first_restore() {
        let mut undone = UndoneVersions::default();
        assert!(!undone.reach(u64::MAX, 0));
        undone.enter(UndoneSpan { cap: 0, marker: 2 });
        assert!(undone.undid(1));
        assert!(!undone.undid(2));
    }

    #[test]
    fn spans_in_any_order_answer_as_each_of_them_does() {
        let spans = [(4, 9), (1, 3), (2, 6), (5, 6), (4, 7), (12, 13), (11, 20)].map(|(cap, marker)| UndoneSpan { cap, marker });
        for turn in 0..spans.len() {
            let mut undone = UndoneVersions::new();
            for at in 0..spans.len() { undone.enter(spans[(at * 3 + turn) % spans.len()]); }
            for from in 0..24 {
                assert_eq!(undone.undid(from), spans.iter().any(|span| span.cap < from && from < span.marker), "{from}");
                for to in 0..24 {
                    assert_eq!(undone.reach(from, to), spans.iter().any(|span| span.cap < from && to < span.marker), "{from} {to}");
                }
            }
        }
    }
}
