//! Both the archive writer and the indexed reader admit a contiguous
//! interval of signed batches. The first batch holds the requested cut.
//! Every later batch must advance past its unique predecessor.

#![allow(unexpected_cfgs)]

use logkeeper_contract::Lsn;
use rtdb_history::writer_evidence::{BatchEnd, VerifiedSeal};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Window {
    /// Position immediately before the first opening in the pack.
    pub(super) before: Lsn,
    pub(super) at: Lsn,
    pub(super) through: Lsn,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Open<S> = spec_fn(S) -> Option<VerifiedSeal>;
pub(super) type Keep<T> = spec_fn(VerifiedSeal) -> Option<T>;

pub(super) open spec fn prior<S>(words: Seq<S>, i: int, open: Open<S>) -> Option<BatchEnd> {
    if i == 0 { None } else { Some(open(words[i - 1]).unwrap().tip()) }
}

impl Window {
    // The encoder uses these bounds to index its opening vector. Its
    // callback need only accept batches inside this physical interval.
    pub(super) open spec fn contains(self, next: VerifiedSeal) -> bool {
        self.before.0 <= next.value().previous_last.0 < next.value().last.0 <= self.through.0
    }

    pub(super) open spec fn admits(self, previous: Option<BatchEnd>, next: VerifiedSeal) -> bool {
        let b = next.value();
        &&& self.contains(next)
        &&& match previous {
            None => b.previous_last.0 < self.at.0 <= b.last.0,
            Some(end) => {
                &&& end.segment == next.tip().segment
                &&& end.last == b.previous_last && b.previous == end.chain
                &&& end.last.0 < b.last.0
            },
        }
    }

    pub(super) open spec fn entry<S, T>(
        self, words: Seq<S>, i: int, open: Open<S>, keep: Keep<T>,
    ) -> Option<T> {
        match open(words[i]) {
            Some(next) if self.admits(prior(words, i, open), next) => keep(next),
            _ => None,
        }
    }
}

// The first lookup can start inside a packet. Positions preceding the
// requested one in that same packet also have a unique signed owner.
pub(super) open spec fn holds<S>(words: Seq<S>, i: int, open: Open<S>, position: Lsn) -> bool {
    let b = open(words[i]).unwrap().value();
    b.previous_last.0 < position.0 <= b.last.0
}

impl Window {
    proof fn ordered<S, T>(self, words: Seq<S>, open: Open<S>, keep: Keep<T>, i: int, j: int)
        requires
            0 <= i <= j < words.len(),
            forall|k: int| 0 <= k < words.len() ==> (#[trigger] self.entry(words, k, open, keep)).is_some(),
        ensures ({
            let a = open(words[i]).unwrap();
            let b = open(words[j]).unwrap();
            &&& a.tip().segment == b.tip().segment
            &&& a.value().last.0 + (j - i) <= b.value().last.0
            &&& i < j ==> a.value().last.0 <= b.value().previous_last.0
        }),
        decreases j - i,
    {
        if i < j {
            self.ordered(words, open, keep, i, j - 1);
            assert(self.entry(words, j, open, keep).is_some());
            assert(self.entry(words, j - 1, open, keep).is_some());
            open(words[j - 1]).unwrap().endpoint();
        }
    }

    proof fn locate<S, T>(self, words: Seq<S>, open: Open<S>, keep: Keep<T>, position: Lsn, j: int)
        requires
            0 <= j < words.len(),
            forall|k: int| 0 <= k < words.len() ==> (#[trigger] self.entry(words, k, open, keep)).is_some(),
            open(words[0]).unwrap().value().previous_last.0 < position.0 <= open(words[j]).unwrap().value().last.0,
        ensures exists|i: int| 0 <= i <= j && #[trigger] holds(words, i, open, position),
        decreases j,
    {
        if !holds(words, j, open, position) {
            assert(self.entry(words, j, open, keep).is_some());
            assert(j > 0);
            assert(self.entry(words, j - 1, open, keep).is_some());
            open(words[j - 1]).unwrap().endpoint();
            self.locate(words, open, keep, position, j - 1);
        }
    }

    pub(super) proof fn coverage<S, T>(
        self, words: Seq<S>, open: Open<S>, keep: Keep<T>, position: Lsn,
    )
        requires
            words.len() > 0,
            forall|k: int| 0 <= k < words.len() ==> (#[trigger] self.entry(words, k, open, keep)).is_some(),
        ensures ({
            let first = open(words[0]).unwrap().value();
            let last = open(words.last()).unwrap().value();
            &&& self.before.0 <= first.previous_last.0 < self.at.0 <= first.last.0
            &&& self.at.0 + words.len() - 1 <= last.last.0 <= self.through.0
            &&& (first.previous_last.0 < position.0 <= last.last.0) ==
                (exists|i: int| 0 <= i < words.len() && #[trigger] holds(words, i, open, position))
            &&& forall|i: int, j: int| 0 <= i < words.len() && 0 <= j < words.len() &&
                #[trigger] holds(words, i, open, position) && #[trigger] holds(words, j, open, position)
                ==> i == j
        }),
    {
        let n = words.len() - 1;
        let first = open(words[0]).unwrap().value();
        let last = open(words[n]).unwrap().value();
        assert(self.entry(words, 0, open, keep).is_some());
        assert(self.entry(words, n, open, keep).is_some());
        self.ordered(words, open, keep, 0, n);
        if first.previous_last.0 < position.0 <= last.last.0 {
            self.locate(words, open, keep, position, n);
        } else {
            assert forall|i: int| 0 <= i < words.len() implies !#[trigger] holds(words, i, open, position) by {
                self.ordered(words, open, keep, 0, i);
                self.ordered(words, open, keep, i, n);
            }
        }
        assert forall|i: int, j: int| 0 <= i < words.len() && 0 <= j < words.len() &&
            #[trigger] holds(words, i, open, position) && #[trigger] holds(words, j, open, position)
            implies i == j by {
            if i < j { self.ordered(words, open, keep, i, j); }
            if j < i { self.ordered(words, open, keep, j, i); }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Window {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.admits(previous, *next)
    ))]
    fn joins(&self, previous: Option<BatchEnd>, next: &VerifiedSeal) -> bool {
        let batch = next.seal();
        if batch.previous_last.0 < self.before.0 || batch.last.0 > self.through.0 { return false; }
        match previous {
            None => next.holds(self.at),
            Some(end) => next.end().segment.0 == end.segment.0 && batch.links_after(end.last, &end.chain),
        }
    }

    /// The callbacks decode and authenticate one source word, then consume
    /// its admitted packet. Encoding needs only the checks and returns ().
    /// Decoding retains the exact signed packets. Neither path buffers a
    /// separate list of verified seals.
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
        with open: Ghost<Open<S>>, keep: Ghost<Keep<T>>
        requires
            forall|s: &S| #[trigger] authenticate.requires((s,)),
            forall|s: &S, x: Option<VerifiedSeal>| #[trigger] authenticate.ensures((s,), x) ==> x == open@(*s),
            forall|v: &VerifiedSeal| self.contains(*v) ==> #[trigger] consume.requires((v,)),
            forall|v: &VerifiedSeal, x: Result<T, E>| #[trigger] consume.ensures((v,), x) ==>
                keep@(*v) == (match x { Ok(t) => Some(t), Err(_) => None }),
            malformed.requires(()),
        ensures
            out.is_ok() == (forall|j: int| 0 <= j < words@.len() ==>
                (#[trigger] self.entry(words@, j, open@, keep@)).is_some()),
            out matches Ok(values) ==> {
                &&& values@.len() == words@.len()
                &&& forall|j: int| 0 <= j < words@.len() ==>
                    #[trigger] self.entry(words@, j, open@, keep@) == Some(values@[j])
            },
    ))]
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            forall|s: &S| #[trigger] authenticate.requires((s,)),
            forall|s: &S, x: Option<VerifiedSeal>| #[trigger] authenticate.ensures((s,), x) ==> x == open@(*s),
            forall|v: &VerifiedSeal| self.contains(*v) ==> #[trigger] consume.requires((v,)),
            forall|v: &VerifiedSeal, x: Result<T, E>| #[trigger] consume.ensures((v,), x) ==>
                keep@(*v) == (match x { Ok(t) => Some(t), Err(_) => None }),
            malformed.requires(()),
        ensures
            final(inspected)@ <= words@.len(),
            out.is_ok() == (forall|j: int| 0 <= j < words@.len() ==>
                (#[trigger] self.entry(words@, j, open@, keep@)).is_some()),
            out matches Ok(values) ==> {
                &&& final(inspected)@ == words@.len()
                &&& values@.len() == words@.len()
                &&& forall|j: int| 0 <= j < words@.len() ==>
                    #[trigger] self.entry(words@, j, open@, keep@) == Some(values@[j])
            },
            out.is_err() ==> {
                let n = final(inspected)@ as int;
                &&& n > 0
                &&& self.entry(words@, n - 1, open@, keep@).is_none()
                &&& forall|j: int| 0 <= j < n - 1 ==>
                    (#[trigger] self.entry(words@, j, open@, keep@)).is_some()
            },
    ))]
    pub(super) fn collect<S, T, E, F: Fn(&S) -> Option<VerifiedSeal>, G: Fn(&VerifiedSeal) -> Result<T, E>, M: Fn() -> E>(
        &self, words: &[S], authenticate: F, consume: G, malformed: M,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] open: Ghost<Open<S>>,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] keep: Ghost<Keep<T>>,
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))] inspected: &mut Ghost<nat>,
    ) -> Result<Vec<T>, E> {
        let mut values = Vec::new();
        let mut previous = None;
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= words@.len(), values@.len() == i,
                previous == prior(words@, i as int, open@),
                forall|j: int| 0 <= j < i ==>
                    #[trigger] self.entry(words@, j, open@, keep@) == Some(values@[j]),
                forall|s: &S| #[trigger] authenticate.requires((s,)),
                forall|s: &S, x: Option<VerifiedSeal>| #[trigger] authenticate.ensures((s,), x) ==> x == open@(*s),
                forall|v: &VerifiedSeal| self.contains(*v) ==> #[trigger] consume.requires((v,)),
                forall|v: &VerifiedSeal, x: Result<T, E>| #[trigger] consume.ensures((v,), x) ==>
                    keep@(*v) == (match x { Ok(t) => Some(t), Err(_) => None }),
                malformed.requires(()),
            decreases words@.len() - i,
        ))]
        while i < words.len() {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { *inspected = Ghost(i as nat + 1); }
            let Some(next) = authenticate(&words[i]) else {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.entry(words@, i as int, open@, keep@).is_none()); }
                return Err(malformed());
            };
            if !self.joins(previous, &next) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.entry(words@, i as int, open@, keep@).is_none()); }
                return Err(malformed());
            }
            let value = match consume(&next) {
                Ok(value) => value,
                Err(error) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { assert(self.entry(words@, i as int, open@, keep@).is_none()); }
                    return Err(error);
                }
            };
            previous = Some(next.end());
            values.push(value);
            i += 1;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { *inspected = Ghost(i as nat); }
        Ok(values)
    }
}
