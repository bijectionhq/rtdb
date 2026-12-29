//! The erases of a database that its head still accounts for, one by one.
//!
//! A held read that misses one erase shows what it removed. So no erase leaves this list unseen: an entry that joins
//! several erases, or closes, refuses the reads that stand below it. Verus area `told_erases`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most entries. A further erase joins the newest one.
pub(crate) const OPEN_ERASURES: usize = 1024;

/// What an entry remembers of its erases.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Observation {
    /// It is one erase, admitted at this time.
    Admitted(i64),
    /// It is every erase from its start through this position. Their own times are gone.
    CompactedThrough(u64),
}

/// One erase, or a run of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Entry {
    pub(crate) start: u64,
    /// The earliest legal deadline among them.
    pub(crate) deadline: i64,
    pub(crate) observation: Observation,
}

/// The open entries in the order of the log, above a closed prefix.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct OpenErases {
    entries: Vec<Entry>,
    /// The last erase of the newest entry that closed.
    closed: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn floor(closed: Option<u64>) -> u64 {
    match closed { Some(closed) => closed, None => 0 }
}

/// The entries stand in order above the closed prefix and do not overlap. No erase stands at zero.
pub(crate) open spec fn well(line: Seq<Entry>, closed: Option<u64>) -> bool {
    &&& closed != Some(0u64)
    &&& forall|i: int| 0 <= i < line.len() ==>
        floor(closed) < (#[trigger] line[i]).start && line[i].start <= line[i].last()
            && (line[i].observation is Admitted || line[i].start < line[i].last())
    &&& forall|i: int, j: int| 0 <= i < j < line.len() ==> (#[trigger] line[i]).last() < (#[trigger] line[j]).start
}

/// The list holds the erase.
pub(crate) open spec fn tells(told: Seq<(u64, i64)>, erase: u64) -> bool {
    exists|t: int| 0 <= t < told.len() && (#[trigger] told[t]).0 == erase
}

/// The reflections of one issuer, each with the position through which its erases were reflected and the version that did so.
pub(crate) open spec fn rises(line: Seq<(u64, u64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < line.len()
        ==> (#[trigger] line[i]).0 < (#[trigger] line[j]).0 && line[i].1 <= line[j].1
}

/// The history first reflected the erase at `line[i]`.
pub(crate) open spec fn reflects(line: Seq<(u64, u64)>, erase: u64, i: int) -> bool {
    &&& 0 <= i < line.len()
    &&& erase <= line[i].0
    &&& forall|j: int| 0 <= j < i ==> (#[trigger] line[j]).0 < erase
}

/// `at` is the newest version at which an erase through `through` can have taken effect.
pub(crate) open spec fn is_last_effect(shared: Option<u64>, through: u64, reflected: Option<u64>, at: Option<u64>) -> bool {
    match shared {
        None => at == reflected,
        Some(shared) => if through <= shared { at == Some(through) } else {
            &&& at is Some && shared <= at->0
            &&& reflected is Some ==> reflected->0 <= at->0
            &&& at == Some(shared) || at == reflected
        },
    }
}

impl Entry {
    pub(crate) open spec fn last(self) -> u64 {
        match self.observation { Observation::Admitted(_) => self.start, Observation::CompactedThrough(end) => end }
    }

    pub(crate) open spec fn holds(self, erase: u64) -> bool { self.start <= erase <= self.last() }

    /// Its deadline has not passed, or work that was in flight at its commit may still be answered.
    pub(crate) open spec fn is_open(self, now: i64, inflight: i64) -> bool {
        now <= self.deadline || (self.observation matches Observation::Admitted(at) && now <= at + inflight)
    }
}

impl OpenErases {
    pub(crate) closed spec fn line(self) -> Seq<Entry> { self.entries@ }

    pub(crate) closed spec fn closed_at(self) -> Option<u64> { self.closed }

    pub(crate) open spec fn wf(self) -> bool {
        well(self.line(), self.closed_at()) && self.line().len() <= OPEN_ERASURES
    }

    pub(crate) open spec fn has_closed(self, erase: u64) -> bool {
        self.closed_at() matches Some(closed) && erase <= closed
    }

    /// The erase is accounted for: it closed, or an entry holds it.
    pub(crate) open spec fn knows(self, erase: u64) -> bool {
        self.has_closed(erase) || exists|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).holds(erase)
    }

    pub(crate) open spec fn newest_erase(self) -> u64 {
        if self.line().len() > 0 { self.line().last().last() } else { floor(self.closed_at()) }
    }

    /// The position of this erase still stands in the closed prefix or in one of the first `n` entries.
    pub(crate) open spec fn names_in(self, n: int, erase: u64) -> bool {
        self.closed_at() == Some(erase)
            || exists|i: int| 0 <= i < n && ((#[trigger] self.line()[i]).start == erase || self.line()[i].last() == erase)
    }

    pub(crate) open spec fn names(self, erase: u64) -> bool { self.names_in(self.line().len() as int, erase) }
}

pub(crate) open spec fn lists(named: Seq<u64>, erase: u64) -> bool {
    exists|t: int| 0 <= t < named.len() && #[trigger] named[t] == erase
}

proof fn a_longer_list_keeps_its_names(named: Seq<u64>, at: u64)
    ensures lists(named.push(at), at), forall|erase: u64| #[trigger] lists(named, erase) ==> lists(named.push(at), erase),
{
    assert(named.push(at)[named.len() as int] == at);
    assert forall|erase: u64| #[trigger] lists(named, erase) implies lists(named.push(at), erase) by {
        let t = choose|t: int| 0 <= t < named.len() && #[trigger] named[t] == erase;
        assert(named.push(at)[t] == erase);
    }
}

}

/// `named` with the erase at `at`, where that lies above `after` and through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if after < at && at <= through { named@.push(at) } else { named@ },
))]
fn with_name(named: Vec<u64>, at: u64, after: u64, through: u64) -> Vec<u64> {
    let mut named = named;
    if after < at && at <= through { named.push(at); }
    named
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Entry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.last()))]
    pub(crate) fn through(self) -> u64 {
        match self.observation { Observation::Admitted(_) => self.start, Observation::CompactedThrough(end) => end }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires 0 <= inflight, ensures out == self.is_open(now, inflight)))]
    fn stays(self, now: i64, inflight: i64) -> bool {
        if now <= self.deadline { return true; }
        match self.observation {
            Observation::Admitted(at) => match at.checked_add(inflight) { Some(until) => now <= until, None => true },
            Observation::CompactedThrough(_) => false,
        }
    }
}

#[allow(clippy::derivable_impls, reason = "Verus needs the initial erase history invariant.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for OpenErases {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.wf(), out.line().len() == 0, out.closed_at() is None, out.newest_erase() == 0,
    ))]
    fn default() -> Self {
        Self { entries: Vec::new(), closed: None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OpenErases {
    /// The stored list, or `None` where its entries are not in order, overlap or are too many.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(open) ==> open.wf() && open.line() == entries@ && open.closed_at() == closed,
        well(entries@, closed) && entries@.len() <= OPEN_ERASURES ==> out is Some,
    ))]
    pub(crate) fn restored(closed: Option<u64>, entries: Vec<Entry>) -> Option<Self> {
        if entries.len() > OPEN_ERASURES { return None; }
        let mut through = match closed { Some(closed) => closed, None => 0 };
        if closed.is_some() && through == 0 { return None; }
        let mut n: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                n <= entries@.len(),
                closed != Some(0u64),
                through == if n == 0 { floor(closed) } else { entries@[n - 1].last() },
                floor(closed) <= through,
                forall|i: int| 0 <= i < n ==> floor(closed) < (#[trigger] entries@[i]).start
                    && entries@[i].start <= entries@[i].last() && entries@[i].last() <= through
                    && (entries@[i].observation is Admitted || entries@[i].start < entries@[i].last()),
                forall|i: int, j: int| 0 <= i < j < n ==> (#[trigger] entries@[i]).last() < (#[trigger] entries@[j]).start,
            decreases entries@.len() - n,
        ))]
        while n < entries.len() {
            let entry = entries[n];
            if entry.start <= through { return None; }
            if let Observation::CompactedThrough(end) = entry.observation {
                if end <= entry.start { return None; }
            }
            through = entry.through();
            n += 1;
        }
        Some(Self { entries, closed })
    }

    /// The entries, oldest first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.line()))]
    pub(crate) fn entries(&self) -> &[Entry] { self.entries.as_slice() }

    /// The last erase that closed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.closed_at()))]
    pub(crate) fn closed(&self) -> Option<u64> { self.closed }

    /// The newest erase, open or closed. Zero where there is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.newest_erase()))]
    pub(crate) fn newest(&self) -> u64 {
        if self.entries.len() > 0 { return self.entries[self.entries.len() - 1].through(); }
        match self.closed { Some(closed) => closed, None => 0 }
    }

    /// This list with the erase at `position`, committed at `now`. `None` where it holds that erase already.
    ///
    /// The oldest entries close first, up to one whose deadline has not passed or whose commit is less than `inflight` ago.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(), 0 <= inflight,
        ensures
            out is None <==> position <= self.newest_erase(),
            out matches Some(next) ==> {
                &&& next.wf()
                &&& next.newest_erase() == position
                &&& next.knows(position)
                &&& forall|erase: u64| #[trigger] self.knows(erase) ==> next.knows(erase)
                &&& !next.has_closed(position)
                &&& forall|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).is_open(now, inflight)
                    ==> !next.has_closed(self.line()[i].start)
                &&& next.line().last().start == position && self.newest_erase() > 0 ==> next.names(self.newest_erase())
                &&& next.line().last().deadline <= deadline
                &&& next.line().last().start == position ==> next.line().last()
                    == (Entry { start: position, deadline, observation: Observation::Admitted(now) })
                &&& next.line().last().start != position ==> self.line().len() > 0
                    && next.line().last().start == self.line().last().start
                    && next.line().last().deadline <= self.line().last().deadline
            },
    ))]
    pub(crate) fn after(&self, position: u64, now: i64, deadline: i64, inflight: i64) -> Option<Self> {
        if position <= self.newest() { return None; }
        let count = self.entries.len();
        let mut closed = self.closed;
        let mut first: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.wf(), 0 <= inflight, count == self.entries@.len(), first <= count,
                closed == if first == 0 { self.closed } else { Some(self.entries@[first - 1].last()) },
                forall|i: int| 0 <= i < first ==> !(#[trigger] self.entries@[i]).is_open(now, inflight),
            decreases count - first,
        ))]
        while first < count && !self.entries[first].stays(now, inflight) {
            closed = Some(self.entries[first].through());
            first += 1;
        }
        let mut entries = Vec::with_capacity(count - first + 1);
        let mut n = first;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                count == self.entries@.len(), first <= n <= count,
                entries@ == self.entries@.subrange(first as int, n as int),
            decreases count - n,
        ))]
        while n < count {
            entries.push(self.entries[n]);
            #[cfg(verus_keep_ghost)]
            proof! { assert(entries@ =~= self.entries@.subrange(first as int, n + 1)); }
            n += 1;
        }
        let mut entry = Entry { start: position, deadline, observation: Observation::Admitted(now) };
        if entries.len() >= OPEN_ERASURES {
            if let Some(newest) = entries.pop() {
                entry = Entry {
                    start: newest.start,
                    deadline: if newest.deadline < deadline { newest.deadline } else { deadline },
                    observation: Observation::CompactedThrough(position),
                };
            }
        }
        entries.push(entry);
        let next = Self { entries, closed };
        #[cfg(verus_keep_ghost)]
        proof! {
            let old = self.entries@;
            let line = next.entries@;
            let last = line.len() - 1;
            assert forall|i: int| 0 <= i < last implies #[trigger] line[i] == old[first + i] by {}
            assert(line[last] == entry);
            assert(next.line().last() == entry && entry.last() == position);
            assert(entry.start != position ==> old.len() == first + line.len() && entry.start == old[first + last].start);
            assert(first > 0 ==> floor(self.closed) < old[first - 1].start && old[first - 1].start <= old[first - 1].last());
            assert forall|i: int| 0 <= i < line.len() implies
                floor(closed) < (#[trigger] line[i]).start && line[i].start <= line[i].last() by {
                if first + i < old.len() && first > 0 { assert(old[first - 1].last() < old[first + i].start); }
            }
            assert forall|i: int, j: int| 0 <= i < j < line.len() implies
                (#[trigger] line[i]).last() < (#[trigger] line[j]).start by {
                if first + j < old.len() { assert(old[first + i].last() < old[first + j].start); }
                if first + i < old.len() - 1 { assert(old[first + i].last() < old[old.len() - 1].start); }
            }
            assert forall|erase: u64| #[trigger] self.knows(erase) implies next.knows(erase) by {
                if !self.has_closed(erase) {
                    let i = choose|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).holds(erase);
                    assert(old[i].holds(erase));
                    if i < first {
                        if i < first - 1 { assert(old[i].last() < old[first - 1].start); }
                        assert(next.has_closed(erase));
                    } else {
                        if i < old.len() - 1 { assert(old[i].last() < old[old.len() - 1].start); }
                        assert(next.line()[i - first].holds(erase));
                    }
                }
            }
            assert(next.line()[last].holds(position));
            if entry.start == position && self.newest_erase() > 0 {
                let before = self.newest_erase();
                if old.len() > 0 { assert(old[old.len() - 1].start <= old[old.len() - 1].last()); }
                if first < old.len() {
                    assert(line[old.len() - 1 - first] == old[old.len() - 1]);
                    assert(next.line()[old.len() - 1 - first].last() == before);
                } else {
                    assert(next.closed_at() == Some(before));
                }
                assert(next.names(before));
            }
            assert forall|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).is_open(now, inflight)
                implies !next.has_closed(self.line()[i].start) by {
                assert(old[i].is_open(now, inflight));
                if first > 0 { assert(old[first - 1].last() < old[i].start); }
            }
        }
        Some(next)
    }

    /// Every erase above `position` with the time it was admitted at, or `None` where one of them lost its own time or
    /// closed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out matches Some(told) ==> {
            &&& forall|erase: u64| #[trigger] self.knows(erase) && position < erase ==> tells(told@, erase)
            &&& forall|t: int| 0 <= t < told@.len() ==> position < (#[trigger] told@[t]).0 && self.knows(told@[t].0)
        },
    ))]
    pub(crate) fn told_above(&self, position: u64) -> Option<Vec<(u64, i64)>> {
        if let Some(closed) = self.closed {
            if position < closed { return None; }
        }
        let mut told: Vec<(u64, i64)> = Vec::new();
        let mut n: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.wf(), n <= self.entries@.len(),
                forall|i: int| 0 <= i < n ==> (#[trigger] self.entries@[i]).last() <= position
                    || (self.entries@[i].observation is Admitted && tells(told@, self.entries@[i].start)),
                forall|t: int| 0 <= t < told@.len() ==> position < (#[trigger] told@[t]).0 && self.knows(told@[t].0),
            decreases self.entries@.len() - n,
        ))]
        while n < self.entries.len() {
            let entry = self.entries[n];
            if position < entry.through() {
                match entry.observation {
                    Observation::Admitted(at) => {
                        #[cfg(verus_keep_ghost)]
                        proof_decl! { let ghost before = told@; }
                        told.push((entry.start, at));
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert forall|erase: u64| #[trigger] tells(before, erase) implies tells(told@, erase) by {
                                let t = choose|t: int| 0 <= t < before.len() && (#[trigger] before[t]).0 == erase;
                                assert(told@[t].0 == erase);
                            }
                            assert(told@[before.len() as int].0 == entry.start);
                            assert(self.line()[n as int].holds(entry.start));
                            assert forall|t: int| 0 <= t < told@.len() implies
                                position < (#[trigger] told@[t]).0 && self.knows(told@[t].0) by {
                                if t < before.len() { assert(told@[t] == before[t]); }
                            }
                        }
                    }
                    Observation::CompactedThrough(_) => return None,
                }
            }
            n += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|erase: u64| #[trigger] self.knows(erase) && position < erase implies tells(told@, erase) by {
                let i = choose|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).holds(erase);
                assert(self.entries@[i].holds(erase));
            }
        }
        Some(told)
    }

    /// The erases above `after` and through `through` whose positions this list still has, oldest first: the last closed one,
    /// and the first and last of each entry. The others inside a joined entry or the closed prefix have lost theirs.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            forall|t: int| 0 <= t < out@.len() ==> after < (#[trigger] out@[t]) <= through && self.knows(out@[t]),
            forall|erase: u64| #[trigger] self.names(erase) && after < erase <= through ==> lists(out@, erase),
    ))]
    pub(crate) fn named(&self, after: u64, through: u64) -> Vec<u64> {
        let mut named: Vec<u64> = Vec::new();
        if let Some(closed) = self.closed {
            #[cfg(verus_keep_ghost)]
            proof! {
                a_longer_list_keeps_its_names(named@, closed);
                assert(self.has_closed(closed));
            }
            named = with_name(named, closed, after, through);
        }
        let mut n: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.wf(), n <= self.entries@.len(),
                forall|t: int| 0 <= t < named@.len() ==> after < (#[trigger] named@[t]) <= through && self.knows(named@[t]),
                forall|erase: u64| #[trigger] self.names_in(n as int, erase) && after < erase <= through ==> lists(named@, erase),
            decreases self.entries@.len() - n,
        ))]
        while n < self.entries.len() {
            let entry = self.entries[n];
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(self.line()[n as int] == entry);
                assert(entry.start <= entry.last());
                assert(self.line()[n as int].holds(entry.start) && self.line()[n as int].holds(entry.last()));
                a_longer_list_keeps_its_names(named@, entry.start);
            }
            named = with_name(named, entry.start, after, through);
            #[cfg(verus_keep_ghost)]
            proof! { a_longer_list_keeps_its_names(named@, entry.last()); }
            if entry.start < entry.through() { named = with_name(named, entry.through(), after, through); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|erase: u64| #[trigger] self.names_in(n + 1, erase) && after < erase <= through
                    implies lists(named@, erase) by {
                    if !self.names_in(n as int, erase) {
                        let i = choose|i: int| 0 <= i < n + 1
                            && ((#[trigger] self.line()[i]).start == erase || self.line()[i].last() == erase);
                        assert(i == n);
                    }
                }
            }
            n += 1;
        }
        named
    }

    /// The deadline of the newest entry that starts at or below `position`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None ==> forall|i: int| 0 <= i < self.line().len() ==> position < (#[trigger] self.line()[i]).start,
        out matches Some(deadline) ==> exists|i: int| 0 <= i < self.line().len()
            && (#[trigger] self.line()[i]).start <= position && self.line()[i].deadline == deadline
            && forall|j: int| i < j < self.line().len() ==> position < (#[trigger] self.line()[j]).start,
    ))]
    pub(crate) fn deadline_at(&self, position: u64) -> Option<i64> {
        let mut n = self.entries.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                n <= self.entries@.len(),
                forall|j: int| n <= j < self.entries@.len() ==> position < (#[trigger] self.entries@[j]).start,
            decreases n,
        ))]
        while n > 0 {
            n -= 1;
            if self.entries[n].start <= position {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.line()[n as int].start <= position); }
                return Some(self.entries[n].deadline);
            }
        }
        None
    }

    /// The earliest deadline of the entries that start below `position`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|i: int| 0 <= i < self.line().len() && (#[trigger] self.line()[i]).start < position ==>
            (out matches Some(earliest) && earliest <= self.line()[i].deadline),
        out matches Some(earliest) ==> exists|i: int| 0 <= i < self.line().len()
            && (#[trigger] self.line()[i]).start < position && self.line()[i].deadline == earliest,
    ))]
    pub(crate) fn earliest_below(&self, position: u64) -> Option<i64> {
        let mut earliest: Option<i64> = None;
        let mut n: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                n <= self.entries@.len(),
                forall|i: int| 0 <= i < n && (#[trigger] self.line()[i]).start < position ==>
                    (earliest matches Some(earliest) && earliest <= self.line()[i].deadline),
                earliest matches Some(earliest) ==> exists|i: int| 0 <= i < n
                    && (#[trigger] self.line()[i]).start < position && self.line()[i].deadline == earliest,
            decreases self.entries@.len() - n,
        ))]
        while n < self.entries.len() {
            let entry = self.entries[n];
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.line()[n as int] == entry); }
            if entry.start < position {
                let sooner = match earliest { Some(earliest) => entry.deadline < earliest, None => true };
                if sooner { earliest = Some(entry.deadline); }
            }
            n += 1;
        }
        earliest
    }
}

/// The last version of a history at which an erase of one issuer at or below `through` can have taken effect. The history
/// shares the versions of the issuer through `shared`, and an erase there takes effect at its own version. A later one takes
/// effect at a reflection, and `reflected` is that of the last of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_last_effect(shared, through, reflected, out)))]
pub(crate) fn last_effect(shared: Option<u64>, through: u64, reflected: Option<u64>) -> Option<u64> {
    let Some(shared) = shared else { return reflected; };
    if through <= shared { return Some(through); }
    match reflected {
        Some(reflected) if shared < reflected => Some(reflected),
        _ => Some(shared),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn brackets(line: Seq<(u64, u64)>, through: u64, above: Option<u64>, below: Option<u64>) -> bool {
        &&& rises(line)
        &&& above is Some ==> exists|i: int| #[trigger] reflects(line, through, i) && line[i].1 == above->0
        &&& above is None ==> forall|i: int| 0 <= i < line.len() ==> (#[trigger] line[i]).0 < through
        &&& below is Some ==> exists|i: int| 0 <= i < line.len() && (#[trigger] line[i]).0 <= through && line[i].1 == below->0
            && (forall|j: int| i < j < line.len() ==> through < (#[trigger] line[j]).0)
        &&& below is None ==> forall|i: int| 0 <= i < line.len() ==> through < (#[trigger] line[i]).0
    }
}

/// The last version that reflected an erase of one issuer at or below `through`. `above` is the first reflection of a
/// position at or above `through`, and `below` is the last one of a position at or below it.
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if above is Some { above } else { below },
        forall|through: u64, line: Seq<(u64, u64)>| #[trigger] brackets(line, through, above, below) ==> {
            &&& out is None <==> line.len() == 0
            &&& out is Some ==> exists|i: int| 0 <= i < line.len() && (#[trigger] line[i]).1 == out->0
            &&& forall|erase: u64, i: int| erase <= through && #[trigger] reflects(line, erase, i) ==> line[i].1 <= out->0
        },
))]
pub(crate) fn last_reflection(above: Option<u64>, below: Option<u64>) -> Option<u64> {
    let out = match above { Some(at) => Some(at), None => below };
    #[cfg(verus_keep_ghost)]
    proof! {
        let expected = if above is Some { above } else { below };
        assert forall|through: u64, line: Seq<(u64, u64)>| #[trigger] brackets(line, through, above, below) implies {
            &&& expected is None <==> line.len() == 0
            &&& expected is Some ==> exists|i: int| 0 <= i < line.len() && (#[trigger] line[i]).1 == expected->0
            &&& forall|erase: u64, i: int| erase <= through && #[trigger] reflects(line, erase, i) ==> line[i].1 <= expected->0
        } by {
            if above is Some {
                let k = choose|k: int| #[trigger] reflects(line, through, k) && line[k].1 == above->0;
                assert forall|erase: u64, i: int| erase <= through && #[trigger] reflects(line, erase, i)
                    implies line[i].1 <= above->0 by {
                    if k < i { assert(line[k].0 < erase); }
                    if i < k { assert(line[i].1 <= line[k].1); }
                }
            } else if below is Some {
                let k = choose|k: int| 0 <= k < line.len() && (#[trigger] line[k]).0 <= through && line[k].1 == below->0
                    && (forall|j: int| k < j < line.len() ==> through < (#[trigger] line[j]).0);
                assert forall|erase: u64, i: int| erase <= through && #[trigger] reflects(line, erase, i)
                    implies line[i].1 <= below->0 by {
                    if k < i { assert(through < line[i].0); assert(line[i].0 < through); }
                    if i < k { assert(line[i].1 <= line[k].1); }
                }
            } else if line.len() > 0 {
                assert(line[0].0 < through);
                assert(through < line[0].0);
            }
        }
    }
    out
}

/// The last version of a history at which an erase of one issuer at or below `through` can have taken effect, or none if no
/// such erase reached it. The history ends at `head`. It is the issuer's `own` one, or it shares the issuer's versions through
/// `ancestor`. For a version that a restore undid, `undone` gives the version of the restore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: u64| #[trigger] call_requires(undone, (at,)),
    ensures
        out is None <==> !own && ancestor is None && reflected is None,
        out is Some ==> exists|at: u64, mark: Option<u64>|
            is_last_effect(if own { Some(head) } else { ancestor }, through, reflected, Some(at))
                && #[trigger] call_ensures(undone, (at,), mark)
                && out == (if mark is Some { mark } else { Some(at) }),
))]
pub(crate) fn last_erase<Undone: Fn(u64) -> Option<u64>>(
    own: bool, head: u64, ancestor: Option<u64>, through: u64, reflected: Option<u64>, undone: Undone,
) -> Option<u64> {
    let shared = if own { Some(head) } else { ancestor };
    let Some(at) = last_effect(shared, through, reflected) else { return None; };
    let mark = undone(at);
    if mark.is_some() { mark } else { Some(at) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const HOUR: i64 = 60;

    #[test]
    fn fresh_history_has_no_closed_prefix_and_accepts_the_first_erase() {
        let open = OpenErases::default();
        assert!(open.entries().is_empty());
        assert_eq!(open.closed(), None);
        assert_eq!(open.newest(), 0);
        let first = open.after(1, 100, 120, HOUR).unwrap();
        assert_eq!(first.newest(), 1);
        assert_eq!(first.closed(), None);
    }

    fn recorded(erases: &[(u64, i64, i64)]) -> OpenErases {
        erases.iter().fold(OpenErases::default(), |open, &(at, now, deadline)| open.after(at, now, deadline, HOUR).unwrap())
    }

    #[test]
    fn an_erase_takes_effect_on_the_shared_history_or_at_a_reflection_and_moves_to_the_restore_that_undid_it() {
        let last = |own, ancestor, reflected| last_erase(own, 20, ancestor, 9, reflected, |at| (at == 12).then_some(15));
        assert_eq!(last(true, None, None), Some(9));
        assert_eq!(last(false, None, None), None);
        assert_eq!(last(false, Some(4), None), Some(4));
        assert_eq!(last(false, Some(4), Some(11)), Some(11));
        assert_eq!(last(false, Some(4), Some(12)), Some(15));
        assert_eq!([last_reflection(Some(7), Some(5)), last_reflection(None, Some(5)), last_reflection(None, None)], [Some(7), Some(5), None]);
    }

    #[test]
    fn an_erase_closes_only_after_its_deadline_and_the_work_that_was_in_flight() {
        let named = |now| recorded(&[(5, 100, 120), (9, now, 9_000)]).told_above(4);
        assert_eq!(named(120), Some(vec![(5, 100), (9, 120)]));
        assert_eq!(named(160), Some(vec![(5, 100), (9, 160)]));
        assert_eq!(named(161), None);
        assert_eq!(recorded(&[(5, 100, 120), (9, 161, 9_000)]).closed(), Some(5));
    }

    #[test]
    fn a_full_list_joins_the_newest_erases_and_refuses_the_readers_among_them() {
        let full = (1..=OPEN_ERASURES as u64).fold(OpenErases::default(), |open, at| open.after(at, 1, 50, HOUR).unwrap());
        let joined = full.after(2_000, 1, 40, HOUR).unwrap();
        assert_eq!(joined.entries().len(), OPEN_ERASURES);
        assert_eq!((joined.deadline_at(2_000), joined.newest()), (Some(40), 2_000));
        assert_eq!(joined.told_above(1_999), None);
        assert_eq!(joined.told_above(2_000), Some(Vec::new()));
        assert_eq!(joined.after(2_000, 1, 40, HOUR), None);
    }

    #[test]
    fn the_last_closed_erase_and_both_ends_of_a_joined_entry_keep_their_names() {
        let closed = recorded(&[(5, 100, 120), (7, 101, 121), (9, 9_000, 9_900)]);
        assert_eq!(closed.closed(), Some(7));
        assert_eq!(closed.named(0, u64::MAX), [7, 9]);
        assert_eq!((closed.named(0, 8), closed.named(7, 9)), (vec![7], vec![9]));
        let run = Entry { start: 5, deadline: 9, observation: Observation::CompactedThrough(8) };
        assert_eq!(OpenErases::restored(Some(3), vec![run]).unwrap().named(0, u64::MAX), [3, 5, 8]);
    }

    #[test]
    fn a_stored_list_out_of_order_does_not_open() {
        let one = |start| Entry { start, deadline: 9, observation: Observation::Admitted(1) };
        let run = |start, end| Entry { start, deadline: 9, observation: Observation::CompactedThrough(end) };
        assert!(OpenErases::restored(Some(3), vec![one(4), run(5, 8), one(9)]).is_some());
        for (closed, entries) in [
            (Some(0), vec![]), (Some(4), vec![one(4)]), (None, vec![one(0)]), (None, vec![run(4, 4)]),
            (None, vec![run(4, 8), one(7)]), (None, vec![one(5), one(4)]),
        ] {
            assert_eq!(OpenErases::restored(closed, entries), None);
        }
    }
}
