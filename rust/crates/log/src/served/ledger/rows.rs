//! One cell per (database, segment) and one ordered incident feed.
//! The cell retains only a standing maximum and the end that can still
//! affect a future answer. A loss can arrive before the first claim.

use std::collections::BTreeMap;

use logkeeper_law::claim_survives_loss;
use logkeeper_contract::{DbId, Lsn, SegmentId};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use vstd::std_specs::btree::btree_map_inv;

/// A claim a reader served from an unended tail: the segment's log through
/// `position`, as the reader verified it against the segment's chain (Lean
/// `(p, ())`: what the log holds at a position is fixed by the verified
/// chain, so the position names the claim). By `covered_iff` the claim
/// survives iff `position` is at or below the frontier.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ServedClaim {
    pub position: Lsn,
}

/// One incident: the reader served `segment` of `db` through
/// `claim.position`, above the declared loss's frontier, so the positions
/// `(frontier, claim.position]` it served rest on a revoked store.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RevocationIncident {
    pub db: DbId,
    pub segment: SegmentId,
    pub claim: ServedClaim,
    pub frontier: Lsn,
}

/// One record of a reader's served log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ServedRecord {
    /// The reader serves `segment` of `db`, whose first position is `base`,
    /// through `position`. Appended before the position is served.
    Claim { db: DbId, segment: SegmentId, base: Lsn, position: Lsn },
    /// The segment's surviving end keeps every claim through `through`; a
    /// claim above it stays open.
    Kept { db: DbId, segment: SegmentId, through: Lsn },
    /// A declared loss of the segment with `frontier` revokes the claim.
    Revoked { db: DbId, segment: SegmentId, frontier: Lsn },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_key(*self).0))]
    pub fn db(&self) -> DbId {
        match self {
            ServedRecord::Claim { db, .. } | ServedRecord::Kept { db, .. } | ServedRecord::Revoked { db, .. } => *db,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_key(*self).1))]
    pub fn segment(&self) -> SegmentId {
        match self {
            ServedRecord::Claim { segment, .. }
            | ServedRecord::Kept { segment, .. }
            | ServedRecord::Revoked { segment, .. } => *segment,
        }
    }
}

/// The residual of a single tail. The feed retains the crossed position
/// after revocation. A keep below the current maximum can never cover a
/// later raise, so it leaves exactly the open state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum State {
    Empty,
    Open(Lsn),
    Kept(Lsn, Lsn),
    Lost(Option<Lsn>, Lsn),
    Revoked(Lsn),
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Key = (DbId, SegmentId);

pub open spec fn record_key(record: ServedRecord) -> Key {
    match record {
        ServedRecord::Claim { db, segment, .. } => (db, segment),
        ServedRecord::Kept { db, segment, .. } => (db, segment),
        ServedRecord::Revoked { db, segment, .. } => (db, segment),
    }
}

impl State {
    pub open spec fn standing(self) -> Option<Lsn> {
        match self {
            Self::Open(p) | Self::Kept(p, _) => Some(p),
            Self::Lost(p, _) => p,
            _ => None,
        }
    }

    pub open spec fn frontier(self) -> Option<Lsn> {
        match self {
            Self::Lost(_, f) | Self::Revoked(f) => Some(f),
            _ => None,
        }
    }

    pub open spec fn valid(self) -> bool {
        match self {
            Self::Kept(p, e) | Self::Lost(Some(p), e) => p.0 <= e.0,
            Self::Revoked(f) => f.0 < u64::MAX,
            _ => true,
        }
    }

    pub open spec fn owes(self, p: Lsn) -> bool {
        !(self is Revoked) && (self.standing() is None || self.standing().unwrap().0 < p.0)
    }

    /// The standing maximum, the last surviving end, and the first loss
    /// are independent reductions. Judge the maximum against the loss
    /// before projecting the remaining live line.
    pub open spec fn transition(self, event: ServedRecord) -> (State, Option<(Lsn, Lsn)>) {
        let highest = match event {
            ServedRecord::Claim { position, .. } if self.owes(position) => Some(position),
            _ => self.standing(),
        };
        let lost = match (self.frontier(), event) {
            (None, ServedRecord::Revoked { frontier, .. }) => Some(frontier),
            (prior, _) => prior,
        };
        let kept = match (self, event) {
            (_, ServedRecord::Kept { through, .. }) => Some(through),
            (Self::Kept(_, e), _) => Some(e),
            _ => None,
        };
        if self is Revoked {
            (self, None)
        } else {
            match (highest, lost, kept) {
                (Some(p), Some(f), _) if f.0 < p.0 => (Self::Revoked(f), Some((p, f))),
                (_, Some(f), _) => (Self::Lost(highest, f), None),
                (Some(p), None, Some(e)) if p.0 <= e.0 => (Self::Kept(p, e), None),
                (Some(p), None, _) => (Self::Open(p), None),
                _ => (Self::Empty, None),
            }
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl State {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.standing()))]
    fn position(self) -> Option<Lsn> {
        match self {
            Self::Open(p) | Self::Kept(p, _) => Some(p),
            Self::Lost(p, _) => p,
            Self::Empty | Self::Revoked(_) => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.frontier()))]
    fn loss(self) -> Option<Lsn> {
        match self {
            Self::Lost(_, f) | Self::Revoked(f) => Some(f),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owes(position)))]
    fn owes_claim(self, position: Lsn) -> bool {
        match self.position() {
            Some(p) => position.0 > p.0,
            None => !matches!(self, Self::Revoked(_)),
        }
    }

    #[cfg_attr(not(verus_keep_ghost), allow(clippy::collapsible_if, reason = "The body takes one condition at a time, as its contract does."))]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match claim {
            Some(p) if p.0 > frontier.0 => (Self::Revoked(frontier), Some((p, frontier))),
            _ => (Self::Lost(claim, frontier), None),
        }
    ))]
    fn judge_loss(claim: Option<Lsn>, frontier: Lsn) -> (Self, Option<(Lsn, Lsn)>) {
        if let Some(position) = claim {
            if !claim_survives_loss(frontier.0, position.0) {
                return (Self::Revoked(frontier), Some((position, frontier)));
            }
        }
        (Self::Lost(claim, frontier), None)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == self.transition(event), out.0.valid(),
    ))]
    pub(super) fn step(self, event: ServedRecord) -> (Self, Option<(Lsn, Lsn)>) {
        match event {
            ServedRecord::Claim { position, .. } => {
                if !self.owes_claim(position) {
                    return (self, None);
                }
                match self {
                    Self::Lost(_, f) => Self::judge_loss(Some(position), f),
                    Self::Kept(_, e) if position.0 <= e.0 => (Self::Kept(position, e), None),
                    _ => (Self::Open(position), None),
                }
            }
            ServedRecord::Kept { through, .. } => match self {
                Self::Open(p) | Self::Kept(p, _) => {
                    let next = if p.0 <= through.0 { Self::Kept(p, through) } else { Self::Open(p) };
                    (next, None)
                }
                _ => (self, None),
            },
            ServedRecord::Revoked { frontier, .. } => match self.loss() {
                Some(_) => (self, None),
                None => Self::judge_loss(self.position(), frontier),
            },
        }
    }
}

/// A reader's claim on one segment. Only the first claim supplies its base.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ServedTail {
    segment: SegmentId,
    base: Lsn,
    state: State,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ServedTail {
    pub closed spec fn snapshot(&self) -> (SegmentId, Lsn, State) {
        (self.segment, self.base, self.state)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedTail {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.snapshot().0))]
    pub fn segment(&self) -> SegmentId { self.segment }

    #[cfg(test)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.snapshot().1))]
    pub fn base(&self) -> Lsn { self.base }

    #[cfg(test)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.snapshot().2.standing() {
            Some(position) => Some(ServedClaim { position }),
            None => None,
        }
    ))]
    #[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "A closure would hide the value from its contract."))]
    pub fn claim(&self) -> Option<ServedClaim> {
        match self.state.position() {
            Some(position) => Some(ServedClaim { position }),
            None => None,
        }
    }

    /// The position of the standing claim.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.snapshot().2.standing()))]
    pub(crate) fn standing(&self) -> Option<Lsn> {
        self.state.position()
    }

    /// A loss judges every later claim by itself. A keep is retained
    /// only while it covers the standing maximum.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.snapshot().2 is Kept || self.snapshot().2 is Lost || self.snapshot().2 is Revoked)
    ))]
    pub fn is_final(&self) -> bool {
        !matches!(self.state, State::Empty | State::Open(_))
    }
}

/// A loss has no segment base of its own. Preserve it until the first
/// claim supplies that metadata.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Row {
    BeforeClaim(Lsn),
    Claimed(ServedTail),
}

/// A reader's ordered log projected onto its independent tails. The feed
/// preserves the interleaving across databases and segments.
#[derive(Clone)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct ServedLedger {
    pub(super) tails: BTreeMap<(u128, u128), Row>,
    incidents: Vec<RevocationIncident>,
}

/// A tail's database and segment, which order the ledger.
pub type Index = (u128, u128);

/// The databases that `rows` names, each once. `rows` has the database of each row, in the order of the index.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    names_each(out@, rows@),
    ascending(rows@) ==> forall|i: int, j: int| 0 <= i < j < out@.len() ==> (#[trigger] out@[i]).0 < (#[trigger] out@[j]).0,
))]
pub(super) fn each_once(rows: &[u128]) -> Vec<DbId> {
    let mut out: Vec<DbId> = Vec::new();
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rows@.len(),
            names_each(out@, rows@.take(i as int)),
            (out@.len() == 0) == (i == 0),
            i > 0 ==> out@.last().0 == rows@[i - 1],
            ascending(rows@) ==>
                forall|a: int, b: int| 0 <= a < b < out@.len() ==> (#[trigger] out@[a]).0 < (#[trigger] out@[b]).0,
        decreases rows@.len() - i,
    ))]
    while i < rows.len() {
        let db = rows[i];
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = out@;
            let ghost earlier = rows@.take(i as int);
            let ghost now = rows@.take(i as int + 1);
        }
        if i == 0 || rows[i - 1] != db {
            out.push(DbId(db));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(now =~= earlier.push(db));
            assert(out@.last().0 == db);
            assert forall|a: int| 0 <= a < now.len() implies out@.contains(DbId(#[trigger] now[a])) by {
                if a < i {
                    assert(now[a] == earlier[a]);
                    assert(before.contains(DbId(earlier[a])));
                    let b = choose|b: int| 0 <= b < before.len() && before[b] == DbId(earlier[a]);
                    assert(out@[b] == before[b]);
                } else {
                    assert(out@[out@.len() - 1] == DbId(db));
                }
            }
            assert forall|a: int| 0 <= a < out@.len() implies now.contains((#[trigger] out@[a]).0) by {
                if a < before.len() {
                    assert(out@[a] == before[a]);
                    assert(earlier.contains(before[a].0));
                    let b = choose|b: int| 0 <= b < earlier.len() && earlier[b] == before[a].0;
                    assert(now[b] == earlier[b]);
                } else {
                    assert(now[i as int] == db);
                }
            }
            if ascending(rows@) && out@.len() > before.len() {
                assert forall|a: int, b: int| 0 <= a < b < out@.len()
                    implies (#[trigger] out@[a]).0 < (#[trigger] out@[b]).0 by {
                    assert(out@[a] == before[a]);
                    if b < before.len() {
                        assert(out@[b] == before[b]);
                    } else {
                        assert(i > 0);
                        assert(rows@[i - 1] <= rows@[i as int]);
                        if a < before.len() - 1 { assert(before[a].0 < before[before.len() - 1].0); }
                    }
                }
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows@.take(rows@.len() as int) =~= rows@); }
    out
}

#[cfg(verus_keep_ghost)]
verus! {


/// `key` is from `first` to `last`, as an ordered map sorts the pairs.
pub open spec fn in_span(key: Index, first: Index, last: Index) -> bool {
    &&& first.0 < key.0 || (first.0 == key.0 && first.1 <= key.1)
    &&& key.0 < last.0 || (key.0 == last.0 && key.1 <= last.1)
}

/// `out` names each database of `rows`, and no other.
pub open spec fn names_each(out: Seq<DbId>, rows: Seq<u128>) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> out.contains(DbId(#[trigger] rows[i]))
    &&& forall|i: int| 0 <= i < out.len() ==> rows.contains((#[trigger] out[i]).0)
}

pub open spec fn ascending(rows: Seq<u128>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < rows.len() ==> #[trigger] rows[i] <= #[trigger] rows[j]
}

pub open spec fn record_index(event: ServedRecord) -> Index {
    let (db, segment) = record_key(event);
    (db.0, segment.0)
}

pub open spec fn contents(row: Option<Row>) -> (Option<Lsn>, State) {
    match row {
        None => (None, State::Empty),
        Some(Row::BeforeClaim(f)) => (None, State::Lost(None, f)),
        Some(Row::Claimed(t)) => (Some(t.snapshot().1), t.snapshot().2),
    }
}

pub open spec fn at(rows: Map<Index, Row>, key: Index) -> Option<Row> {
    if rows.contains_key(key) { Some(rows[key]) } else { None }
}

pub open spec fn valid_row(row: Option<Row>, key: Index) -> bool {
    let (base, state) = contents(row);
    &&& state.valid()
    &&& match row {
        Some(Row::Claimed(t)) => t.snapshot().0.0 == key.1 &&
            (state.standing() is Some || state is Revoked),
        _ => true,
    }
}

pub open spec fn advance(row: Option<Row>, event: ServedRecord) -> (Option<Row>, Option<RevocationIncident>) {
    let (db, segment) = record_key(event);
    let (first, prior) = contents(row);
    let (next, raised) = prior.transition(event);
    let base = match (first, event) {
        (None, ServedRecord::Claim { base, .. }) => Some(base),
        _ => first,
    };
    let cell = match base {
        Some(base) => Some(Row::Claimed(tail(segment, base, next))),
        None => match next.frontier() {
            Some(f) => Some(Row::BeforeClaim(f)),
            None => None,
        },
    };
    let incident = match raised {
        Some((position, frontier)) => Some(RevocationIncident {
            db, segment, claim: ServedClaim { position }, frontier,
        }),
        None => None,
    };
    (cell, incident)
}

pub closed spec fn tail(segment: SegmentId, base: Lsn, state: State) -> ServedTail {
    ServedTail { segment, base, state }
}

pub open spec fn append(feed: Seq<RevocationIncident>, raised: Option<RevocationIncident>) -> Seq<RevocationIncident> {
    match raised {
        Some(incident) => feed.push(incident),
        None => feed,
    }
}

pub open spec fn update(rows: Map<Index, Row>, event: ServedRecord) -> Map<Index, Row> {
    let key = record_index(event);
    match advance(at(rows, key), event).0 {
        Some(row) => rows.insert(key, row),
        None => rows,
    }
}

pub proof fn tail_fields(segment: SegmentId, base: Lsn, state: State)
    ensures tail(segment, base, state).snapshot() == (segment, base, state),
{
}

pub open spec fn fold(events: Seq<ServedRecord>) -> (Map<Index, Row>, Seq<RevocationIncident>)
    decreases events.len(),
{
    if events.len() == 0 {
        (Map::empty(), Seq::empty())
    } else {
        let (rows, feed) = fold(events.drop_last());
        let event = events.last();
        let raised = advance(at(rows, record_index(event)), event).1;
        (update(rows, event), append(feed, raised))
    }
}

proof fn fold_one_more(events: Seq<ServedRecord>, i: int)
    requires 0 <= i < events.len(),
    ensures
        ({
            let (rows, feed) = fold(events.take(i));
            let raised = advance(at(rows, record_index(events[i])), events[i]).1;
            fold(events.take(i + 1)) == (update(rows, events[i]), append(feed, raised))
        }),
{
    assert(events.take(i + 1).drop_last() =~= events.take(i));
    assert(events.take(i + 1).last() == events[i]);
}

impl ServedLedger {
    pub closed spec fn rows(&self) -> Map<Index, Row> { self.tails@ }

    pub closed spec fn feed(&self) -> Seq<RevocationIncident> { self.incidents@ }

    pub open spec fn cell(&self, key: Index) -> State { contents(at(self.rows(), key)).1 }

    pub closed spec fn invariant(&self) -> bool {
        &&& btree_map_inv(&self.tails)
        &&& forall|key: Index| #[trigger] self.rows().contains_key(key) ==>
                valid_row(Some(self.rows()[key]), key)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Row {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == contents(Some(*self)).1))]
    fn state(&self) -> State {
        match self {
            Self::BeforeClaim(f) => State::Lost(None, *f),
            Self::Claimed(tail) => tail.state,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match self {
            Self::Claimed(t) if t.snapshot().2 is Open => out == Some(t),
            _ => out == None,
        }
    ))]
    pub(super) fn open(&self) -> Option<&ServedTail> {
        match self {
            Self::Claimed(tail) if matches!(tail.state, State::Open(_)) => Some(tail),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires valid_row(prior, record_index(event)),
        ensures
            out == advance(prior, event),
            valid_row(out.0, record_index(event)),
            contents(out.0).1 == contents(prior).1.transition(event).0,
            out.0 is None ==> prior is None,
    ))]
    #[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "A closure would hide the value from its contract."))]
    fn observe(prior: Option<Self>, event: ServedRecord) -> (Option<Self>, Option<RevocationIncident>) {
        let (first, state) = match prior {
            Some(Self::Claimed(tail)) => (Some(tail.base), tail.state),
            Some(Self::BeforeClaim(f)) => (None, State::Lost(None, f)),
            None => (None, State::Empty),
        };
        let (next, raised) = state.step(event);
        let segment = event.segment();
        let base = match (first, event) {
            (None, ServedRecord::Claim { base, .. }) => Some(base),
            _ => first,
        };
        let row = match base {
            Some(base) => Some(Self::Claimed(ServedTail { segment, base, state: next })),
            None => match next.loss() {
                Some(f) => Some(Self::BeforeClaim(f)),
                None => None,
            },
        };
        let incident = match raised {
            Some((position, frontier)) => Some(RevocationIncident {
                db: event.db(), segment, claim: ServedClaim { position }, frontier,
            }),
            None => None,
        };
        (row, incident)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedLedger {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.invariant(), out.rows() == Map::<Index, Row>::empty(), out.feed() == Seq::<RevocationIncident>::empty()
    ))]
    pub(super) fn empty() -> Self {
        Self { tails: BTreeMap::new(), incidents: Vec::new() }
    }

    /// Replay the contiguous decoded prefix in journal order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.invariant(), (out.rows(), out.feed()) == fold(records@)
    ))]
    pub fn replay(records: &[ServedRecord]) -> Self {
        let mut ledger = Self::empty();
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= records@.len(),
                ledger.invariant(),
                (ledger.rows(), ledger.feed()) == fold(records@.take(i as int)),
            decreases records@.len() - i,
        ))]
        while i < records.len() {
            #[cfg(verus_keep_ghost)]
            proof! { fold_one_more(records@, i as int); }
            ledger.apply(&records[i]);
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(records@.take(i as int) =~= records@); }
        ledger
    }

    /// The standing maximum crosses the first loss frontier exactly once,
    /// whether that loss is recorded before or after a claim.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).invariant(),
        ensures
            final(self).invariant(),
            final(self).rows() == update(old(self).rows(), *record),
            final(self).feed() == append(old(self).feed(), out),
            out == advance(at(old(self).rows(), record_index(*record)), *record).1,
            final(self).cell(record_index(*record)) ==
                old(self).cell(record_index(*record)).transition(*record).0,
    ))]
    pub fn apply(&mut self, record: &ServedRecord) -> Option<RevocationIncident> {
        let key = (record.db().0, record.segment().0);
        let incident = match self.tails.get_mut(&key) {
            Some(slot) => {
                let (next, raised) = Row::observe(Some(*slot), *record);
                if let Some(row) = next {
                    *slot = row;
                }
                raised
            }
            None => {
                let (next, raised) = Row::observe(None, *record);
                if let Some(row) = next {
                    self.tails.insert(key, row);
                }
                raised
            }
        };
        if let Some(item) = incident {
            self.incidents.push(item);
        }
        incident
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.invariant(),
        ensures out == self.cell((db.0, segment.0))
    ))]
    fn lookup(&self, db: DbId, segment: SegmentId) -> State {
        match self.tails.get(&(db.0, segment.0)) {
            Some(row) => row.state(),
            None => State::Empty,
        }
    }

    /// Record every raise, including one over a previously recorded loss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.invariant(),
        ensures out == (if self.cell((db.0, segment.0)).owes(position) {
            Some(ServedRecord::Claim { db, segment, base, position })
        } else { None })
    ))]
    pub fn claim(&self, db: DbId, segment: SegmentId, base: Lsn, position: Lsn) -> Option<ServedRecord> {
        if self.lookup(db, segment).owes_claim(position) {
            Some(ServedRecord::Claim { db, segment, base, position })
        } else {
            None
        }
    }

    /// Refuse every position above the loss even after the first incident.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.invariant(),
        ensures out == match self.cell((db.0, segment.0)).frontier() {
            Some(f) if f.0 < position.0 => Some(f),
            _ => None,
        }
    ))]
    pub fn above_loss(&self, db: DbId, segment: SegmentId, position: Lsn) -> Option<Lsn> {
        match self.lookup(db, segment).loss() {
            Some(f) if !claim_survives_loss(f.0, position.0) => Some(f),
            _ => None,
        }
    }

    /// The rows of `db`: every index that a segment of it can have, and no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0 == (db.0, 0u128), out.1 == (db.0, u128::MAX),
            forall|key: Index| (key.0 == db.0) == (#[trigger] in_span(key, out.0, out.1)),
    ))]
    pub(super) fn rows_of(db: DbId) -> (Index, Index) {
        ((db.0, 0), (db.0, u128::MAX))
    }

    /// Every incident in log order, including across different databases.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.feed()))]
    pub fn incidents(&self) -> &[RevocationIncident] {
        self.incidents.as_slice()
    }
}
