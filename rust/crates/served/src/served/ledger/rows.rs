//! One cell per (database, epoch) and one ordered incident feed.
//! The cell retains only a standing maximum and the end that can still
//! affect a future answer. A loss can arrive before the first claim.

use std::collections::BTreeMap;

use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::btree::{
        btree_map_inv, lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
        lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
    },
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "rows/rows_step.rs"]
mod rows_step;

use rows_step::{Cell, Phase};


/// A claim a reader served from an unended tail: the epoch's log through
/// `position`, as the reader verified it against the epoch's chain (Lean
/// `(p, ())`: what the log holds at a position is fixed by the verified
/// chain, so the position names the claim). By `covered_iff` the claim
/// survives iff `position` is at or below the frontier.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ServedClaim {
    pub position: Lsn,
}

/// One incident: the reader served `epoch` of `db` through
/// `claim.position`, above the declared loss's frontier, so the positions
/// `(frontier, claim.position]` it served rest on a revoked store.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RevocationIncident {
    pub db: DatabaseId,
    pub epoch: WriterEpoch,
    pub claim: ServedClaim,
    pub frontier: Lsn,
}

/// One record of a reader's served log.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ServedRecord {
    /// The reader serves `epoch` of `db`, whose first position is `base`,
    /// through `position`. Appended before the position is served.
    Claim { db: DatabaseId, epoch: WriterEpoch, base: Lsn, position: Lsn },
    /// The epoch's surviving end keeps every claim through `through`; a
    /// claim above it stays open.
    Kept { db: DatabaseId, epoch: WriterEpoch, through: Lsn },
    /// A declared loss of the epoch with `frontier` revokes the claim.
    Revoked { db: DatabaseId, epoch: WriterEpoch, frontier: Lsn },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_key(*self).0))]
    pub fn db(&self) -> DatabaseId {
        match self {
            ServedRecord::Claim { db, .. } | ServedRecord::Kept { db, .. } | ServedRecord::Revoked { db, .. } => *db,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == record_key(*self).1))]
    pub fn epoch(&self) -> WriterEpoch {
        match self {
            ServedRecord::Claim { epoch, .. }
            | ServedRecord::Kept { epoch, .. }
            | ServedRecord::Revoked { epoch, .. } => *epoch,
        }
    }
}

/// The residual of a single tail. The feed retains the crossed position
/// after revocation. A keep below the current maximum can never cover a
/// later raise, so it leaves exactly the open state.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub enum State {
    Empty,
    Open(Lsn),
    Kept(Lsn, Lsn),
    Lost(Option<Lsn>, Lsn),
    Revoked(Lsn),
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Key = (DatabaseId, WriterEpoch);

pub open spec fn record_key(record: ServedRecord) -> Key {
    match record {
        ServedRecord::Claim { db, epoch, .. } => (db, epoch),
        ServedRecord::Kept { db, epoch, .. } => (db, epoch),
        ServedRecord::Revoked { db, epoch, .. } => (db, epoch),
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
    #[cfg_attr(not(verus_keep_ghost), allow(clippy::manual_map, reason = "A closure would hide the value from its contract."))]
    fn owes_claim(self, position: Lsn) -> bool {
        let standing = match self.position() {
            Some(p) => Some(p.0),
            None => None,
        };
        rows_step::owes(standing, matches!(self, Self::Revoked(_)), position.0)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Empty <==> self is Empty,
        out is Open <==> self is Open,
        out is Kept <==> self is Kept,
        out is Lost <==> self is Lost,
        out is Revoked <==> self is Revoked,
    ))]
    fn phase(self) -> Phase {
        match self {
            Self::Empty => Phase::Empty,
            Self::Open(_) => Phase::Open,
            Self::Kept(..) => Phase::Kept,
            Self::Lost(..) => Phase::Lost,
            Self::Revoked(_) => Phase::Revoked,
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
            if rows_step::above_frontier(position.0, frontier.0) {
                return (Self::Revoked(frontier), Some((position, frontier)));
            }
        }
        (Self::Lost(claim, frontier), None)
    }

    /// The state after a claim at `position`, which a loss already recorded judges at once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.0.valid(),
            forall|event: ServedRecord| (event matches ServedRecord::Claim { position: p, .. } && p == position)
                ==> out == #[trigger] self.transition(event),
    ))]
    fn claimed(self, position: Lsn) -> (Self, Option<(Lsn, Lsn)>) {
        if !self.owes_claim(position) {
            return (self, None);
        }
        match self {
            Self::Lost(_, f) => Self::judge_loss(Some(position), f),
            Self::Kept(_, e) if rows_step::keeps(position.0, e.0) => (Self::Kept(position, e), None),
            _ => (Self::Open(position), None),
        }
    }

    /// The state after an end that keeps every claim through `through`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.valid(),
            forall|event: ServedRecord| (event matches ServedRecord::Kept { through: t, .. } && t == through)
                ==> (out, None::<(Lsn, Lsn)>) == #[trigger] self.transition(event),
    ))]
    fn kept(self, through: Lsn) -> Self {
        match self {
            Self::Open(p) | Self::Kept(p, _) => {
                if rows_step::keeps(p.0, through.0) { Self::Kept(p, through) } else { Self::Open(p) }
            }
            _ => self,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures out == self.transition(event), out.0.valid(),
    ))]
    pub(super) fn step(self, event: ServedRecord) -> (Self, Option<(Lsn, Lsn)>) {
        match event {
            ServedRecord::Claim { position, .. } => self.claimed(position),
            ServedRecord::Kept { through, .. } => (self.kept(through), None),
            ServedRecord::Revoked { frontier, .. } => match self.loss() {
                Some(_) => (self, None),
                None => Self::judge_loss(self.position(), frontier),
            },
        }
    }
}

/// The history end observed while settling a database's open tails.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TailEnd {
    Through { end: Lsn },
    Lost { frontier: Lsn },
    Unrelated,
}

impl TailEnd {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> ((*self) is Through || (*self) is Lost),
    ))]
    pub(crate) fn can_settle(&self) -> bool {
        match self {
            Self::Through { .. } | Self::Lost { .. } => true,
            Self::Unrelated => false,
        }
    }
}

#[cfg(test)]
#[test]
fn loss_and_survival_both_require_a_settlement_pass() {
    assert!(TailEnd::Through { end: Lsn(0) }.can_settle());
    assert!(TailEnd::Lost { frontier: Lsn(0) }.can_settle());
    assert!(!TailEnd::Unrelated.can_settle());
}

/// A reader's claim on one epoch. Only the first claim supplies its base.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct ServedTail {
    epoch: WriterEpoch,
    base: Lsn,
    state: State,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ServedTail {
    pub closed spec fn snapshot(&self) -> (WriterEpoch, Lsn, State) {
        (self.epoch, self.base, self.state)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ServedTail {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.snapshot().0))]
    pub fn epoch(&self) -> WriterEpoch { self.epoch }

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
        rows_step::is_final(self.state.phase())
    }
}

/// A loss has no epoch base of its own. Preserve it until the first
/// claim supplies that metadata.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub enum Row {
    BeforeClaim(Lsn),
    Claimed(ServedTail),
}

/// A reader's ordered log projected onto its independent tails. The feed
/// preserves the interleaving across databases and epochs.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct ServedLedger {
    pub(super) tails: BTreeMap<(DatabaseId, u64), Row>,
    incidents: Vec<RevocationIncident>,
}

/// A tail's database and epoch, which order the ledger.
pub type Index = (DatabaseId, u64);

#[cfg(verus_keep_ghost)]
mod index_order {
    use super::Index;
    use rtdb_value::database::order::databases_are_ordered;
    use vstd::{
        laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq},
        prelude::*,
        std_specs::cmp::OrdSpec,
    };

    verus! {
    pub broadcast proof fn index_obeys_cmp()
        ensures #[trigger] obeys_cmp::<Index>(),
    {
        broadcast use group_laws_cmp;
        databases_are_ordered();
    }

    pub broadcast proof fn index_obeys_cmp_concrete_eq()
        ensures #[trigger] obeys_cmp_concrete_eq::<Index>(),
    {
        databases_are_ordered();
        assert forall|a: Index, b: Index| #[trigger] a.cmp_spec(&b) is Equal <==> a == b by {
            assert(a.0.cmp_spec(&b.0) is Equal <==> a.0 == b.0);
            assert(a.1.cmp_spec(&b.1) is Equal <==> a.1 == b.1);
        }
    }
    }
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    index_order::index_obeys_cmp,
    index_order::index_obeys_cmp_concrete_eq,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_get_mut_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

pub open spec fn record_index(event: ServedRecord) -> Index {
    let (db, epoch) = record_key(event);
    (db, epoch.0)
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
    let (db, epoch) = record_key(event);
    let (first, prior) = contents(row);
    let (next, raised) = prior.transition(event);
    let base = match (first, event) {
        (None, ServedRecord::Claim { base, .. }) => Some(base),
        _ => first,
    };
    let cell = match base {
        Some(base) => Some(Row::Claimed(tail(epoch, base, next))),
        None => match next.frontier() {
            Some(f) => Some(Row::BeforeClaim(f)),
            None => None,
        },
    };
    let incident = match raised {
        Some((position, frontier)) => Some(RevocationIncident {
            db, epoch, claim: ServedClaim { position }, frontier,
        }),
        None => None,
    };
    (cell, incident)
}

pub closed spec fn tail(epoch: WriterEpoch, base: Lsn, state: State) -> ServedTail {
    ServedTail { epoch, base, state }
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

pub proof fn tail_fields(epoch: WriterEpoch, base: Lsn, state: State)
    ensures tail(epoch, base, state).snapshot() == (epoch, base, state),
{
}

#[verifier::opaque]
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
    reveal_with_fuel(fold, 1);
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
            Self::Claimed(tail) if rows_step::is_open(tail.state.phase()) => Some(tail),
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
        let epoch = event.epoch();
        let claimed = match event {
            ServedRecord::Claim { base, .. } => Some(base),
            _ => None,
        };
        let row = match rows_step::cell(rows_step::first_base(first, claimed), next.loss()) {
            Cell::Claimed(base) => Some(Self::Claimed(ServedTail { epoch, base, state: next })),
            Cell::BeforeClaim(f) => Some(Self::BeforeClaim(f)),
            Cell::Absent => None,
        };
        let incident = match raised {
            Some((position, frontier)) => Some(RevocationIncident {
                db: event.db(), epoch, claim: ServedClaim { position }, frontier,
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
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal_with_fuel(fold, 1);
            assert((ledger.rows(), ledger.feed()) == fold(records@.take(0)));
        }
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
        let key = (record.db(), record.epoch().0);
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
        ensures out == self.cell((db, epoch.0))
    ))]
    fn lookup(&self, db: DatabaseId, epoch: WriterEpoch) -> State {
        match self.tails.get(&(db, epoch.0)) {
            Some(row) => row.state(),
            None => State::Empty,
        }
    }

    /// Record a loss even when the standing claim survives it.
    /// A later claim must still be judged against the same frontier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match end {
            TailEnd::Through { end: through } => match tail.snapshot().2.standing() {
                Some(p) if p.0 <= through.0 =>
                    Some(ServedRecord::Kept { db, epoch: tail.snapshot().0, through: *through }),
                _ => None,
            },
            TailEnd::Lost { frontier } =>
                Some(ServedRecord::Revoked { db, epoch: tail.snapshot().0, frontier: *frontier }),
            TailEnd::Unrelated => None,
        }
    ))]
    pub fn settlement(db: DatabaseId, tail: &ServedTail, end: &TailEnd) -> Option<ServedRecord> {
        let epoch = tail.epoch();
        match end {
            TailEnd::Through { end } => match tail.standing() {
                Some(at) if rows_step::keeps(at.0, end.0) => Some(ServedRecord::Kept { db, epoch, through: *end }),
                _ => None,
            },
            TailEnd::Lost { frontier } => Some(ServedRecord::Revoked { db, epoch, frontier: *frontier }),
            TailEnd::Unrelated => None,
        }
    }

    /// Record every raise, including one over a previously recorded loss.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.invariant(),
        ensures out == (if self.cell((db, epoch.0)).owes(position) {
            Some(ServedRecord::Claim { db, epoch, base, position })
        } else { None })
    ))]
    pub fn claim(&self, db: DatabaseId, epoch: WriterEpoch, base: Lsn, position: Lsn) -> Option<ServedRecord> {
        if self.lookup(db, epoch).owes_claim(position) {
            Some(ServedRecord::Claim { db, epoch, base, position })
        } else {
            None
        }
    }

    /// Refuse every position above the loss even after the first incident.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.invariant(),
        ensures out == match self.cell((db, epoch.0)).frontier() {
            Some(f) if f.0 < position.0 => Some(f),
            _ => None,
        }
    ))]
    pub fn above_loss(&self, db: DatabaseId, epoch: WriterEpoch, position: Lsn) -> Option<Lsn> {
        match self.lookup(db, epoch).loss() {
            Some(f) if rows_step::above_frontier(position.0, f.0) => Some(f),
            _ => None,
        }
    }

    /// Every incident in log order, including across different databases.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.feed()))]
    pub fn incidents(&self) -> &[RevocationIncident] {
        self.incidents.as_slice()
    }
}
