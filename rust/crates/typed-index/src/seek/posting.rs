//! The steps of a batch over indexed tables. A put, a delete and an erase of a row all go through [`RowBatch::change`],
//! which publishes the row's identity at the batch's position in the same step.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{index_key::ordered_bytes, row_key::split_key};

#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_storage_encoding::{index_key::ordered_spec, row_key::row_key_spec};

/// One index entry a batch writes. Every entry names the `place` of the row it indexes: where its table is placed
/// (SHARD-v2), the entry lies at that place, as the row does.
#[cfg_attr(not(typed_area), derive(Clone, Debug, PartialEq, Eq))]
pub enum Entry<Table> {
    /// Puts the entry at `key` of `index`, naming the row at storage key `row`.
    Put { index: Table, key: Vec<u8>, row: Vec<u8>, place: Vec<u8> },
    /// Erases the entry at `key` of `index`.
    Erase { index: Table, key: Vec<u8>, place: Vec<u8> },
    /// Ends the entry at `key` of `index` from the batch on, as a delete ends a row: reads at earlier cuts keep it.
    End { index: Table, key: Vec<u8>, place: Vec<u8> },
}

impl<Table> Entry<Table> {
    /// Dispatch the exact table and owned bytes to their operation constructor.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
        requires match self {
            Entry::Put { index, key, row, place } => call_requires(put, (index, key, row, place)),
            Entry::Erase { index, key, place } => call_requires(erase, (index, key, place)),
            Entry::End { index, key, place } => call_requires(end, (index, key, place)),
        },
        ensures match self {
            Entry::Put { index, key, row, place } => call_ensures(put, (index, key, row, place), out),
            Entry::Erase { index, key, place } => out matches Ok(op) && call_ensures(erase, (index, key, place), op),
            Entry::End { index, key, place } => out matches Ok(op) && call_ensures(end, (index, key, place), op),
        },
    ))]
    pub fn lower<Op, Error>(
        self,
        put: impl FnOnce(Table, Vec<u8>, Vec<u8>, Vec<u8>) -> Result<Op, Error>,
        erase: impl FnOnce(Table, Vec<u8>, Vec<u8>) -> Op,
        end: impl FnOnce(Table, Vec<u8>, Vec<u8>) -> Op,
    ) -> Result<Op, Error> {
        match self {
            Entry::Put { index, key, row, place } => put(index, key, row, place),
            Entry::Erase { index, key, place } => Ok(erase(index, key, place)),
            Entry::End { index, key, place } => Ok(end(index, key, place)),
        }
    }
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
// lean-link: change_posting = RTDB.Core.ChangePosting.stamp
pub open spec fn position_spec(position: nat) -> Seq<u8> {
    seq![
        (position / 72057594037927936) as u8, (position / 281474976710656) as u8,
        (position / 1099511627776) as u8, (position / 4294967296) as u8,
        (position / 16777216) as u8, (position / 65536) as u8,
        (position / 256) as u8, position as u8,
    ]
}

// lean-link: change_posting = RTDB.Core.ChangePosting.key
pub open spec fn changes_key_spec(place: Seq<u8>, position: u64, id: Seq<u8>) -> Seq<u8> {
    ordered_spec(place) + position_spec(position as nat) + id
}

/// What the final mandatory entry publishes. The caller chooses the changes index.
// lean-link: change_posting = RTDB.Core.ChangePosting.published
pub open spec fn published_spec<Table>(
    changes: Table, place: Seq<u8>, position: u64, id: Seq<u8>, storage_key: Seq<u8>,
    index: Table, key: Seq<u8>, row: Seq<u8>, at_place: Seq<u8>,
) -> bool {
    index == changes && key == changes_key_spec(place, position, id)
        && row == storage_key && at_place == place
}
}

/// The `changes` entry of the row `id` at `place` for the batch at `position`.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    ensures out@ == changes_key_spec(place@, position, id@),
))]
pub fn changes_key(place: &[u8], position: u64, id: &[u8]) -> Vec<u8> {
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! {
        assert((position >> 56) == position / 72057594037927936u64) by(bit_vector);
        assert((position >> 48) == position / 281474976710656u64) by(bit_vector);
        assert((position >> 40) == position / 1099511627776u64) by(bit_vector);
        assert((position >> 32) == position / 4294967296u64) by(bit_vector);
        assert((position >> 24) == position / 16777216u64) by(bit_vector);
        assert((position >> 16) == position / 65536u64) by(bit_vector);
        assert((position >> 8) == position / 256u64) by(bit_vector);
    }
    let mut key = Vec::with_capacity(place.len().saturating_add(10).saturating_add(id.len()));
    ordered_bytes(place, &mut key);
    key.extend_from_slice(&[
        (position >> 56) as u8, (position >> 48) as u8, (position >> 40) as u8, (position >> 32) as u8,
        (position >> 24) as u8, (position >> 16) as u8, (position >> 8) as u8, position as u8,
    ]);
    key.extend_from_slice(id);
    key
}

/// One row of an indexed table that a batch changes. Only [`RowBatch::change`] makes one, and it adds the row's change
/// entry in the same step.
pub struct ChangedRow<Name> { table: Name, key: Vec<u8> }

/// One step of a batch, in the order the batch writes them.
pub enum Step<Name, Table, Edit, Note, Other> {
    /// Changes a row as `Edit` says.
    Row(ChangedRow<Name>, Edit, Note),
    /// Writes an index entry.
    Entry(Entry<Table>, Note),
    /// Changes no row of an indexed table.
    Other(Other),
}

/// The steps that one batch takes at its position. A row of an indexed table changes only through [`Self::change`], so
/// each changed row has its change entry behind it.
pub struct RowBatch<Name, Table, Edit, Note, Other> {
    position: u64,
    steps: Vec<Step<Name, Table, Edit, Note, Other>>,
}

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// `posted` is the change entry's key for the row at storage key `key`, at `position`. The place fits the two bytes of
/// its length, so the key names this row alone. Lean `RTDB.Core.ChangePosting.ChangeOf`.
// lean-link: change_posting = RTDB.Core.ChangePosting.ChangeOf
pub open spec fn change_of(key: Seq<u8>, position: u64, posted: Seq<u8>) -> bool {
    exists|place: Seq<u8>, id: Seq<u8>| key == #[trigger] row_key_spec(place, id)
        && posted == changes_key_spec(place, position, id)
}

/// The key and the row that an entry puts.
pub open spec fn put_of<Table>(entry: Entry<Table>) -> Option<(Seq<u8>, Seq<u8>)> {
    match entry { Entry::Put { index: _, key, row, place: _ } => Some((key@, row@)), _ => None }
}

/// Behind each changed row lies an entry that puts its change. `rows` has the storage key of the row that each step
/// changes, and `puts` the key and the row of each entry put.
// lean-link: change_posting = RTDB.Core.ChangePosting.EveryRowPosted
pub open spec fn every_row_posted(rows: Seq<Option<Seq<u8>>>, puts: Seq<Option<(Seq<u8>, Seq<u8>)>>, position: u64) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> #[trigger] row_posted(rows, puts, position, i)
}

// lean-link: change_posting
pub open spec fn row_posted(rows: Seq<Option<Seq<u8>>>, puts: Seq<Option<(Seq<u8>, Seq<u8>)>>, position: u64, i: int) -> bool {
    match rows[i] {
        Some(key) => exists|j: int| i < j < puts.len() && posts_row(#[trigger] puts[j], key, position),
        None => true,
    }
}

// lean-link: change_posting
pub open spec fn posts_row(put: Option<(Seq<u8>, Seq<u8>)>, key: Seq<u8>, position: u64) -> bool {
    match put { Some(entry) => entry.1 == key && change_of(key, position, entry.0), None => false }
}

impl<Name> ChangedRow<Name> {
    pub closed spec fn named(&self) -> (Name, Seq<u8>) { (self.table, self.key@) }
}

impl<Name, Table, Edit, Note, Other> Step<Name, Table, Edit, Note, Other> {
    pub open spec fn row(self) -> Option<Seq<u8>> {
        match self { Step::Row(row, _, _) => Some(row.named().1), _ => None }
    }

    pub open spec fn put(self) -> Option<(Seq<u8>, Seq<u8>)> {
        match self { Step::Entry(entry, _) => put_of(entry), _ => None }
    }
}

pub open spec fn rows_of<Name, Table, Edit, Note, Other>(steps: Seq<Step<Name, Table, Edit, Note, Other>>) -> Seq<Option<Seq<u8>>> {
    Seq::new(steps.len(), |i: int| steps[i].row())
}

pub open spec fn puts_of<Name, Table, Edit, Note, Other>(steps: Seq<Step<Name, Table, Edit, Note, Other>>) -> Seq<Option<(Seq<u8>, Seq<u8>)>> {
    Seq::new(steps.len(), |i: int| steps[i].put())
}

pub open spec fn all_posted<Name, Table, Edit, Note, Other>(steps: Seq<Step<Name, Table, Edit, Note, Other>>, position: u64) -> bool {
    every_row_posted(rows_of(steps), puts_of(steps), position)
}

/// Steps added behind a batch leave its rows posted, and need their own entries.
proof fn still_posted<Name, Table, Edit, Note, Other>(
    before: Seq<Step<Name, Table, Edit, Note, Other>>, after: Seq<Step<Name, Table, Edit, Note, Other>>, position: u64,
)
    requires
        all_posted(before, position),
        before.len() <= after.len(),
        forall|i: int| 0 <= i < before.len() ==> #[trigger] after[i] == before[i],
        forall|i: int| before.len() <= i < after.len() ==> #[trigger] row_posted(rows_of(after), puts_of(after), position, i),
    ensures all_posted(after, position),
{
    let (rows, puts) = (rows_of(after), puts_of(after));
    assert forall|i: int| 0 <= i < rows.len() implies #[trigger] row_posted(rows, puts, position, i) by {
        if i < before.len() {
            assert(row_posted(rows_of(before), puts_of(before), position, i));
            assert(after[i] == before[i]);
            if let Some(key) = rows[i] {
                let j = choose|j: int| i < j < puts_of(before).len() && posts_row(#[trigger] puts_of(before)[j], key, position);
                assert(after[j] == before[j]);
                assert(posts_row(puts[j], key, position));
            }
        }
    }
}

impl<Name, Table, Edit, Note, Other> RowBatch<Name, Table, Edit, Note, Other> {
    pub closed spec fn at(&self) -> u64 { self.position }

    pub closed spec fn taken(&self) -> Seq<Step<Name, Table, Edit, Note, Other>> { self.steps@ }

    #[verifier::type_invariant]
    closed spec fn posted(&self) -> bool { all_posted(self.steps@, self.position) }
}

pub open spec fn change_index<Table>(start: int, put_place: Option<Entry<Table>>) -> int {
    start + if put_place.is_some() { 2int } else { 1int }
}
}

/// `batch`, then one step for each entry, in order.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out@.len() == batch@.len() + entries@.len(),
    forall|i: int| 0 <= i < batch@.len() ==> #[trigger] out@[i] == batch@[i],
    forall|i: int| 0 <= i < entries@.len() ==>
        #[trigger] out@[batch@.len() + i] == Step::<Name, Table, Edit, Note, Other>::Entry(entries@[i], note),
))]
fn with_entries<Name, Table, Edit, Note: Copy, Other>(
    batch: Vec<Step<Name, Table, Edit, Note, Other>>, entries: Vec<Entry<Table>>, note: Note,
) -> Vec<Step<Name, Table, Edit, Note, Other>> {
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof_decl! {
        let ghost made = batch@;
        let ghost all = entries@;
    }
    let mut steps = batch;
    let mut pending = entries.into_iter();
    #[cfg(all(verus_keep_ghost, typed_area))]
    proof! { assert(all.skip(0) =~= all); }
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(invariant
        made.len() <= steps@.len() <= made.len() + all.len(),
        forall|i: int| 0 <= i < made.len() ==> #[trigger] steps@[i] == made[i],
        forall|i: int| 0 <= i < steps@.len() - made.len() ==>
            #[trigger] steps@[made.len() + i] == Step::<Name, Table, Edit, Note, Other>::Entry(all[i], note),
        IteratorSpec::remaining(&pending) == all.skip(steps@.len() - made.len()),
        IteratorSpec::obeys_prophetic_iter_laws(&pending),
        IteratorSpec::decrease(&pending) is Some,
        made == batch@,
        all == entries@,
        decreases IteratorSpec::decrease(&pending)->Some_0,
    ))]
    loop {
        let Some(entry) = pending.next() else { return steps };
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { assert(entry == all[steps@.len() - made.len()]); }
        steps.push(Step::Entry(entry, note));
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl<Name> ChangedRow<Name> {
    /// The row's table and storage key.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures (out.0, out.1@) == self.named()))]
    pub fn into_parts(self) -> (Name, Vec<u8>) { (self.table, self.key) }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_verify)]
impl<Name, Table, Edit, Note: Copy, Other> RowBatch<Name, Table, Edit, Note, Other> {
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out.at() == position, out.taken().len() == 0))]
    pub fn new(position: u64) -> Self {
        Self { position, steps: Vec::new() }
    }

    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out.at() == position, out.taken().len() == 0))]
    pub fn with_capacity(position: u64, capacity: usize) -> Self {
        Self { position, steps: Vec::with_capacity(capacity) }
    }

    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures out == self.at()))]
    pub fn position(&self) -> u64 { self.position }

    /// The batch, then a step that changes no row of an indexed table.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.at() == self.at(),
        out.taken() == self.taken().push(Step::Other(op)),
    ))]
    pub fn other(self, op: Other) -> Self {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { use_type_invariant(&self); }
        let Self { position, mut steps } = self;
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost before = steps@; }
        steps.push(Step::Other(op));
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { still_posted(before, steps@, position); }
        Self { position, steps }
    }

    /// The batch, then an index entry that goes with no change of its row, as the end of a lapsed expiry entry.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out.at() == self.at(),
        out.taken() == self.taken().push(Step::Entry(entry, note)),
    ))]
    pub fn entry(self, entry: Entry<Table>, note: Note) -> Self {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { use_type_invariant(&self); }
        let Self { position, mut steps } = self;
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost before = steps@; }
        steps.push(Step::Entry(entry, note));
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { still_posted(before, steps@, position); }
        Self { position, steps }
    }

    /// The batch, then one change of the row at storage key `key` of `table` with all its entries, in order: its place
    /// (a put only), its change in `changes`, then its unit and expiry entries. `None` for a key that names no row.
    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out matches Some(next) ==> {
            let start = self.taken().len() as int;
            let change = change_index(start, put_place);
            &&& next.at() == self.at()
            &&& next.taken().len() == change + 1 + additional@.len()
            &&& next.taken().take(start) == self.taken()
            &&& next.taken()[start] matches Step::Row(row, done, _) && row.named() == (table, key@) && done == edit
            &&& put_place matches Some(place) ==> next.taken()[start + 1] == Step::<Name, Table, Edit, Note, Other>::Entry(place, note)
            &&& next.taken()[change] matches Step::Entry(Entry::Put { index, key: posted, row, place }, _)
                && exists|id: Seq<u8>| key@ == #[trigger] row_key_spec(place@, id)
                    && published_spec(changes, place@, self.at(), id, key@, index, posted@, row@, place@)
            &&& posts_row(next.taken()[change].put(), key@, self.at())
            &&& forall|i: int| 0 <= i < additional@.len() ==>
                #[trigger] next.taken()[change + 1 + i] == Step::<Name, Table, Edit, Note, Other>::Entry(additional@[i], note)
        },
    ))]
    pub fn change(
        self, table: Name, changes: Table, key: Vec<u8>, edit: Edit, note: Note,
        put_place: Option<Entry<Table>>, additional: Vec<Entry<Table>>,
    ) -> Option<Self> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { use_type_invariant(&self); }
        let Self { position, mut steps } = self;
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost orig_key = key@; let ghost mut saved_id: Seq<u8> = Seq::empty(); }
        let (change, row) = {
            let (place, id) = split_key(&key)?;
            let mut row = Vec::with_capacity(key.len());
            row.extend_from_slice(&key);
            let posted = changes_key(&place, position, id);
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                saved_id = id@;
                assert(row@ =~= orig_key);
                assert(published_spec(changes, place@, position, saved_id, orig_key, changes, posted@, row@, place@));
                assert(orig_key == row_key_spec(place@, saved_id));
                assert(change_of(orig_key, position, posted@));
            }
            let entry = Entry::Put { index: changes, key: posted, row, place };
            #[cfg(all(verus_keep_ghost, typed_area))]
            proof! {
                assert(posts_row(put_of(entry), orig_key, position));
                assert(entry == (Entry::Put { index: changes, key: posted, row, place }));
                assert(orig_key == row_key_spec(place@, saved_id));
                assert(published_spec(changes, place@, position, saved_id, orig_key, changes, posted@, row@, place@));
            }
            (entry, ChangedRow { table, key })
        };
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! {
            let ghost before = steps@;
            let ghost start = before.len() as int;
            let ghost at = start + if put_place.is_some() { 2int } else { 1int };
            let ghost all = additional@;
            let ghost named = row.named().1;
        }
        steps.push(Step::Row(row, edit, note));
        if let Some(place) = put_place {
            steps.push(Step::Entry(place, note));
        }
        steps.push(Step::Entry(change, note));
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof_decl! { let ghost made = steps@; }
        let steps = with_entries(steps, additional, note);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let (rows, puts) = (rows_of(steps@), puts_of(steps@));
            assert(named == orig_key);
            assert(made[at] == Step::<Name, Table, Edit, Note, Other>::Entry(change, note));
            assert(steps@[at] == made[at]);
            assert(puts[at] == put_of(change));
            assert(posts_row(puts[at], named, position));
            if let Step::Entry(Entry::Put { index, key: posted, row: r, place }, _) = steps@[at] {
                assert(orig_key == row_key_spec(place@, saved_id));
                assert(published_spec(changes, place@, position, saved_id, orig_key, index, posted@, r@, place@));
            }
            assert(row_posted(rows, puts, position, start)) by {
                assert(steps@[start] == made[start]);
                assert(rows[start] == Some(named));
                assert(start < at && at < puts.len());
                assert(posts_row(puts[at], named, position));
            }
            assert forall|i: int| before.len() <= i < steps@.len() implies #[trigger] row_posted(rows, puts, position, i) by {
                if i == start {
                    assert(row_posted(rows, puts, position, start));
                } else if i < made.len() {
                    assert(steps@[i] == made[i]);
                    assert(rows[i] is None);
                } else {
                    assert(steps@[made.len() + (i - made.len())] == Step::<Name, Table, Edit, Note, Other>::Entry(all[i - made.len()], note));
                    assert(rows[i] is None);
                }
            }
            still_posted(before, steps@, position);
            assert(steps@.take(start) =~= before);
            assert(made.len() == at + 1);
            assert(steps@[start] == made[start]);
            if put_place.is_some() {
                assert(steps@[start + 1] == made[start + 1]);
            }
            assert forall|i: int| 0 <= i < all.len() implies
                #[trigger] steps@[at + 1 + i] == Step::<Name, Table, Edit, Note, Other>::Entry(all[i], note) by {
                assert(steps@[made.len() + i] == Step::<Name, Table, Edit, Note, Other>::Entry(all[i], note));
            }
        }
        let next = Self { position, steps };
        let out = Some(next);
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! {
            let ghost idx = self.taken().len() as int + if put_place.is_some() { 2int } else { 1int };
            assert(idx == at);
            assert(next.taken()[idx] == next.taken()[at]);
            if let Step::Entry(Entry::Put { index, key: posted, row: r, place }, _) = next.taken()[idx] {
                assert(key@ == row_key_spec(place@, saved_id));
                assert(published_spec(changes, place@, self.at(), saved_id, key@, index, posted@, r@, place@));
            }
            assert(out matches Some(n) ==> (n.taken()[idx] matches Step::Entry(Entry::Put { index, key: posted, row: r, place }, _)
                && exists|id: Seq<u8>| key@ == #[trigger] row_key_spec(place@, id)
                    && published_spec(changes, place@, self.at(), id, key@, index, posted@, r@, place@)));
        }
        out
    }

    #[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
        out@ == self.taken(),
        all_posted(out@, self.at()),
    ))]
    pub fn into_steps(self) -> Vec<Step<Name, Table, Edit, Note, Other>> {
        #[cfg(all(verus_keep_ghost, typed_area))]
        proof! { use_type_invariant(&self); }
        self.steps
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_change_keeps_the_decoded_place_and_posts_the_original_row_key() {
        let id = b"\0id\xff";
        for place in [b"".as_slice(), b"p", b"a\0\0b", b"\0\xff"] {
            let key = rtdb_schema::model::encode_row_key(place, id);
            let batch = RowBatch::<u8, u8, (), u8, ()>::new(u64::MAX);
            let steps = batch.change(1, 2, key.clone(), (), 5, None, Vec::new()).unwrap().into_steps();
            let [Step::Row(row, (), 5), Step::Entry(Entry::Put { index: 2, key: posted, row: named, place: at }, 5)]
                = steps.as_slice() else { panic!() };
            assert_eq!(row.key, key);
            assert_eq!(named, &key);
            assert_eq!(at.as_slice(), place);
            assert_eq!(posted, &changes_key(place, u64::MAX, id));
        }
    }
}
