//! The state after a commit is the state after a replay of the same records, and the conflict check sees every row that changed.
//!
//! `Folds` says how each part of the state takes a change. What it requires of them is proved for each part in its own area, and
//! `sound` names all of it. `State` has the parts that `TransactState::install` installs.

use crate::one_step::{rows_of, GroupChange, RecordChange};
use vstd::prelude::*;

verus! {

pub ghost struct State<Table, Meta, Rest> {
    /// The live rows, their index entries, the registry and the clock.
    pub rows: Table,
    pub meta: Meta,
    /// The catalog of files and the owed erase.
    pub rest: Rest,
}

type Change<Rows, Meta, Event, Notice> = RecordChange<(), Rows, Meta, Event, Notice>;

pub ghost struct Folds<
    #[verifier::reject_recursive_types] Table,
    #[verifier::reject_recursive_types] Rows,
    #[verifier::reject_recursive_types] Meta,
    #[verifier::reject_recursive_types] Event,
    #[verifier::reject_recursive_types] Notice,
    #[verifier::reject_recursive_types] Rest,
    #[verifier::reject_recursive_types] Record,
> {
    /// `HeadState::recorded`: the rows after the writes of a group.
    pub rows: spec_fn(Table, Seq<Rows>) -> Table,
    /// `Meta` under a keeper bound (`DbHead::witnessed`).
    pub witnessed: spec_fn(Meta, int) -> Meta,
    /// What the events and the notice of an erase do to the state that its record leaves (`install_head`).
    pub erased: spec_fn(State<Table, Meta, Rest>, Seq<Event>, Option<Notice>) -> State<Table, Meta, Rest>,
    /// What a record changes in a state (`stage_record` and `TransactState::change`).
    pub staged: spec_fn(State<Table, Meta, Rest>, Record) -> Change<Rows, Meta, Event, Notice>,
}

impl<Table, Rows, Meta, Event, Notice, Rest, Record> Folds<Table, Rows, Meta, Event, Notice, Rest, Record> {
    pub(crate) open spec fn told(self, state: State<Table, Meta, Rest>, bound: int) -> State<Table, Meta, Rest> {
        State { meta: (self.witnessed)(state.meta, bound), ..state }
    }

    /// `TransactState::install`.
    pub(crate) open spec fn installed(
        self, state: State<Table, Meta, Rest>, group: GroupChange<(), Rows, Meta, Event, Notice>, bound: int,
    ) -> State<Table, Meta, Rest> {
        let left = State { rows: (self.rows)(state.rows, group.rows@), meta: (self.witnessed)(group.meta, bound), rest: state.rest };
        (self.erased)(left, group.events@, group.owed)
    }

    /// The state after one record that a replay reads, whose frame carried `bound`.
    pub(crate) open spec fn replayed_one(self, state: State<Table, Meta, Rest>, record: Record, bound: int) -> State<Table, Meta, Rest> {
        let before = self.told(state, bound);
        let change = (self.staged)(before, record);
        (self.erased)(
            State { rows: (self.rows)(before.rows, seq![change.rows]), meta: change.meta, rest: before.rest }, change.events@, change.owed,
        )
    }

    #[verifier::opaque]
    pub(crate) open spec fn replayed(self, state: State<Table, Meta, Rest>, log: Seq<Record>, bounds: Seq<int>) -> State<Table, Meta, Rest>
        decreases log.len(),
    {
        if log.len() == 0 { state } else {
            self.replayed_one(self.replayed(state, log.drop_last(), bounds.drop_last()), log.last(), bounds.last())
        }
    }

    /// The state that the writer decided the record at `at` over: the ones before it are staged, and no bound of theirs is known.
    pub(crate) open spec fn decided_over(
        self, state: State<Table, Meta, Rest>, changes: Seq<Change<Rows, Meta, Event, Notice>>, at: int,
    ) -> State<Table, Meta, Rest> {
        if at <= 0 { state } else {
            State { rows: (self.rows)(state.rows, rows_of(changes.take(at))), meta: changes[at - 1].meta, rest: state.rest }
        }
    }

    pub(crate) open spec fn sound(self) -> bool {
        // Areas `live_install`, `section_group` and `segment_boundary`: a group of writes is its writes one after another.
        &&& forall|table: Table, first: Seq<Rows>, then: Seq<Rows>|
            #[trigger] (self.rows)((self.rows)(table, first), then) == (self.rows)(table, first + then)
        // `install_head` and `fold_owed` do nothing without an event and a notice.
        &&& forall|state: State<Table, Meta, Rest>, events: Seq<Event>| events.len() == 0
            ==> #[trigger] (self.erased)(state, events, None::<Notice>) == state
        // Area `replayed_witness`: the bound of a head only rises.
        &&& forall|meta: Meta, one: int, two: int|
            #[trigger] (self.witnessed)((self.witnessed)(meta, one), two) == (self.witnessed)(meta, if one < two { two } else { one })
    }

    /// The state decides `record` alike under `bound` and without it, but for the bound itself.
    ///
    /// The writer learns the bounds of a group's frames only when it appends them, so this is asked for each record at the bound
    /// that a replay has folded by then. It does not hold for every bound: one at or past the fence of a pin that is armed on the
    /// record's own key frees the pin first. A group with such a bound is not sent (`HeadDecision::settles_before`). Nothing else
    /// that a transaction stages reads the bound: a pin is placed by a control record, which is not in a promoted group. This is
    /// read in the source and not proved here.
    pub(crate) open spec fn is_blind(self, state: State<Table, Meta, Rest>, record: Record, bound: int) -> bool {
        let told = (self.staged)(self.told(state, bound), record);
        let untold = (self.staged)(state, record);
        told.rows == untold.rows && told.events@ == untold.events@ && told.owed == untold.owed
            && told.meta == (self.witnessed)(untold.meta, bound)
    }

    /// Of a group, [`Self::is_blind`] for each record at the bound that its frame and the ones before it leave.
    pub(crate) open spec fn is_blind_to_its_log(
        self, state: State<Table, Meta, Rest>, known: int, changes: Seq<Change<Rows, Meta, Event, Notice>>,
        log: Seq<Record>, bounds: Seq<int>,
    ) -> bool {
        forall|i: int| 0 <= i < log.len()
            ==> self.is_blind(self.decided_over(state, changes, i), #[trigger] log[i], newest(known, bounds.take(i + 1)))
    }
}

#[verifier::opaque]
pub(crate) open spec fn newest(from: int, bounds: Seq<int>) -> int
    decreases bounds.len(),
{
    if bounds.len() == 0 { from } else {
        let earlier = newest(from, bounds.drop_last());
        if earlier < bounds.last() { bounds.last() } else { earlier }
    }
}

proof fn a_plain_replay<Table, Rows, Meta, Event, Notice, Rest, Record>(
    folds: Folds<Table, Rows, Meta, Event, Notice, Rest, Record>, state: State<Table, Meta, Rest>, known: int,
    changes: Seq<Change<Rows, Meta, Event, Notice>>, log: Seq<Record>, bounds: Seq<int>,
)
    requires
        folds.sound(), folds.is_blind_to_its_log(state, known, changes, log, bounds),
        folds.told(state, known) == state,
        0 < log.len() == changes.len() == bounds.len(),
        forall|i: int| 0 <= i < log.len()
            ==> #[trigger] changes[i] == (folds.staged)(folds.decided_over(state, changes, i), log[i]),
        forall|i: int| 0 <= i < log.len() - 1 ==> (#[trigger] changes[i]).is_plain(),
    ensures
        folds.replayed(state, log, bounds) == (folds.erased)(
            State {
                rows: (folds.rows)(state.rows, rows_of(changes)),
                meta: (folds.witnessed)(changes.last().meta, newest(known, bounds)),
                rest: state.rest,
            },
            changes.last().events@, changes.last().owed,
        ),
    decreases log.len(),
{
    reveal(Folds::replayed);
    reveal(newest);
    let n = log.len() - 1;
    let earlier = newest(known, bounds.drop_last());
    let over = folds.decided_over(state, changes, n);
    let before = folds.replayed(state, log.drop_last(), bounds.drop_last());
    if n == 0 {
        assert(newest(known, bounds.drop_last()) == known);
        assert(before == folds.told(over, earlier));
        assert(rows_of(changes) =~= seq![changes[0].rows]);
    } else {
        let head = changes.drop_last();
        assert forall|i: int| 0 <= i < n implies #[trigger] head[i] == (folds.staged)(folds.decided_over(state, head, i), log.drop_last()[i]) by {
            assert(head[i] == changes[i]);
            assert(head.take(i) =~= changes.take(i));
            if i > 0 { assert(head[i - 1] == changes[i - 1]); }
        }
        assert forall|i: int| 0 <= i < n - 1 implies (#[trigger] head[i]).is_plain() by { assert(head[i] == changes[i]); }
        assert forall|i: int| 0 <= i < n implies folds.is_blind(
            folds.decided_over(state, head, i), #[trigger] log.drop_last()[i], newest(known, bounds.drop_last().take(i + 1)),
        ) by {
            assert(log.drop_last()[i] == log[i]);
            assert(head.take(i) =~= changes.take(i));
            if i > 0 { assert(head[i - 1] == changes[i - 1]); }
            assert(bounds.drop_last().take(i + 1) =~= bounds.take(i + 1));
        }
        a_plain_replay(folds, state, known, head, log.drop_last(), bounds.drop_last());
        assert(changes[n - 1].is_plain());
        assert(head.last() == changes[n - 1]);
        assert(changes.take(n) =~= head);
        assert(before == folds.told(over, earlier));
        assert(rows_of(changes) =~= rows_of(head) + seq![changes[n].rows]);
        assert((folds.rows)((folds.rows)(state.rows, rows_of(head)), seq![changes[n].rows]) == (folds.rows)(state.rows, rows_of(changes)));
    }
    // The bound of this frame joins the earlier ones, and the record decides the same under them.
    let bound = bounds.last();
    let joined = newest(known, bounds);
    let told = folds.told(before, bound);
    assert((folds.witnessed)((folds.witnessed)(over.meta, earlier), bound) == (folds.witnessed)(over.meta, joined));
    assert(told == folds.told(over, joined));
    assert(bounds.take(n + 1) =~= bounds);
    assert(folds.is_blind(over, log[n], joined));
    let change = (folds.staged)(folds.told(over, joined), log.last());
    assert(changes[n] == (folds.staged)(over, log[n]));
    assert(change.rows == changes[n].rows && change.meta == (folds.witnessed)(changes[n].meta, joined));
}

/// ONE-STEP-1: the state after a commit is the state after a replay of the same record. For a group of commits it is the state
/// after a replay of its records one by one, each with the bound that its frame carried. `changes` are what the writer staged,
/// each over the ones before it, and `group` is what it installs once the frames are acknowledged.
proof fn a_commit_is_its_replay<Table, Rows, Meta, Event, Notice, Rest, Record>(
    folds: Folds<Table, Rows, Meta, Event, Notice, Rest, Record>, state: State<Table, Meta, Rest>, known: int,
    group: GroupChange<(), Rows, Meta, Event, Notice>, changes: Seq<Change<Rows, Meta, Event, Notice>>,
    log: Seq<Record>, bounds: Seq<int>,
)
    requires
        folds.sound(), folds.is_blind_to_its_log(state, known, changes, log, bounds),
        folds.told(state, known) == state,
        group.holds(changes),
        log.len() == changes.len() == bounds.len(),
        forall|i: int| 0 <= i < log.len()
            ==> #[trigger] changes[i] == (folds.staged)(folds.decided_over(state, changes, i), log[i]),
    ensures folds.installed(state, group, newest(known, bounds)) == folds.replayed(state, log, bounds),
{
    a_plain_replay(folds, state, known, changes, log, bounds);
}

/// Of a write, the keys that the conflict check compares, as `ReadFootprint::of` gives them.
pub(crate) open spec fn is_seen<Table, Rows, Key, Value>(
    after: spec_fn(Table, Seq<Rows>) -> Table, value: spec_fn(Table, Key) -> Value, touches: spec_fn(Rows, Key) -> bool,
) -> bool {
    // Area `write_touch`.
    forall|table: Table, write: Rows, key: Key| #![trigger value(after(table, seq![write]), key)]
        value(after(table, seq![write]), key) != value(table, key) ==> touches(write, key)
}

/// ONE-STEP-2: a key whose value a group changed is touched by one of the writes that the group installs, and those are the
/// writes whose footprints the conflict check keeps. So no later decision that read the key passes unseen.
#[verifier::rlimit(30)]
proof fn a_changed_key_is_seen<Table, Rows, Meta, Event, Notice, Key, Value>(
    after: spec_fn(Table, Seq<Rows>) -> Table, value: spec_fn(Table, Key) -> Value, touches: spec_fn(Rows, Key) -> bool,
    table: Table, group: GroupChange<(), Rows, Meta, Event, Notice>, changes: Seq<Change<Rows, Meta, Event, Notice>>, key: Key,
)
    requires
        is_seen(after, value, touches),
        after(table, Seq::empty()) == table,
        forall|first: Seq<Rows>, then: Seq<Rows>| after(after(table, first), then) == #[trigger] after(table, first + then),
        group.holds(changes),
        value(after(table, group.rows@), key) != value(table, key),
    ensures exists|i: int| 0 <= i < changes.len() && touches((#[trigger] changes[i]).rows, key),
{
    let at = the_write_that_changed(after, value, touches, table, group.rows@, key);
    assert(group.rows@[at] == changes[at].rows);
}

#[verifier::rlimit(30)]
proof fn the_write_that_changed<Table, Rows, Key, Value>(
    after: spec_fn(Table, Seq<Rows>) -> Table, value: spec_fn(Table, Key) -> Value, touches: spec_fn(Rows, Key) -> bool,
    table: Table, writes: Seq<Rows>, key: Key,
) -> (at: int)
    requires
        is_seen(after, value, touches),
        after(table, Seq::empty()) == table,
        forall|first: Seq<Rows>, then: Seq<Rows>| after(after(table, first), then) == #[trigger] after(table, first + then),
        value(after(table, writes), key) != value(table, key),
    ensures 0 <= at < writes.len(), touches(writes[at], key),
    decreases writes.len(),
{
    if writes.len() == 0 {
        assert(writes =~= Seq::empty());
        0
    } else {
        let earlier = writes.drop_last();
        assert(earlier + seq![writes.last()] =~= writes);
        let before = after(table, earlier);
        assert(after(before, seq![writes.last()]) == after(table, writes));
        if value(before, key) != value(table, key) {
            the_write_that_changed(after, value, touches, table, earlier, key)
        } else {
            writes.len() - 1
        }
    }
}

/// ONE-STEP-3: a group that takes an erase beside another record is not made, so an erase acts on the head that it leaves.
fn an_erase_stands_alone(first: RecordChange<u64, u64, u64, u64, u64>, second: RecordChange<u64, u64, u64, u64, u64>)
    requires !first.is_plain() || !second.is_plain(),
{
    let ghost changes = seq![first];
    let group = GroupChange::first(first);
    let both = group.then(second, |one: u64, two: u64| -> (out: Option<u64>) { Some(two) });
    proof {
        if both is Some {
            assert(both->0.holds(changes.push(second)));
            assert(changes.push(second)[0] == first && changes.push(second)[1] == second);
            assert(false);
        }
    }
    assert(both is None);
}

}
