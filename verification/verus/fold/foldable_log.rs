// The checkpoint-replay square, the Verus form of Lean `Logkeeper.Recovery.FoldableLog`.
//
// A log owes two local equations: a checkpoint opens to a state that agrees with the one it was taken of, and one record
// keeps agreeing states agreeing. `commutes` gives the square over every prefix and suffix, and `visited_checkpoint` over
// the positions a production `Replayed` visited, whose image may already hold some of them.
//
// `ReceiptLog` is the log of retry receipts whose image lost rows below its own floor
// (Lean `RTDB.Core.Resolve.Retained.receiptLog`).
//
// Boundary facts, stated and not proved here:
// - the state changed at each visited position as `visit_step` says (`laws.rs`);
// - the opened image decodes to the checkpoint of the fold through its cut.
use crate::laws::{visit_step, visited_fold};
use crate::replay::Replayed;
use vstd::prelude::*;

verus! {

pub trait FoldableLog: Sized {
    type Event;
    type State;
    type Checkpoint;

    spec fn init(self) -> Self::State;

    spec fn step(self, state: Self::State, event: Self::Event) -> Self::State;

    spec fn checkpoint(self, state: Self::State) -> Self::Checkpoint;

    spec fn restore(self, image: Self::Checkpoint) -> Self::State;

    /// No reader and no later record tells the left state from the right one.
    spec fn agree(self, left: Self::State, right: Self::State) -> bool;

    proof fn checkpoint_sound(self, state: Self::State)
        ensures self.agree(self.restore(self.checkpoint(state)), state);

    proof fn step_homomorphism(self, left: Self::State, right: Self::State, event: Self::Event)
        requires self.agree(left, right),
        ensures self.agree(self.step(left, event), self.step(right, event));
}

pub open spec fn stepper<L: FoldableLog>(log: L) -> spec_fn(L::State, L::Event) -> L::State {
    |state: L::State, event: L::Event| log.step(state, event)
}

pub open spec fn folded<L: FoldableLog>(log: L, events: Seq<L::Event>) -> L::State {
    events.fold_left(log.init(), stepper(log))
}

pub open spec fn folded_from<L: FoldableLog>(log: L, image: L::Checkpoint, suffix: Seq<L::Event>) -> L::State {
    suffix.fold_left(log.restore(image), stepper(log))
}

/// One visit keeps agreeing states agreeing. A visit may be a record, or a position whose record the image holds.
pub open spec fn keeps<L: FoldableLog, V>(log: L, each: spec_fn(L::State, V) -> L::State) -> bool {
    forall|left: L::State, right: L::State, visit: V| #![trigger each(left, visit), each(right, visit)]
        log.agree(left, right) ==> log.agree(each(left, visit), each(right, visit))
}

/// The one induction: agreement survives every sequence of visits.
pub proof fn replay_agrees<L: FoldableLog, V>(
    log: L, each: spec_fn(L::State, V) -> L::State, visits: Seq<V>, left: L::State, right: L::State,
)
    requires log.agree(left, right), keeps(log, each),
    ensures log.agree(visits.fold_left(left, each), visits.fold_left(right, each)),
    decreases visits.len(),
{
    reveal_with_fuel(Seq::fold_left, 2);
    if visits.len() > 0 {
        let before = visits.drop_last();
        replay_agrees(log, each, before, left, right);
        let l = before.fold_left(left, each);
        let r = before.fold_left(right, each);
        assert(log.agree(each(l, visits.last()), each(r, visits.last())));
    }
}

pub proof fn records_keep<L: FoldableLog>(log: L)
    ensures keeps(log, stepper(log)),
{
    let each = stepper(log);
    assert forall|left: L::State, right: L::State, event: L::Event| #![trigger each(left, event), each(right, event)]
        log.agree(left, right) implies log.agree(each(left, event), each(right, event)) by
    {
        log.step_homomorphism(left, right, event);
    }
}

/// The commutation square.
pub proof fn commutes<L: FoldableLog>(log: L, prefix: Seq<L::Event>, suffix: Seq<L::Event>)
    ensures log.agree(folded_from(log, log.checkpoint(folded(log, prefix)), suffix), folded(log, prefix + suffix)),
{
    let whole = prefix + suffix;
    let cut = prefix.len() as int;
    whole.lemma_fold_left_split(log.init(), stepper(log), cut);
    assert(whole.subrange(0, cut) =~= prefix);
    assert(whole.subrange(cut, whole.len() as int) =~= suffix);
    assert(suffix.fold_left(folded(log, prefix), stepper(log)) == folded(log, whole));
    log.checkpoint_sound(folded(log, prefix));
    records_keep(log);
    replay_agrees(
        log, stepper(log), suffix, log.restore(log.checkpoint(folded(log, prefix))), folded(log, prefix),
    );
}

proof fn visits_keep<L: FoldableLog>(log: L, records: Seq<L::Event>, image: u64)
    ensures keeps(log, visit_step(records, image, stepper(log))),
{
    let each = visit_step(records, image, stepper(log));
    assert forall|left: L::State, right: L::State, position: u64|
        #![trigger each(left, position), each(right, position)]
        log.agree(left, right) implies log.agree(each(left, position), each(right, position)) by
    {
        if position > image { log.step_homomorphism(left, right, records[position - 1]); }
    }
}

/// A finished replay that opened a checkpoint agrees with the fold of the whole log through its head, although the
/// checkpoint stores less than the state at its cut. `visited_fold` is the case of an image that is that state.
pub fn visited_checkpoint<L: FoldableLog>(
    replayed: &Replayed, Ghost(log): Ghost<L>, Ghost(records): Ghost<Seq<L::Event>>,
) -> (head: u64)
    requires replayed.end() <= records.len(),
    ensures
        head == replayed.end(),
        log.agree(
            replayed.applied().fold_left(
                log.restore(log.checkpoint(folded(log, records.take(replayed.cut() as int)))),
                visit_step(records, replayed.cut(), stepper(log)),
            ),
            folded(log, records.take(head as int)),
        ),
{
    let head = visited_fold::<L::State, L::Event>(replayed, Ghost(records), Ghost(log.init()), Ghost(stepper(log)));
    proof {
        let held = folded(log, records.take(replayed.cut() as int));
        log.checkpoint_sound(held);
        visits_keep(log, records, replayed.cut());
        replay_agrees(
            log, visit_step(records, replayed.cut(), stepper(log)), replayed.applied(),
            log.restore(log.checkpoint(held)), held,
        );
    }
    head
}

/// The rows of the retry keys, each slot its horizon and its key, and the retry floor. A redacted row is a row.
#[verifier::reject_recursive_types(K)]
pub ghost struct Receipts<K, V> {
    pub floor: int,
    pub rows: spec_fn((int, K)) -> Option<V>,
}

pub ghost enum ReceiptEvent<K, V> {
    Decide { slot: (int, K), row: V },
    Raise { floor: int },
}

/// `dropped` is what the merges chose to drop. The image loses only the rows among them that its own floor expired.
#[verifier::reject_recursive_types(K)]
pub ghost struct ReceiptLog<K, V> {
    pub birth: Receipts<K, V>,
    pub dropped: spec_fn((int, K)) -> bool,
}

impl<K, V> FoldableLog for ReceiptLog<K, V> {
    type Event = ReceiptEvent<K, V>;
    type State = Receipts<K, V>;
    type Checkpoint = Receipts<K, V>;

    open spec fn init(self) -> Receipts<K, V> { self.birth }

    open spec fn step(self, state: Receipts<K, V>, event: ReceiptEvent<K, V>) -> Receipts<K, V> {
        match event {
            ReceiptEvent::Decide { slot, row } => {
                if state.floor < slot.0 && (state.rows)(slot) is None {
                    Receipts {
                        floor: state.floor,
                        rows: |at: (int, K)| if at == slot { Some(row) } else { (state.rows)(at) },
                    }
                } else { state }
            },
            ReceiptEvent::Raise { floor } =>
                Receipts { floor: if state.floor < floor { floor } else { state.floor }, rows: state.rows },
        }
    }

    open spec fn checkpoint(self, state: Receipts<K, V>) -> Receipts<K, V> {
        Receipts {
            floor: state.floor,
            rows: |at: (int, K)| if (self.dropped)(at) && at.0 <= state.floor { None } else { (state.rows)(at) },
        }
    }

    open spec fn restore(self, image: Receipts<K, V>) -> Receipts<K, V> { image }

    open spec fn agree(self, left: Receipts<K, V>, right: Receipts<K, V>) -> bool {
        &&& left.floor == right.floor
        &&& forall|slot: (int, K)| right.floor < slot.0 ==> #[trigger] (left.rows)(slot) == (right.rows)(slot)
    }

    proof fn checkpoint_sound(self, state: Receipts<K, V>) {
    }

    proof fn step_homomorphism(self, left: Receipts<K, V>, right: Receipts<K, V>, event: ReceiptEvent<K, V>) {
        let l = self.step(left, event);
        let r = self.step(right, event);
        if let ReceiptEvent::Decide { slot, .. } = event {
            if right.floor < slot.0 { assert((left.rows)(slot) == (right.rows)(slot)); }
        }
        assert forall|slot: (int, K)| r.floor < slot.0 implies #[trigger] (l.rows)(slot) == (r.rows)(slot) by {
            assert(right.floor < slot.0);
            assert((left.rows)(slot) == (right.rows)(slot));
        }
    }
}

/// A row that its floor has not expired may not be dropped: its key would be decided a second time.
pub proof fn a_live_row_dropped_is_decided_again(log: ReceiptLog<int, int>, state: Receipts<int, int>, slot: (int, int))
    requires state.floor < slot.0, (state.rows)(slot) == Some(1int),
    ensures ({
        let early = Receipts::<int, int> {
            floor: state.floor,
            rows: |at: (int, int)| if at == slot { None } else { (state.rows)(at) },
        };
        let again = ReceiptEvent::<int, int>::Decide { slot, row: 2int };
        &&& (log.step(state, again).rows)(slot) == Some(1int)
        &&& (log.step(early, again).rows)(slot) == Some(2int)
    }),
{
}

} // verus!
