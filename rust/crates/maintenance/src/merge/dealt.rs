//! The rows of one task, dealt to the outputs of the merge.
//!
//! `verification/verus/compaction_step` mounts this file. Its law `the_outputs_hold_exactly_the_kept_rows` says that each kept
//! row is in the one output it was dealt to.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// For each output its rows, in the order in which they were dealt.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Dealt<T> {
    rows: Vec<Vec<T>>,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: compaction_step = RTDB.Repr.Account.outputNumber
pub open spec fn output_number(slot: usize, count: nat) -> Option<usize> {
    if count == 0 { None } else { Some(slot) }
}

/// Nonempty outputs among the first `end` slots, in slot order.
#[verifier::opaque]
pub open spec fn listed<T>(slots: Seq<Vec<T>>, end: nat) -> Seq<(usize, Vec<T>)>
    decreases end,
{
    if end == 0 || end > slots.len() {
        Seq::empty()
    } else {
        let earlier = listed(slots, (end - 1) as nat);
        let group = slots[end - 1];
        match output_number((end - 1) as usize, group@.len()) {
            None => earlier,
            Some(slot) => earlier.push((slot, group)),
        }
    }
}

impl<T> Dealt<T> {
    pub closed spec fn slots(self) -> Seq<Vec<T>> { self.rows@ }

    /// The rows of an output, none where it was dealt none.
    pub open spec fn of(self, output: int) -> Seq<T> {
        if 0 <= output && output < self.slots().len() { self.slots()[output]@ } else { Seq::empty() }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Dealt<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.slots().len() == 0,
        forall|output: int| (#[trigger] out.of(output)) == Seq::<T>::empty(),
    ))]
    pub(crate) fn none() -> Self { Self { rows: Vec::new() } }

    /// These rows and one more, the last one of `output`. No other output changes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|other: int| (#[trigger] out.of(other)) == if other == output { self.of(other).push(row) } else { self.of(other) },
    ))]
    pub(crate) fn with(self, output: usize, row: T) -> Self {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self.rows@; }
        let mut rows = self.rows;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                held.len() <= rows@.len(),
                forall|other: int| 0 <= other < held.len() ==> #[trigger] rows@[other] == held[other],
                forall|other: int| held.len() <= other < rows@.len() ==> (#[trigger] rows@[other])@ == Seq::<T>::empty(),
            decreases output + 1 - rows@.len(),
        ))]
        while rows.len() <= output {
            let none: Vec<T> = Vec::new();
            #[cfg(verus_keep_ghost)]
            proof! { assert(none@ =~= Seq::<T>::empty()); }
            rows.push(none);
        }
        rows[output].push(row);
        Self { rows }
    }

    /// Skip empty slots without renumbering the outputs that follow them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == listed(self.slots(), self.slots().len()),
    ))]
    pub(crate) fn into_outputs(self) -> Vec<(usize, Vec<T>)> {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost held = self.slots(); }
        let mut rows = self.rows;
        let mut outputs = Vec::new();
        let mut slot = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(listed(held, 0) == Seq::empty()) by { reveal(listed); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                slot <= rows@.len(),
                rows@.len() == held.len(),
                forall|k: int| slot <= k < held.len() ==> #[trigger] rows@[k] == held[k],
                outputs@ == listed(held, slot as nat),
            decreases held.len() - slot,
        ))]
        while slot < rows.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rows@[slot as int] == held[slot as int]);
                let group = held[slot as int];
                assert(listed(held, (slot + 1) as nat) == if group@.len() == 0 {
                    outputs@
                } else {
                    outputs@.push((slot, group))
                }) by { reveal(listed); }
            }
            if !rows[slot].is_empty() {
                let mut group = Vec::new();
                std::mem::swap(&mut rows[slot], &mut group);
                outputs.push((slot, group));
            }
            slot += 1;
        }
        outputs
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_is_in_the_output_it_was_dealt_to_and_an_output_without_rows_is_not_written() {
        let dealt = Dealt::none().with(2, 'a').with(0, 'b').with(2, 'c');
        assert_eq!(dealt.into_outputs(), [(0, vec!['b']), (2, vec!['a', 'c'])]);
        let empty = Dealt::<char>::none();
        assert!(empty.rows.is_empty());
        assert!(empty.into_outputs().is_empty());
    }

    #[test]
    fn leading_and_interior_gaps_keep_the_original_output_numbers() {
        let dealt = Dealt::none().with(4, 'a').with(1, 'b').with(4, 'c').with(1, 'd');
        assert_eq!(dealt.into_outputs(), [(1, vec!['b', 'd']), (4, vec!['a', 'c'])]);
    }
}
