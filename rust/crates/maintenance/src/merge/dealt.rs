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

impl<T> Dealt<T> {
    /// The rows of an output, none where it was dealt none.
    pub closed spec fn of(self, output: int) -> Seq<T> {
        if 0 <= output && output < self.rows@.len() { self.rows@[output]@ } else { Seq::empty() }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Dealt<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|output: int| (#[trigger] out.of(output)) == Seq::<T>::empty()))]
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
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl<T> Dealt<T> {
    /// Each output that was dealt a row, with its rows.
    pub(crate) fn into_outputs(self) -> Vec<(usize, Vec<T>)> {
        self.rows.into_iter().enumerate().filter(|(_, rows)| !rows.is_empty()).collect()
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_row_is_in_the_output_it_was_dealt_to_and_an_output_without_rows_is_not_written() {
        let dealt = Dealt::none().with(2, 'a').with(0, 'b').with(2, 'c');
        assert_eq!(dealt.into_outputs(), [(0, vec!['b']), (2, vec!['a', 'c'])]);
        assert!(Dealt::<char>::none().into_outputs().is_empty());
    }
}
