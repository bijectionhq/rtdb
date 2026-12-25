//! Which column of its input an output of a projection copies.
//!
//! A selection moves beneath a projection where each output that it reads is a copy: [`sources`] names the column that it
//! reads there instead. A projection that only picks outputs of the one beneath it becomes part of it: [`picked`] names
//! the outputs, each once, and [`reads_each_draw`] says that no volatile one is left out. The laws of Verus area
//! `output_sources` say that the test answers the same (SOURCES-1), and that each volatile output is drawn exactly once for
//! a row (SOURCES-2).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An output of a projection by its column id.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Output {
    pub id: u32,
    /// The input column that it is, where it computes nothing.
    pub copy_of: Option<u32>,
}

/// An output by its column id, and whether each evaluation of it can give another value.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Drawn {
    pub id: u32,
    pub volatile: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn names(outputs: Seq<Output>, id: u32) -> bool {
    exists|at: int| 0 <= at < outputs.len() && (#[trigger] outputs[at]).id == id
}

/// The output `read` is the input column `source`: a copy of it, or, where the projection `passes` its input on, itself.
pub open spec fn stands_for(outputs: Seq<Output>, inputs: Seq<u32>, passes: bool, read: u32, source: u32) -> bool {
    &&& inputs.contains(source)
    &&& (exists|at: int| 0 <= at < outputs.len() && (#[trigger] outputs[at]).id == read && outputs[at].copy_of == Some(source))
        || (passes && read == source && !names(outputs, read))
}

/// `found` names a source for each column that is read, in their order.
pub open spec fn finds(outputs: Seq<Output>, inputs: Seq<u32>, passes: bool, reads: Seq<u32>, found: Seq<(u32, u32)>) -> bool {
    &&& found.len() == reads.len()
    &&& forall|at: int| 0 <= at < reads.len() ==>
        (#[trigger] found[at]).0 == reads[at] && stands_for(outputs, inputs, passes, reads[at], found[at].1)
}

/// `places` names the output that each wanted column is, and none twice.
pub open spec fn picks(wanted: Seq<Option<u32>>, inner: Seq<u32>, places: Seq<usize>) -> bool {
    &&& places.len() == wanted.len()
    &&& places.no_duplicates()
    &&& forall|at: int| 0 <= at < places.len() ==>
        (#[trigger] places[at]) < inner.len() && wanted[at] == Some(inner[places[at] as int])
}

pub open spec fn draws_are_read(drawn: Seq<Drawn>, read: Seq<u32>) -> bool {
    forall|at: int| 0 <= at < drawn.len() && (#[trigger] drawn[at]).volatile ==> read.contains(drawn[at].id)
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < ids@.len() && ids@[at as int] == id,
        out is None ==> !ids@.contains(id),
))]
fn place_of(ids: &[u32], id: u32) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ids@.len(),
            forall|before: int| 0 <= before < at ==> #[trigger] ids@[before] != id,
        decreases ids@.len() - at,
    ))]
    while at < ids.len() {
        if ids[at] == id { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(source) ==> stands_for(outputs@, inputs@, passes, read, source),
))]
fn source_of(read: u32, outputs: &[Output], inputs: &[u32], passes: bool) -> Option<u32> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= outputs@.len(),
            forall|before: int| 0 <= before < at ==> (#[trigger] outputs@[before]).id != read,
        decreases outputs@.len() - at,
    ))]
    while at < outputs.len() {
        let output = outputs[at];
        if output.id == read {
            let source = output.copy_of?;
            #[cfg(verus_keep_ghost)]
            proof! { assert(outputs@[at as int] == output); }
            return if place_of(inputs, source).is_some() { Some(source) } else { None };
        }
        at += 1;
    }
    if passes && place_of(inputs, read).is_some() { Some(read) } else { None }
}

/// The input column that stands for each column of `reads`. `None` where one of them is computed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(found) ==> finds(outputs@, inputs@, passes, reads@, found@),
))]
pub fn sources(reads: &[u32], outputs: &[Output], inputs: &[u32], passes: bool) -> Option<Vec<(u32, u32)>> {
    let mut found: Vec<(u32, u32)> = Vec::with_capacity(reads.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= reads@.len(),
            finds(outputs@, inputs@, passes, reads@.take(at as int), found@),
        decreases reads@.len() - at,
    ))]
    while at < reads.len() {
        let read = reads[at];
        let source = source_of(read, outputs, inputs, passes)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = found@; }
        found.push((read, source));
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = reads@.take(at + 1);
            assert forall|i: int| 0 <= i < seen.len() implies
                (#[trigger] found@[i]).0 == seen[i] && stands_for(outputs@, inputs@, passes, seen[i], found@[i].1) by {
                if i < at {
                    assert(found@[i] == before[i]);
                    assert(seen[i] == reads@.take(at as int)[i]);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(reads@.take(at as int) =~= reads@); }
    Some(found)
}

/// Whether each volatile output is one of those read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == draws_are_read(drawn@, read@)))]
pub fn reads_each_draw(drawn: &[Drawn], read: &[u32]) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= drawn@.len(),
            forall|before: int| 0 <= before < at && (#[trigger] drawn@[before]).volatile ==> read@.contains(drawn@[before].id),
        decreases drawn@.len() - at,
    ))]
    while at < drawn.len() {
        let output = drawn[at];
        if output.volatile && place_of(read, output.id).is_none() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(drawn@[at as int] == output); }
            return false;
        }
        at += 1;
    }
    true
}

/// The place among the ids `inner` of each wanted column. `None` where one is no column, is not there or is wanted twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(places) ==> picks(wanted@, inner@, places@),
))]
pub fn picked(wanted: &[Option<u32>], inner: &[u32]) -> Option<Vec<usize>> {
    let mut places: Vec<usize> = Vec::with_capacity(wanted.len());
    let mut used: Vec<u32> = Vec::with_capacity(wanted.len());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= wanted@.len(),
            used@.len() == at,
            picks(wanted@.take(at as int), inner@, places@),
            forall|i: int| 0 <= i < at ==> #[trigger] used@[i] == inner@[places@[i] as int],
        decreases wanted@.len() - at,
    ))]
    while at < wanted.len() {
        let id = wanted[at]?;
        if place_of(used.as_slice(), id).is_some() { return None; }
        let place = place_of(inner, id)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = places@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < before.len() implies before[i] != place by {
                assert(used@[i] == inner@[before[i] as int]);
                assert(used@.contains(used@[i]));
            }
        }
        places.push(place);
        used.push(id);
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = wanted@.take(at + 1);
            assert forall|i: int| 0 <= i < places@.len() implies
                (#[trigger] places@[i]) < inner@.len() && seen[i] == Some(inner@[places@[i] as int]) by {
                if i < at {
                    assert(places@[i] == before[i]);
                    assert(seen[i] == wanted@.take(at as int)[i]);
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(wanted@.take(at as int) =~= wanted@); }
    Some(places)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_output_has_the_source_that_it_copies() {
        let outputs = [Output { id: 10, copy_of: Some(1) }, Output { id: 11, copy_of: None }];
        assert_eq!(sources(&[10, 10], &outputs, &[1, 2], false), Some(vec![(10, 1), (10, 1)]));
        assert_eq!(sources(&[11], &outputs, &[1, 2], true), None);
        assert_eq!(sources(&[10, 2], &outputs, &[1, 2], true), Some(vec![(10, 1), (2, 2)]));
        assert_eq!(sources(&[2], &outputs, &[1, 2], false), None);
        assert_eq!(sources(&[3], &outputs, &[1, 2], true), None);
    }

    #[test]
    fn picked_outputs_come_once_and_no_draw_is_left_out() {
        assert_eq!(picked(&[Some(7), Some(5)], &[5, 6, 7]), Some(vec![2, 0]));
        for refused in [vec![Some(5), Some(5)], vec![Some(8)], vec![None]] { assert_eq!(picked(&refused, &[5, 6, 7]), None); }
        let drawn = [Drawn { id: 5, volatile: true }, Drawn { id: 6, volatile: false }];
        assert!(reads_each_draw(&drawn, &[5]) && !reads_each_draw(&drawn, &[6]));
    }
}
