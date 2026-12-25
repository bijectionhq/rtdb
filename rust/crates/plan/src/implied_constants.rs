//! Which columns are equal to a constant because a column of their class is.
//!
//! [`crate::equal_columns::classes`] gives each column a label, and columns with one label have one value where the
//! equations hold. [`implied`] pairs each known constant with the other columns of the class of its column. Law
//! IMPLIED-CONSTANT-1 of Verus area `implied_constants` puts the two together: a row that passes the equations and the known
//! equalities passes each implied one, so a filter by it leaves out no row.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Column `of.0` is another column than that of the known equality `of.1`, in its class.
pub open spec fn follows(labels: Seq<usize>, known: Seq<usize>, of: (usize, usize)) -> bool {
    &&& of.0 < labels.len() && of.1 < known.len()
    &&& known[of.1 as int] < labels.len() && known[of.1 as int] != of.0
    &&& labels[of.0 as int] == labels[known[of.1 as int] as int]
}

} // verus!

/// Each column with each known equality that says its value. `known` gives the column of each equality with a constant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|at: int| 0 <= at < out@.len() ==> follows(labels@, known@, #[trigger] out@[at]),
        forall|of: (usize, usize)| #[trigger] follows(labels@, known@, of) ==> out@.contains(of),
))]
pub fn implied(labels: &[usize], known: &[usize]) -> Vec<(usize, usize)> {
    let mut found: Vec<(usize, usize)> = Vec::new();
    let mut by = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            by <= known@.len(),
            forall|at: int| 0 <= at < found@.len() ==> follows(labels@, known@, #[trigger] found@[at]),
            forall|of: (usize, usize)| #[trigger] follows(labels@, known@, of) && of.1 < by ==> found@.contains(of),
        decreases known@.len() - by,
    ))]
    while by < known.len() {
        let column = known[by];
        let mut at = if column < labels.len() { 0 } else { labels.len() };
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                by < known@.len(), at <= labels@.len(), column == known@[by as int],
                column >= labels@.len() ==> at == labels@.len(),
                forall|i: int| 0 <= i < found@.len() ==> follows(labels@, known@, #[trigger] found@[i]),
                forall|of: (usize, usize)| #[trigger] follows(labels@, known@, of) && (of.1 < by || of.1 == by && of.0 < at)
                    ==> found@.contains(of),
            decreases labels@.len() - at,
        ))]
        while at < labels.len() {
            if at != column && labels[at] == labels[column] {
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost before = found@; }
                found.push((at, by));
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(found@[before.len() as int] == (at, by));
                    assert forall|of: (usize, usize)| before.contains(of) implies #[trigger] found@.contains(of) by {
                        let i = choose|i: int| 0 <= i < before.len() && before[i] == of;
                        assert(found@[i] == of);
                    }
                }
            }
            at += 1;
        }
        by += 1;
    }
    found
}

#[cfg(test)]
mod tests {
    use super::implied;

    #[test]
    fn a_constant_holds_for_the_other_columns_of_its_class() {
        assert_eq!(implied(&[0, 1, 0, 0], &[2, 1, 9]), [(0, 0), (3, 0)]);
        assert!(implied(&[0, 1], &[]).is_empty());
    }
}
