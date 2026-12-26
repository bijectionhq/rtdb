//! Access a nullable span using the same coordinate system as its run iterator.

use super::spans_step::{covered, source_row};
use crate::row_runs::RowRuns;
#[cfg(verus_keep_ghost)]
use {super::spans_step::span_row_spec, vstd::prelude::*};

/// Random access and iteration use the same source-relative row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        runs.well(), row < runs.total(),
        forall|run: int| 0 <= run < runs.size() ==>
            (#[trigger] runs.items()[run] matches Some(first) ==>
                first + (runs.ends(run) - runs.starts(run)) <= usize::MAX),
    ensures
        runs.holds(out.0 as int, row as int),
        out.1 == span_row_spec(runs.items()[out.0 as int], (row - runs.starts(out.0 as int)) as nat),
))]
pub(super) fn span_position(runs: &RowRuns<Option<usize>>, row: usize) -> (usize, usize) {
    let (run, place) = runs.place(row);
    let source = *runs.item(run);
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some(first) = source {
            assert(first + (runs.ends(run as int) - runs.starts(run as int)) <= usize::MAX);
        }
    }
    (run, source_row(source, place))
}

/// Only a real source can lend a contiguous slice up to this boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (run < runs.size() && end <= runs.ends(run as int) && runs.items()[run as int] is Some),
))]
pub(super) fn source_reaches(runs: &RowRuns<Option<usize>>, run: usize, end: usize) -> bool {
    if run >= runs.count() { return false; }
    covered(runs.reaches(run, end), *runs.item(run))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_nullable_span_reads_the_same_row_by_position_and_by_run() {
        let mut runs = RowRuns::new();
        assert!(runs.push(2, Some(usize::MAX - 2)));
        assert!(runs.push(0, Some(41)));
        assert!(runs.push(3, None));
        assert!(runs.push(2, Some(3)));
        let rows: Vec<_> = (0..runs.count()).flat_map(|run| {
            let first = *runs.item(run);
            (0..runs.length(run)).map(move |place| (run, source_row(first, place)))
        }).collect();
        assert_eq!(rows, [(0, usize::MAX - 2), (0, usize::MAX - 1), (2, 0), (2, 0), (2, 0), (3, 3), (3, 4)]);
        assert_eq!(rows, (0..runs.rows()).map(|row| span_position(&runs, row)).collect::<Vec<_>>());
        assert!(source_reaches(&runs, 0, 2));
        assert!(!source_reaches(&runs, 0, 3));
        assert!(!source_reaches(&runs, 2, 5));
        assert!(!source_reaches(&runs, 4, 7));
    }
}
