#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/typed/work/work_step.rs"]
mod work_step;

use vstd::prelude::*;

verus! {
/// A spatial read gets vector evidence only through a joined distance plan.
fn spatial_vector_evidence(
    formed: bool, choice: work_step::Choice, exact: bool, fallback: bool, joined: bool,
) {
    let ok = work_step::plan_matches(
        formed, Some(work_step::Access::Spatial), Some(choice), Some(work_step::Requirement::Any), exact, fallback, joined,
    );
    assert(ok ==> formed && (choice is Distance || choice is Region));
    assert(ok && (!exact || fallback) ==> joined && choice is Distance);
    assert(ok && fallback ==> exact);
}

/// A group strategy can answer a total or an ordered count, never an ordered row executor.
fn grouped_read_has_no_row_plan(choice: work_step::Choice) {
    let total = work_step::plan_matches(
        true, Some(work_step::Access::Total), Some(choice), Some(work_step::Requirement::Any), true, false, false,
    );
    let count = work_step::plan_matches(
        true, Some(work_step::Access::Ordered), Some(choice), Some(work_step::Requirement::IndexCount), true, false, false,
    );
    let rows = work_step::plan_matches(
        true, Some(work_step::Access::Ordered), Some(choice), Some(work_step::Requirement::IndexRows), true, false, false,
    );
    assert(total == count && (total <==> choice is Grouped));
    assert(rows <==> choice is Seek);
    assert(!(total && rows));
}

/// Even a well-formed plan cannot excuse a wrapped row total, an unprobed right side or a fallback on an approximate read.
fn completed_join_requires_accounting(
    submit: bool, exact: bool, fallback: bool, join: work_step::Join,
) {
    let tags = work_step::read_tags(submit, join.access, join.executor);
    let checked = work_step::completion(exact, fallback, Some(join));
    if let Some((path, method)) = tags {
        assert(!submit && path == join.access && method == join.executor);
        if checked.is_ok() {
            assert(path == work_step::SPATIAL && method == work_step::TYPED_PAGES);
            assert(join.total >= join.left && join.total >= join.right);
            assert(join.probes == 0 ==> join.total == join.left && join.right == 0);
            assert(fallback ==> exact);
        }
    }
    assert(!exact && fallback ==> checked == Err(work_step::CompletionFault::Fallback));
}

/// The wire prefix is always bounded. Decoding the count accepts the original
/// evidence exactly when encoding preserves every alternative in order.
fn rejection_window_preserves_admitted_evidence<T>(items: &[T], limit: usize) {
    let fits = work_step::alternatives_fit(items.len(), limit);
    let wire = work_step::reported(items, limit);
    let accepted = work_step::alternatives_step(wire, limit);
    assert(accepted == Some(wire));
    assert((wire@ == items@) == fits);
}
}

fn main() {}
