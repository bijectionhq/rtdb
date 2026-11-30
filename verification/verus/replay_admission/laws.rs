use crate::production::{cutoff_micros, is_setup_frame};
use vstd::prelude::*;

#[verus_spec(out => ensures !out,)]
fn execute_is_not_a_setup_frame() -> bool {
    is_setup_frame(b'E')
}

#[verus_spec(out => ensures out.is_none(),)]
fn a_permit_requires_a_finite_cutoff() -> Option<i64> {
    cutoff_micros(i64::MAX - 1, 1)
}
