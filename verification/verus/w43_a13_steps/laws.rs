//! Both entry points preserve the reason for a refusal, even when they use different codes.

use crate::refusal_w43_step::{
    Definite, Gone, Observed, RequestCode, SegmentReport, Writer, definite, ended_step, log_report, writer, writer_report,
};
use vstd::prelude::*;

verus! {

fn a_retirement_before_birth_is_never_an_end(unborn: bool) -> (reports: (Definite<u64>, Writer))
    ensures
        reports.0 == Definite::Request(if unborn { RequestCode::RetiredUnborn } else { RequestCode::Ended }),
        reports.1 == if unborn { Writer::Gone(Gone::RetiredUnborn) } else { Writer::Gone(Gone::Ended) },
{
    (definite(ended_step::<u64>(unborn)), writer(ended_step::<u64>(unborn)))
}

proof fn a_dropped_segment_is_never_an_outage()
    ensures
        log_report(Observed::<u64>::Punctured) == Definite::Request(RequestCode::NotFound),
        writer_report(Observed::<u64>::Punctured) == Writer::Segment(SegmentReport::Punctured),
{
}

fn a_marker_covers_the_last_slot(base: u64, window: u64) {
    let through = crate::ship_step::retired_through(base, window);
    assert(through + 1 == base as int + (window as int + 1) * crate::ship_step::RETIRE_RECORDS as int);
}

}
