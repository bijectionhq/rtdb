//! Both entry points preserve the reason for a refusal, even when they use different codes.

use crate::refusal_w43_step::{
    Cause, Definite, Detail, Gone, RequestCode, SegmentReport, Writer, log_report, writer_report,
};
use vstd::prelude::*;

verus! {

proof fn the_same_judgement_reaches_both_callers(judge: u64, retired: bool)
    ensures
        log_report(Cause::<u64, u64>::Judge(retired, judge)) ==
            if retired { Definite::Request(RequestCode::Ended) } else { Definite::Detail(Detail::Judge(judge)) },
        writer_report(Cause::<u64, u64>::Judge(retired, judge)) ==
            if retired { Writer::Gone(Gone::RetiredUnborn) } else { Writer::Detail(Detail::Judge(judge)) },
{
}

proof fn a_dropped_segment_is_never_an_outage()
    ensures
        log_report(Cause::<u64, u64>::Punctured) == Definite::Request(RequestCode::NotFound),
        writer_report(Cause::<u64, u64>::Punctured) == Writer::Segment(SegmentReport::Punctured),
{
}

fn a_marker_covers_the_last_slot(base: u64, window: u64) {
    let through = crate::ship_step::retired_through(base, window);
    assert(through + 1 == base as int + (window as int + 1) * crate::ship_step::RETIRE_RECORDS as int);
}

}
