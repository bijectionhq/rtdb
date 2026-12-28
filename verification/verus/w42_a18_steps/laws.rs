//! Compose request admission with the decoded scan and archive modes.

use crate::data_step::{AnswerWitnessKind, ArchiveReadAsks, answer_witness_kind, archive_answers, read_is_strict_scan};
use crate::read_step::{ReadAsks, ReadCut, judge};
use vstd::prelude::*;

verus! {

/// Only a single witnessed, committed scan can pass both read admission and query decoding.
pub(crate) fn strict_scan_with_evidence(
    cut: ReadCut, asks: ReadAsks, count: usize, decoded: bool, first_strict: bool,
) -> (out: bool)
    requires asks.strict_scan, asks.one_query == (count == 1),
    ensures out == (decoded && count == 1 && first_strict && !(cut is Speculative) && !asks.unwitnessed),
{
    let admitted = judge(cut, asks);
    let scan = read_is_strict_scan(decoded, count, first_strict);
    matches!(admitted, Ok(true)) && scan
}

/// The exact archive can supply its own evidence only for inline answers with no writer-side requirements.
pub(crate) fn exact_archive_with_evidence(
    at: u64, asks: ReadAsks, queries: usize, describes: bool, at_epoch: bool,
) -> (out: bool)
    requires asks.one_query == (queries == 1),
    ensures out == (queries > 0 && !asks.unwitnessed && !asks.recorded && !describes
        && !at_epoch && !asks.signed_cut && !asks.versions && (asks.strict_scan ==> queries == 1)),
{
    let admitted = judge(ReadCut::Exact(at), asks);
    let witness = answer_witness_kind(asks.unwitnessed, asks.recorded);
    let serves = archive_answers(ArchiveReadAsks {
        queries, describes, at_epoch, signed_cut: asks.signed_cut, versions: asks.versions,
        inline: matches!(witness, AnswerWitnessKind::Inline),
    });
    matches!(admitted, Ok(true)) && serves
}

}
