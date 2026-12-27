//! Rechecking an opening, recording a held append, expiring a wait and trimming padding.

use crate::family_w42_step::{record, selected};
use crate::lib_w42_step::prefix;
use crate::logkeeper_logs_w42_step::has_time;
use vstd::prelude::*;

verus! {

/// Both the lease and the issuer checks must succeed at the same opening.
proof fn only_the_live_matching_issuer_answers(alive: Option<bool>, current: bool, key: bool, cut: bool)
    ensures
        (current && selected((key, cut), alive) == Some((true, true)))
            <==> (current && alive == Some(true) && key && cut),
{
}

/// A later directory sequence cannot change the evidence for a held turn.
proof fn held_evidence_survives_reopening<T>(first: u64, later: u64, held: Option<(u64, T)>)
    requires first <= later,
    ensures
        record(first, held).1 == record(later, held).1,
        held is Some ==> record(first, held) == record(later, held),
        held is None ==> record(later, held) == (later, None),
{
}

/// Once a read has reached its bound, a later observation cannot rejoin it.
proof fn expiry_is_final(remaining: u128, later: u128)
    requires later <= remaining, !has_time(remaining),
    ensures !has_time(later),
{
}

/// Asking for a shorter gap from an existing pad yields the original zero prefix.
proof fn shorter_padding(zeros: Seq<u8>, gap: usize, shorter: usize)
    requires shorter <= gap, gap <= zeros.len(),
    ensures prefix(prefix(zeros, gap), shorter) == prefix(zeros, shorter),
{
    assert(prefix(prefix(zeros, gap), shorter) =~= prefix(zeros, shorter));
}

}
