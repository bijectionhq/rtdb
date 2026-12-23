// What a watch concludes from two digests of one group.

use crate::hash::Digest;
use crate::hashing::sha256;
use crate::layout::{Part, RankedSnapshot, answer_bytes, digest, equal_bytes_show_equal_answers, same_answer};
use vstd::prelude::*;

verus! {

/// SHA-256 separates the two inputs. This is the assumption under which a digest stands for its input.
pub open spec fn separated(input: Seq<u8>, other: Seq<u8>) -> bool { sha256(input) == sha256(other) ==> input == other }

/// Equal digests are of snapshots that show the same, field for field. `R` is a row's digest, so the rows are the same where
/// SHA-256 separates their encodings too. An origin that the projection excludes is one constant in both snapshots, and
/// statistics that it excludes are in neither.
pub fn equal_digests_show_equal_answers<R: Part>(domain: &[u8], before: &RankedSnapshot<R>, after: &RankedSnapshot<R>) -> (out: (Digest, Digest))
    requires separated(domain@ + answer_bytes(*before), domain@ + answer_bytes(*after)),
    ensures out.0@ == out.1@ ==> same_answer(*before, *after),
{
    let out = (digest(domain, before), digest(domain, after));
    proof {
        if out.0@ == out.1@ {
            let (input, other) = (domain@ + answer_bytes(*before), domain@ + answer_bytes(*after));
            assert(input.skip(domain@.len() as int) =~= answer_bytes(*before));
            assert(other.skip(domain@.len() as int) =~= answer_bytes(*after));
            equal_bytes_show_equal_answers(*before, *after);
        }
    }
    out
}

}
