//! When enough keys of a k-of-n rule have signed.
//!
//! Whether a signature is by a key is answered by the cryptography. This file counts the keys that it names, and counts no
//! key twice. The Verus area `threshold_rule` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most keys a threshold rule names, and so the most signatures a root-signed link carries.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_KEYS: usize = 32;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn distinct(signers: Seq<usize>) -> bool {
    forall|i: int, j: int| 0 <= i < j < signers.len() ==> #[trigger] signers[i] != #[trigger] signers[j]
}

/// Between `k` and `n` signatures, each by a key of the rule, and no two by one key.
pub open spec fn satisfied(signers: Seq<usize>, k: usize, n: usize) -> bool {
    &&& k <= signers.len() <= n
    &&& forall|i: int| 0 <= i < signers.len() ==> #[trigger] signers[i] < n
    &&& distinct(signers)
}

} // verus!

/// Whether `k` of `n` keys make a rule: at least two keys, all different, of which at least one and at most all must sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (2 <= n <= 32 && 1 <= k <= n && all_differ)))]
pub(super) fn is_rule(k: usize, n: usize, all_differ: bool) -> bool {
    n >= 2 && n <= MAX_KEYS && k >= 1 && k <= n && all_differ
}

/// Whether the signatures satisfy a rule of `k` out of `n` keys. `signers` names for each signature the key that it is by.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == satisfied(signers@, k, n)))]
pub(super) fn enough(signers: &[usize], k: usize, n: usize) -> bool {
    if signers.len() < k || signers.len() > n {
        return false;
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= signers@.len(),
            k <= signers@.len() <= n,
            forall|i: int| 0 <= i < at ==> #[trigger] signers@[i] < n,
            forall|i: int, j: int| 0 <= i < j < at ==> #[trigger] signers@[i] != #[trigger] signers@[j],
        decreases signers@.len() - at,
    ))]
    while at < signers.len() {
        if signers[at] >= n {
            return false;
        }
        let mut before: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                before <= at < signers@.len(),
                forall|i: int| 0 <= i < before ==> #[trigger] signers@[i] != signers@[at as int],
            decreases at - before,
        ))]
        while before < at {
            if signers[before] == signers[at] {
                return false;
            }
            before += 1;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (minimum <= count <= keys),
))]
pub(super) fn signature_count(count: usize, minimum: usize, keys: usize) -> bool {
    count >= minimum && count <= keys
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prior_matches != Some(false)),
))]
pub(super) fn consistent_payload(prior_matches: Option<bool>) -> bool {
    match prior_matches {
        None => true,
        Some(equal) => equal,
    }
}
