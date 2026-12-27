//! Whether the reply of a surviving region carries a certificate and whole digests of its family heads.
//!
//! `verification/verus/w38_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a reply of `certificate` bytes reopened what was certified. `same` says that both state one cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (certificate == 0 || !same)))]
pub(super) fn is_reopened(certificate: usize, same: bool) -> bool {
    certificate != 0 && same
}

/// Whether the digests of the certified and of the checked family head are whole, by the bytes of each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (certified == 32 && certified == checked)))]
pub(super) fn are_digests(certified: usize, checked: usize) -> bool {
    certified == 32 && checked == 32
}

#[cfg(test)]
mod tests {
    use super::{are_digests, is_reopened};

    #[test]
    fn an_empty_certificate_or_a_cut_digest_is_refused() {
        assert!(is_reopened(1, true) && !is_reopened(0, true) && !is_reopened(1, false));
        assert!(are_digests(32, 32) && !are_digests(31, 32) && !are_digests(32, 33) && !are_digests(0, 0));
    }
}
