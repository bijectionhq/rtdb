//! The exclusive end of a timed log read. `verification/verus/event_time` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exclusive log cutoff bound to the exact clock certificate that authorized it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TimedLogCutoff {
    before: Timestamp,
    certificate_sha256: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
    impl TimedLogCutoff {
        pub closed spec fn parts(self) -> (i64, Seq<u8>) { (self.before.0, self.certificate_sha256@) }
    }

    /// A digest that names a certificate: all zeros name none.
    pub open spec fn names_a_certificate(digest: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < digest.len() && #[trigger] digest[i] != 0
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimedLogCutoff {
    /// A cutoff at a positive time under a named certificate, or what `refuse` says of any other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(refuse, ()),
        ensures
            (out is Ok) == (before.0 > 0 && names_a_certificate(certificate_sha256@)),
            out matches Ok(cutoff) ==> cutoff.parts() == (before.0, certificate_sha256@),
            out matches Err(refusal) ==> call_ensures(refuse, (), refusal),
    ))]
    pub(super) fn certified<E, F: FnOnce() -> E>(before: Timestamp, certificate_sha256: [u8; 32], refuse: F) -> Result<Self, E> {
        let zeros = [0u8; 32];
        let unnamed = certificate_sha256 == zeros;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(forall|i: int| 0 <= i < 32 ==> #[trigger] zeros@[i] == 0u8);
            if unnamed || !names_a_certificate(certificate_sha256@) { assert(certificate_sha256@ =~= zeros@); }
        }
        if before.0 <= 0 || unnamed { return Err(refuse()); }
        Ok(Self { before, certificate_sha256 })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == self.parts().0))]
    pub fn before(self) -> Timestamp { self.before }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.parts().1))]
    pub fn certificate_sha256(self) -> [u8; 32] { self.certificate_sha256 }
}
