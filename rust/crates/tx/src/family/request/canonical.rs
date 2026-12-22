//! The canonical bytes carried from transaction resolution to the writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A [guarded write](crate::transact::GuardedWrite)'s canonical encoding, recorded
/// in the log and forwarded by peers. The decoder refuses noncanonical input.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub struct CanonicalRequest(pub(crate) Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {
    impl CanonicalRequest {
        pub closed spec fn wire(&self) -> Seq<u8> { self.0@ }
    }
}

impl CanonicalRequest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}
