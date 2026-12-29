//! The canonical bytes carried from transaction resolution to the writer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A [guarded write](crate::transact::GuardedWrite)'s canonical encoding, which peers
/// forward and decisions digest. The decoder refuses noncanonical input. The log records
/// a [`RecordedRequest`] instead.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CanonicalRequest(pub(crate) Vec<u8>);

/// What the log keeps of a request: the arm its answer applied and a commitment to every
/// other part. Only `RecordedRequest::of` forms one from a client's request.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RecordedRequest(pub(super) Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {
    impl CanonicalRequest {
        pub closed spec fn wire(&self) -> Seq<u8> { self.0@ }
    }

    impl RecordedRequest {
        pub closed spec fn wire(&self) -> Seq<u8> { self.0@ }
    }
}

impl CanonicalRequest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] { &self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RecordedRequest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.wire()))]
    pub fn as_bytes(&self) -> &[u8] { &self.0 }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wire() == bytes@))]
    pub(crate) fn from_log(bytes: Vec<u8>) -> Self { Self(bytes) }
}
