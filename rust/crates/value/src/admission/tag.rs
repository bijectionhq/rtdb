//! A client supplies the version and the opaque bytes together.
//! Keep the payload only after both checks pass.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The client-owned bytes that accompany a committed event.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct ClientAdmissionTag(Vec<u8>);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refusal { Version, Size }

#[cfg(verus_keep_ghost)]
verus! {
impl ClientAdmissionTag {
    pub closed spec fn bytes(self) -> Seq<u8> { self.0@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClientAdmissionTag {
    pub const VERSION: u32 = 1;
    pub const MAX_BYTES: usize = 1024;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (version == 1 && payload@.len() <= 1024),
        out matches Ok(tag) ==> tag.bytes() == payload@,
        out matches Err(Refusal::Version) ==> version != 1,
        out matches Err(Refusal::Size) ==> version == 1 && payload@.len() > 1024,
    ))]
    pub(super) fn checked(version: u32, payload: &[u8]) -> Result<Self, Refusal> {
        if version != Self::VERSION {
            return Err(Refusal::Version);
        }
        if payload.len() > Self::MAX_BYTES {
            return Err(Refusal::Size);
        }
        let mut bytes = Vec::new();
        bytes.extend_from_slice(payload);
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= payload@); }
        Ok(Self(bytes))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.bytes()))]
    pub fn payload(&self) -> &[u8] {
        self.0.as_slice()
    }
}
