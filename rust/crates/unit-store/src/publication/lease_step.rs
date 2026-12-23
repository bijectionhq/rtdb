//! When the claims of a job's uploads end, while the job runs.
//!
//! An upload is entered before its claim is written, in the same step that tells it the end of that claim. So a renewal
//! finds each upload that was told an earlier end, whether or not its claim is written yet.
//!
//! The Verus area is `upload_lease`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Lease<T> {
    /// When the claims end, in Unix microseconds of keeper time. 0 is an upload with no end, which no renewal changes.
    expires: u64,
    begun: Vec<T>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a job does with its claims.
pub enum Act<T> { Begin(T), Renew(u64) }

/// The uploads begun and the end of a new claim, after `act`. A renewal never moves the end back.
pub open spec fn after<T>(begun: Seq<T>, end: u64, act: Act<T>) -> (Seq<T>, u64) {
    match act {
        Act::Begin(object) => (begun.push(object), end),
        Act::Renew(to) => (begun, if 0 < end && end < to { to } else { end }),
    }
}

impl<T> Lease<T> {
    pub closed spec fn end(self) -> u64 { self.expires }
    pub closed spec fn entered(self) -> Seq<T> { self.begun@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Lease<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.end() == expires, out.entered().len() == 0))]
    pub(super) fn until(expires: u64) -> Self { Self { expires, begun: Vec::new() } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.end()))]
    pub(super) fn expires(&self) -> u64 { self.expires }

    /// Enters `object` and gives the end of the claim to write for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == old(self).end(),
        (final(self).entered(), final(self).end()) == after(old(self).entered(), old(self).end(), Act::Begin(object)),
    ))]
    pub(super) fn begin(&mut self, object: T) -> u64 {
        self.begun.push(object);
        self.expires
    }

    /// Moves the end to `to`. Each upload of [`Self::begun`] then needs a claim with that end. `false` changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (0 < old(self).end() && old(self).end() < to),
        (final(self).entered(), final(self).end()) == after(old(self).entered(), old(self).end(), Act::<T>::Renew(to)),
    ))]
    pub(super) fn renew(&mut self, to: u64) -> bool {
        if self.expires == 0 || to <= self.expires { return false; }
        self.expires = to;
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.entered()))]
    pub(super) fn begun(&self) -> &[T] { self.begun.as_slice() }
}
