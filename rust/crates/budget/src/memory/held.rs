//! The arithmetic of one reservation: its bytes change by exactly what its account changes.
//!
//! A [`Held`] is neither copied nor cloned. Every method that changes it moves the account by the same amount, a refusal
//! changes neither, and a split or a join moves bytes between two holders without asking the account. So over any
//! sequence of uses, what was taken less what was given back is what the holders hold
//! (`verification/verus/memory_reservation`, `every_use_keeps_the_account`).
//!
//! An [`Account`] belongs to one holder and shows what that holder took, so nobody can give back twice what another one took.
//! [`super::levels`] proves its contract for a budget and all those above it, and [`admitted`] is the step that a counter takes.

#![allow(unexpected_cfgs)]

use rtdb_value::budget::count_admits;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Ledger {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<A> Ledger for A {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub trait Ledger {
    /// What the holder of this account has taken and not given back. What others took is not in it.
    spec fn taken(&self) -> int;
    spec fn most(&self) -> int;

    /// No claim on what stands behind it is half done.
    spec fn stands(&self) -> bool;
}

impl Held {
    pub closed spec fn spec_bytes(self) -> usize { self.bytes }
}

}

/// Where a reservation takes its bytes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Account<R>: Ledger + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).stands(),
        ensures
            final(self).stands(),
            final(self).most() == old(self).most(),
            out is Ok ==> final(self).taken() == old(self).taken() + bytes && final(self).taken() <= final(self).most(),
            out is Err ==> final(self).taken() == old(self).taken(),
    ))]
    fn take(&mut self, bytes: usize) -> Result<(), R>;

    /// Nobody gives back more than was taken, and so nothing goes back twice.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(self).stands(), bytes <= old(self).taken(),
        ensures
            final(self).stands(),
            final(self).most() == old(self).most(),
            final(self).taken() == old(self).taken() - bytes,
    ))]
    fn give_back(&mut self, bytes: usize);

    /// The refusal of a total that no count holds.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
        final(self).stands() == old(self).stands(),
        final(self).most() == old(self).most(),
        final(self).taken() == old(self).taken(),
    ))]
    fn refuse(&mut self, bytes: usize) -> R;
}

/// What a counter that shows `used` shows after `bytes` more, or nothing where that passes its limit.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out == if used + bytes <= limit { Some((used + bytes) as usize) } else { None::<usize> },
))]
pub(crate) fn admitted(used: usize, bytes: usize, limit: usize) -> Option<usize> {
    if count_admits(used, bytes, limit) { Some(used + bytes) } else { None }
}

/// The bytes that one owner holds. Its account is its own, and shows exactly these bytes.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct Held { bytes: usize }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Held {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.spec_bytes() == 0))]
    pub(crate) fn nothing() -> Self { Self { bytes: 0 } }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.spec_bytes()))]
    pub(crate) fn bytes(&self) -> usize { self.bytes }

    /// Takes `more` beside what is held.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(account).stands(), old(account).taken() == old(self).spec_bytes(),
        ensures
            final(account).stands(), final(account).taken() == final(self).spec_bytes(),
            final(account).most() == old(account).most(),
            out is Ok ==> final(self).spec_bytes() == old(self).spec_bytes() + more && final(account).taken() <= final(account).most(),
            out is Err ==> final(self).spec_bytes() == old(self).spec_bytes(),
    ))]
    pub(crate) fn extend<R, A: Account<R>>(&mut self, more: usize, account: &mut A) -> Result<(), R> {
        let bytes = match self.bytes.checked_add(more) {
            Some(bytes) => bytes,
            None => return Err(account.refuse(more)),
        };
        match account.take(more) {
            Ok(()) => {
                self.bytes = bytes;
                Ok(())
            }
            Err(refusal) => Err(refusal),
        }
    }

    /// Holds at least `bytes`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(account).stands(), old(account).taken() == old(self).spec_bytes(),
        ensures
            final(account).stands(), final(account).taken() == final(self).spec_bytes(),
            final(account).most() == old(account).most(),
            old(account).taken() <= old(account).most() ==> final(account).taken() <= final(account).most(),
            out is Ok ==> final(self).spec_bytes() == if old(self).spec_bytes() < bytes { bytes } else { old(self).spec_bytes() },
            out is Err ==> final(self).spec_bytes() == old(self).spec_bytes(),
    ))]
    pub(crate) fn cover<R, A: Account<R>>(&mut self, bytes: usize, account: &mut A) -> Result<(), R> {
        if bytes > self.bytes { self.extend(bytes - self.bytes, account) } else { Ok(()) }
    }

    /// Holds at most `bytes`, and gives the rest back.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(account).stands(), old(account).taken() == old(self).spec_bytes(),
        ensures
            final(account).stands(), final(account).taken() == final(self).spec_bytes(),
            final(account).most() == old(account).most(),
            final(self).spec_bytes() == if bytes < old(self).spec_bytes() { bytes } else { old(self).spec_bytes() },
    ))]
    pub(crate) fn keep<R, A: Account<R>>(&mut self, bytes: usize, account: &mut A) {
        if bytes < self.bytes {
            let rest = self.bytes - bytes;
            self.bytes = bytes;
            account.give_back(rest);
        }
    }

    /// Holds exactly `bytes`.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(account).stands(), old(account).taken() == old(self).spec_bytes(),
        ensures
            final(account).stands(), final(account).taken() == final(self).spec_bytes(),
            final(account).most() == old(account).most(),
            old(account).taken() <= old(account).most() ==> final(account).taken() <= final(account).most(),
            out is Ok ==> final(self).spec_bytes() == bytes,
            out is Err ==> final(self).spec_bytes() == old(self).spec_bytes(),
    ))]
    pub(crate) fn settle<R, A: Account<R>>(&mut self, bytes: usize, account: &mut A) -> Result<(), R> {
        if bytes > self.bytes {
            self.extend(bytes - self.bytes, account)
        } else {
            self.keep(bytes, account);
            Ok(())
        }
    }

    /// Hands `bytes` of what is held to a second owner. Nothing changes where less is held.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out is Some <==> bytes <= old(self).spec_bytes(),
        out matches Some(part) ==> part.spec_bytes() == bytes
            && final(self).spec_bytes() + part.spec_bytes() == old(self).spec_bytes(),
        out is None ==> final(self).spec_bytes() == old(self).spec_bytes(),
    ))]
    pub(crate) fn split(&mut self, bytes: usize) -> Option<Self> {
        if bytes > self.bytes { return None; }
        self.bytes -= bytes;
        Some(Self { bytes })
    }

    /// Takes over all that `other` holds. Nothing changes where no count holds the sum.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        final(self).spec_bytes() + final(other).spec_bytes() == old(self).spec_bytes() + old(other).spec_bytes(),
        out == (old(self).spec_bytes() + old(other).spec_bytes() <= usize::MAX),
        out ==> final(other).spec_bytes() == 0,
        !out ==> final(self).spec_bytes() == old(self).spec_bytes(),
    ))]
    pub(crate) fn join(&mut self, other: &mut Self) -> bool {
        match self.bytes.checked_add(other.bytes) {
            Some(bytes) => {
                self.bytes = bytes;
                other.bytes = 0;
                true
            }
            None => false,
        }
    }
}
