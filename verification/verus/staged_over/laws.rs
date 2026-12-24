//! What a publication replaces.

use crate::staged::Staged;
use vstd::prelude::*;

verus! {

/// A head register that takes a content over one version only.
pub trait Register<T> {
    spec fn version(&self) -> int;

    spec fn content(&self) -> T;

    fn read(&self) -> (version: u64) ensures version == self.version();

    fn compare(&mut self, expected: u64, next: T) -> (landed: bool)
        ensures
            landed <==> old(self).version() == expected,
            landed ==> final(self).version() == old(self).version() + 1 && final(self).content() == next,
            !landed ==> final(self).version() == old(self).version() && final(self).content() == old(self).content(),
    ;
}

/// Content that was read from one head and changed any number of times lands over that head or not at all. So nothing that
/// another writer published since the read is lost, whatever was read again in between.
fn what_lands_replaces_the_head_it_was_staged_over<T, R: Register<T>>(register: &mut R, version: u64, read: T, first: T, second: T) -> (landed: bool)
    ensures
        landed <==> old(register).version() == version,
        landed ==> final(register).content() == second,
        !landed ==> final(register).content() == old(register).content(),
{
    let staged = Staged::read(version, read).with(first).with(second);
    let (expected, next) = staged.into_parts();
    register.compare(expected, next)
}

}
