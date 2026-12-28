//! The three ways a caller names a stored key.

use super::{KeyOf, stored_key, stored_pair};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> KeyOf<T> for T {
    type Cloned = bool;

    fn with_ref<R, F: FnOnce(&T) -> R>(&self, f: F) -> R { f(self) }
    fn into_stored(self) -> T { self }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Borrowed: Clone> KeyOf<Borrowed> for &Borrowed {
    type Cloned = Borrowed;

    fn with_ref<R, F: FnOnce(&Borrowed) -> R>(&self, f: F) -> R { f(*self) }
    fn into_stored(self) -> Borrowed { stored_key(self) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A: Copy, T: Clone> KeyOf<(A, T)> for (A, &T) {
    type Cloned = T;

    fn with_ref<R, F: FnOnce(&(A, T)) -> R>(&self, f: F) -> R { f(&stored_pair(*self)) }
    fn into_stored(self) -> (A, T) { stored_pair(self) }
}
