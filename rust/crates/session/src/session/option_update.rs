//! What a statement does to one option of a transaction. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Default))]
pub enum OptionUpdate<T> {
    #[cfg_attr(not(verus_keep_ghost), default)]
    Unchanged,
    Clear,
    Set(T),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Clone> OptionUpdate<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        OptionUpdate::Unchanged => match *old { Some(value) => out is Some && cloned(value, out->0), None => out is None },
        OptionUpdate::Clear => out is None,
        OptionUpdate::Set(value) => out is Some && cloned(value, out->0),
    }))]
    pub fn apply(&self, old: &Option<T>) -> Option<T> {
        match self {
            Self::Unchanged => old.clone(),
            Self::Clear => None,
            Self::Set(value) => Some(value.clone()),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Unchanged)))]
    pub fn is_unchanged(&self) -> bool { matches!(self, Self::Unchanged) }
}
