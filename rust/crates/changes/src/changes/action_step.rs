//! Separate payloads requiring projection from markers that survive a change of image type.

use super::{ChangeAction, ChangeActionTag};
use rtdb_series::instant::Edit;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Parts<I, E, O> {
    Series(E),
    Put(I),
    Marker(ChangeAction<O>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *action {
    ChangeAction::InstantSeries(_) => out == ChangeActionTag::InstantSeries,
    ChangeAction::Put(_) => out == ChangeActionTag::Put,
    ChangeAction::Touched => out == ChangeActionTag::Touched,
    ChangeAction::Delete => out == ChangeActionTag::Delete,
    ChangeAction::Erased => out == ChangeActionTag::Erased,
    ChangeAction::ErasedAddress => out == ChangeActionTag::ErasedAddress,
    ChangeAction::Schema => out == ChangeActionTag::Schema,
}))]
pub(super) fn action_tag<I>(action: &ChangeAction<I>) -> ChangeActionTag {
    match action {
        ChangeAction::InstantSeries(_) => ChangeActionTag::InstantSeries,
        ChangeAction::Put(_) => ChangeActionTag::Put,
        ChangeAction::Touched => ChangeActionTag::Touched,
        ChangeAction::Delete => ChangeActionTag::Delete,
        ChangeAction::Erased => ChangeActionTag::Erased,
        ChangeAction::ErasedAddress => ChangeActionTag::ErasedAddress,
        ChangeAction::Schema => ChangeActionTag::Schema,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *action {
    ChangeAction::InstantSeries(value) => out matches Parts::Series(held) && *held == value,
    ChangeAction::Put(value) => out matches Parts::Put(held) && *held == value,
    ChangeAction::Touched => out == Parts::Marker(ChangeAction::Touched),
    ChangeAction::Delete => out == Parts::Marker(ChangeAction::Delete),
    ChangeAction::Erased => out == Parts::Marker(ChangeAction::Erased),
    ChangeAction::ErasedAddress => out == Parts::Marker(ChangeAction::ErasedAddress),
    ChangeAction::Schema => out == Parts::Marker(ChangeAction::Schema),
}))]
pub(super) fn borrowed_parts<I, O>(action: &ChangeAction<I>) -> Parts<&I, &Edit, O> {
    match action {
        ChangeAction::InstantSeries(edit_ref) => Parts::Series(edit_ref),
        ChangeAction::Put(value) => Parts::Put(value),
        ChangeAction::Touched => Parts::Marker(ChangeAction::Touched),
        ChangeAction::Delete => Parts::Marker(ChangeAction::Delete),
        ChangeAction::Erased => Parts::Marker(ChangeAction::Erased),
        ChangeAction::ErasedAddress => Parts::Marker(ChangeAction::ErasedAddress),
        ChangeAction::Schema => Parts::Marker(ChangeAction::Schema),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match action {
    ChangeAction::InstantSeries(value) => out == Parts::Series(value),
    ChangeAction::Put(value) => out == Parts::Put(value),
    ChangeAction::Touched => out == Parts::Marker(ChangeAction::Touched),
    ChangeAction::Delete => out == Parts::Marker(ChangeAction::Delete),
    ChangeAction::Erased => out == Parts::Marker(ChangeAction::Erased),
    ChangeAction::ErasedAddress => out == Parts::Marker(ChangeAction::ErasedAddress),
    ChangeAction::Schema => out == Parts::Marker(ChangeAction::Schema),
}))]
pub(super) fn owned_parts<I, O>(action: ChangeAction<I>) -> Parts<I, Edit, O> {
    match action {
        ChangeAction::InstantSeries(edit) => Parts::Series(edit),
        ChangeAction::Put(value) => Parts::Put(value),
        ChangeAction::Touched => Parts::Marker(ChangeAction::Touched),
        ChangeAction::Delete => Parts::Marker(ChangeAction::Delete),
        ChangeAction::Erased => Parts::Marker(ChangeAction::Erased),
        ChangeAction::ErasedAddress => Parts::Marker(ChangeAction::ErasedAddress),
        ChangeAction::Schema => Parts::Marker(ChangeAction::Schema),
    }
}
