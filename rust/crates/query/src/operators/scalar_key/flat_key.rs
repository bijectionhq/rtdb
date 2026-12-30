//! Keys that a comparison with their own kind settles.
//!
//! An integer, a boolean, a text or a binary value beside another of its kind needs none of the order over all values.
//! [`FlatKey::equal`] answers such a pair, and [`FlatKey::order_key`] gives the key that the order over all values reads. The
//! laws of `verification/verus/flat_key`, which mounts this file, say that both give one answer to `=`.

#![allow(unexpected_cfgs)]

use {
    rtdb_storage_encoding::{flat_truth, order::OrderKey},
    rtdb_value::scalar_order,
    rtdb_scalar::truth::Order,
};
use std::borrow::Cow;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::flat_truth::{Flat, compares}, rtdb_scalar::truth::Relation};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[derive(Clone, Copy)]
pub enum FlatKey<'a> { Bool(bool), Integer(i64), Text(&'a str), Bytes(&'a [u8]) }

#[cfg(verus_keep_ghost)]
verus! {

/// The cell that a key shows.
pub open spec fn cell_of(key: FlatKey<'_>) -> Flat {
    match key {
        FlatKey::Bool(value) => Flat::Bool(value),
        FlatKey::Integer(value) => Flat::Integer(value as int),
        FlatKey::Text(text) => Flat::Text(encode_utf8(text@)),
        FlatKey::Bytes(bytes) => Flat::Text(bytes@),
    }
}

/// Two keys of one kind. A text and a binary value are two kinds, though both are bytes.
pub open spec fn one_kind(left: FlatKey<'_>, right: FlatKey<'_>) -> bool {
    match (left, right) {
        (FlatKey::Bool(_), FlatKey::Bool(_)) | (FlatKey::Integer(_), FlatKey::Integer(_))
        | (FlatKey::Text(_), FlatKey::Text(_)) | (FlatKey::Bytes(_), FlatKey::Bytes(_)) => true,
        _ => false,
    }
}

/// `whole` is the key of the order over all values that stands for `key`.
pub open spec fn stands_for(whole: OrderKey<'_>, key: FlatKey<'_>) -> bool {
    match (key, whole) {
        (FlatKey::Bool(value), OrderKey::Bool(own)) => own == value,
        (FlatKey::Integer(value), OrderKey::Int(own)) => own == value,
        (FlatKey::Text(text), OrderKey::Text(own)) => own@ == text@,
        (FlatKey::Bytes(bytes), OrderKey::Binary(own)) => own@ == bytes@,
        _ => false,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> FlatKey<'a> {
    /// Whether two keys of one kind are equal. `None` for two kinds, which take the order over all values.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Some(equal) => one_kind(self, other) && compares(Relation::Eq, Some(cell_of(self)), Some(cell_of(other))) == Some(equal),
        None => !one_kind(self, other),
    }))]
    pub fn equal(self, other: Self) -> Option<bool> {
        let order = match (self, other) {
            (Self::Bool(left), Self::Bool(right)) => scalar_order::bools(left, right),
            (Self::Integer(left), Self::Integer(right)) => flat_truth::integers(left, right),
            (Self::Text(left), Self::Text(right)) => flat_truth::texts(left.as_bytes(), right.as_bytes()),
            (Self::Bytes(left), Self::Bytes(right)) => flat_truth::texts(left, right),
            _ => return None,
        };
        Some(matches!(order, Order::Equal))
    }

    /// The key as the order over all values reads it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures stands_for(out, self)))]
    pub fn order_key(self) -> OrderKey<'a> {
        match self {
            Self::Bool(value) => OrderKey::Bool(value),
            Self::Integer(value) => OrderKey::Int(value as i128),
            Self::Text(text) => OrderKey::Text(Cow::Borrowed(text)),
            Self::Bytes(bytes) => OrderKey::Binary(Cow::Borrowed(bytes)),
        }
    }
}
