//! A dependency domain as a table declares it: its name, its shape and columns, and the bucket of a row or of a value.
//!
//! A bucket is the hash of a tagged string. A row's string begins with 0 and a value's with 1, so no row shares its string with
//! a value. `verification/verus/domain_epoch` mounts this file.

#![allow(unexpected_cfgs)]

use crate::big_endian;
#[cfg(verus_keep_ghost)]
use crate::text_order::{lawful, text_order, texts_compare_by_their_bytes};
use std::cmp::Ordering;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::obeys_cmp, prelude::*, std_specs::cmp::{OrdSpecImpl, PartialEqSpecImpl, PartialOrdSpecImpl}, utf8::encode_utf8,
};

/// The number of buckets of a partitioned domain.
pub const DOMAIN_BUCKETS: usize = 64;

/// The most bytes of a domain name.
pub const MAX_DOMAIN_NAME: usize = 64;

/// The most partition columns of one table's declaration.
pub const MAX_PARTITION_COLUMNS: usize = 4;

const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// A domain's name: 1 to [`MAX_DOMAIN_NAME`] bytes of `[a-z0-9_.-]`, starting with a lowercase letter.
/// Names compare as their texts, whose order `names_are_ordered` proves lawful.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the text alone.")]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "String", into = "String"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DomainName(String);

impl Clone for DomainName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *self))]
    fn clone(&self) -> Self { Self(self.0.clone()) }
}

impl PartialEq for DomainName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.text() == other.text())))]
    fn eq(&self, other: &Self) -> bool { self.0 == other.0 }
}

impl Eq for DomainName {}

impl PartialOrd for DomainName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == Some(text_order(self.text(), other.text()))))]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl Ord for DomainName {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == text_order(self.text(), other.text())))]
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! { texts_compare_by_their_bytes(); }
        self.0.cmp(&other.0)
    }
}

/// Why a declaration is refused.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DomainFault {
    Name,
    ManyColumns,
    RepeatedColumn,
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl DomainFault {
    pub(super) fn text(self) -> &'static str {
        match self {
            Self::Name => "A domain name is 1 to 64 bytes of [a-z0-9_.-] starting with a letter",
            Self::ManyColumns => "A domain partitions by at most 4 columns",
            Self::RepeatedColumn => "A domain partitions by each column at most once",
        }
    }
}

/// The shape of a domain: one epoch, or [`DOMAIN_BUCKETS`] bucket epochs. Every table declaring one domain declares it
/// with one shape.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DomainShape {
    Whole,
    Partitioned,
}

/// A table's declaration of the domain its rows belong to, fixed with its definition.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct DomainDecl {
    pub name: DomainName,
    /// `None`: the domain is whole. `Some(columns)`: it is partitioned, each write advancing the bucket of its row's key
    /// and of each of these columns' values in the image it writes; the columns may be empty (by key alone).
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(default, skip_serializing_if = "Option::is_none"))]
    pub partition: Option<Vec<String>>,
}

/// One bucket of a partitioned domain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DomainBucket(u8);

/// A partition column's value as its bucket hashes it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PartitionValue<'a> {
    Utf8(&'a str),
    Binary(&'a [u8]),
    Int64(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn name_byte(byte: u8) -> bool {
    (97 <= byte && byte <= 122) || (48 <= byte && byte <= 57) || byte == 95 || byte == 46 || byte == 45
}

pub open spec fn well_formed(name: Seq<u8>) -> bool {
    &&& 1 <= name.len() && name.len() <= 64
    &&& 97 <= name[0] && name[0] <= 122
    &&& forall|i: int| 0 <= i < name.len() ==> name_byte(#[trigger] name[i])
}

pub open spec fn distinct(columns: Seq<String>) -> bool {
    forall|i: int, j: int| 0 <= i < j < columns.len() ==> (#[trigger] columns[i])@ != (#[trigger] columns[j])@
}

/// One byte of the hash.
pub open spec fn stepped(hash: u64, byte: u8) -> u64 { (hash ^ (byte as u64)).wrapping_mul(0x0000_0100_0000_01b3u64) }

/// 64-bit FNV-1a, continued from `hash`.
pub open spec fn fnv(hash: u64, bytes: Seq<u8>) -> u64
    decreases bytes.len(),
{
    if bytes.len() == 0 { hash } else { stepped(fnv(hash, bytes.drop_last()), bytes.last()) }
}

pub open spec fn bucket_of(bytes: Seq<u8>) -> u8 { (fnv(0xcbf2_9ce4_8422_2325u64, bytes) % 64) as u8 }

/// What the bucket of a row hashes.
pub open spec fn row_string(key: Seq<u8>) -> Seq<u8> { seq![0u8] + key }

/// What the bucket of a value hashes: its column after the length of it, then the tag and bytes of the value.
pub open spec fn value_string(column: Seq<u8>, value: PartitionValue) -> Seq<u8> {
    seq![1u8] + big_endian::bytes32(column.len() as u32) + column + match value {
        PartitionValue::Utf8(text) => seq![1u8] + encode_utf8(text@),
        PartitionValue::Binary(bytes) => seq![2u8] + bytes@,
        PartitionValue::Int64(number) => seq![3u8] + big_endian::bytes(number as u64),
    }
}

/// The part of [`value_string`] before the value.
spec fn value_front(column: Seq<u8>) -> Seq<u8> { seq![1u8] + big_endian::bytes32(column.len() as u32) + column }

/// The tag and the bytes of the value.
spec fn value_end(value: PartitionValue) -> Seq<u8> {
    match value {
        PartitionValue::Utf8(text) => seq![1u8] + encode_utf8(text@),
        PartitionValue::Binary(bytes) => seq![2u8] + bytes@,
        PartitionValue::Int64(number) => seq![3u8] + big_endian::bytes(number as u64),
    }
}

proof fn a_value_string_has_two_parts(column: Seq<u8>, value: PartitionValue)
    ensures value_string(column, value) == value_front(column) + value_end(value),
{
    assert(value_string(column, value) =~= value_front(column) + value_end(value));
}

/// A hash goes on where the hash of the bytes before stopped.
pub proof fn fnv_joins(hash: u64, a: Seq<u8>, b: Seq<u8>)
    ensures fnv(hash, a + b) == fnv(fnv(hash, a), b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
    } else {
        assert((a + b).drop_last() =~= a + b.drop_last());
        assert((a + b).last() == b.last());
        fnv_joins(hash, a, b.drop_last());
    }
}

proof fn fnv_one(hash: u64, byte: u8)
    ensures fnv(hash, seq![byte]) == stepped(hash, byte),
{
    let one = seq![byte];
    assert(one.drop_last() =~= Seq::<u8>::empty());
    assert(one.last() == byte);
    assert(fnv(hash, one.drop_last()) == hash);
}

impl DomainName {
    pub closed spec fn text(self) -> Seq<char> { self.0@ }
}

impl View for DomainName {
    type V = Seq<char>;
    open spec fn view(&self) -> Seq<char> { self.text() }
}

impl PartialEqSpecImpl for DomainName {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool { self.text() == other.text() }
}

impl PartialOrdSpecImpl for DomainName {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> { Some(text_order(self.text(), other.text())) }
}

impl OrdSpecImpl for DomainName {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering { text_order(self.text(), other.text()) }
}

/// What an ordered map of domains needs.
pub proof fn names_are_ordered()
    ensures obeys_cmp::<DomainName>(),
{
    lawful::<DomainName>();
}

impl DomainBucket {
    pub closed spec fn at(self) -> u8 { self.0 }

    #[verifier::type_invariant]
    closed spec fn below(self) -> bool { self.0 < 64 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainName {
    /// `name` as a domain's name, when it is well formed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> well_formed(encode_utf8(name@)),
        out matches Ok(named) ==> named.text() == name@,
        out matches Err(fault) ==> fault is Name,
    ))]
    pub(super) fn admitted(name: String) -> Result<Self, DomainFault> {
        if is_well_formed(name.as_str().as_bytes()) { Ok(Self(name)) } else { Err(DomainFault::Name) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str { self.0.as_str() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub(super) fn into_text(self) -> String { self.0 }
}

#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == well_formed(name@)))]
fn is_well_formed(name: &[u8]) -> bool {
    if name.is_empty() || name.len() > MAX_DOMAIN_NAME || !matches!(name[0], b'a'..=b'z') { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= name@.len(), forall|i: int| 0 <= i < at ==> name_byte(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !is_name_byte(name[at]) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == name_byte(byte)))]
fn is_name_byte(byte: u8) -> bool {
    matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-')
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainDecl {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Partitioned) == (self.partition is Some)))]
    pub fn shape(&self) -> DomainShape {
        if self.partition.is_some() { DomainShape::Partitioned } else { DomainShape::Whole }
    }

    /// The partition columns, none for a whole domain.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.partition matches Some(columns) ==> out@ == columns@,
        self.partition is None ==> out@.len() == 0,
    ))]
    pub fn partition_columns(&self) -> &[String] {
        match &self.partition {
            Some(columns) => columns.as_slice(),
            None => &[],
        }
    }

    /// Refuses more than [`MAX_PARTITION_COLUMNS`] partition columns, and else a column named twice.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (self.partition matches Some(columns) ==> columns@.len() <= 4 && distinct(columns@)),
        out matches Err(fault) ==> (fault is ManyColumns || fault is RepeatedColumn)
            && (fault is ManyColumns <==> (self.partition matches Some(columns) && columns@.len() > 4)),
    ))]
    pub(super) fn well_partitioned(&self) -> Result<(), DomainFault> {
        let columns = self.partition_columns();
        if columns.len() > MAX_PARTITION_COLUMNS { return Err(DomainFault::ManyColumns); }
        if !are_distinct(columns) { return Err(DomainFault::RepeatedColumn); }
        Ok(())
    }
}

#[allow(clippy::indexing_slicing, reason = "The loops read below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == distinct(columns@)))]
fn are_distinct(columns: &[String]) -> bool {
    let mut later: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            later <= columns@.len(),
            forall|i: int, j: int| 0 <= i < j < later ==> (#[trigger] columns@[i])@ != (#[trigger] columns@[j])@,
        decreases columns@.len() - later,
    ))]
    while later < columns.len() {
        let mut first: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                first <= later, later < columns@.len(),
                forall|i: int| 0 <= i < first ==> (#[trigger] columns@[i])@ != columns@[later as int]@,
            decreases later - first,
        ))]
        while first < later {
            if columns[first] == columns[later] { return false; }
            first += 1;
        }
        later += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainBucket {
    /// The bucket numbered `index`, when it is below [`DOMAIN_BUCKETS`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (index < 64),
        out matches Some(bucket) ==> bucket.at() == index,
    ))]
    pub fn new(index: u32) -> Option<Self> { if index < 64 { Some(Self(index as u8)) } else { None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at(), out < 64))]
    pub fn index(self) -> usize {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        self.0 as usize
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at(), out < 64))]
    pub fn number(self) -> u8 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        self.0
    }

    /// The bucket of the row whose key is `key`: 64-bit FNV-1a of `0x00 ‖ key`, modulo [`DOMAIN_BUCKETS`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == bucket_of(row_string(key@))))]
    pub fn of_row(key: &[u8]) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            fnv_one(FNV1A_OFFSET_BASIS, 0u8);
            fnv_joins(FNV1A_OFFSET_BASIS, seq![0u8], key@);
        }
        Self::placed(mixed(step(FNV1A_OFFSET_BASIS, 0), key))
    }

    /// The bucket of the value `value` of the partition column `column`: 64-bit FNV-1a of
    /// `0x01 ‖ len(column) as u32 BE ‖ column ‖ tag ‖ bytes`, modulo [`DOMAIN_BUCKETS`]. A text has the tag 1 and its UTF-8
    /// bytes, a binary value 2 and its bytes, an integer 3 and its eight bytes, most significant first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (encode_utf8(column@).len() <= u32::MAX),
        out matches Some(bucket) ==> bucket.at() == bucket_of(value_string(encode_utf8(column@), value)),
    ))]
    pub fn of_partition(column: &str, value: PartitionValue<'_>) -> Option<Self> {
        let column = column.as_bytes();
        if column.len() > u32::MAX as usize { return None; }
        let length = column.len() as u32;
        let width = big_endian::encode(length as u64);
        let (a, b, c, d) = (width[4], width[5], width[6], width[7]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((length as u64) as u8 == length as u8 && ((length as u64) >> 8u64) as u8 == (length >> 8u32) as u8
                && ((length as u64) >> 16u64) as u8 == (length >> 16u32) as u8 && ((length as u64) >> 24u64) as u8 == (length >> 24u32) as u8) by (bit_vector);
            assert(seq![a, b, c, d] =~= big_endian::bytes32(length));
        }
        let hash = step(step(step(step(step(FNV1A_OFFSET_BASIS, 1), a), b), c), d);
        #[cfg(verus_keep_ghost)]
        proof! { headed(a, b, c, d); }
        let named = mixed(hash, column);
        #[cfg(verus_keep_ghost)]
        proof! { fnv_joins(FNV1A_OFFSET_BASIS, seq![1u8] + seq![a, b, c, d], column@); }
        let hash = match value {
            PartitionValue::Utf8(text) => tagged(named, 1, text.as_bytes()),
            PartitionValue::Binary(bytes) => tagged(named, 2, bytes),
            PartitionValue::Int64(number) => tagged(named, 3, &big_endian::encode(number as u64)),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            fnv_joins(FNV1A_OFFSET_BASIS, value_front(column@), value_end(value));
            a_value_string_has_two_parts(column@, value);
        }
        Some(Self::placed(hash))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == hash % 64))]
    fn placed(hash: u64) -> Self { Self((hash % 64) as u8) }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Five single bytes are the hash of the string of them.
proof fn headed(a: u8, b: u8, c: u8, d: u8)
    ensures
        fnv(FNV1A_OFFSET_BASIS, seq![1u8] + seq![a, b, c, d])
            == stepped(stepped(stepped(stepped(stepped(FNV1A_OFFSET_BASIS, 1u8), a), b), c), d),
{
    let start = FNV1A_OFFSET_BASIS;
    fnv_one(start, 1u8);
    let one = seq![1u8];
    let two = one + seq![a];
    let three = two + seq![b];
    let four = three + seq![c];
    fnv_joins(start, one, seq![a]);
    fnv_joins(start, two, seq![b]);
    fnv_joins(start, three, seq![c]);
    fnv_joins(start, four, seq![d]);
    fnv_one(stepped(start, 1u8), a);
    fnv_one(fnv(start, two), b);
    fnv_one(fnv(start, three), c);
    fnv_one(fnv(start, four), d);
    assert(four + seq![d] =~= seq![1u8] + seq![a, b, c, d]);
}

}

/// The hash after one more byte.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stepped(hash, byte)))]
fn step(hash: u64, byte: u8) -> u64 { (hash ^ (byte as u64)).wrapping_mul(0x0000_0100_0000_01b3) }

/// The hash after `bytes`.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fnv(start, bytes@)))]
fn mixed(start: u64, bytes: &[u8]) -> u64 {
    let mut hash = start;
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(0) =~= Seq::<u8>::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= bytes@.len(), hash == fnv(start, bytes@.take(at as int)),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.take(at + 1).drop_last() =~= bytes@.take(at as int));
            assert(bytes@.take(at + 1).last() == bytes@[at as int]);
        }
        hash = step(hash, bytes[at]);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.take(at as int) =~= bytes@); }
    hash
}

/// The hash after a tag and `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fnv(start, seq![tag] + bytes@)))]
fn tagged(start: u64, tag: u8, bytes: &[u8]) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        fnv_one(start, tag);
        fnv_joins(start, seq![tag], bytes@);
    }
    mixed(step(start, tag), bytes)
}
