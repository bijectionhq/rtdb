//! The stored forms of the fixed parts of a root. What follows them is CBOR, protobuf or the bytes of another root.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// What a published root starts with.
#[derive(CanonicalCodec)]
pub struct Position {
    pub through: u64,
    pub last_masking: u64,
    pub depth: u32,
}

/// What the first writer born on a root signs.
#[derive(CanonicalCodec)]
pub struct Terms {
    pub statement: [u8; 32],
    pub audience: [u8; 32],
}

/// An empty birth root, before its census register. The window is in microseconds.
#[derive(CanonicalCodec)]
pub struct EmptyBirth {
    pub window: u64,
    pub terms: Terms,
    pub lineage_policy: EmptyLineage,
}

/// An immutable lineage succeeds no lost one.
#[derive(CanonicalCodec)]
pub enum EmptyLineage {
    Mutable,
    Successor { lost: [u8; 16] },
    Immutable,
}

/// An imported root, before the family erases it owes.
#[derive(CanonicalCodec)]
pub struct ImportedBirth {
    pub owner: [u8; 16],
    pub terms: Terms,
    pub lost: Predecessor,
    pub source: [u8; 16],
    pub lineage: [u8; 16],
    pub certificate_digest: [u8; 32],
    pub base_digest: [u8; 32],
    pub position: u64,
    pub version: u64,
    pub system_time: i64,
}

#[derive(CanonicalCodec)]
pub enum Predecessor {
    None,
    Lost { database: [u8; 16] },
}

/// A fork root. A filtered image is followed by its sealed filter and the root of the parent.
#[derive(CanonicalCodec)]
pub struct ForkBirth {
    pub parent: [u8; 16],
    pub at: u64,
    pub frontier: u64,
    pub root: [u8; 32],
    pub depth: u32,
    pub window: u64,
    pub birth_time: i64,
    pub terms: Terms,
    pub cut: BirthCut,
    pub image: BirthImage,
}

/// Tag 1 is retired: it was a cut that named a time and no position.
#[derive(CanonicalCodec)]
pub enum BirthCut {
    #[codec(tag = 0)]
    Head,
    #[codec(tag = 2)]
    Loss { lost: [u8; 16] },
    #[codec(tag = 3)]
    Exact { position: u64, time: i64, cap: Cap },
    #[codec(tag = 4)]
    Bitemporal { position: u64, time: i64, cap: Cap, valid_time: i64 },
    #[codec(tag = 5)]
    InheritedLoss { lost: [u8; 16], cut: InheritedCut },
}

/// The exact cut under a loss, with the tags of [`BirthCut`].
#[derive(CanonicalCodec)]
pub enum InheritedCut {
    #[codec(tag = 3)]
    Exact { position: u64, time: i64, cap: Cap },
    #[codec(tag = 4)]
    Bitemporal { position: u64, time: i64, cap: Cap, valid_time: i64 },
}

#[derive(CanonicalCodec)]
pub enum Cap {
    None,
    At { time: i64 },
}

/// The catalog that a fork reads in place of its parent's.
#[derive(CanonicalCodec)]
pub enum BirthImage {
    #[codec(tag = 0)]
    Parent,
    #[codec(tag = 1)]
    Filtered { owner: [u8; 16], digest: [u8; 32], position: u64, time: i64, filter_digest: [u8; 32], filter_len: u32 },
    #[codec(tag = 2)]
    Shared { owner: [u8; 16], digest: [u8; 32], time: i64 },
}

/// A family erase that a root owes, before its effect of `length` bytes.
#[derive(CanonicalCodec)]
pub struct OwedErase {
    pub issuer: [u8; 16],
    pub position: u64,
    pub length: u32,
}
