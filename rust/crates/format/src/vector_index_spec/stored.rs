//! The stored form of a vector declaration.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// How an approximate index selects candidates.
/// IVF is the only SQL vector declaration method.
#[derive(Clone, Copy, CanonicalCodec)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
pub enum Method {
    #[codec(tag = 1)]
    Ivf,
}

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct Declaration {
    pub method: Method,
    pub dimensions: u32,
    pub recall_bits: u64,
}
