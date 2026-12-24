//! The catalog and filter that open a fork, and the pin that its parent holds for it.
//!
//! The records of `contracts/records/fork_lineage.json`.
#![allow(unexpected_cfgs)]

use rtdb_value::proto_field::{
    FieldError, end, has, put_bytes, put_number, put_signed, take_bytes, take_fixed, take_number, take_signed,
};
#[cfg(verus_keep_ghost)]
use rtdb_value::proto_field::{
    bytes_spec, lemma_bytes_read, lemma_fixed_read, lemma_number_read, lemma_signed_read, maybe, number_spec,
    parse_bytes, parse_fixed, parse_number, parse_signed, signed_spec, starts,
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkCatalogRecord {
    pub through: u64,
    pub root: [u8; 32],
    pub cap_time: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ForkCatalogRecord {
    pub open spec fn fields(self) -> (u64, Seq<u8>, Option<i64>) {
        (self.through, self.root@, self.cap_time)
    }

    pub open spec fn image(self) -> Seq<u8> {
        number_spec(8, self.through)
            + bytes_spec(18, self.root@)
            + (match self.cap_time { Some(value) => signed_spec(24, value), None => Seq::empty() })
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<(u64, Seq<u8>, Option<i64>)> {
        match parse_number(bytes, 8) {
            None => None,
            Some((through, rest)) =>
            match parse_fixed(rest, 18, 32) {
                None => None,
                Some((root, rest)) =>
                match maybe(rest, 24, parse_signed(rest, 24)) {
                    None => None,
                    Some((cap_time, rest)) =>
                    if rest.len() == 0 { Some((through, root, cap_time)) } else { None },
                },
            },
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let after_cap_time = Seq::<u8>::empty();
        let after_root = (match self.cap_time { Some(value) => signed_spec(24, value), None => Seq::empty() })
            + after_cap_time;
        let after_through = bytes_spec(18, self.root@) + after_root;
        assert(self.image() =~= number_spec(8, self.through) + after_through);
        lemma_number_read(8, self.through, after_through);
        assert(self.root@.len() == 32);
        lemma_fixed_read(18, self.root@, after_root);
        match self.cap_time {
            Some(value) => { lemma_signed_read(24, value, after_cap_time); },
            None => {
                assert(Seq::<u8>::empty() + after_cap_time =~= after_cap_time);
                assert(!starts(after_cap_time, 24));
            },
        }
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(),
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkCatalogRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.image(),
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(56);
        put_number(&mut out, 8, self.through);
        put_bytes(&mut out, 18, &self.root);
        if let Some(value) = self.cap_time { put_signed(&mut out, 24, value); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self, FieldError> {
        let (through, rest) = take_number(bytes, 8)?;
        let (root, rest) = take_fixed::<32>(rest, 18)?;
        let (cap_time, rest) = if has(rest, 24) {
            let (value, rest) = take_signed(rest, 24)?;
            (Some(value), rest)
        } else {
            (None, rest)
        };
        end(rest)?;
        let out = Self { through, root, cap_time };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkFilterOpeningRecord<'a> {
    pub salt: [u8; 32],
    pub filter: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> ForkFilterOpeningRecord<'a> {
    pub open spec fn fields(self) -> (Seq<u8>, Seq<u8>) {
        (self.salt@, self.filter@)
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.salt@)
            + bytes_spec(18, self.filter@)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
        match parse_fixed(bytes, 10, 32) {
            None => None,
            Some((salt, rest)) =>
            match parse_bytes(rest, 18) {
                None => None,
                Some((filter, rest)) =>
                if rest.len() == 0 { Some((salt, filter)) } else { None },
            },
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        requires self.filter@.len() <= u64::MAX,
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let after_filter = Seq::<u8>::empty();
        let after_salt = bytes_spec(18, self.filter@) + after_filter;
        assert(self.image() =~= bytes_spec(10, self.salt@) + after_salt);
        assert(self.salt@.len() == 32);
        lemma_fixed_read(10, self.salt@, after_salt);
        lemma_bytes_read(18, self.filter@, after_filter);
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(), a.filter@.len() <= u64::MAX, b.filter@.len() <= u64::MAX,
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> ForkFilterOpeningRecord<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.image(),
        self.filter@.len() <= u64::MAX,
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.filter.len().saturating_add(45));
        put_bytes(&mut out, 10, &self.salt);
        put_bytes(&mut out, 18, self.filter);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub fn decode(bytes: &'a [u8]) -> Result<Self, FieldError> {
        let (salt, rest) = take_fixed::<32>(bytes, 10)?;
        let (filter, rest) = take_bytes(rest, 18)?;
        end(rest)?;
        let out = Self { salt, filter };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkPinnedRecord {
    pub child: [u8; 16],
    pub at: u64,
    pub root: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
impl ForkPinnedRecord {
    pub open spec fn fields(self) -> (Seq<u8>, u64, Seq<u8>) {
        (self.child@, self.at, self.root@)
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.child@)
            + number_spec(16, self.at)
            + bytes_spec(26, self.root@)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<(Seq<u8>, u64, Seq<u8>)> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((child, rest)) =>
            match parse_number(rest, 16) {
                None => None,
                Some((at, rest)) =>
                match parse_fixed(rest, 26, 32) {
                    None => None,
                    Some((root, rest)) =>
                    if rest.len() == 0 { Some((child, at, root)) } else { None },
                },
            },
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let after_root = Seq::<u8>::empty();
        let after_at = bytes_spec(26, self.root@) + after_root;
        let after_child = number_spec(16, self.at) + after_at;
        assert(self.image() =~= bytes_spec(10, self.child@) + after_child);
        assert(self.child@.len() == 16);
        lemma_fixed_read(10, self.child@, after_child);
        lemma_number_read(16, self.at, after_at);
        assert(self.root@.len() == 32);
        lemma_fixed_read(26, self.root@, after_root);
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(),
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkPinnedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.image(),
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(63);
        put_bytes(&mut out, 10, &self.child);
        put_number(&mut out, 16, self.at);
        put_bytes(&mut out, 26, &self.root);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self, FieldError> {
        let (child, rest) = take_fixed::<16>(bytes, 10)?;
        let (at, rest) = take_number(rest, 16)?;
        let (root, rest) = take_fixed::<32>(rest, 26)?;
        end(rest)?;
        let out = Self { child, at, root };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkReleasedRecord {
    pub child: [u8; 16],
}

#[cfg(verus_keep_ghost)]
verus! {
impl ForkReleasedRecord {
    pub open spec fn fields(self) -> Seq<u8> {
        self.child@
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.child@)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<Seq<u8>> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((child, rest)) =>
            if rest.len() == 0 { Some(child) } else { None },
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let after_child = Seq::<u8>::empty();
        assert(self.image() =~= bytes_spec(10, self.child@) + after_child);
        assert(self.child@.len() == 16);
        lemma_fixed_read(10, self.child@, after_child);
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(),
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkReleasedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.image(),
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(18);
        put_bytes(&mut out, 10, &self.child);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self, FieldError> {
        let (child, rest) = take_fixed::<16>(bytes, 10)?;
        end(rest)?;
        let out = Self { child };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ForkMaterializedRecord {
    pub at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ForkMaterializedRecord {
    pub open spec fn fields(self) -> u64 {
        self.at
    }

    pub open spec fn image(self) -> Seq<u8> {
        number_spec(8, self.at)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<u64> {
        match parse_number(bytes, 8) {
            None => None,
            Some((at, rest)) =>
            if rest.len() == 0 { Some(at) } else { None },
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let after_at = Seq::<u8>::empty();
        assert(self.image() =~= number_spec(8, self.at) + after_at);
        lemma_number_read(8, self.at, after_at);
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(),
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkMaterializedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == self.image(),
    ))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(11);
        put_number(&mut out, 8, self.at);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub fn decode(bytes: &[u8]) -> Result<Self, FieldError> {
        let (at, rest) = take_number(bytes, 8)?;
        end(rest)?;
        let out = Self { at };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}
