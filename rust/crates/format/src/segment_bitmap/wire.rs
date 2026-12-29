//! The chunks of a segment bitmap, taken from bytes that are not trusted yet.
//!
//! A count stands in front of the chunks. Each chunk is the gap from the end of the chunk before it, and a header whose
//! remainder by four names its kind. A set is read whole or not at all, only in the chunks' one form, and no two inputs give
//! the same chunks, so a set has one encoding.
//! `verification/verus/segment_chunks` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::varint::parse;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

use super::chunks::{Chunk, Chunks};
#[cfg(verus_keep_ghost)]
use super::chunks::{chunk_ok, end_of, in_order};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::taken;

/// A word with one identifier.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const SINGLE: u64 = 0;
/// A word in eight bytes of its own.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LITERAL: u64 = 1;
/// A run of full words.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FILL: u64 = 2;

/// Why bytes are no set.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Malformed {
    /// A number is cut off.
    Truncated,
    /// A number exceeds its width.
    Overflow,
    NonMinimal,
    Count,
    PastSpace,
    Bit,
    LiteralLength,
    LiteralSingle,
    Kind,
    Form,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn single(bits: u64) -> bool { bits != 0 && (bits & ((bits - 1) as u64)) == 0 }

/// The chunk in front of `input` where the chunk before it ends at `end`, and the bytes after it.
pub open spec fn chunk_in(input: Seq<u8>, end: int) -> Option<(Chunk, Seq<u8>)> {
    match parse(input, u64::MAX) {
        Ok((gap, at_header)) => match parse(at_header, u64::MAX) {
            Ok((header, rest)) => {
                let word = (end + gap) as u64;
                let payload = header / 4;
                if end + gap > u64::MAX {
                    None
                } else if header % 4 == SINGLE {
                    if payload < 64 { Some((Chunk::Word { word, bits: 1u64 << payload }, rest)) } else { None }
                } else if header == LITERAL {
                    match taken(rest, 8) {
                        Some((bits, rest)) => if single(spec_u64_from_le_bytes(bits)) {
                            None
                        } else {
                            Some((Chunk::Word { word, bits: spec_u64_from_le_bytes(bits) }, rest))
                        },
                        None => None,
                    }
                } else if header % 4 == FILL {
                    Some((Chunk::Fill { word, words: payload }, rest))
                } else {
                    None
                }
            },
            Err(_) => None,
        },
        Err(_) => None,
    }
}

/// `held` with the next `count` chunks of `input`, each where the form allows it, and the bytes after them.
#[verifier::opaque]
pub open spec fn chunks_in(input: Seq<u8>, count: nat, held: Seq<Chunk>) -> Option<(Seq<Chunk>, Seq<u8>)>
    decreases count,
{
    if count == 0 {
        Some((held, input))
    } else {
        match chunk_in(input, end_of(held)) {
            Some((chunk, rest)) => if chunk_ok(chunk) && (held.len() == 0 || in_order(held.last(), chunk)) {
                chunks_in(rest, (count - 1) as nat, held.push(chunk))
            } else {
                None
            },
            None => None,
        }
    }
}

/// The chunks of the set in front of `input` and the bytes after it, or nothing where no set is there.
pub open spec fn set_in(input: Seq<u8>) -> Option<(Seq<Chunk>, Seq<u8>)> {
    match parse(input, u64::MAX) {
        Ok((count, rest)) => if count > rest.len() / 2 { None } else { chunks_in(rest, count as nat, Seq::empty()) },
        Err(_) => None,
    }
}

}

/// Takes the next number. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(number) ==> parse((*old(input))@, u64::MAX) == Ok((number, (*final(input))@)),
    out is Err ==> parse((*old(input))@, u64::MAX) is Err && *final(input) == *old(input),
))]
fn read_number(input: &mut &[u8]) -> Result<u64, Malformed> {
    match varint::consume(input) {
        Ok(number) => Ok(number),
        Err(varint::Issue::Truncated) => Err(Malformed::Truncated),
        Err(varint::Issue::Overflow) => Err(Malformed::Overflow),
        Err(varint::Issue::NonMinimal) => Err(Malformed::NonMinimal),
    }
}

/// Takes the chunk after one that ends at `end`. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(chunk) ==> chunk_in((*old(input))@, end as int) == Some((chunk, (*final(input))@)),
    out is Err ==> chunk_in((*old(input))@, end as int) is None && *final(input) == *old(input),
))]
fn read_chunk<'a>(input: &mut &'a [u8], end: u64) -> Result<Chunk, Malformed> {
    let mut rest: &'a [u8] = *input;
    let gap = match read_number(&mut rest) {
        Ok(gap) => gap,
        Err(why) => return Err(why),
    };
    let header = match read_number(&mut rest) {
        Ok(header) => header,
        Err(why) => return Err(why),
    };
    let word = match end.checked_add(gap) {
        Some(word) => word,
        None => return Err(Malformed::PastSpace),
    };
    let payload = header / 4;
    let chunk = if header % 4 == SINGLE {
        if payload >= 64 { return Err(Malformed::Bit); }
        Chunk::Word { word, bits: 1u64 << payload }
    } else if header == LITERAL {
        let bits = match field::u64_le(&mut rest) {
            Some(bits) => bits,
            None => return Err(Malformed::LiteralLength),
        };
        if bits != 0 && bits & (bits - 1) == 0 { return Err(Malformed::LiteralSingle); }
        Chunk::Word { word, bits }
    } else if header % 4 == FILL {
        Chunk::Fill { word, words: payload }
    } else {
        return Err(Malformed::Kind);
    };
    *input = rest;
    Ok(chunk)
}

/// Takes the next set. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(chunks) ==> chunks.well() && set_in((*old(input))@) == Some((chunks.seq(), (*final(input))@)),
    out is Err ==> set_in((*old(input))@) is None && *final(input) == *old(input),
))]
pub fn read_set<'a>(input: &mut &'a [u8]) -> Result<Chunks, Malformed> {
    let mut rest: &'a [u8] = *input;
    let count = match read_number(&mut rest) {
        Ok(count) => count,
        Err(why) => return Err(why),
    };
    // Every chunk takes at least two bytes, so a count the bytes cannot carry is refused before it is allocated.
    if count > rest.len() as u64 / 2 { return Err(Malformed::Count); }
    let mut chunks = Chunks::with_capacity(count as usize);
    let mut left = count;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            *input == *old(input), chunks.well(),
            chunks_in(rest@, left as nat, chunks.seq()) == set_in((*old(input))@),
        decreases left,
    ))]
    while left > 0 {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(chunks_in); }
        let chunk = match read_chunk(&mut rest, chunks.end()) {
            Ok(chunk) => chunk,
            Err(why) => return Err(why),
        };
        if !chunks.accept(chunk) { return Err(Malformed::Form); }
        left -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(chunks_in(rest@, 0, chunks.seq()) == Some((chunks.seq(), rest@))) by { reveal(chunks_in); }
    }
    *input = rest;
    Ok(chunks)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Malformed {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Truncated => "it ends inside a number"@,
        Self::Overflow => "a number exceeds its width"@,
        Self::NonMinimal => "a number is not minimal"@,
        Self::Count => "its chunk count exceeds its bytes"@,
        Self::PastSpace => "a chunk starts past the identifier space"@,
        Self::Bit => "a single identifier's bit is past its word"@,
        Self::LiteralLength => "a literal word is truncated"@,
        Self::LiteralSingle => "a literal word holds a single identifier"@,
        Self::Kind => "a chunk's kind is unknown"@,
        Self::Form => "a chunk is empty, is a full literal, touches a fill it belongs to or runs past the identifier space"@,
    }))]
    pub fn reason(self) -> &'static str {
        match self {
            Self::Truncated => "it ends inside a number",
            Self::Overflow => "a number exceeds its width",
            Self::NonMinimal => "a number is not minimal",
            Self::Count => "its chunk count exceeds its bytes",
            Self::PastSpace => "a chunk starts past the identifier space",
            Self::Bit => "a single identifier's bit is past its word",
            Self::LiteralLength => "a literal word is truncated",
            Self::LiteralSingle => "a literal word holds a single identifier",
            Self::Kind => "a chunk's kind is unknown",
            Self::Form => "a chunk is empty, is a full literal, touches a fill it belongs to or runs past the identifier space",
        }
    }
}
