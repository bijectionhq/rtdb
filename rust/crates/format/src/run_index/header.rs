//! The header of a run index and the two parts behind it.
//!
//! The header names the form, the length of the whole prefix, the nodes and the length of the page directory. The directory
//! follows, and the topology fills the rest. `verification/verus/run_header` mounts this file.

#![allow(unexpected_cfgs)]

use super::prefix::is_formed;
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    super::prefix::formed,
    rtdb_storage_encoding::field::{bytes32, number32, taken},
    vstd::{bytes::{spec_u64_from_le_bytes, spec_u64_to_le_bytes}, prelude::*},
};

/// `RTDBIDX1`, as a little-endian number.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const FIRST: u64 = 0x3158_4449_4244_5452;
/// `RTDBIDX2`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SECOND: u64 = 0x3258_4449_4244_5452;

pub(super) struct Header<'a> {
    /// Whether each leaf has a block of its ids behind the prefix.
    pub exact: bool,
    pub nodes: u32,
    pub directory: &'a [u8],
    pub topology: &'a [u8],
}

/// Why bytes are no prefix of a run index.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Truncated,
    /// No writer pads a prefix to the stated length.
    Length,
    /// The form is unknown, or the stated length is not the prefix's.
    Header,
    Directory,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The form that a magic names: whether the leaves have blocks.
pub(super) open spec fn named(magic: u64) -> Option<bool> {
    if magic == SECOND { Some(true) } else if magic == FIRST { Some(false) } else { None }
}

pub(super) open spec fn form_in(input: Seq<u8>) -> Option<bool> {
    match taken(input, 8) { Some((magic, _)) => named(spec_u64_from_le_bytes(magic)), None => None }
}

/// The length of the prefix that begins with these bytes.
pub(super) open spec fn length_in(input: Seq<u8>) -> Option<u32> {
    match taken(input, 8) {
        Some((_, rest)) => match taken(rest, 4) {
            Some((length, _)) => if formed(number32(length) as int) { Some(number32(length)) } else { None },
            None => None,
        },
        None => None,
    }
}

/// The number of nodes, the page directory and the topology behind the first twelve bytes.
pub(super) open spec fn parts_in(input: Seq<u8>) -> Option<(u32, Seq<u8>, Seq<u8>)> {
    match taken(input, 4) {
        Some((nodes, rest)) => match taken(rest, 4) {
            Some((length, rest)) => match taken(rest, number32(length) as int) {
                Some((directory, topology)) => Some((number32(nodes), directory, topology)),
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

/// The whole prefix: its stated length is its own.
pub(super) open spec fn header_in(prefix: Seq<u8>) -> Option<(bool, (u32, Seq<u8>, Seq<u8>))> {
    match (form_in(prefix), length_in(prefix), parts_in(prefix.skip(8).skip(4))) {
        (Some(exact), Some(length), Some(parts)) => if length == prefix.len() { Some((exact, parts)) } else { None },
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(magic)))]
fn form(magic: u64) -> Option<bool> {
    if magic == SECOND { Some(true) } else if magic == FIRST { Some(false) } else { None }
}

/// Leave the prefix length zero until the topology has been written and padded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == spec_u64_to_le_bytes(if first { FIRST } else { SECOND })
        + bytes32(0) + bytes32(nodes) + bytes32(directory),
))]
pub(crate) fn start_header(first: bool, nodes: u32, directory: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    field::put_u64(&mut bytes, if first { FIRST } else { SECOND });
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= spec_u64_to_le_bytes(if first { FIRST } else { SECOND })); }
    field::put_u32(&mut bytes, 0);
    field::put_u32(&mut bytes, nodes);
    field::put_u32(&mut bytes, directory);
    bytes
}

/// Whether a file that begins with these bytes has a prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (form_in(bytes@) is Some)))]
pub(super) fn begins(bytes: &[u8]) -> bool {
    let mut rest = bytes;
    match field::u64_le(&mut rest) { Some(magic) => form(magic).is_some(), None => false }
}

/// How long the prefix is that begins with these bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(length) ==> length_in(bytes@) == Some(length),
    out is Err ==> length_in(bytes@) is None,
))]
pub(super) fn length(bytes: &[u8]) -> Result<u32, Misread> {
    let mut rest = bytes;
    if field::u64_le(&mut rest).is_none() { return Err(Misread::Truncated); }
    match field::u32_le(&mut rest) {
        Some(length) => if is_formed(length) { Ok(length) } else { Err(Misread::Length) },
        None => Err(Misread::Truncated),
    }
}

/// Reads a whole prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(read) ==> header_in(prefix@) == Some((read.exact, (read.nodes, read.directory@, read.topology@))),
    out is Err ==> header_in(prefix@) is None,
))]
pub(super) fn read(prefix: &[u8]) -> Result<Header<'_>, Misread> {
    let mut rest = prefix;
    let magic = match field::u64_le(&mut rest) { Some(magic) => magic, None => return Err(Misread::Truncated) };
    let length = match field::u32_le(&mut rest) { Some(length) => length, None => return Err(Misread::Truncated) };
    let nodes = match field::u32_le(&mut rest) { Some(nodes) => nodes, None => return Err(Misread::Truncated) };
    let pages = match field::u32_le(&mut rest) { Some(pages) => pages, None => return Err(Misread::Truncated) };
    let exact = match form(magic) { Some(exact) => exact, None => return Err(Misread::Header) };
    if !is_formed(length) { return Err(Misread::Length); }
    if length as usize != prefix.len() { return Err(Misread::Header); }
    match field::take(&mut rest, pages as usize) {
        Some(directory) => Ok(Header { exact, nodes, directory, topology: rest }),
        None => Err(Misread::Directory),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Truncated => "Run index header is truncated"@,
        Self::Length => "Run index prefix has an invalid length"@,
        Self::Header => "Invalid run index prefix header"@,
        Self::Directory => "Run index directory is truncated"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Truncated => "Run index header is truncated",
            Self::Length => "Run index prefix has an invalid length",
            Self::Header => "Invalid run index prefix header",
            Self::Directory => "Run index directory is truncated",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn prefix(magic: &[u8; 8], length: u32, pages: u32) -> Vec<u8> {
        [&magic[..], &length.to_le_bytes(), &5u32.to_le_bytes(), &pages.to_le_bytes(), &[1, 2, 3, 4]].concat()
    }

    #[test]
    fn a_prefix_states_its_form_its_length_and_its_directory() {
        for (magic, exact) in [(b"RTDBIDX1", false), (b"RTDBIDX2", true)] {
            let bytes = prefix(magic, 24, 3);
            let mut written = start_header(!exact, 5, 3);
            assert_eq!(written.get(8..12), Some(&[0; 4][..]));
            written[8..12].copy_from_slice(&24u32.to_le_bytes());
            written.extend([1, 2, 3, 4]);
            assert_eq!(written, bytes);
            let header = read(&bytes).ok().unwrap();
            assert_eq!((header.exact, header.nodes, header.directory, header.topology), (exact, 5, &[1, 2, 3][..], &[4][..]));
            assert!(begins(&bytes[..8]) && !begins(&bytes[..7]));
            assert_eq!(length(&bytes[..12]), Ok(24));
        }
        let refused = |bytes: &[u8]| read(bytes).err();
        assert_eq!(refused(&prefix(b"RTDBIDX3", 24, 3)), Some(Misread::Header));
        assert_eq!(refused(&prefix(b"RTDBIDX2", 32, 3)), Some(Misread::Header));
        assert_eq!(refused(&prefix(b"RTDBIDX2", 23, 3)), Some(Misread::Length));
        assert_eq!(refused(&prefix(b"RTDBIDX2", 24, 5)), Some(Misread::Directory));
        assert_eq!(refused(&prefix(b"RTDBIDX2", 24, 3)[..19]), Some(Misread::Truncated));
        assert_eq!(length(&prefix(b"RTDBIDX2", 24, 3)[..11]), Err(Misread::Truncated));
    }
}
