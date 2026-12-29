//! A stored page directory cut into its parts.
//!
//! The [`Head`] names the format and holds the footer of the run's Arrow file. The footer says how many pages the run has,
//! and each part behind it has one entry for each page: the frame digests, then the row roots and the zone maps where the
//! format states them ([`sections`](super::sections)), each behind its salt. The labels of the zone maps stand at the end.
//! `verification/verus/directory_parts` mounts this file.

#![allow(unexpected_cfgs)]

use super::sections::{EntriesFault, Format, entries, file_length, stated};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::field::{number32, taken},
    vstd::{bytes::spec_u64_from_le_bytes, prelude::*},
};

/// `RTDBDIR1`, as a little-endian number.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const FIRST: u64 = 0x3152_4944_4244_5452;
/// `RTDBDIR2`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SECOND: u64 = 0x3252_4944_4244_5452;
/// `RTDBDIR3`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const THIRD: u64 = 0x3352_4944_4244_5452;

/// The bytes of a frame digest.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const DIGEST: usize = 32;
/// The bytes of a row root behind its salt.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ROOT: usize = 72;
/// The bytes of a page's summary.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SUMMARY: usize = 57;

pub(super) struct Head<'a> {
    pub format: Format,
    pub footer_start: u64,
    pub footer: &'a [u8],
}

/// The entries of a section behind its salt.
pub(super) struct Salted<'a> {
    pub salt: [u8; 32],
    pub entries: &'a [u8],
}

pub(super) struct Parts<'a> {
    pub digests: &'a [u8],
    pub audit: Option<Salted<'a>>,
    pub zone_maps: Option<Salted<'a>>,
}

/// Why bytes are no page directory.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    /// The head is cut off or names a format that no build knows.
    Unknown,
    Footer,
    /// The end of the Arrow file is no `u64`.
    FileLength,
    DigestLength,
    DigestCount,
    Flags,
    Section,
    AuditSalt,
    AuditLength,
    AuditCount,
    ZoneSalt,
    ZoneLength,
    ZoneCount,
}

/// What a salted section lacks.
#[derive(Clone, Copy)]
enum Missing {
    Salt,
    /// The length of its entries is no `usize`.
    Length,
    Entries,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn named(magic: u64) -> Option<Format> {
    if magic == FIRST { Some(Format::V1) } else if magic == SECOND { Some(Format::V2) }
    else if magic == THIRD { Some(Format::V3) } else { None }
}

/// The format, the start of the footer and the footer in front of `input`, and the bytes after them.
pub(super) open spec fn head_in(input: Seq<u8>) -> Option<(Format, u64, Seq<u8>, Seq<u8>)> {
    match taken(input, 8) {
        Some((magic, at_start)) => match taken(at_start, 8) {
            Some((start, at_length)) => match taken(at_length, 4) {
                Some((length, at_footer)) => match taken(at_footer, number32(length) as int) {
                    Some((footer, rest)) => match named(spec_u64_from_le_bytes(magic)) {
                        Some(format) => if spec_u64_from_le_bytes(start) + number32(length) + 10 <= u64::MAX {
                            Some((format, spec_u64_from_le_bytes(start), footer, rest))
                        } else {
                            None
                        },
                        None => None,
                    },
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

/// A salt and an entry of `width` bytes for each of `pages`, and the bytes after them.
pub(super) open spec fn salted_in(input: Seq<u8>, pages: int, width: int) -> Option<(Seq<u8>, Seq<u8>, Seq<u8>)> {
    match taken(input, 32) {
        Some((salt, rest)) => match taken(rest, pages * width) {
            Some((entries, rest)) => Some((salt, entries, rest)),
            None => None,
        },
        None => None,
    }
}

/// Whether row roots and zone maps are stated, and the bytes after the statement.
pub(super) open spec fn stated_in(input: Seq<u8>, format: Format) -> Option<(bool, bool, Seq<u8>)> {
    match format {
        Format::V1 => Some((false, false, input)),
        Format::V2 => Some((true, false, input)),
        Format::V3 => match taken(input, 1) {
            Some((flags, rest)) => if flags[0] <= 3 { Some((flags[0] % 2 == 1, flags[0] >= 2, rest)) } else { None },
            None => None,
        },
    }
}

/// One section where it is stated.
pub(super) open spec fn section_in(input: Seq<u8>, there: bool, pages: int, width: int)
    -> Option<(Option<(Seq<u8>, Seq<u8>)>, Seq<u8>)>
{
    if there {
        match salted_in(input, pages, width) {
            Some((salt, entries, rest)) => Some((Some((salt, entries)), rest)),
            None => None,
        }
    } else {
        Some((None, input))
    }
}

pub(super) ghost struct Cut {
    pub digests: Seq<u8>,
    pub audit: Option<(Seq<u8>, Seq<u8>)>,
    pub zone_maps: Option<(Seq<u8>, Seq<u8>)>,
}

/// The parts behind the head of a directory with this many pages, and the bytes after them.
pub(super) open spec fn parts_in(input: Seq<u8>, format: Format, pages: int) -> Option<(Cut, Seq<u8>)> {
    match taken(input, pages * DIGEST) {
        Some((digests, rest)) => match stated_in(rest, format) {
            Some((audited, mapped, rest)) => match section_in(rest, audited, pages, ROOT as int) {
                Some((audit, rest)) => match section_in(rest, mapped, pages, SUMMARY as int) {
                    Some((zone_maps, rest)) => Some((Cut { digests, audit, zone_maps }, rest)),
                    None => None,
                },
                None => None,
            },
            None => None,
        },
        None => None,
    }
}

pub(super) open spec fn seen(part: Option<Salted<'_>>) -> Option<(Seq<u8>, Seq<u8>)> {
    match part { Some(part) => Some((part.salt@, part.entries@)), None => None }
}

impl Parts<'_> {
    pub(super) open spec fn cut(self) -> Cut {
        Cut { digests: self.digests@, audit: seen(self.audit), zone_maps: seen(self.zone_maps) }
    }
}

}

/// Takes the head of a directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(head) ==> head_in((*old(input))@) == Some((head.format, head.footer_start, head.footer@, (*final(input))@)),
    out is Err ==> head_in((*old(input))@) is None,
))]
pub(super) fn read_head<'a>(input: &mut &'a [u8]) -> Result<Head<'a>, Misread> {
    let magic = match field::u64_le(input) { Some(magic) => magic, None => return Err(Misread::Unknown) };
    let footer_start = match field::u64_le(input) { Some(start) => start, None => return Err(Misread::Unknown) };
    let length = match field::u32_le(input) { Some(length) => length, None => return Err(Misread::Unknown) };
    let format = if magic == FIRST {
        Format::V1
    } else if magic == SECOND {
        Format::V2
    } else if magic == THIRD {
        Format::V3
    } else {
        return Err(Misread::Unknown);
    };
    let footer = match field::take(input, length as usize) { Some(footer) => footer, None => return Err(Misread::Footer) };
    if file_length(footer_start, length).is_none() { return Err(Misread::FileLength); }
    Ok(Head { format, footer_start, footer })
}

/// Takes a salt and one entry of `width` bytes for each page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(part) ==> salted_in((*old(input))@, pages as int, width as int)
        == Some((part.salt@, part.entries@, (*final(input))@)),
    out is Err ==> salted_in((*old(input))@, pages as int, width as int) is None,
))]
fn read_salted<'a>(input: &mut &'a [u8], pages: usize, width: usize) -> Result<Salted<'a>, Missing> {
    let salt = match field::array::<32>(input) { Some(salt) => salt, None => return Err(Missing::Salt) };
    // A length past every `usize` is past what is left, which has a length.
    let left: &'a [u8] = *input;
    let _held = left.len();
    match entries(input, pages, width) {
        Ok(entries) => Ok(Salted { salt, entries }),
        Err(EntriesFault::Overflow) => Err(Missing::Length),
        Err(EntriesFault::Short) => Err(Missing::Entries),
    }
}

/// Takes the parts behind the head of a directory whose footer has this many pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(parts) ==> parts_in((*old(input))@, format, pages as int) == Some((parts.cut(), (*final(input))@)),
    out is Err ==> parts_in((*old(input))@, format, pages as int) is None,
))]
pub(super) fn read_parts<'a>(input: &mut &'a [u8], format: Format, pages: usize) -> Result<Parts<'a>, Misread> {
    let whole: &'a [u8] = *input;
    let _held = whole.len();
    let digests = match entries(input, pages, DIGEST) {
        Ok(digests) => digests,
        Err(EntriesFault::Overflow) => return Err(Misread::DigestLength),
        Err(EntriesFault::Short) => return Err(Misread::DigestCount),
    };
    let flags = match format {
        Format::V1 | Format::V2 => None,
        Format::V3 => match field::array::<1>(input) { Some(flags) => Some(flags[0]), None => return Err(Misread::Flags) },
    };
    let sections = match stated(format, flags) { Some(sections) => sections, None => return Err(Misread::Section) };
    let audit = if sections.audit {
        match read_salted(input, pages, ROOT) {
            Ok(part) => Some(part),
            Err(Missing::Salt) => return Err(Misread::AuditSalt),
            Err(Missing::Length) => return Err(Misread::AuditLength),
            Err(Missing::Entries) => return Err(Misread::AuditCount),
        }
    } else {
        None
    };
    let zone_maps = if sections.zone_maps {
        match read_salted(input, pages, SUMMARY) {
            Ok(part) => Some(part),
            Err(Missing::Salt) => return Err(Misread::ZoneSalt),
            Err(Missing::Length) => return Err(Misread::ZoneLength),
            Err(Missing::Entries) => return Err(Misread::ZoneCount),
        }
    } else {
        None
    };
    Ok(Parts { digests, audit, zone_maps })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Unknown => "Unknown page directory format"@,
        Self::Footer => "Run directory is truncated"@,
        Self::FileLength => "Run file length overflow"@,
        Self::DigestLength => "Frame digest length overflow"@,
        Self::DigestCount => "Frame digest count differs from page count"@,
        Self::Flags => "V3 page directory section flags truncated"@,
        Self::Section => "Unknown V3 page directory section flags"@,
        Self::AuditSalt => "Audit page directory is truncated"@,
        Self::AuditLength => "Audit page directory length overflow"@,
        Self::AuditCount => "Audit page entry count differs from page count"@,
        Self::ZoneSalt => "Zone map page directory is truncated"@,
        Self::ZoneLength => "Zone map page directory length overflow"@,
        Self::ZoneCount => "Zone map page count differs from page count"@,
    }))]
    pub(super) fn reason(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown page directory format",
            Self::Footer => "Run directory is truncated",
            Self::FileLength => "Run file length overflow",
            Self::DigestLength => "Frame digest length overflow",
            Self::DigestCount => "Frame digest count differs from page count",
            Self::Flags => "V3 page directory section flags truncated",
            Self::Section => "Unknown V3 page directory section flags",
            Self::AuditSalt => "Audit page directory is truncated",
            Self::AuditLength => "Audit page directory length overflow",
            Self::AuditCount => "Audit page entry count differs from page count",
            Self::ZoneSalt => "Zone map page directory is truncated",
            Self::ZoneLength => "Zone map page directory length overflow",
            Self::ZoneCount => "Zone map page count differs from page count",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn head(magic: &[u8; 8], start: u64, footer: &[u8]) -> Vec<u8> {
        [&magic[..], &start.to_le_bytes(), &(footer.len() as u32).to_le_bytes(), footer].concat()
    }

    #[test]
    fn a_head_names_its_format_and_its_footer() {
        for (magic, format) in [(b"RTDBDIR1", Format::V1), (b"RTDBDIR2", Format::V2), (b"RTDBDIR3", Format::V3)] {
            let bytes = [head(magic, 7, b"foot"), vec![9]].concat();
            let mut rest = bytes.as_slice();
            let read = read_head(&mut rest).ok().unwrap();
            assert_eq!((read.format, read.footer_start, read.footer, rest), (format, 7, &b"foot"[..], &[9][..]));
        }
        let refused = |bytes: &[u8]| read_head(&mut &bytes[..]).err();
        assert_eq!(refused(&head(b"RTDBDIR4", 7, b"")), Some(Misread::Unknown));
        assert_eq!(refused(&head(b"RTDBDIR1", 7, b"")[..19]), Some(Misread::Unknown));
        assert_eq!(refused(&head(b"RTDBDIR1", 7, b"foot")[..23]), Some(Misread::Footer));
        assert_eq!(refused(&head(b"RTDBDIR1", u64::MAX - 13, b"foot")), Some(Misread::FileLength));
    }

    #[test]
    fn each_section_has_one_entry_for_each_page() {
        let bytes = [&[1; 64][..], &[3], &[2; 32], &[3; 144], &[4; 32], &[5; 114], &[6]].concat();
        let mut rest = bytes.as_slice();
        let parts = read_parts(&mut rest, Format::V3, 2).ok().unwrap();
        assert_eq!((parts.digests, rest), (&[1; 64][..], &[6][..]));
        assert!(parts.audit.is_some_and(|part| part.salt == [2; 32] && part.entries == [3; 144]));
        assert!(parts.zone_maps.is_some_and(|part| part.salt == [4; 32] && part.entries == [5; 114]));
        let refused = |end: usize| read_parts(&mut &bytes[..end], Format::V3, 2).err();
        assert_eq!(refused(63), Some(Misread::DigestCount));
        assert_eq!(refused(64), Some(Misread::Flags));
        assert_eq!(refused(96), Some(Misread::AuditSalt));
        assert_eq!(refused(240), Some(Misread::AuditCount));
        assert_eq!(refused(272), Some(Misread::ZoneSalt));
        assert_eq!(refused(386), Some(Misread::ZoneCount));
        assert!(refused(387).is_none());
        assert_eq!(read_parts(&mut &[4][..], Format::V3, 0).err(), Some(Misread::Section));
    }
}
