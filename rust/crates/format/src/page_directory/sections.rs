//! Which sections a stored page directory holds, and where their entries end.
//!
//! A directory holds one digest for each page. A row root and a zone map for each page can follow, each section behind a
//! salt of its own. Only the third format states its sections in a byte.

use crate::field;

/// The format of a directory, which its first bytes name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Format { V1, V2, V3 }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Sections {
    pub(super) audit: bool,
    pub(super) zone_maps: bool,
}

/// The oldest format that can hold `sections`.
pub(super) fn format_of(sections: Sections) -> Format {
    if sections.zone_maps { Format::V3 } else if sections.audit { Format::V2 } else { Format::V1 }
}

/// The byte that states `sections` in the third format.
pub(super) fn flags_of(sections: Sections) -> u8 {
    match (sections.audit, sections.zone_maps) { (false, false) => 0, (true, false) => 1, (false, true) => 2, (true, true) => 3 }
}

/// The sections of a directory, or nothing where `flags`, the byte of the third format, names one that no build knows.
pub(super) fn stated(format: Format, flags: Option<u8>) -> Option<Sections> {
    match (format, flags) {
        (Format::V1, _) => Some(Sections { audit: false, zone_maps: false }),
        (Format::V2, _) => Some(Sections { audit: true, zone_maps: false }),
        (Format::V3, Some(0)) => Some(Sections { audit: false, zone_maps: false }),
        (Format::V3, Some(1)) => Some(Sections { audit: true, zone_maps: false }),
        (Format::V3, Some(2)) => Some(Sections { audit: false, zone_maps: true }),
        (Format::V3, Some(3)) => Some(Sections { audit: true, zone_maps: true }),
        (Format::V3, _) => None,
    }
}

/// Why a section does not hold one entry for each page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EntriesFault {
    /// Their length is no `usize`.
    Overflow,
    Short,
}

/// The entries of a section, `width` bytes for each of `pages`, from the start of `rest`.
pub(super) fn entries<'a>(rest: &mut &'a [u8], pages: usize, width: usize) -> Result<&'a [u8], EntriesFault> {
    match pages.checked_mul(width) {
        Some(length) => match field::take(rest, length) { Some(entries) => Ok(entries), None => Err(EntriesFault::Short) },
        None => Err(EntriesFault::Overflow),
    }
}

/// The length of the Arrow file whose footer starts at `footer_start`. Ten bytes follow a footer: its length and the magic.
pub(super) fn file_length(footer_start: u64, footer_length: u32) -> Option<u64> {
    match footer_start.checked_add(footer_length as u64) { Some(end) => end.checked_add(10), None => None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_directory_states_the_sections_that_were_written() {
        for (audit, zone_maps, format) in [
            (false, false, Format::V1), (true, false, Format::V2), (false, true, Format::V3), (true, true, Format::V3),
        ] {
            let sections = Sections { audit, zone_maps };
            assert_eq!((format_of(sections), stated(format, Some(flags_of(sections)))), (format, Some(sections)));
        }
        assert_eq!(stated(Format::V3, Some(0)), Some(Sections { audit: false, zone_maps: false }));
        assert!((4..=u8::MAX).all(|flags| stated(Format::V3, Some(flags)).is_none()));
        assert_eq!(stated(Format::V3, None), None);
    }

    #[test]
    fn a_section_holds_one_entry_for_each_page() {
        let bytes = [7u8; 9];
        let mut rest = &bytes[..];
        assert_eq!((entries(&mut rest, 2, 3).map(<[u8]>::len), rest.len()), (Ok(6), 3));
        assert_eq!((entries(&mut rest, 2, 2), rest.len()), (Err(EntriesFault::Short), 3));
        assert_eq!(entries(&mut rest, usize::MAX, 2), Err(EntriesFault::Overflow));
        assert_eq!((entries(&mut rest, 1, 3).map(<[u8]>::len), rest.len()), (Ok(3), 0));
    }

    #[test]
    fn a_file_ends_ten_bytes_behind_its_footer() {
        assert_eq!((file_length(8, 100), file_length(u64::MAX - 109, 100)), (Some(118), None));
    }
}
