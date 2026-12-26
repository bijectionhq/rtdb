//! Arrow IPC metadata prefixes shared by file and stream codecs.

use std::io::{self, Read};

use super::message_place::prefix_extent;

pub use super::message_place::MessagePrefix;

/// End of a V5 IPC stream.
pub const END_OF_STREAM: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

impl MessagePrefix {
    /// The prefix plus metadata must end at the selected alignment.
    /// The alignment must be nonzero.
    pub fn padded(metadata_length: usize, continuation: bool, alignment: usize) -> io::Result<(Self, usize)> {
        Self::aligned_prefix(metadata_length, continuation, alignment)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Arrow IPC metadata framing exceeds its wire length"))
    }
}

/// Reads legacy and continuation-prefixed metadata, distinguishing EOF from a partial prefix.
pub fn read_message_prefix(reader: &mut (impl Read + ?Sized)) -> io::Result<Option<MessagePrefix>> {
    let Some(first) = (&mut *reader).bytes().next().transpose()? else { return Ok(None); };
    let mut word = [first, 0, 0, 0];
    reader.read_exact(&mut word[1..])?;
    if prefix_extent(word) == word.len() { return Ok(MessagePrefix::take(&mut &word[..])); }
    let mut held = [0; 8];
    let (marker, length) = held.split_at_mut(4);
    marker.copy_from_slice(&word);
    reader.read_exact(length)?;
    Ok(MessagePrefix::take(&mut &held[..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_and_continuation_prefixes_round_trip_with_alignment() {
        for (continuation, alignment) in [(false, 8), (true, 8), (true, 64)] {
            let (prefix, pad) = MessagePrefix::padded(17, continuation, alignment).unwrap();
            let encoded = prefix.bytes();
            let decoded = read_message_prefix(&mut &encoded[..]).unwrap().unwrap();
            assert_eq!(decoded.has_continuation(), continuation);
            assert_eq!(decoded.metadata_length as usize, 17 + pad);
            assert_eq!((encoded.len() + 17 + pad) % alignment, 0);
            assert_eq!(decoded.bytes(), encoded);
            assert!(read_message_prefix(&mut &encoded[..encoded.len() - 1]).is_err());
        }
        assert!(MessagePrefix::padded(i32::MAX as usize, true, 64).is_err());
        assert_eq!(MessagePrefix::padded(4, false, 8).unwrap().1, 0);
        assert_eq!(MessagePrefix::padded(4, true, 8).unwrap().1, 4);
        assert_eq!(MessagePrefix::new(true, 0).bytes(), END_OF_STREAM);
    }
}
