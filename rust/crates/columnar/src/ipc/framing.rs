//! Arrow IPC metadata prefixes shared by file and stream codecs.

use std::io::{self, Read};

const CONTINUATION: [u8; 4] = [0xff; 4];

/// End of a V5 IPC stream.
pub const END_OF_STREAM: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

pub struct MessagePrefix {
    bytes: [u8; 8],
    extent: usize,
    pub metadata_length: i32,
}

impl MessagePrefix {
    /// Builds a prefix for an already padded metadata length.
    pub fn new(continuation: bool, metadata_length: i32) -> Self {
        let mut bytes = END_OF_STREAM;
        let extent = if continuation { 8 } else { 4 };
        let length = metadata_length.to_le_bytes();
        if continuation { bytes[4..].copy_from_slice(&length) } else { bytes[..4].copy_from_slice(&length) }
        Self { bytes, extent, metadata_length }
    }

    /// The prefix plus metadata must end at the selected alignment.
    pub fn padded(metadata_length: usize, continuation: bool, alignment: usize) -> io::Result<(Self, usize)> {
        let extent = if continuation { 8 } else { 4 };
        let invalid = || io::Error::new(io::ErrorKind::InvalidInput, "Arrow IPC metadata framing exceeds its wire length");
        let unpadded = metadata_length.checked_add(extent).ok_or_else(invalid)?;
        let framed = unpadded.checked_next_multiple_of(alignment).ok_or_else(invalid)?;
        let padded = i32::try_from(framed - extent).map_err(|_| invalid())?;
        Ok((Self::new(continuation, padded), framed - unpadded))
    }

    pub fn bytes(&self) -> &[u8] { if self.has_continuation() { &self.bytes } else { &self.bytes[..4] } }

    pub fn has_continuation(&self) -> bool { self.extent == 8 }
}

/// Reads legacy and continuation-prefixed metadata, distinguishing EOF from a partial prefix.
pub fn read_message_prefix(reader: &mut (impl Read + ?Sized)) -> io::Result<Option<MessagePrefix>> {
    let Some(first) = (&mut *reader).bytes().next().transpose()? else { return Ok(None); };
    let mut word = [first, 0, 0, 0];
    reader.read_exact(&mut word[1..])?;
    let continuation = word == CONTINUATION;
    if continuation { reader.read_exact(&mut word)?; }
    Ok(Some(MessagePrefix::new(continuation, i32::from_le_bytes(word))))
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
        assert_eq!(MessagePrefix::new(true, 0).bytes(), END_OF_STREAM);
    }
}
