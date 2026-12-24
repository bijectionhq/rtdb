//! The one caller of `minicbor`: the CBOR items that signed statements and certified images are made of.
//!
//! The library reads and writes one item at a time. What a statement holds, and in which order, is its owner's.
//! A [`Reader`] answers `None` for whatever it refuses, and a caller then drops the whole value. It checks here what the
//! library does not: a list has a length, and no list claims more items than bytes are left, so a loop over a claimed
//! length ends within the input. What is believed of the library is one sentence for each kind of call: a read stays inside
//! its input, refuses an item of another kind, and returns what was written; a write appends the shortest form of the item.
//! A longer form of a number is read too, so a reader that needs the canonical bytes writes its value again and compares.

use minicbor::{Decoder, Encoder, data::{Tag, Type}};

/// Reads items from the front of `'b`. Byte strings and texts are borrowed from it.
pub struct Reader<'b>(Decoder<'b>);

impl<'b> Reader<'b> {
    pub fn new(bytes: &'b [u8]) -> Self { Self(Decoder::new(bytes)) }

    /// Whether every byte was read.
    pub fn finished(&self) -> bool { self.left() == 0 }

    fn left(&self) -> usize { self.0.input().len().saturating_sub(self.0.position()) }

    /// The number of items of the list that begins here. Each takes a byte at least.
    pub fn array(&mut self) -> Option<u64> {
        let items = self.0.array().ok()??;
        (items <= self.left() as u64).then_some(items)
    }

    /// The number of entries of the map that begins here. Each takes two bytes at least.
    pub fn map(&mut self) -> Option<u64> {
        let entries = self.0.map().ok()??;
        (entries <= self.left() as u64 / 2).then_some(entries)
    }

    pub fn tag(&mut self) -> Option<u64> { self.0.tag().ok().map(Tag::as_u64) }
    pub fn u8(&mut self) -> Option<u8> { self.0.u8().ok() }
    pub fn u16(&mut self) -> Option<u16> { self.0.u16().ok() }
    pub fn u32(&mut self) -> Option<u32> { self.0.u32().ok() }
    pub fn u64(&mut self) -> Option<u64> { self.0.u64().ok() }
    pub fn i32(&mut self) -> Option<i32> { self.0.i32().ok() }
    pub fn i64(&mut self) -> Option<i64> { self.0.i64().ok() }
    pub fn bool(&mut self) -> Option<bool> { self.0.bool().ok() }
    pub fn null(&mut self) -> Option<()> { self.0.null().ok() }
    pub fn bytes(&mut self) -> Option<&'b [u8]> { self.0.bytes().ok() }
    pub fn str(&mut self) -> Option<&'b str> { self.0.str().ok() }

    /// Whether the next item is null, which is then read. Any other item stays unread.
    pub fn absent(&mut self) -> Option<bool> {
        if self.0.datatype().ok()? != Type::Null { return Some(false); }
        self.null().map(|()| true)
    }

    /// Whether the next item is a byte string. It stays unread.
    pub fn at_bytes(&self) -> Option<bool> { Some(self.0.datatype().ok()? == Type::Bytes) }
}

/// Appends items to a vector.
pub struct Writer(Encoder<Vec<u8>>);

impl Default for Writer {
    fn default() -> Self { Self::new() }
}

impl Writer {
    pub fn new() -> Self { Self(Encoder::new(Vec::new())) }

    pub fn finish(self) -> Vec<u8> { self.0.into_writer() }

    /// A payload cut short must never be signed, sent or stored, so a write that failed would stop here.
    #[allow(clippy::expect_used, reason = "A vector takes every write, and no item written here has an encoder that refuses.")]
    fn put(
        &mut self,
        write: impl FnOnce(&mut Encoder<Vec<u8>>) -> Result<&mut Encoder<Vec<u8>>, minicbor::encode::Error<std::convert::Infallible>>,
    ) -> &mut Self {
        write(&mut self.0).expect("a vector takes every write");
        self
    }

    /// Begins a list of `items` items, which the caller writes next.
    pub fn array(&mut self, items: u64) -> &mut Self { self.put(|out| out.array(items)) }
    /// Begins a map of `entries` entries, which the caller writes next.
    pub fn map(&mut self, entries: u64) -> &mut Self { self.put(|out| out.map(entries)) }
    pub fn tag(&mut self, tag: u64) -> &mut Self { self.put(|out| out.tag(Tag::new(tag))) }
    pub fn u8(&mut self, value: u8) -> &mut Self { self.put(|out| out.u8(value)) }
    pub fn u16(&mut self, value: u16) -> &mut Self { self.put(|out| out.u16(value)) }
    pub fn u32(&mut self, value: u32) -> &mut Self { self.put(|out| out.u32(value)) }
    pub fn u64(&mut self, value: u64) -> &mut Self { self.put(|out| out.u64(value)) }
    pub fn i32(&mut self, value: i32) -> &mut Self { self.put(|out| out.i32(value)) }
    pub fn i64(&mut self, value: i64) -> &mut Self { self.put(|out| out.i64(value)) }
    pub fn bool(&mut self, value: bool) -> &mut Self { self.put(|out| out.bool(value)) }
    pub fn null(&mut self) -> &mut Self { self.put(|out| out.null()) }
    pub fn bytes(&mut self, value: &[u8]) -> &mut Self { self.put(|out| out.bytes(value)) }
    pub fn str(&mut self, value: &str) -> &mut Self { self.put(|out| out.str(value)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_cannot_claim_more_items_than_bytes_are_left() {
        assert_eq!(Reader::new(&[0x82, 1, 2]).array(), Some(2));
        assert_eq!(Reader::new(&[0x83, 1, 2]).array(), None);
        assert_eq!(Reader::new(&[0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).array(), None);
        assert_eq!(Reader::new(&[0x9f, 1, 0xff]).array(), None, "a list without a length");
        assert_eq!(Reader::new(&[0xa1, 1, 2]).map(), Some(1));
        assert_eq!(Reader::new(&[0xa2, 1, 2]).map(), None);
    }

    #[test]
    fn an_absent_value_is_read_and_a_present_one_is_left() {
        let mut reader = Reader::new(&[0xf6, 7]);
        assert_eq!((reader.absent(), reader.absent(), reader.u8(), reader.finished()), (Some(true), Some(false), Some(7), true));
        assert_eq!(reader.absent(), None);
    }

    #[test]
    fn what_is_written_reads_back() {
        let mut writer = Writer::new();
        writer.array(7).tag(18).map(1).u8(200).i32(-7).i64(i64::MIN).u64(u64::MAX).bool(true).bytes(&[1; 300]).str("cell");
        let bytes = writer.finish();
        let mut reader = Reader::new(&bytes);
        assert_eq!((reader.array(), reader.tag(), reader.map(), reader.u8(), reader.i32()), (Some(7), Some(18), Some(1), Some(200), Some(-7)));
        assert_eq!((reader.i64(), reader.u64(), reader.bool()), (Some(i64::MIN), Some(u64::MAX), Some(true)));
        assert_eq!((reader.bytes(), reader.str(), reader.finished()), (Some([1; 300].as_slice()), Some("cell"), true));
    }
}
