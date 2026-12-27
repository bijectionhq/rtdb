//! How the opaque objects of a journal lie in a log.
//!
//! A decision is one record, or several where it is larger than one append. It is held once its last record is: what a crash
//! left of an unfinished one is passed over, and goes with the next checkpoint.
//!
//! A log has one root, and that covers all of it. A journal may replace a prefix alone. So the image of a root carries the
//! decisions behind that prefix:
//!
//! `image · (length · decision)* · through · length of the image`
use std::{borrow::Cow, io};

use zeroize::Zeroizing;

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

/// Which part of its decision a record has.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Part {
    Whole = 0,
    First = 1,
    Middle = 2,
    Last = 3,
}

impl Part {
    fn at(first: bool, last: bool) -> Self {
        match (first, last) {
            (true, true) => Self::Whole,
            (true, false) => Self::First,
            (false, false) => Self::Middle,
            (false, true) => Self::Last,
        }
    }

    fn read(tag: u8) -> Option<Self> {
        [Self::Whole, Self::First, Self::Middle, Self::Last].into_iter().find(|part| *part as u8 == tag)
    }
}

/// The records of one decision, of at most `limit` bytes each. `limit` has room for more than the tag.
pub(super) fn records(decision: &[u8], limit: usize) -> impl Iterator<Item = Vec<u8>> {
    let room = limit.saturating_sub(1).max(1);
    let count = decision.len().div_ceil(room).max(1);
    let mut chunks = decision.chunks(room);
    (0..count).map(move |index| {
        let part = Part::at(index == 0, index + 1 == count);
        let mut record = vec![part as u8];
        record.extend_from_slice(chunks.next().unwrap_or_default());
        record
    })
}

/// Puts decisions together again.
#[derive(Default)]
pub(super) struct Assembly(Option<Vec<u8>>);

impl Assembly {
    /// The decision that ends with `record`.
    pub(super) fn take<'a>(&mut self, record: &'a [u8]) -> io::Result<Option<Cow<'a, [u8]>>> {
        let (tag, chunk) = record.split_first().ok_or_else(|| invalid("empty journal record"))?;
        let part = Part::read(*tag).ok_or_else(|| invalid("unknown journal record"))?;
        let begun = self.0.take();
        match part {
            Part::Whole => return Ok(Some(Cow::Borrowed(chunk))),
            Part::First => self.0 = Some(chunk.to_vec()),
            Part::Middle | Part::Last => {
                let mut decision = begun.ok_or_else(|| invalid("a journal decision without its beginning"))?;
                decision.extend_from_slice(chunk);
                if part == Part::Last { return Ok(Some(Cow::Owned(decision))); }
                self.0 = Some(decision);
            }
        }
        Ok(None)
    }
}

/// Writes the image of a root.
pub(super) struct RootWriter {
    bytes: Zeroizing<Vec<u8>>,
    through: u64,
    image: u64,
}

impl RootWriter {
    pub(super) fn new(through: u64, image: &[u8]) -> Self {
        let mut bytes = Zeroizing::new(Vec::with_capacity(image.len().saturating_add(16)));
        bytes.extend_from_slice(image);
        Self { bytes, through, image: image.len() as u64 }
    }

    /// The decision behind the last one, or behind `through`.
    pub(super) fn carry(&mut self, decision: &[u8]) {
        self.bytes.extend_from_slice(&(decision.len() as u64).to_be_bytes());
        self.bytes.extend_from_slice(decision);
    }

    pub(super) fn finish(mut self) -> Zeroizing<Vec<u8>> {
        self.bytes.extend_from_slice(&self.through.to_be_bytes());
        self.bytes.extend_from_slice(&self.image.to_be_bytes());
        self.bytes
    }
}

/// Where the parts of a root's image are.
#[derive(Clone, Copy)]
pub(super) struct Root {
    pub(super) through: u64,
    image: usize,
}

impl Root {
    pub(super) fn read(bytes: &[u8]) -> io::Result<Self> { Self::split(bytes).map(|(root, _, _)| root) }

    pub(super) fn image<'a>(&self, bytes: &'a [u8]) -> &'a [u8] { bytes.get(..self.image).unwrap_or_default() }

    /// Delivers the decisions that `bytes` carries behind its prefix, in order.
    pub(super) fn carried(bytes: &[u8], each: &mut dyn FnMut(&[u8]) -> io::Result<()>) -> io::Result<()> {
        let (_, _, mut rest) = Self::split(bytes)?;
        while let Some((length, behind)) = rest.split_first_chunk::<8>() {
            let length = usize::try_from(u64::from_be_bytes(*length)).map_err(io::Error::other)?;
            let (decision, next) = behind.split_at_checked(length).ok_or_else(|| invalid("a cut decision in a journal root"))?;
            each(decision)?;
            rest = next;
        }
        if rest.is_empty() { Ok(()) } else { Err(invalid("trailing bytes in a journal root")) }
    }

    fn split(bytes: &[u8]) -> io::Result<(Self, &[u8], &[u8])> {
        let malformed = || invalid("malformed journal root");
        let (rest, image) = bytes.split_last_chunk::<8>().ok_or_else(malformed)?;
        let (rest, through) = rest.split_last_chunk::<8>().ok_or_else(malformed)?;
        let image = usize::try_from(u64::from_be_bytes(*image)).map_err(io::Error::other)?;
        let (plain, carried) = rest.split_at_checked(image).ok_or_else(malformed)?;
        Ok((Self { through: u64::from_be_bytes(*through), image }, plain, carried))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assembled(records: &[Vec<u8>]) -> io::Result<Vec<Vec<u8>>> {
        let mut assembly = Assembly::default();
        let mut decisions = Vec::new();
        for record in records { decisions.extend(assembly.take(record)?.map(Cow::into_owned)); }
        Ok(decisions)
    }

    #[test]
    fn a_decision_of_any_length_comes_back_from_its_records() {
        for length in 0..20 {
            let decision: Vec<u8> = (0..length).collect();
            let records: Vec<_> = records(&decision, 5).collect();
            assert!(records.iter().all(|record| record.len() <= 5), "{length}");
            assert_eq!(records.len(), decision.len().div_ceil(4).max(1));
            assert_eq!(assembled(&records).unwrap(), [decision]);
        }
    }

    #[test]
    fn an_unfinished_decision_is_passed_over_and_never_completed_by_the_next() {
        let (lost, next) = (records(b"lost decision", 5), records(b"next one", 5));
        let cut: Vec<_> = lost.take(2).chain(next).collect();
        assert_eq!(assembled(&cut).unwrap(), [b"next one".to_vec()]);
        assert!(assembled(&cut[..2]).unwrap().is_empty());
        assert!(assembled(&cut[1..2]).is_err());
        assert!(assembled(&[vec![4, 0]]).is_err() && assembled(&[vec![]]).is_err());
    }

    #[test]
    fn a_root_gives_back_its_image_and_the_decisions_behind_it() {
        for carried in [vec![], vec![b"".to_vec(), b"second".to_vec()]] {
            let mut writer = RootWriter::new(7, b"image");
            for decision in &carried { writer.carry(decision); }
            let bytes = writer.finish();
            let root = Root::read(&bytes).unwrap();
            let mut found = Vec::new();
            Root::carried(&bytes, &mut |decision| { found.push(decision.to_vec()); Ok(()) }).unwrap();
            assert_eq!((root.through, root.image(&bytes), found), (7, b"image".as_slice(), carried));
            assert!(Root::read(&bytes[bytes.len() - 15..]).is_err());
        }
    }
}
