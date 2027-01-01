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

use super::journal_step::{self, Fragment};

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

/// The records of one decision, of at most `limit` bytes each. `limit` has room for more than the tag.
pub(super) fn records(decision: &[u8], limit: usize) -> impl Iterator<Item = Vec<u8>> {
    let mut chunks = decision.chunks(journal_step::chunk_room(limit));
    let count = journal_step::record_count(chunks.len());
    (0..count).map(move |index| {
        let mut record = vec![journal_step::record_tag(index, count)];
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
        match journal_step::fragment(*tag, self.0.take()) {
            Fragment::Whole => Ok(Some(Cow::Borrowed(chunk))),
            Fragment::First => Ok(self.extend(Vec::new(), chunk, *tag)),
            Fragment::Middle(buffer) | Fragment::Last(buffer) => Ok(self.extend(buffer, chunk, *tag)),
            Fragment::Orphan => Err(invalid("a journal decision without its beginning")),
            Fragment::Unknown(prior) => Err(self.unknown_record(prior)),
        }
    }

    fn unknown_record(&mut self, prior: Option<Vec<u8>>) -> io::Error {
        self.0 = prior;
        invalid("unknown journal record")
    }

    fn extend(&mut self, mut buffer: Vec<u8>, chunk: &[u8], tag: u8) -> Option<Cow<'static, [u8]>> {
        buffer.extend_from_slice(chunk);
        if crate::storage_step::ends_fragment(tag) { return Some(Cow::Owned(buffer)); }
        self.0 = Some(buffer);
        None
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
        while !rest.is_empty() {
            let (length, behind) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("trailing bytes in a journal root"))?;
            let length = usize::try_from(u64::from_be_bytes(*length)).map_err(io::Error::other)?;
            let (decision, next) = journal_step::root_prefix(behind, length).ok_or_else(|| invalid("a cut decision in a journal root"))?;
            each(decision)?;
            rest = next;
        }
        Ok(())
    }

    fn split(bytes: &[u8]) -> io::Result<(Self, &[u8], &[u8])> {
        let malformed = || invalid("malformed journal root");
        let (rest, image) = bytes.split_last_chunk::<8>().ok_or_else(malformed)?;
        let (rest, through) = rest.split_last_chunk::<8>().ok_or_else(malformed)?;
        let image = usize::try_from(u64::from_be_bytes(*image)).map_err(io::Error::other)?;
        let (plain, carried) = journal_step::root_prefix(rest, image).ok_or_else(malformed)?;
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
    fn only_a_started_decision_accepts_a_continuation() {
        let mut assembly = Assembly::default();
        for tag in [2, 3] { assert!(assembly.take(&[tag]).is_err()); }
        assert!(assembly.take(&[1, 7]).unwrap().is_none());
        assert!(assembly.take(&[4]).is_err());
        assert_eq!(assembly.take(&[3, 8]).unwrap().unwrap().as_ref(), &[7, 8]);
        assert!(assembly.take(&[3]).is_err());
    }

    #[test]
    fn a_truncated_length_or_payload_cannot_reach_the_reader() {
        for cut in 1..10 {
            let mut writer = RootWriter::new(4, b"");
            writer.carry(b"ab");
            writer.bytes.truncate(cut);
            let mut called = false;
            let result = Root::carried(&writer.finish(), &mut |_| { called = true; Ok(()) });
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
            assert!(!called);
        }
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
