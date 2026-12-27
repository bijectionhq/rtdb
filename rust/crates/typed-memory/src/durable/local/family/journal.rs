//! Logkeeper selects and retires the prefix. RTDB checks that each
//! consecutive turn or stationary receipt reconstructs its named image.
#[path = "journal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_w40_step;

use std::io;
use bincode::Options;
use rtdb_journal::{CommitError, Expectation, Held, Journal as Storage, JournalDirectory, Kind, Position, Write};
use journal_w40_step::{Place, Record, record_tag, tagged_record};
use super::super::local_step;
use super::{FamilyCommit, FamilyError, FamilyMaintenance, Id, family_step, invalid, manifest::Image};

pub(super) const IMAGE_LIMIT: usize = 128 * 1024 * 1024;
const MAX_TURNS: u64 = 64;
const JOURNAL_LIMIT: u64 = 64 * 1024 * 1024;
const HEADER: u64 = 1 + 8 + 32 + 32 + 8;

type Entry<'a> = (u8, u64, [u8; 32], [u8; 32], &'a [u8]);

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(IMAGE_LIMIT as u64 + HEADER).reject_trailing_bytes()
}

fn decode(bytes: &[u8]) -> io::Result<Entry<'_>> {
    require!(bytes.len() as u64 <= IMAGE_LIMIT as u64 + HEADER, "oversize family entry");
    codec().deserialize(bytes).map_err(|_| invalid("invalid family record"))
}

fn encode(record: Record, sequence: u64, prior: [u8; 32], image: &Image, body: &[u8]) -> io::Result<Vec<u8>> {
    codec().serialize(&(record_tag(record), sequence, prior, image.digest(), body)).map_err(|_| invalid("invalid family extent"))
}

fn root(sequence: u64, image: &Image) -> io::Result<Vec<u8>> {
    encode(Record::Root, sequence, [0; 32], image, &image.checkpoint())
}

/// What a replay has come to: the image, and what the entries behind the root spent.
struct Replayed {
    base: u64,
    sequence: u64,
    suffix: u64,
    /// The last entry holds the whole image, so it takes the place of the root.
    replaces: bool,
    image: Image,
}

impl Replayed {
    fn begin(root: &[u8]) -> io::Result<Self> {
        let (kind, base, prior, digest, body) = decode(root)?;
        let begins = journal_w40_step::begins(tagged_record(kind), prior == [0; 32], family_step::is_published(base));
        require!(begins, "invalid family root");
        let image = Image::read(body, None)?;
        require!(image.digest() == digest, "divergent family root");
        Ok(Self { base, sequence: base, suffix: 0, replaces: false, image })
    }

    fn follow(&mut self, bytes: &[u8]) -> io::Result<()> {
        require!(!self.replaces, "unretired family replacement");
        let (kind, next, prior, digest, body) = decode(bytes)?;
        require!(prior == self.image.digest(), "wrong family predecessor");
        self.replaces = self.admit(tagged_record(kind), next)?;
        self.suffix = journal_w40_step::grown(self.suffix, bytes.len() as u64).ok_or_else(|| invalid("family extent overflow"))?;
        let generation = family_step::journal_generation(self.base, next, MAX_TURNS);
        require!(journal_w40_step::is_bounded(self.replaces, generation, self.suffix, JOURNAL_LIMIT), "oversize family suffix");
        self.image = Image::read(body, (!self.replaces).then_some(&self.image))?;
        require!(self.image.digest() == digest, "divergent family replay");
        self.sequence = next;
        Ok(())
    }

    /// Whether the entry takes the place of the root. One that may not stand here is refused.
    fn admit(&self, record: Option<Record>, next: u64) -> io::Result<bool> {
        let follows = journal_step::accepts_turn(family_step::next_sequence(self.sequence), next);
        let beside_root = family_step::receipt_due(next, self.base, self.suffix != 0);
        match journal_w40_step::place(record, follows, beside_root) {
            Place::Extends => Ok(false),
            Place::Replaces => Ok(true),
            Place::SkipsTurn => Err(invalid("nonconsecutive family turn")),
            Place::Misplaced => Err(invalid("misplaced family receipt")),
            Place::Foreign => Err(invalid("unexpected family entry")),
        }
    }
}

pub(super) struct Journal {
    storage: Box<dyn Storage>,
    scope: Id,
    sequence: u64,
    base: u64,
    suffix: u64,
    image: Image,
    #[cfg(test)]
    lose_reply: Option<Position>,
}

#[cfg(test)]
impl<A: super::FamilyWriters> super::FamilyJournal<A> {
    /// The plaintext root and every selected suffix record, including any superseded bytes.
    pub(crate) fn journal_bytes(&self) -> io::Result<Vec<u8>> {
        let storage = &self.journal.storage;
        let mut bytes = storage.root().1.to_vec();
        storage.replay(&mut |_, record| {
            bytes.extend_from_slice(record);
            Ok(())
        })?;
        Ok(bytes)
    }
}

impl Journal {
    pub(super) fn create(dir: impl JournalDirectory, scope: Id, key: [u8; 32], sequence: u64, image: Image) -> io::Result<Self> {
        let storage = dir.create(Kind::Family, scope, key, &root(sequence, &image)?)?;
        Ok(Self {
            storage, scope, sequence, base: sequence, suffix: 0, image,
            #[cfg(test)]
            lose_reply: None,
        })
    }

    pub(super) fn open(
        dir: impl JournalDirectory, scope: Id, key: [u8; 32],
        before_repair: impl FnOnce(&Self) -> io::Result<()>,
    ) -> Result<Self, FamilyError> {
        let storage = dir.open(Kind::Family, scope, key)?;
        let mut replayed = Replayed::begin(storage.root().1)?;
        storage.replay(&mut |_, bytes| replayed.follow(bytes))?;
        let Replayed { base, sequence, suffix, replaces, image } = replayed;
        let mut journal = Self {
            storage, scope, sequence, base, suffix, image,
            #[cfg(test)]
            lose_reply: None,
        };
        // A selected replacement still has its exact append receipt here.
        // Settle before any repair can retire it, even if repair later fails.
        before_repair(&journal)?;
        if replaces {
            journal.compact().map_err(|error| FamilyError::maintenance(sequence, FamilyMaintenance::Checkpoint(error)))?;
        }
        Ok(journal)
    }

    pub(super) fn answer_guard(&self) -> io::Result<rtdb_journal::AnswerGuard> { self.storage.answer_guard() }
    pub(super) fn settle(&self, expected: rtdb_journal::Expectation) -> io::Result<rtdb_journal::Settlement> {
        self.storage.settle(expected)
    }

    pub(super) fn incarnation(&self) -> Id { self.storage.incarnation() }
    pub(super) fn scope(&self) -> Id { self.scope }
    pub(super) fn sequence(&self) -> u64 { self.sequence }
    pub(super) fn image(&self) -> &Image { &self.image }
    pub(super) fn undated_base(&self) -> bool {
        family_step::receipt_due(self.sequence, self.base, self.suffix != 0)
    }

    fn commit(&mut self, position: Position, bytes: &[u8]) -> Result<Expectation, CommitError> {
        let Held(receipt) = self.storage.commit(Write { position, bytes })?;
        #[cfg(test)]
        if self.lose_reply == Some(position) {
            return Err(CommitError::Unknown(receipt, io::ErrorKind::Interrupted.into()));
        }
        let end = (receipt.position == position).then_some(self.storage.end());
        let selected = match position {
            Position::Decision(at) => local_step::receipt_through(end, at),
            Position::Checkpoint(at) => local_step::receipt_through(end, at) && self.storage.root() == (at, bytes),
        };
        if !selected {
            return Err(CommitError::Unknown(receipt, invalid("wrong family publication")));
        }
        Ok(receipt)
    }

    pub(super) fn compact(&mut self) -> Result<(), CommitError> {
        let through = self.storage.end();
        if !journal_step::needs_compaction(through, self.storage.root().0) { return Ok(()); }
        let bytes = root(self.sequence, &self.image).map_err(CommitError::Refused)?;
        self.commit(Position::Checkpoint(through), &bytes)?;
        self.base = self.sequence;
        self.suffix = 0;
        Ok(())
    }

    pub(super) fn publish(&mut self, sequence: u64, image: Image, replace: bool) -> Result<FamilyCommit, FamilyError> {
        require!(journal_step::accepts_turn(family_step::next_sequence(self.sequence), sequence), "nonconsecutive family publication");
        let (bytes, replacement) = self.prepare(sequence, &image, replace, Record::Turn)?;
        let append = self.install(sequence, image, replacement, &bytes)
            .map_err(|error| FamilyError::Append { sequence, replacement, error })?;
        let commit = FamilyCommit { sequence, append };
        if replacement {
            self.compact().map_err(|error| commit.interrupted(FamilyMaintenance::Checkpoint(error)))?;
        }
        Ok(commit)
    }

    pub(super) fn date(&mut self, image: Image) -> Result<(), FamilyMaintenance> {
        require!(self.undated_base(), "family receipt outside its checkpoint");
        let (bytes, replacement) = self.prepare(self.sequence, &image, false, Record::Receipt)?;
        let receipt = self.install(self.sequence, image, replacement, &bytes).map_err(FamilyMaintenance::Receipt)?;
        if replacement {
            self.compact().map_err(|error| FamilyMaintenance::ReceiptCheckpoint { receipt, error })?;
        }
        Ok(())
    }

    fn prepare(&self, sequence: u64, image: &Image, replace: bool, record: Record) -> io::Result<(Vec<u8>, bool)> {
        let prior = self.image.digest();
        if family_step::can_extend(replace, self.base, sequence, MAX_TURNS) {
            let delta = image.changes(&self.image);
            let room = family_step::suffix_space(0, self.suffix, JOURNAL_LIMIT)
                .ok_or_else(|| invalid("invalid family stream length"))?;
            if family_step::record_fits(delta.len() as u64, HEADER, room) {
                require!(Image::read(&delta, Some(&self.image))?.digest() == image.digest(), "family delta disagrees with source image");
                return Ok((encode(record, sequence, prior, image, &delta)?, false));
            }
        }
        Ok((encode(journal_w40_step::whole(record), sequence, prior, image, &image.checkpoint())?, true))
    }

    fn install(&mut self, sequence: u64, image: Image, replacement: bool, bytes: &[u8]) -> Result<Expectation, CommitError> {
        let next = self.storage.end().checked_add(1)
            .ok_or_else(|| CommitError::Refused(invalid("family ordinal exhausted")))?;
        let receipt = self.commit(Position::Decision(next), bytes)?;
        if !replacement { self.suffix += bytes.len() as u64; }
        self.sequence = sequence;
        self.image = image;
        Ok(receipt)
    }

    #[cfg(test)]
    pub(super) fn lose_reply_at(&mut self, position: Position) { self.lose_reply = Some(position); }

    #[cfg(test)]
    pub(super) fn suffix_bytes(&self) -> u64 { self.suffix }

    #[cfg(test)]
    pub(super) fn append_wrong_generation(&mut self) -> io::Result<()> {
        let bytes = encode(Record::Replace, self.sequence, self.image.digest(), &self.image, &self.image.checkpoint())?;
        self.commit(Position::Decision(self.storage.end() + 1), &bytes).map(|_| ()).map_err(io::Error::other)
    }
}
