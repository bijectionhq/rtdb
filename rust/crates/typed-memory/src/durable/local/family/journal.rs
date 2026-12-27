//! Logkeeper selects and retires the prefix. RTDB checks that each
//! consecutive turn or stationary receipt reconstructs its named image.
#[path = "journal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_step;

use std::io;
use bincode::Options;
use rtdb_effects::journal::{CommitError, Expectation, Held, Journal as Storage, JournalDirectory, Kind, Position, Write};
use super::{FamilyCommit, FamilyError, FamilyMaintenance, Id, family_step, invalid, manifest::Image};

pub(super) const IMAGE_LIMIT: usize = 128 * 1024 * 1024;
const MAX_TURNS: u64 = 64;
const JOURNAL_LIMIT: u64 = 64 * 1024 * 1024;
const ROOT: u8 = 0;
const TURN: u8 = 1;
const REPLACE: u8 = 2;
const RECEIPT: u8 = 3;
const FULL_RECEIPT: u8 = 4;
const HEADER: u64 = 1 + 8 + 32 + 32 + 8;

type Entry<'a> = (u8, u64, [u8; 32], [u8; 32], &'a [u8]);

fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(IMAGE_LIMIT as u64 + HEADER).reject_trailing_bytes()
}

fn decode(bytes: &[u8]) -> io::Result<Entry<'_>> {
    require!(bytes.len() as u64 <= IMAGE_LIMIT as u64 + HEADER, "oversize family entry");
    codec().deserialize(bytes).map_err(|_| invalid("invalid family record"))
}

fn encode(kind: u8, sequence: u64, prior: [u8; 32], image: &Image, body: &[u8]) -> io::Result<Vec<u8>> {
    codec().serialize(&(kind, sequence, prior, image.digest(), body)).map_err(|_| invalid("invalid family extent"))
}

fn root(sequence: u64, image: &Image) -> io::Result<Vec<u8>> {
    encode(ROOT, sequence, [0; 32], image, &image.checkpoint())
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
        let (kind, base, prior, digest, body) = decode(storage.root().1)?;
        require!(kind == ROOT && prior == [0; 32] && family_step::is_published(base), "invalid family root");
        let mut sequence = base;
        let mut image = Image::read(body, None)?;
        require!(image.digest() == digest, "divergent family root");
        let mut suffix = 0u64;
        let mut replace = false;
        storage.replay(&mut |_, bytes| {
            require!(!replace, "unretired family replacement");
            let (kind, next, prior, digest, body) = decode(bytes)?;
            require!(prior == image.digest(), "wrong family predecessor");
            match kind {
                TURN | REPLACE => {
                    require!(journal_step::accepts_turn(family_step::next_sequence(sequence), next), "nonconsecutive family turn");
                }
                RECEIPT | FULL_RECEIPT => {
                    require!(suffix == 0 && next == base, "misplaced family receipt");
                }
                _ => return Err(invalid("unexpected family entry")),
            }
            replace = matches!(kind, REPLACE | FULL_RECEIPT);
            suffix = suffix.checked_add(bytes.len() as u64).ok_or_else(|| invalid("family extent overflow"))?;
            require!(replace || (family_step::journal_generation(base, next, MAX_TURNS) && suffix <= JOURNAL_LIMIT),
                "oversize family suffix");
            image = Image::read(body, (!replace).then_some(&image))?;
            require!(image.digest() == digest, "divergent family replay");
            sequence = next;
            Ok(())
        })?;
        let mut journal = Self {
            storage, scope, sequence, base, suffix, image,
            #[cfg(test)]
            lose_reply: None,
        };
        // A selected replacement still has its exact append receipt here.
        // Settle before any repair can retire it, even if repair later fails.
        before_repair(&journal)?;
        if replace {
            journal.compact().map_err(|error| FamilyError::maintenance(sequence, FamilyMaintenance::Checkpoint(error)))?;
        }
        Ok(journal)
    }

    pub(super) fn answer_guard(&self) -> io::Result<rtdb_effects::journal::AnswerGuard> { self.storage.answer_guard() }
    pub(super) fn settle(&self, expected: crate::durable::Expectation) -> io::Result<crate::durable::Settlement> {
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
        let selected = match position {
            Position::Decision(end) => self.storage.end() == end,
            Position::Checkpoint(at) => self.storage.end() == at && self.storage.root() == (at, bytes),
        };
        if !selected || receipt.position != position {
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
        let (bytes, replacement) = self.prepare(sequence, &image, replace, TURN)?;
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
        let (bytes, replacement) = self.prepare(self.sequence, &image, false, RECEIPT)?;
        let receipt = self.install(self.sequence, image, replacement, &bytes).map_err(FamilyMaintenance::Receipt)?;
        if replacement {
            self.compact().map_err(|error| FamilyMaintenance::ReceiptCheckpoint { receipt, error })?;
        }
        Ok(())
    }

    fn prepare(&self, sequence: u64, image: &Image, replace: bool, kind: u8) -> io::Result<(Vec<u8>, bool)> {
        let prior = self.image.digest();
        if family_step::can_extend(replace, self.base, sequence, MAX_TURNS) {
            let delta = image.changes(&self.image);
            let room = family_step::suffix_space(0, self.suffix, JOURNAL_LIMIT)
                .ok_or_else(|| invalid("invalid family stream length"))?;
            if family_step::record_fits(delta.len() as u64, HEADER, room) {
                require!(Image::read(&delta, Some(&self.image))?.digest() == image.digest(), "family delta disagrees with source image");
                return Ok((encode(kind, sequence, prior, image, &delta)?, false));
            }
        }
        let kind = if kind == TURN { REPLACE } else { FULL_RECEIPT };
        Ok((encode(kind, sequence, prior, image, &image.checkpoint())?, true))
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
        let bytes = encode(REPLACE, self.sequence, self.image.digest(), &self.image, &self.image.checkpoint())?;
        self.commit(Position::Decision(self.storage.end() + 1), &bytes).map(|_| ()).map_err(io::Error::other)
    }
}
