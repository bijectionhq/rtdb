//! One authenticated root for the whole family. A slot begins with a
//! checkpoint and may carry one receipt at that generation, then consecutive
//! turns. The root alone commits a prefix. A tail past it is never promoted.
#[path = "journal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_step;
use journal_step::{Kind, Slot};

use std::{
    fs::OpenOptions,
    path::{Path, PathBuf},
    io::{self, Read, Write},
};

use bincode::Options;
use rtdb_crypto::symmetric::Aes256Siv;
use logkeeper_durable::{
    SyncPolicy, sync_directory,
    register::{Head as Selection, Register, Turn},
    segment::{self, Stamp},
};
use sha2::{Digest as _, Sha256};

use super::{DOMAIN, Id, NAME, family_step, invalid, manifest::Image};
use super::super::{clear_staging, replace_in};

pub(super) const IMAGE_LIMIT: usize = 128 * 1024 * 1024;
const FRAME_LIMIT: usize = IMAGE_LIMIT + 1024;
const MAX_TURNS: u64 = 64;
const JOURNAL_LIMIT: u64 = 64 * 1024 * 1024;
const RECORD_LIMIT: u64 = FRAME_LIMIT as u64 + segment::PREFIX as u64;
const FILE_LIMIT: u64 = RECORD_LIMIT + JOURNAL_LIMIT;
const _: () = assert!(segment::PREFIX == 64);
const MARK_LIMIT: u64 = 1024;
type Digest = [u8; 32];

impl Slot {
    fn other(self) -> Self { journal_step::alternate_slot(self) }
    fn name(self) -> &'static str { journal_step::slot_name(self) }
}

impl Kind {
    fn label(self) -> &'static [u8] { journal_step::label(self).as_bytes() }
}

#[derive(Clone, Copy)]
struct Head {
    slot: Slot,
    base: u64,
    sequence: u64,
    dated: bool,
    checkpoint_bytes: u64,
    committed: u64,
    tail: Digest,
    image: Digest,
}

impl Head {
    fn encode(self, revision: u64, cipher: &mut Aes256Siv, scope: Id) -> io::Result<Vec<u8>> {
        let bytes = bincode::serialize(&(
            journal_step::slot_bit(self.slot), self.base, self.sequence, self.dated,
            self.checkpoint_bytes, self.committed, self.tail, self.image,
        )).map_err(io::Error::other)?;
        cipher.seal(&[DOMAIN, &scope, b"head", &revision.to_le_bytes()], &bytes).map_err(|_| invalid("cannot seal family marker"))
    }

    fn read(selected: &Selection, cipher: &mut Aes256Siv, scope: Id) -> io::Result<Self> {
        let body = rtdb_value::format_tag::body(DOMAIN, selected.body()).ok_or_else(|| invalid("unknown family directory format"))?;
        let data = cipher.open(&[DOMAIN, &scope, b"head", &selected.revision().to_le_bytes()], body)
            .map_err(|_| invalid("family marker authentication failed"))?;
        type Fields = (bool, u64, u64, bool, u64, u64, Digest, Digest);
        let (second, base, sequence, dated, checkpoint_bytes, committed, tail, image): Fields =
            bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes()
                .deserialize(&data).map_err(|_| invalid("invalid family marker"))?;
        require!(family_step::journal_generation(base, sequence, MAX_TURNS),
            "invalid family generation");
        require!(family_step::journal_lengths(checkpoint_bytes, committed, FRAME_LIMIT as u64, JOURNAL_LIMIT),
            "invalid family stream length");
        let slot = if second { Slot::B } else { Slot::A };
        Ok(Self { slot, base, sequence, dated, checkpoint_bytes, committed, tail, image })
    }
}

/// A passive writer. Its cached image is the predecessor of the next edit.
/// The writer swaps it only after the commit marker and directory are durable.
pub(super) struct Journal {
    directory: PathBuf,
    register: Register,
    selected: Selection,
    scope: Id,
    cipher: Aes256Siv,
    head: Head,
    image: Image,
}

struct Frame {
    kind: Kind,
    slot: Slot,
    sequence: u64,
    prior: Digest,
}

impl Frame {
    fn seal(&self, cipher: &mut Aes256Siv, scope: Id, bytes: &[u8]) -> io::Result<Vec<u8>> {
        cipher.seal(&[
            DOMAIN, &scope, self.slot.name().as_bytes(), self.kind.label(), &self.sequence.to_le_bytes(), &self.prior,
        ], bytes).map_err(|_| invalid("cannot seal family record"))
    }

    fn read(
        &self, stream: &mut io::Take<impl Read>, ordinal: u64, cipher: &mut Aes256Siv, scope: Id, previous: Option<&Image>,
    ) -> io::Result<(Image, Digest)> {
        let remaining = stream.limit().min(RECORD_LIMIT);
        let mut bytes = Vec::new();
        let record = segment::read(stream, remaining, None, &mut bytes)?
            .ok_or_else(|| invalid("torn or oversized committed family frame"))?;
        require!(family_step::sealed_size(bytes.len() as u64, FRAME_LIMIT as u64), "invalid family frame length");
        let digest: Digest = Sha256::digest(&bytes).into();
        require!(record.sequence == ordinal && record.stamp.position == self.sequence && record.stamp.digest == digest,
            "family segment disagrees with the selected generation");
        let data = cipher.open(&[
            DOMAIN, &scope, self.slot.name().as_bytes(), self.kind.label(), &self.sequence.to_le_bytes(), &self.prior,
        ], &bytes).map_err(|_| invalid("family record authentication failed"))?;
        let image = match self.kind {
            Kind::Checkpoint => {
                require!(family_step::record_fits(data.len() as u64, 0, IMAGE_LIMIT as u64), "oversize family checkpoint");
                Image::read(&data, None)?
            }
            Kind::Receipt | Kind::Turn => Image::read(&data, previous)?,
        };
        Ok((image, digest))
    }
}

/// Synchronize the selected data before moving the only authoritative
/// name. Only then can another slot be removed.
fn commit(turn: &mut Turn<'_>, cipher: &mut Aes256Siv, scope: Id, head: Head) -> io::Result<Selection> {
    let sealed = head.encode(turn.next_revision()?, cipher, scope)?;
    turn.install([DOMAIN, sealed.as_slice()].concat())
}

fn retire(directory: &Path, slot: Slot) -> io::Result<()> {
    clear_staging(&directory.join(slot.name()))?;
    sync_directory(directory, SyncPolicy::Full)
}

fn checkpoint(
    directory: &Path, turn: &mut Turn<'_>, cipher: &mut Aes256Siv, scope: Id, slot: Slot, sequence: u64, image: &Image,
) -> io::Result<(Head, Selection)> {
    let payload = image.checkpoint();
    require!(family_step::record_fits(payload.len() as u64, 0, IMAGE_LIMIT as u64), "oversize family checkpoint");
    let frame = Frame { kind: Kind::Checkpoint, slot, sequence, prior: [0; 32] };
    let bytes = frame.seal(cipher, scope, &payload)?;
    let committed = family_step::append_extent(0, bytes.len() as u64, RECORD_LIMIT)
        .ok_or_else(|| invalid("oversize family frame"))?;
    let head = Head {
        slot, base: sequence, sequence, dated: false, checkpoint_bytes: committed, committed,
        tail: Sha256::digest(&bytes).into(), image: image.digest(),
    };
    replace_in(directory, slot.name(), |file| {
        file.write_all(&segment::prefix(1, Stamp { position: sequence, digest: head.tail }, &bytes))?;
        file.write_all(&bytes)
    })?;
    let selected = commit(turn, cipher, scope, head)?;
    retire(directory, slot.other())?;
    Ok((head, selected))
}

impl Journal {
    pub(super) fn create(directory: PathBuf, scope: Id, mut cipher: Aes256Siv, sequence: u64, image: Image) -> io::Result<Self> {
        let register = Register::create(&directory, NAME, MARK_LIMIT)?;
        let mut turn = register.recover()?;
        require!(turn.current().is_none(), "family marker already present");
        let (head, selected) = checkpoint(&directory, &mut turn, &mut cipher, scope, Slot::A, sequence, &image)?;
        drop(turn);
        Ok(Self { directory, register, selected, scope, cipher, head, image })
    }

    pub(super) fn open(directory: PathBuf, scope: Id, mut cipher: Aes256Siv) -> io::Result<Self> {
        let register = Register::open(&directory, NAME, MARK_LIMIT)?;
        let mut turn = register.recover()?;
        let selected = turn.current().ok_or_else(|| invalid("missing family marker"))?;
        let head = Head::read(selected, &mut cipher, scope)?;
        let file = OpenOptions::new().read(true).write(true).open(directory.join(head.slot.name()))?;
        let length = file.metadata()?.len();
        require!(family_step::file_covers(length, head.committed, FILE_LIMIT), "invalid family file length");
        let mut stream = (&file).take(head.committed);
        let base = Frame { kind: Kind::Checkpoint, slot: head.slot, sequence: head.base, prior: [0; 32] };
        let (mut image, mut prior) = base.read(&mut stream, 1, &mut cipher, scope, None)?;
        require!(family_step::checkpoint_end(head.committed, stream.limit(), head.checkpoint_bytes),
            "invalid family checkpoint boundary");
        if head.dated {
            let frame = Frame { kind: Kind::Receipt, slot: head.slot, sequence: head.base, prior };
            (image, prior) = frame.read(&mut stream, 2, &mut cipher, scope, Some(&image))?;
        }
        for previous in head.base..head.sequence {
            let frame = Frame { kind: Kind::Turn, slot: head.slot, sequence: previous + 1, prior };
            let ordinal = family_step::next_ordinal(head.base, previous, head.dated)
                .ok_or_else(|| invalid("invalid family turn ordinal"))?;
            (image, prior) = frame.read(&mut stream, ordinal, &mut cipher, scope, Some(&image))?;
        }
        require!(family_step::replay_complete(stream.limit(), prior == head.tail, image.digest() == head.image),
            "family publication disagrees with marker");
        // Resolve an uncertain rename before dropping either possible root.
        // Bytes outside the selected prefix have no committed effect.
        // Re-seal the exact recovered cut at a fresh physical revision.
        // A sleeping old writer now fails comparison before any slot I/O.
        let selected = commit(&mut turn, &mut cipher, scope, head)?;
        if length != head.committed { file.set_len(head.committed)?; }
        file.sync_all()?;
        for name in [Slot::A.name(), Slot::B.name()] {
            clear_staging(&directory.join(format!("{name}.tmp")))?;
        }
        retire(&directory, head.slot.other())?;
        drop(turn);
        Ok(Self { directory, register, selected, scope, cipher, head, image })
    }

    pub(super) fn require_current(&self) -> io::Result<()> {
        self.register.resume(&self.selected).map(drop)
    }

    pub(super) fn scope(&self) -> Id { self.scope }
    pub(super) fn sequence(&self) -> u64 { self.head.sequence }
    pub(super) fn image(&self) -> &Image { &self.image }
    pub(super) fn undated_base(&self) -> bool {
        family_step::receipt_due(self.head.sequence, self.head.base, self.head.dated)
    }


    pub(super) fn compact(&mut self) -> io::Result<()> {
        let mut turn = self.register.resume(&self.selected)?;
        if journal_step::needs_compaction(self.head.committed, self.head.checkpoint_bytes) {
            (self.head, self.selected) = checkpoint(&self.directory, &mut turn, &mut self.cipher, self.scope, self.head.slot.other(), self.head.sequence, &self.image)?;
        }
        Ok(())
    }

    pub(super) fn publish(&mut self, sequence: u64, image: Image, replace: bool) -> io::Result<()> {
        require!(journal_step::accepts_turn(family_step::next_sequence(self.head.sequence), sequence), "nonconsecutive family publication");
        self.install(sequence, image, replace, Kind::Turn)
    }

    pub(super) fn date(&mut self, image: Image) -> io::Result<()> {
        require!(self.undated_base(), "family receipt outside its checkpoint");
        self.install(self.head.sequence, image, false, Kind::Receipt)
    }

    fn install(&mut self, sequence: u64, image: Image, replace: bool, kind: Kind) -> io::Result<()> {
        let mut turn = self.register.resume(&self.selected)?;
        let head = self.head;
        if family_step::can_extend(replace, head.base, sequence, MAX_TURNS) {
            let delta = image.changes(&self.image);
            // Bound the entire delta suffix, even when it contains a receipt.
            let room = family_step::suffix_space(head.checkpoint_bytes, head.committed, JOURNAL_LIMIT)
                .ok_or_else(|| invalid("invalid family stream length"))?;
            if family_step::record_fits(delta.len() as u64, 1024, room) {
                // Refuse to acknowledge a checkpoint that the actual reader
                // would reconstruct differently, even if a copy hint is wrong.
                require!(Image::read(&delta, Some(&self.image))?.digest() == image.digest(), "family delta disagrees with source image");
                let frame = Frame { kind, slot: head.slot, sequence, prior: head.tail };
                let bytes = frame.seal(&mut self.cipher, self.scope, &delta)?;
                let committed = family_step::append_extent(head.committed, bytes.len() as u64, room)
                    .ok_or_else(|| invalid("oversize family suffix"))?;
                let mut file = OpenOptions::new().append(true).open(self.directory.join(head.slot.name()))?;
                let tail = Sha256::digest(&bytes).into();
                // A stationary receipt advances only the segment ordinal.
                let ordinal = family_step::next_ordinal(head.base, head.sequence, head.dated)
                    .ok_or_else(|| invalid("invalid family append ordinal"))?;
                let end = segment::append(&mut file, head.committed, ordinal, Stamp { position: sequence, digest: tail }, &bytes)?;
                require!(end == committed, "family append outside committed prefix");
                let next = Head {
                    sequence, dated: head.dated || matches!(kind, Kind::Receipt), committed,
                    tail, image: image.digest(), ..head
                };
                self.selected = commit(&mut turn, &mut self.cipher, self.scope, next)?;
                self.head = next;
                self.image = image;
                return Ok(());
            }
        }
        (self.head, self.selected) = checkpoint(&self.directory, &mut turn, &mut self.cipher, self.scope, head.slot.other(), sequence, &image)?;
        self.image = image;
        Ok(())
    }
}
