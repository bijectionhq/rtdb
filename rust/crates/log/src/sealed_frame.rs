//! Keyless openings under a writer's position-bound plaintext batch root.

use logkeeper_contract::{Lsn, PlainBatch, PlainCommitmentPath};

use {rtdb_value::error::Result, crate::{frame_header::{CreatedBirth, ForkBirth, FrameBirth, FrameKind, FrameOpening, RestoredRecordOpening}, seal_pack::malformed, writer_seal::WriterSeal}};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameProof {
    pub opening: FrameOpening,
    pub path: PlainCommitmentPath,
}

impl FrameProof {
    pub fn verify(&self, witness: &WriterSeal, at: Lsn) -> Result<()> {
        let seal = witness.seal.as_ref().ok_or_else(malformed)?;
        let commit = self.opening.commitment()?;
        if !seal.verifies_plain_commitment(&witness.genesis.header(), at, &commit, &self.path) {
            return Err(malformed());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedFrames {
    pub witness: WriterSeal,
    pub frames: Vec<FrameProof>,
}

impl SealedFrames {
    pub fn open(witness: WriterSeal, openings: Vec<FrameOpening>) -> Result<Self> {
        let seal = *witness.seal.as_ref().ok_or_else(malformed)?;
        let commits = openings.iter().map(FrameOpening::commitment).collect::<Result<Vec<_>>>()?;
        if !seal.verifies_batch(&witness.genesis.header()) || !seal.matches_plain_commits(commits.iter().copied()) {
            return Err(malformed());
        }
        let batch = PlainBatch { seal, commits };
        let first = seal.previous_last.0.checked_add(1).ok_or_else(malformed)?;
        let frames = openings.into_iter().enumerate().map(|(index, opening)| {
            let at = Lsn(first + index as u64);
            let path = batch.path(at).ok_or_else(malformed)?;
            Ok(FrameProof { opening, path })
        }).collect::<Result<_>>()?;
        Ok(Self { witness, frames })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedBirth {
    pub witness: WriterSeal,
    pub frame: FrameProof,
}

impl SealedBirth {
    pub fn from_batch(batch: SealedFrames) -> Result<Self> {
        let SealedFrames { witness, frames } = batch;
        let [frame] = <[FrameProof; 1]>::try_from(frames).map_err(|_| malformed())?;
        let birth = Self { witness, frame };
        birth.verify()?;
        Ok(birth)
    }

    pub fn birth(&self) -> Option<&FrameBirth> {
        self.frame.opening.header.birth.as_ref()
    }

    pub fn created(&self) -> Option<CreatedBirth> {
        self.birth().and_then(FrameBirth::created)
    }

    pub fn forked(&self) -> Option<&ForkBirth> {
        self.birth().and_then(FrameBirth::forked)
    }

    pub fn is_created(&self) -> bool {
        self.created().is_some()
    }

    pub fn is_forked(&self) -> bool {
        self.forked().is_some()
    }

    pub fn verify(&self) -> Result<()> {
        let genesis = &self.witness.genesis;
        let seal = self.witness.seal.as_ref().ok_or_else(malformed)?;
        let birth = self.frame.opening.header.birth.as_ref().ok_or_else(malformed)?;
        let valid_birth = match birth {
            FrameBirth::Created(created) => {
                matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty)
                    && created.database == crate::log_address::database(&genesis.db)
                    && !created.database.is_nil()
                    && !created.history.is_nil()
                    && created.writer_epoch > 0
            }
            FrameBirth::Forked(fork) => fork.cut.child == crate::log_address::database(&genesis.db),
        };
        if seal.last != genesis.base || seal.previous_last != genesis.predecessor_end()
            || !valid_birth
            || !genesis.well_formed()
        {
            return Err(malformed());
        }
        self.frame.verify(&self.witness, genesis.base)
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.verify()?;
        let witness = self.witness.bytes().ok_or_else(malformed)?;
        let len = u32::try_from(witness.len()).map_err(|_| malformed())?;
        let mut bytes = len.to_be_bytes().to_vec();
        bytes.extend(witness);
        bytes.extend(self.frame.opening.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (length, rest) = bytes.split_first_chunk::<4>().ok_or_else(malformed)?;
        let (witness, opening) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(malformed)?;
        let witness = WriterSeal::decode(witness).ok_or_else(malformed)?;
        let frame = FrameProof {
            opening: FrameOpening::decode(opening)?,
            path: PlainCommitmentPath { index: 0, siblings: Vec::new() },
        };
        let birth = Self { witness, frame };
        birth.verify()?;
        Ok(birth)
    }
}

/// Keyless authenticated evidence of one `Record::Restored` control record: its Exact batch seal,
/// its frame Merkle opening, and the opening `(salt_r, canonical(marker, cap, previous_marker, restore_time))`
/// bound through `FrameHeader.restore_digest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealedRestore {
    pub sealed: WriterSeal,
    pub frame: FrameProof,
    pub opening: RestoredRecordOpening,
}

impl SealedRestore {
    pub fn marker_position(&self) -> u64 { self.opening.fields.marker_position }
    pub fn cap_position(&self) -> u64 { self.opening.fields.cap_position }
    pub fn cap_time_micros(&self) -> Option<i64> { self.opening.fields.cap_time_micros }
    pub fn previous_marker(&self) -> Option<u64> { self.opening.fields.previous_marker }
    pub fn restore_time_micros(&self) -> Option<i64> { self.opening.fields.restore_time_micros }

    pub fn mark(&self) -> crate::applied_cut::RestoreMark {
        crate::applied_cut::RestoreMark {
            position: self.opening.fields.cap_position,
            cap: self.opening.fields.cap_time_micros.map_or(
                rtdb_value::timestamp::Timestamp::MIN,
                rtdb_value::timestamp::Timestamp,
            ),
            at: self.opening.fields.marker_position,
        }
    }

    pub fn verify(&self, db: &logkeeper_contract::DbRef) -> Result<()> {
        let genesis = &self.sealed.genesis;
        let seal = self.sealed.seal.as_ref().ok_or_else(malformed)?;
        let marker = self.opening.fields.marker_position;
        if !genesis.db.same_database(db)
            || !genesis.well_formed()
            || !self.opening.verifies(&self.frame.opening.header)?
            || !seal.holds(Lsn(marker))
            || self.frame.opening.header.kind != FrameKind::Control
            || self.frame.opening.header.birth.is_some()
        {
            return Err(malformed());
        }
        self.frame.opening.header.coordinates.address(Lsn(marker))?;
        self.frame.verify(&self.sealed, Lsn(marker))
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let db = self.sealed.genesis.db.clone();
        self.verify(&db)?;
        let witness = self.sealed.bytes().ok_or_else(malformed)?;
        let frame_opening = self.frame.opening.encode()?;
        let opening = self.opening.encode()?;
        let mut bytes = Vec::new();
        bytes.push(1);
        bytes.extend_from_slice(&u32::try_from(witness.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&witness);
        bytes.extend_from_slice(&u32::try_from(frame_opening.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&frame_opening);
        bytes.extend_from_slice(&self.frame.path.index.to_be_bytes());
        bytes.extend_from_slice(&u32::try_from(self.frame.path.siblings.len()).map_err(|_| malformed())?.to_be_bytes());
        for sibling in &self.frame.path.siblings {
            bytes.extend_from_slice(sibling);
        }
        bytes.extend_from_slice(&u32::try_from(opening.len()).map_err(|_| malformed())?.to_be_bytes());
        bytes.extend_from_slice(&opening);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (&version, mut cursor) = bytes.split_first().ok_or_else(malformed)?;
        if version != 1 { return Err(malformed()); }
        let take_vec = |input: &mut &[u8]| -> Result<&[u8]> {
            let (len, tail) = input.split_first_chunk::<4>().ok_or_else(malformed)?;
            let (slice, tail) = tail.split_at_checked(u32::from_be_bytes(*len) as usize).ok_or_else(malformed)?;
            *input = tail;
            Ok(slice)
        };
        let witness_bytes = take_vec(&mut cursor)?;
        let frame_bytes = take_vec(&mut cursor)?;
        let (index, tail) = cursor.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (sibling_count, mut tail) = tail.split_first_chunk::<4>().ok_or_else(malformed)?;
        let sibling_count = u32::from_be_bytes(*sibling_count) as usize;
        if sibling_count > 64 { return Err(malformed()); }
        let mut siblings = Vec::with_capacity(sibling_count);
        for _ in 0..sibling_count {
            let (hash, next) = tail.split_first_chunk::<32>().ok_or_else(malformed)?;
            siblings.push(*hash);
            tail = next;
        }
        let mut tail = tail;
        let opening_bytes = take_vec(&mut tail)?;
        if !tail.is_empty() { return Err(malformed()); }
        let sealed = WriterSeal::decode(witness_bytes).ok_or_else(malformed)?;
        let frame = FrameProof {
            opening: FrameOpening::decode(frame_bytes)?,
            path: PlainCommitmentPath { index: u64::from_be_bytes(*index), siblings },
        };
        let opening = RestoredRecordOpening::decode(opening_bytes)?;
        let restore = Self { sealed, frame, opening };
        let db = restore.sealed.genesis.db.clone();
        restore.verify(&db)?;
        Ok(restore)
    }
}
