//! The installation simulator owns two files and an exclusive lease.
//! A directory barrier publishes the root before we discard the covered tail.
use std::{io, sync::Arc};

use rtdb_journal::{Position, Replay, Write};
use sha2::{Digest, Sha256};

use super::{LIMIT, journal_step};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SimFile { Root, Tail }

pub trait Disk: Send + Sync {
    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>>;
    fn draw_incarnation(&self) -> io::Result<[u8; 16]>;
    fn sync_directory(&self) -> io::Result<()>;
    fn read(&self, file: SimFile) -> io::Result<Vec<u8>>;
    fn replace(&self, file: SimFile, bytes: &[u8]) -> io::Result<()>;
    fn append_synced(&self, bytes: &[u8]) -> io::Result<()>;
}

pub(super) struct Model {
    pub disk: Box<dyn Disk>,
    installation: [u8; 16],
    pub incarnation: [u8; 16],
    pub through: u64,
    pub image: Vec<u8>,
    tail: Vec<(u64, Vec<u8>)>,
}

const INVALID: io::ErrorKind = io::ErrorKind::InvalidData;

struct Row<'a> {
    incarnation: [u8; 16],
    at: u64,
    body: &'a [u8],
}

impl<'a> Row<'a> {
    /// An incomplete last append has no checksum and is outside the recovered prefix.
    fn read(input: &mut &'a [u8], installation: [u8; 16]) -> io::Result<Option<Self>> {
        let Some((header, rest)) = input.split_first_chunk::<48>() else { return Ok(None) };
        let (owner, rest_header) = header.split_first_chunk::<16>().ok_or(INVALID)?;
        let (incarnation, counters) = rest_header.split_first_chunk::<16>().ok_or(INVALID)?;
        let (ordinal, length) = counters.split_first_chunk::<8>().ok_or(INVALID)?;
        let at = u64::from_be_bytes(*ordinal);
        let len = u64::from_be_bytes(length.try_into().map_err(|_| INVALID)?);
        let len = usize::try_from(len).map_err(|_| INVALID)?;
        if *owner != installation || len > LIMIT { return Err(INVALID.into()); }
        let Some((body, rest)) = rest.split_at_checked(len) else { return Ok(None) };
        let Some((digest, rest)) = rest.split_first_chunk::<32>() else { return Ok(None) };
        let actual: [u8; 32] = Sha256::new().chain_update(header).chain_update(body).finalize().into();
        if *digest != actual { return Err(INVALID.into()); }
        *input = rest;
        Ok(Some(Self { incarnation: *incarnation, at, body }))
    }
}

impl Model {
    fn encode(&self, at: u64, body: &[u8]) -> Vec<u8> {
        let mut bytes = self.installation.to_vec();
        bytes.extend(self.incarnation);
        bytes.extend(at.to_be_bytes());
        bytes.extend((body.len() as u64).to_be_bytes());
        bytes.extend_from_slice(body);
        let digest = Sha256::digest(&bytes);
        bytes.extend(digest);
        bytes
    }

    pub fn create(disk: Box<dyn Disk>, installation: [u8; 16], image: &[u8]) -> io::Result<Self> {
        if image.len() > LIMIT { return Err(io::ErrorKind::InvalidInput.into()); }
        let incarnation = disk.draw_incarnation()?;
        let model = Self { disk, installation, incarnation, through: 0, image: image.to_vec(), tail: Vec::new() };
        model.disk.replace(SimFile::Tail, &[])?;
        model.disk.replace(SimFile::Root, &model.encode(0, image))?;
        model.disk.sync_directory()?;
        Ok(model)
    }

    pub fn open(disk: Box<dyn Disk>, installation: [u8; 16]) -> io::Result<Self> {
        let root = disk.read(SimFile::Root)?;
        let mut rest = root.as_slice();
        let row = Row::read(&mut rest, installation)?.ok_or(INVALID)?;
        if !rest.is_empty() { return Err(INVALID.into()); }
        let mut model = Self {
            disk, installation, incarnation: row.incarnation, through: row.at, image: row.body.to_vec(), tail: Vec::new(),
        };
        let tail = model.disk.read(SimFile::Tail)?;
        let mut rest = tail.as_slice();
        while let Some(row) = Row::read(&mut rest, installation)? {
            if row.incarnation != model.incarnation { return Err(INVALID.into()); }
            if row.at <= model.through && model.tail.is_empty() { continue; }
            if !journal_step::follows(model.end(), row.at) { return Err(INVALID.into()); }
            model.tail.push((row.at, row.body.to_vec()));
        }
        if !rest.is_empty() {
            let (held, _) = tail.split_at(tail.len() - rest.len());
            model.disk.replace(SimFile::Tail, held)?;
        }
        model.disk.sync_directory()?;
        Ok(model)
    }

    pub fn end(&self) -> u64 { self.tail.last().map_or(self.through, |(at, _)| *at) }

    pub fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        for (at, body) in &self.tail { apply(*at, body)?; }
        Ok(())
    }

    pub fn publish(&mut self, write: Write<'_>) -> io::Result<()> {
        match write.position {
            Position::Decision(at) => {
                self.disk.append_synced(&self.encode(at, write.bytes))?;
                self.tail.push((at, write.bytes.to_vec()));
            }
            Position::Checkpoint(at) => {
                self.disk.replace(SimFile::Root, &self.encode(at, write.bytes))?;
                self.disk.sync_directory()?;
                self.disk.replace(SimFile::Tail, &[])?;
                self.through = at;
                self.image = write.bytes.to_vec();
                self.tail.clear();
            }
        }
        Ok(())
    }
}
