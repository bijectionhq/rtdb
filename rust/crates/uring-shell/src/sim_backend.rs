//! Seeded, logical-time completions over bounded volatile and durable images.
#![forbid(unsafe_code)]

use crate::{
    ring::{CompletionBackend, CompletionEntry, IoErr, IoRing, Request, SubmissionEntry},
    slab::FixedBufferSlab,
};

pub const SECTOR_SIZE: usize = 512;

#[derive(Clone, Copy, Debug, Default)]
pub struct Faults {
    pub max_write: Option<usize>,
    pub max_read: Option<usize>,
    /// Fail exactly one device operation after this many dispatches.
    pub eio_after: Option<usize>,
    pub reverse_completions: bool,
    pub max_jitter_ticks: u32,
}

/// Persist just the first bytes of one sector from the volatile image.
#[derive(Clone, Copy, Debug)]
pub struct TornSector {
    pub fd_slot: u32,
    pub sector: usize,
    pub prefix: usize,
}

struct SimFile {
    live: Vec<u8>,
    stable: Vec<u8>,
    capacity: usize,
}

impl SimFile {
    fn new(capacity: usize) -> Result<Self, IoErr> {
        let mut live = Vec::new();
        let mut stable = Vec::new();
        live.try_reserve_exact(capacity)
            .map_err(|_| IoErr::NoSpace)?;
        stable
            .try_reserve_exact(capacity)
            .map_err(|_| IoErr::NoSpace)?;
        Ok(Self {
            live,
            stable,
            capacity,
        })
    }

    fn write(&mut self, offset: usize, bytes: &[u8]) -> Result<usize, IoErr> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let end = offset
            .checked_add(bytes.len())
            .filter(|&n| n <= self.capacity)
            .ok_or(IoErr::NoSpace)?;
        self.live.resize(end.max(self.live.len()), 0);
        self.live
            .get_mut(offset..end)
            .ok_or(IoErr::Invalid)?
            .copy_from_slice(bytes);
        Ok(bytes.len())
    }

    fn tear(&mut self, sector: usize, prefix: usize) -> Result<(), IoErr> {
        if !(1..SECTOR_SIZE).contains(&prefix) {
            return Err(IoErr::Invalid);
        }
        let start = sector.checked_mul(SECTOR_SIZE).ok_or(IoErr::Invalid)?;
        let end = start.checked_add(prefix).ok_or(IoErr::Invalid)?;
        let bytes = self.live.get(start..end).ok_or(IoErr::Invalid)?;
        self.stable.resize(self.stable.len().max(end), 0);
        self.stable
            .get_mut(start..end)
            .ok_or(IoErr::Invalid)?
            .copy_from_slice(bytes);
        Ok(())
    }
}

pub struct SimIoRingBackend {
    ring: IoRing,
    files: Vec<SimFile>,
    random: u64,
    pub faults: Faults,
}

impl SimIoRingBackend {
    pub fn new(
        buffers: FixedBufferSlab,
        depth: usize,
        file_count: u32,
        file_capacity: usize,
        seed: u64,
    ) -> Result<Self, IoErr> {
        let ring = IoRing::new(buffers, depth)?;
        let mut files = Vec::new();
        files
            .try_reserve_exact(file_count as usize)
            .map_err(|_| IoErr::NoSpace)?;
        for _ in 0..file_count {
            files.push(SimFile::new(file_capacity)?);
        }
        Ok(Self {
            ring,
            files,
            random: seed,
            faults: Faults::default(),
        })
    }

    pub fn durable(&self, fd_slot: u32) -> Result<&[u8], IoErr> {
        let file = self.files.get(fd_slot as usize).ok_or(IoErr::BadFile)?;
        Ok(&file.stable)
    }

    pub fn volatile(&self, fd_slot: u32) -> Result<&[u8], IoErr> {
        let file = self.files.get(fd_slot as usize).ok_or(IoErr::BadFile)?;
        Ok(&file.live)
    }

    /// Drop every outstanding completion and invalidate all pre-crash leases.
    /// The fault schedule and PRNG belong to the simulation and survive.
    pub fn power_loss(&mut self, torn: Option<TornSector>) -> Result<(), IoErr> {
        if let Some(TornSector {
            fd_slot,
            sector,
            prefix,
        }) = torn
        {
            let file = self.files.get_mut(fd_slot as usize).ok_or(IoErr::BadFile)?;
            file.tear(sector, prefix)?;
        }
        for file in &mut self.files {
            file.live.clear();
            file.live.extend_from_slice(&file.stable);
        }
        self.ring.reset();
        Ok(())
    }
}

fn dispatch(
    files: &mut [SimFile],
    faults: &mut Faults,
    request: Request<'_>,
) -> Result<usize, IoErr> {
    if let Some(remaining) = faults.eio_after {
        faults.eio_after = remaining.checked_sub(1);
        if remaining == 0 {
            return Err(IoErr::Eio);
        }
    }
    match request {
        Request::Nop => Ok(0),
        Request::Fsync { fd_slot } => {
            let file = files.get_mut(fd_slot as usize).ok_or(IoErr::BadFile)?;
            file.stable.clear();
            file.stable.extend_from_slice(&file.live);
            Ok(0)
        },
        Request::ReadAt {
            fd_slot,
            offset,
            bytes,
        } => {
            let file = files.get(fd_slot as usize).ok_or(IoErr::BadFile)?;
            let Ok(start) = usize::try_from(offset) else {
                return Ok(0);
            };
            let Some(src) = file.live.get(start..) else {
                return Ok(0);
            };
            let n = src
                .len()
                .min(bytes.len())
                .min(faults.max_read.unwrap_or(usize::MAX));
            bytes
                .get_mut(..n)
                .ok_or(IoErr::Invalid)?
                .copy_from_slice(src.get(..n).ok_or(IoErr::Invalid)?);
            Ok(n)
        },
        Request::WriteAt {
            fd_slot,
            offset,
            bytes,
        } => {
            let file = files.get_mut(fd_slot as usize).ok_or(IoErr::BadFile)?;
            let start = usize::try_from(offset).map_err(|_| IoErr::NoSpace)?;
            let n = bytes.len().min(faults.max_write.unwrap_or(usize::MAX));
            file.write(start, bytes.get(..n).ok_or(IoErr::Invalid)?)
        },
    }
}

impl AsMut<FixedBufferSlab> for SimIoRingBackend {
    fn as_mut(&mut self) -> &mut FixedBufferSlab {
        self.ring.buffers()
    }
}

impl CompletionBackend for SimIoRingBackend {
    fn submit_batch(&mut self, sqes: &[SubmissionEntry]) -> usize {
        let Self {
            ring,
            files,
            random,
            faults,
        } = self;
        let reverse = faults.reverse_completions;
        let jitter = u64::from(faults.max_jitter_ticks);
        ring.submit_scheduled(
            sqes,
            |request| dispatch(files, faults, request),
            || {
                *random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                ((*random >> 32) % (jitter + 1)) as u32
            },
            reverse,
        )
    }

    fn poll_completions(&mut self, out: &mut Vec<CompletionEntry>, min_complete: usize) -> usize {
        self.ring.poll_completions(out, min_complete)
    }
}
