//! Completion-driven group commit. No file handles, clocks or blocking loops.
#![forbid(unsafe_code)]

#[path = "wal_driver_step.rs"]
mod wal_driver_step;

use std::collections::VecDeque;

use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::{
    ring::{CompletionBackend, CompletionEntry, IoErr, SqeOp, SubmissionEntry},
    slab::{BufferLease, FixedBufferSlab, SlabError, PAGE_SIZE},
};
use wal_driver_step::{self as step, Drive, FollowUp, Gate, Phase, Plan, Progress, Transfer};

const MAGIC: &[u8; 4] = b"BW01";
const HEADER: usize = 12;
type Checksum = [u8; 32];
pub const MAX_PAYLOAD: usize = PAGE_SIZE - HEADER - size_of::<Checksum>();
const SYNC_TAG: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum WalError {
    #[error(transparent)]
    Io(#[from] IoErr),
    #[error(transparent)]
    Buffer(#[from] SlabError),
    #[error("use a dedicated slab with one page or more per buffer")]
    InvalidSlab,
    #[error("batch is empty or exceeds the available frame slots")]
    BatchSize,
    #[error("record exceeds the WAL page payload")]
    RecordSize,
    #[error("file offset exceeds the positional I/O range")]
    Offset,
    #[error("finish recovery or the current append first")]
    Busy,
    #[error("the backend returned an unexpected completion")]
    Protocol,
    #[error("write made no progress")]
    WriteZero,
    #[error("I/O failed, reopen and recover before continuing")]
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WalEvent<'a> {
    /// Borrows a payload only after every page in its group validated.
    Recovered { offset: u64, payload: &'a [u8] },
    /// A short, malformed or incomplete group leaves the cursor at its start.
    RecoveryComplete {
        valid_bytes: u64,
        discarded_tail: bool,
    },
    /// Exactly once per group, after its successful fsync completion.
    Durable { start: u64, end: u64 },
}

struct Frame {
    lease: BufferLease,
    transferred: usize,
    payload_len: usize,
    in_flight: bool,
}

/// Owns the backend exclusively. A fresh driver starts by recovering from
/// offset zero. Each poll submits a prefix and performs one completion poll.
pub struct CompletionWalDriver<B> {
    backend: B,
    fd_slot: u32,
    phase: Phase,
    cursor: u64,
    tip: Checksum,
    staged_tip: Checksum,
    frames: Vec<Frame>,
    queued: VecDeque<SubmissionEntry>,
    completions: Vec<CompletionEntry>,
    outstanding: usize,
}

impl<B: CompletionBackend + AsMut<FixedBufferSlab>> CompletionWalDriver<B> {
    pub fn new(mut backend: B, fd_slot: u32) -> Result<Self, WalError> {
        let slab = backend.as_mut();
        let capacity = slab.capacity();
        if slab.buffer_size() < PAGE_SIZE || slab.available() != capacity {
            return Err(WalError::InvalidSlab);
        }
        let mut driver = Self {
            backend,
            fd_slot,
            phase: Phase::Recovering,
            cursor: 0,
            tip: [0; 32],
            staged_tip: [0; 32],
            frames: Vec::with_capacity(capacity),
            queued: VecDeque::with_capacity(capacity),
            completions: Vec::with_capacity(capacity),
            outstanding: 0,
        };
        driver.queue_read()?;
        Ok(driver)
    }

    pub fn is_ready(&self) -> bool {
        step::is_ready(self.phase)
    }

    pub fn valid_bytes(&self) -> u64 {
        self.cursor
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// For configuring faults between polls. The driver owns all I/O and leases.
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }

    /// Cancel unsent work and reclaim accepted requests. No new barrier is issued.
    pub fn into_backend(mut self) -> Result<B, WalError> {
        if self.outstanding != 0 {
            self.completions.clear();
            let n = self
                .backend
                .poll_completions(&mut self.completions, self.outstanding);
            if n != self.outstanding {
                return Err(WalError::Protocol);
            }
        }
        self.release_group()?;
        Ok(self.backend)
    }

    /// Stage one atomic group. The caller can reuse its payloads on return.
    pub fn append(&mut self, records: &[&[u8]]) -> Result<(), WalError> {
        match step::append_gate(self.phase) {
            Gate::Open => {},
            Gate::Failed => return Err(WalError::Failed),
            Gate::Busy => return Err(WalError::Busy),
        }
        if !step::batch_fits(records.len(), self.backend.as_mut().available()) {
            return Err(WalError::BatchSize);
        }
        if records.iter().any(|r| r.len() > MAX_PAYLOAD) {
            return Err(WalError::RecordSize);
        }
        self.offset(records.len())?;
        // Unexpected lease/encoding errors may leave a partially staged group.
        self.phase = Phase::Failed;
        self.stage(records)?;
        self.phase = Phase::Writing;
        (0..records.len()).try_for_each(|index| self.queue_transfer(index))
    }

    /// Lease and encode one page for each record, chained in order.
    fn stage(&mut self, records: &[&[u8]]) -> Result<(), WalError> {
        for (index, &payload) in records.iter().enumerate() {
            let lease = self.acquire()?;
            let page = self.backend.as_mut().get_mut(lease)?;
            let remaining = step::pages_left(records.len(), index);
            self.staged_tip = encode(page, &self.staged_tip, payload, remaining)?;
        }
        Ok(())
    }

    /// Pass zero to interleave other work, or a positive minimum to wait.
    /// A device error poisons this driver even if some writes reached storage.
    pub fn poll(
        &mut self,
        min_complete: usize,
        mut on_event: impl FnMut(WalEvent<'_>),
    ) -> Result<(), WalError> {
        match step::drive_of(self.phase) {
            Drive::Idle => return Ok(()),
            Drive::Failed => return Err(WalError::Failed),
            Drive::Advance => {},
        }
        let result = self.advance(min_complete, &mut on_event);
        if result.is_err() {
            self.phase = Phase::Failed;
        }
        result
    }

    fn advance(
        &mut self,
        min_complete: usize,
        on_event: &mut impl FnMut(WalEvent<'_>),
    ) -> Result<(), WalError> {
        self.submit()?;
        if self.outstanding == 0 {
            return Ok(());
        }
        self.reap(min_complete)?;
        if !step::is_drained(self.outstanding, self.queued.len()) {
            return Ok(());
        }
        self.follow(on_event)
    }

    /// Hand the backend what it accepts of the queue. Only an accepted request is in flight.
    fn submit(&mut self) -> Result<(), WalError> {
        if self.queued.is_empty() {
            return Ok(());
        }
        let (batch, _) = self.queued.as_slices();
        let accepted = self.backend.submit_batch(batch);
        if accepted > batch.len() {
            return Err(WalError::Protocol);
        }
        self.outstanding += accepted;
        for entry in self.queued.drain(..accepted) {
            if entry.user_data != SYNC_TAG {
                let frame = self
                    .frames
                    .get_mut(entry.user_data as usize)
                    .ok_or(WalError::Protocol)?;
                frame.in_flight = true;
            }
        }
        Ok(())
    }

    fn reap(&mut self, min_complete: usize) -> Result<(), WalError> {
        self.completions.clear();
        let n = self
            .backend
            .poll_completions(&mut self.completions, min_complete.min(self.outstanding));
        if !step::returned_stands(n, self.completions.len(), self.outstanding) {
            return Err(WalError::Protocol);
        }
        // Even if one CQE reports an error, all n buffers have returned.
        self.outstanding -= n;
        while let Some(cqe) = self.completions.pop() {
            self.complete(cqe)?;
        }
        Ok(())
    }

    /// Every request of the phase has completed.
    fn follow(&mut self, on_event: &mut impl FnMut(WalEvent<'_>)) -> Result<(), WalError> {
        match step::follow_up(self.phase) {
            FollowUp::Sync => self.queue_sync(),
            FollowUp::Commit => self.acknowledge(on_event)?,
            FollowUp::Recover => self.recover_group(on_event)?,
            FollowUp::Refuse => return Err(WalError::Protocol),
        }
        Ok(())
    }

    fn queue_sync(&mut self) {
        self.phase = Phase::Syncing;
        self.queued.push_back(SubmissionEntry {
            user_data: SYNC_TAG,
            op: SqeOp::Fsync {
                fd_slot: self.fd_slot,
            },
        });
    }

    fn acknowledge(&mut self, on_event: &mut impl FnMut(WalEvent<'_>)) -> Result<(), WalError> {
        let start = self.cursor;
        self.commit_group()?;
        self.phase = Phase::Ready;
        on_event(WalEvent::Durable {
            start,
            end: self.cursor,
        });
        Ok(())
    }

    fn complete(&mut self, cqe: CompletionEntry) -> Result<(), WalError> {
        let n = cqe.result?;
        if matches!(self.phase, Phase::Syncing) {
            return if step::sync_answers(cqe.user_data, SYNC_TAG, n) {
                Ok(())
            } else {
                Err(WalError::Protocol)
            };
        }
        let index = usize::try_from(cqe.user_data).map_err(|_| WalError::Protocol)?;
        let frame = self.frames.get_mut(index).ok_or(WalError::Protocol)?;
        let transferred = step::moved(frame.in_flight, frame.transferred, n, PAGE_SIZE)
            .ok_or(WalError::Protocol)?;
        frame.in_flight = false;
        frame.transferred = transferred;
        match step::progress(self.phase, n, transferred, PAGE_SIZE) {
            Progress::Stuck => Err(WalError::WriteZero),
            Progress::Resume => self.queue_transfer(index),
            // At EOF, recovery distinguishes an empty next group from a short page.
            Progress::Rest => Ok(()),
        }
    }

    fn offset(&self, index: usize) -> Result<u64, WalError> {
        step::page_offset(self.cursor, index as u64, PAGE_SIZE as u64).ok_or(WalError::Offset)
    }

    fn acquire(&mut self) -> Result<BufferLease, WalError> {
        let lease = self.backend.as_mut().acquire()?;
        self.frames.push(Frame {
            lease,
            transferred: 0,
            payload_len: 0,
            in_flight: false,
        });
        Ok(lease)
    }

    fn queue_read(&mut self) -> Result<(), WalError> {
        let index = self.frames.len();
        self.acquire()?;
        self.queue_transfer(index)
    }

    fn queue_transfer(&mut self, index: usize) -> Result<(), WalError> {
        let frame = self.frames.get(index).ok_or(WalError::Protocol)?;
        let fd_slot = self.fd_slot;
        let offset = self.offset(index)? + frame.transferred as u64;
        let buf = frame.lease.at(frame.transferred);
        let len = PAGE_SIZE - frame.transferred;
        let op = match step::transfer_of(self.phase).ok_or(WalError::Protocol)? {
            Transfer::Read => SqeOp::ReadAt {
                fd_slot,
                offset,
                buf,
                len,
            },
            Transfer::Write => SqeOp::WriteAt {
                fd_slot,
                offset,
                buf,
                len,
            },
        };
        self.queued.push_back(SubmissionEntry {
            user_data: index as u64,
            op,
        });
        Ok(())
    }

    fn release_group(&mut self) -> Result<(), WalError> {
        for frame in self.frames.drain(..) {
            self.backend.as_mut().release(frame.lease)?;
        }
        Ok(())
    }

    fn commit_group(&mut self) -> Result<(), WalError> {
        let end = self.offset(self.frames.len())?;
        self.release_group()?;
        self.cursor = end;
        self.tip = self.staged_tip;
        Ok(())
    }

    fn validate_page(&mut self, index: usize) -> Result<Option<u32>, WalError> {
        let frame = self.frames.get_mut(index).ok_or(WalError::Protocol)?;
        if frame.transferred != PAGE_SIZE {
            return Ok(None);
        }
        let page = self.backend.as_mut().get(frame.lease)?;
        let Some(decoded) = decode(page, &self.staged_tip) else {
            return Ok(None);
        };
        frame.payload_len = decoded.payload_len;
        self.staged_tip = decoded.checksum;
        Ok(Some(decoded.remaining))
    }

    fn recover_group(&mut self, on_event: &mut impl FnMut(WalEvent<'_>)) -> Result<(), WalError> {
        // The first page bounds the read-ahead. Issue the rest together,
        // then validate in file order regardless of completion order.
        if self.frames.len() == 1 {
            let Some(pages) = self.validate_page(0)? else {
                return self.end_recovery(on_event);
            };
            match step::recovery_plan(pages, self.backend.as_mut().capacity()) {
                Plan::TooLarge => return Err(WalError::BatchSize),
                Plan::ReadRest => return (1..pages).try_for_each(|_| self.queue_read()),
                Plan::Deliver => {},
            }
        } else if !self.rest_follows()? {
            return self.end_recovery(on_event);
        }
        self.deliver_group(on_event)?;
        self.commit_group()?;
        self.queue_read()
    }

    /// Whether each page behind the first counts down to the end of the group.
    fn rest_follows(&mut self) -> Result<bool, WalError> {
        for index in 1..self.frames.len() {
            let expected = step::pages_left(self.frames.len(), index);
            if self.validate_page(index)? != Some(expected) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn deliver_group(&mut self, on_event: &mut impl FnMut(WalEvent<'_>)) -> Result<(), WalError> {
        for (index, frame) in self.frames.iter().enumerate() {
            let offset = self.offset(index)?;
            let payload = self
                .backend
                .as_mut()
                .get(frame.lease)?
                .get(HEADER..HEADER + frame.payload_len)
                .ok_or(WalError::Protocol)?;
            on_event(WalEvent::Recovered { offset, payload });
        }
        Ok(())
    }

    fn end_recovery(&mut self, on_event: &mut impl FnMut(WalEvent<'_>)) -> Result<(), WalError> {
        let discarded_tail = self.frames.iter().any(|frame| frame.transferred != 0);
        self.release_group()?;
        self.staged_tip = self.tip;
        self.phase = Phase::Ready;
        on_event(WalEvent::RecoveryComplete {
            valid_bytes: self.cursor,
            discarded_tail,
        });
        Ok(())
    }
}

struct Decoded {
    payload_len: usize,
    remaining: u32,
    checksum: Checksum,
}

fn checksum(previous: &Checksum, body: &[u8]) -> Checksum {
    Sha256::new()
        .chain_update(previous)
        .chain_update(body)
        .finalize()
        .into()
}

// Header = magic, payload size, pages remaining (including this one).
// The digest covers padding too and sits in a different sector from the header.
fn encode(
    page: &mut [u8],
    previous: &Checksum,
    payload: &[u8],
    remaining: u32,
) -> Result<Checksum, WalError> {
    let (body, footer) = page
        .get_mut(..PAGE_SIZE)
        .and_then(|p| p.split_last_chunk_mut::<32>())
        .ok_or(WalError::InvalidSlab)?;
    let (magic, rest) = body
        .split_first_chunk_mut::<4>()
        .ok_or(WalError::InvalidSlab)?;
    let (size, rest) = rest
        .split_first_chunk_mut::<4>()
        .ok_or(WalError::InvalidSlab)?;
    let (count, data) = rest
        .split_first_chunk_mut::<4>()
        .ok_or(WalError::InvalidSlab)?;
    *magic = *MAGIC;
    *size = (payload.len() as u32).to_le_bytes();
    *count = remaining.to_le_bytes();
    data.fill(0);
    data.get_mut(..payload.len())
        .ok_or(WalError::RecordSize)?
        .copy_from_slice(payload);
    let digest = checksum(previous, body);
    *footer = digest;
    Ok(digest)
}

fn decode(page: &[u8], previous: &Checksum) -> Option<Decoded> {
    let (body, footer) = page.get(..PAGE_SIZE)?.split_last_chunk::<32>()?;
    let (magic, rest) = body.split_first_chunk::<4>()?;
    let (size, rest) = rest.split_first_chunk::<4>()?;
    let (count, _) = rest.split_first_chunk::<4>()?;
    let payload_len = u32::from_le_bytes(*size) as usize;
    let remaining = u32::from_le_bytes(*count);
    if !step::header_stands(magic == MAGIC, remaining, payload_len, MAX_PAYLOAD)
        || checksum(previous, body) != *footer
    {
        return None;
    }
    Some(Decoded {
        payload_len,
        remaining,
        checksum: *footer,
    })
}
