//! Bounded, single-threaded submission and completion queues.
#![forbid(unsafe_code)]

use std::{collections::VecDeque, marker::PhantomData, rc::Rc};

use thiserror::Error;

use crate::slab::{BufferLease, BufferSlice, FixedBufferSlab, SlabError};

mod ring_step;

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum IoErr {
    #[error(transparent)]
    Buffer(#[from] SlabError),
    #[error("invalid ring depth, file offset or transfer length")]
    Invalid,
    #[error("unknown file slot")]
    BadFile,
    #[error("file capacity exceeded")]
    NoSpace,
    #[error("I/O error")]
    Eio,
    #[error("OS error {0}")]
    Os(i32),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SqeOp {
    ReadAt {
        fd_slot: u32,
        offset: u64,
        buf: BufferSlice,
        len: usize,
    },
    WriteAt {
        fd_slot: u32,
        offset: u64,
        buf: BufferSlice,
        len: usize,
    },
    Fsync {
        fd_slot: u32,
    },
    Nop,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmissionEntry {
    pub user_data: u64,
    pub op: SqeOp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompletionEntry {
    pub user_data: u64,
    pub result: Result<usize, IoErr>,
}

/// Submit an accepted prefix. Each accepted operation owes exactly one CQE.
/// Poll appends into the caller's *spare capacity* and returns the number
/// appended. The wait target is capped by that space and outstanding work.
/// A zero minimum is a nonblocking poll.
pub trait CompletionBackend {
    fn submit_batch(&mut self, sqes: &[SubmissionEntry]) -> usize;
    fn poll_completions(&mut self, out: &mut Vec<CompletionEntry>, min_complete: usize) -> usize;
}

/// A validated request with a borrow confined to the device call.
pub enum Request<'a> {
    ReadAt {
        fd_slot: u32,
        offset: u64,
        bytes: &'a mut [u8],
    },
    WriteAt {
        fd_slot: u32,
        offset: u64,
        bytes: &'a [u8],
    },
    Fsync {
        fd_slot: u32,
    },
    Nop,
}

impl SqeOp {
    fn resolve(
        self,
        buffers: &mut FixedBufferSlab,
    ) -> Result<(Request<'_>, Option<BufferLease>), IoErr> {
        let (fd_slot, offset, buf, len) = match self {
            Self::ReadAt {
                fd_slot,
                offset,
                buf,
                len,
            }
            | Self::WriteAt {
                fd_slot,
                offset,
                buf,
                len,
            } => (fd_slot, offset, buf, len),
            Self::Fsync { fd_slot } => return Ok((Request::Fsync { fd_slot }, None)),
            Self::Nop => return Ok((Request::Nop, None)),
        };
        if !ring_step::fits_file(offset, len as u64) {
            return Err(IoErr::Invalid);
        }
        let bytes = buffers.begin(buf, len)?;
        let request = if matches!(self, Self::ReadAt { .. }) {
            Request::ReadAt {
                fd_slot,
                offset,
                bytes,
            }
        } else {
            Request::WriteAt {
                fd_slot,
                offset,
                bytes,
            }
        };
        Ok((request, Some(buf.lease)))
    }
}

struct Pending {
    ready: u64,
    lease: Option<BufferLease>,
    completion: CompletionEntry,
}

/// Make one ring on each worker thread. Neither the queue nor its registered
/// buffers need a lock. Devices execute at acceptance and may delay delivery.
pub struct IoRing {
    buffers: FixedBufferSlab,
    depth: usize,
    pending: VecDeque<Pending>,
    tick: u64,
    _local: PhantomData<Rc<()>>,
}

impl IoRing {
    pub fn new(buffers: FixedBufferSlab, depth: usize) -> Result<Self, IoErr> {
        if !ring_step::is_depth(depth) {
            return Err(IoErr::Invalid);
        }
        let mut pending = VecDeque::new();
        pending
            .try_reserve_exact(depth)
            .map_err(|_| IoErr::Invalid)?;
        Ok(Self {
            buffers,
            depth,
            pending,
            tick: 0,
            _local: PhantomData,
        })
    }

    pub fn buffers(&mut self) -> &mut FixedBufferSlab {
        &mut self.buffers
    }

    pub fn pending(&self) -> usize {
        self.pending.len()
    }

    /// The common FIFO path takes constant time per request.
    pub fn submit_with(
        &mut self,
        sqes: &[SubmissionEntry],
        execute: impl FnMut(Request<'_>) -> Result<usize, IoErr>,
    ) -> usize {
        self.submit_scheduled(sqes, execute, || 0, false)
    }

    pub(crate) fn submit_scheduled(
        &mut self,
        sqes: &[SubmissionEntry],
        mut execute: impl FnMut(Request<'_>) -> Result<usize, IoErr>,
        mut delay: impl FnMut() -> u32,
        reverse_ties: bool,
    ) -> usize {
        let count = ring_step::accepted(sqes.len(), self.depth, self.pending.len());
        for &SubmissionEntry { user_data, op } in sqes.iter().take(count) {
            let (result, lease) = match op.resolve(&mut self.buffers) {
                Ok((request, lease)) => (execute(request), lease),
                Err(error) => (Err(error), None),
            };
            let ready = ring_step::ready_at(self.tick, delay());
            let entry = Pending {
                ready,
                lease,
                completion: CompletionEntry { user_data, result },
            };
            let precedes = |p: &Pending| ring_step::goes_before(p.ready, ready, reverse_ties);
            if self.pending.back().is_none_or(precedes) {
                self.pending.push_back(entry);
            } else {
                let index = self.pending.partition_point(precedes);
                self.pending.insert(index, entry);
            }
        }
        count
    }

    pub fn poll_completions(
        &mut self,
        out: &mut Vec<CompletionEntry>,
        min_complete: usize,
    ) -> usize {
        let limit = ring_step::completion_limit(out.capacity(), out.len(), self.pending.len());
        let target = ring_step::completion_target(min_complete, limit);
        self.tick = ring_step::next_tick(self.tick);
        let mut count = 0;
        while count < limit {
            let next = self.pending.front().map(|p| p.ready);
            if ring_step::stops_waiting(count, target, next, self.tick) {
                break;
            }
            let Some(entry) = self.pending.pop_front() else {
                break;
            };
            self.tick = ring_step::tick_after(self.tick, entry.ready);
            if let Some(lease) = entry.lease {
                self.buffers.complete(lease);
            }
            out.push(entry.completion);
            count += 1;
        }
        count
    }

    pub(crate) fn reset(&mut self) {
        self.pending.clear();
        self.buffers.reset();
        self.tick = 0;
    }
}
