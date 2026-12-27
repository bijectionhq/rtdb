//! Synchronous positional syscalls behind the same bounded completion interface.
#![forbid(unsafe_code)]

use std::{fs::File, io, os::unix::fs::FileExt};

use crate::{
    ring::{CompletionBackend, CompletionEntry, IoErr, IoRing, Request, SubmissionEntry},
    slab::FixedBufferSlab,
};

mod os_backend_step;

use os_backend_step::Failed;

/// File slots are fixed for the lifetime of the ring. Open without O_APPEND.
pub struct PosixRingBackend {
    ring: IoRing,
    files: Vec<File>,
}

impl PosixRingBackend {
    pub fn new(buffers: FixedBufferSlab, depth: usize, files: Vec<File>) -> Result<Self, IoErr> {
        Ok(Self {
            ring: IoRing::new(buffers, depth)?,
            files,
        })
    }
}

fn errno(code: i32) -> IoErr {
    match code {
        libc::EIO => IoErr::Eio,
        libc::ENOSPC => IoErr::NoSpace,
        libc::EBADF => IoErr::BadFile,
        libc::EINVAL => IoErr::Invalid,
        other => IoErr::Os(other),
    }
}

fn retry(mut call: impl FnMut() -> io::Result<usize>) -> Result<usize, IoErr> {
    loop {
        match call() {
            Ok(n) => return Ok(n),
            Err(error) => {
                let interrupted = error.kind() == io::ErrorKind::Interrupted;
                match os_backend_step::after_failure(interrupted, error.raw_os_error(), libc::EIO) {
                    Failed::Again => {},
                    Failed::With(number) => return Err(errno(number)),
                }
            },
        }
    }
}

impl AsMut<FixedBufferSlab> for PosixRingBackend {
    fn as_mut(&mut self) -> &mut FixedBufferSlab {
        self.ring.buffers()
    }
}

impl CompletionBackend for PosixRingBackend {
    fn submit_batch(&mut self, sqes: &[SubmissionEntry]) -> usize {
        let file = |slot: u32| {
            os_backend_step::file_at(slot, self.files.len())
                .and_then(|at| self.files.get(at))
                .ok_or(IoErr::BadFile)
        };
        self.ring.submit_with(sqes, |request| match request {
            Request::Nop => Ok(0),
            Request::ReadAt {
                fd_slot,
                offset,
                bytes,
            } => {
                let fd = file(fd_slot)?;
                retry(|| fd.read_at(bytes, offset))
            },
            Request::WriteAt {
                fd_slot,
                offset,
                bytes,
            } => {
                let fd = file(fd_slot)?;
                retry(|| fd.write_at(bytes, offset))
            },
            Request::Fsync { fd_slot } => {
                let fd = file(fd_slot)?;
                retry(|| fd.sync_all().map(|()| 0))
            },
        })
    }

    fn poll_completions(&mut self, out: &mut Vec<CompletionEntry>, min_complete: usize) -> usize {
        self.ring.poll_completions(out, min_complete)
    }
}

/// Layout preparation for a future native ring using registered files and buffers.
/// These helpers neither register memory with the OS nor issue io_uring_enter.
#[cfg(target_os = "linux")]
pub mod linux {
    use std::{
        fs::{File, OpenOptions},
        io,
        os::unix::fs::OpenOptionsExt,
        path::Path,
    };

    use crate::{
        ring::{CompletionEntry, IoErr, SqeOp, SubmissionEntry},
        slab::{BufferSlice, FixedBufferSlab, PAGE_SIZE},
    };

    mod linux_step;

    // `linux_step::is_paged` counts with it.
    const _: () = assert!(PAGE_SIZE == 4096);

    pub fn open_direct(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_DIRECT)
            .open(path)
    }

    /// Build IORING_REGISTER_BUFFERS inputs in BufferId order before any checkout.
    pub fn registration_iovecs(
        slab: &mut FixedBufferSlab,
    ) -> Result<impl Iterator<Item = libc::iovec> + '_, IoErr> {
        if !linux_step::is_registrable(slab.capacity()) {
            return Err(IoErr::Invalid);
        }
        Ok(slab.registration_regions()?.map(|bytes| libc::iovec {
            iov_base: bytes.as_mut_ptr().cast(),
            iov_len: bytes.len(),
        }))
    }

    // Standard 64/16-byte entries in include/uapi/linux/io_uring.h. Unused
    // union arms and reserved words must be zero for this operation subset.
    #[derive(Clone, Copy, Debug, Default)]
    #[repr(C)]
    pub struct FixedSqe {
        pub opcode: u8,
        pub flags: u8,
        pub ioprio: u16,
        pub fd: i32,
        pub off: u64,
        pub addr: u64,
        pub len: u32,
        pub rw_flags: u32,
        pub user_data: u64,
        pub buf_index: u16,
        pub personality: u16,
        pub file_index: u32,
        pub addr3: u64,
        pub pad: u64,
    }

    const IOSQE_FIXED_FILE: u8 = 1;
    const IORING_OP_FSYNC: u8 = 3;

    impl FixedSqe {
        /// Produces a descriptor only. A native submitter must retain the
        /// registration and exclusively hold the lease through completion.
        pub fn prepare(entry: SubmissionEntry, slab: &mut FixedBufferSlab) -> Result<Self, IoErr> {
            let mut sqe = Self {
                user_data: entry.user_data,
                fd: -1,
                ..Self::default()
            };
            let slot = match entry.op {
                SqeOp::Nop => return Ok(sqe),
                SqeOp::Fsync { fd_slot } => {
                    sqe.opcode = IORING_OP_FSYNC;
                    fd_slot
                },
                SqeOp::ReadAt {
                    fd_slot,
                    offset,
                    buf,
                    len,
                } => {
                    sqe.set_transfer(true, offset, (buf, len), slab)?;
                    fd_slot
                },
                SqeOp::WriteAt {
                    fd_slot,
                    offset,
                    buf,
                    len,
                } => {
                    sqe.set_transfer(false, offset, (buf, len), slab)?;
                    fd_slot
                },
            };
            sqe.flags = IOSQE_FIXED_FILE;
            sqe.fd = linux_step::file_index(slot).ok_or(IoErr::BadFile)?;
            Ok(sqe)
        }

        /// Describes a transfer between `offset` of the file and the first `len` bytes of `buf`.
        fn set_transfer(
            &mut self,
            reads: bool,
            offset: u64,
            (buf, len): (BufferSlice, usize),
            slab: &mut FixedBufferSlab,
        ) -> Result<(), IoErr> {
            let end = linux_step::transfer_end(buf.offset, len).ok_or(IoErr::Invalid)?;
            let bytes = slab
                .get_mut(buf.lease)?
                .get_mut(buf.offset..end)
                .ok_or(IoErr::Invalid)?;
            if !linux_step::is_paged(offset, len, bytes.as_ptr().addr())
                || !linux_step::is_in_file(offset, len)
            {
                return Err(IoErr::Invalid);
            }
            self.opcode = linux_step::transfer_opcode(reads);
            self.off = offset;
            self.addr = bytes.as_mut_ptr() as u64;
            self.len = linux_step::stated_len(len).ok_or(IoErr::Invalid)?;
            self.buf_index =
                linux_step::buffer_index(buf.lease.id().0).ok_or(IoErr::Invalid)?;
            Ok(())
        }
    }

    #[derive(Clone, Copy, Debug)]
    #[repr(C)]
    pub struct Cqe {
        pub user_data: u64,
        pub res: i32,
        pub flags: u32,
    }

    const _: [(); 64] = [(); size_of::<FixedSqe>()];
    const _: [(); 16] = [(); size_of::<Cqe>()];

    impl From<Cqe> for CompletionEntry {
        fn from(cqe: Cqe) -> Self {
            Self {
                user_data: cqe.user_data,
                result: linux_step::told(cqe.res).map_err(super::errno),
            }
        }
    }
}
