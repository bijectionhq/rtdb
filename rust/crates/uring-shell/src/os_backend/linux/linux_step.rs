//! Which transfers a ring with registered files and buffers can describe, and what one of its completions says.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether each buffer of a slab has a registration index, which has 16 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> buffers <= 0x1_0000,
))]
pub(super) fn is_registrable(buffers: usize) -> bool {
    buffers <= 0x1_0000
}

/// The end of a transfer in its buffer, or nothing where no address reaches it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start + len <= usize::MAX,
        out matches Some(end) ==> end == start + len,
))]
pub(super) fn transfer_end(start: usize, len: usize) -> Option<usize> {
    if len <= usize::MAX - start { Some(start + len) } else { None }
}

/// Whether the file offset, the length and the address of a direct transfer all lie on pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offset % 4096 == 0 && len % 4096 == 0 && address % 4096 == 0,
))]
pub(super) fn is_paged(offset: u64, len: usize, address: usize) -> bool {
    offset % 4096 == 0 && len % 4096 == 0 && address % 4096 == 0
}

/// Whether a file, whose offsets are signed, reaches the end of a transfer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offset + len <= i64::MAX,
))]
pub(super) fn is_in_file(offset: u64, len: usize) -> bool {
    let most = i64::MAX as u64;
    len as u64 <= most && offset <= most - len as u64
}

/// The operation on a registered buffer: `IORING_OP_READ_FIXED` or `IORING_OP_WRITE_FIXED`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures reads ==> out == 4, !reads ==> out == 5,
))]
pub(super) fn transfer_opcode(reads: bool) -> u8 {
    if reads { 4 } else { 5 }
}

/// The length of a transfer as an entry states it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> len <= u32::MAX,
        out matches Some(stated) ==> stated == len,
))]
pub(super) fn stated_len(len: usize) -> Option<u32> {
    if len <= u32::MAX as usize { Some(len as u32) } else { None }
}

/// The registration index of a buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> buffer <= u16::MAX,
        out matches Some(index) ==> index == buffer,
))]
pub(super) fn buffer_index(buffer: u32) -> Option<u16> {
    if buffer <= u16::MAX as u32 { Some(buffer as u16) } else { None }
}

/// The registration index of a file. An entry states it as a descriptor, which has a sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> slot <= i32::MAX,
        out matches Some(index) ==> index == slot,
))]
pub(super) fn file_index(slot: u32) -> Option<i32> {
    if slot <= i32::MAX as u32 { Some(slot as i32) } else { None }
}

/// What a completion says: the bytes moved, or the number of an error, which the kernel gives below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        res >= 0 ==> out == Ok::<usize, i32>(res as usize),
        res < 0 && res > i32::MIN ==> out == Err::<usize, i32>((-res) as i32),
        res == i32::MIN ==> out == Err::<usize, i32>(i32::MAX),
))]
pub(super) fn told(res: i32) -> Result<usize, i32> {
    if res >= 0 {
        Ok(res as usize)
    } else if res == i32::MIN {
        Err(i32::MAX)
    } else {
        Err(-res)
    }
}
