//! Locating an IPC footer and its blocks before allocating or decoding pages.

use std::{io::{Read, Seek, SeekFrom}, ops::Range};

use rtdb_columnar::ipc::message_place::metadata_place;
use rtdb_value::error::Result;

use crate::{
    arrow_tail::{TAIL_BYTES, TailFault, footer_place}, file_block::FileBlock,
    framing::message_fault, invalid, read_error, within,
};

impl std::fmt::Display for TailFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Short => "Arrow file is shorter than its footer",
            Self::Magic => "Arrow file does not contain correct footer",
            Self::Length => "Arrow footer length is negative",
            Self::Exceeds => "Arrow footer exceeds its file",
        })
    }
}

/// The place of a file's footer, read from the file's end.
pub fn read_footer_place(reader: &mut (impl Read + Seek + ?Sized)) -> Result<Range<u64>> {
    let length = reader.seek(SeekFrom::End(0)).map_err(read_error)?;
    let at = length.checked_sub(TAIL_BYTES as u64).ok_or_else(|| invalid(TailFault::Short))?;
    reader.seek(SeekFrom::Start(at)).map_err(read_error)?;
    let mut tail = [0; TAIL_BYTES];
    reader.read_exact(&mut tail).map_err(read_error)?;
    footer_place(length, tail).map_err(invalid)
}

/// Why a footer's block is refused. The reader says it in its own error.
#[derive(Debug)]
pub enum BlockFault {
    Number(std::num::TryFromIntError),
    Outside,
}

impl std::fmt::Display for BlockFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Number(error) => error.fmt(f),
            Self::Outside => f.write_str("Arrow block exceeds its file's data region"),
        }
    }
}

/// Where a footer's block lies, once all of it is inside `region` of the file.
pub fn file_block(block: &rtdb_arrow_ipc::Block, region: Range<u64>) -> std::result::Result<FileBlock, BlockFault> {
    let start = u64::try_from(block.offset()).map_err(BlockFault::Number)?;
    let metadata = u64::try_from(block.metaDataLength()).map_err(BlockFault::Number)?;
    let body = u64::try_from(block.bodyLength()).map_err(BlockFault::Number)?;
    FileBlock::new(start, metadata, body, region).ok_or(BlockFault::Outside)
}

/// The place of the message in a block's metadata, after its length prefix.
pub fn block_header(metadata: &[u8]) -> Result<std::ops::Range<usize>> {
    metadata_place(metadata, 0).map_err(|fault| message_fault(fault, "Arrow block header exceeds its metadata"))
}

/// The message in the metadata of a file block.
pub fn block_root(metadata: &[u8]) -> Result<rtdb_arrow_ipc::Message<'_>> {
    rtdb_arrow_ipc::root_as_message(within(metadata, block_header(metadata)?)?).map_err(invalid)
}
