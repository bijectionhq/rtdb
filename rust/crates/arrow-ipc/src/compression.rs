// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The codecs of compressed Arrow buffers.

use crate::CompressionType;
use arrow_buffer::Buffer;
use arrow_schema::ArrowError;

/// RTDB: Allocator callback for IPC buffer decompression and alignment copies so decoded bytes
/// are charged at allocation rather than allocated on the global heap.
pub trait BufferAllocator {
    /// Allocates a buffer of `len` bytes aligned to at least `align` (a power of two), invokes
    /// `init` to populate it, and returns the resulting [`Buffer`].
    fn allocate_aligned(
        &mut self,
        len: usize,
        align: usize,
        init: &mut dyn FnMut(&mut [u8]) -> Result<(), ArrowError>,
    ) -> Result<Buffer, ArrowError>;
}

const LENGTH_NO_COMPRESSED_DATA: i64 = -1;
const LENGTH_OF_PREFIX_DATA: i64 = 8;

/// Additional context that may be needed for compression.
///
/// In the case of zstd, this will contain the zstd context, which can be reused between subsequent
/// compression calls to avoid the performance overhead of initialising a new context for every
/// compression.
#[derive(Default)]
pub struct CompressionContext {
    #[cfg(feature = "zstd")]
    compressor: Option<zstd::bulk::Compressor<'static>>,
}

impl CompressionContext {
    #[cfg(feature = "zstd")]
    fn zstd_compressor(&mut self) -> &mut zstd::bulk::Compressor<'static> {
        self.compressor.get_or_insert_with(|| {
            zstd::bulk::Compressor::new(zstd::DEFAULT_COMPRESSION_LEVEL)
                .expect("can use default compression level")
        })
    }
}

impl std::fmt::Debug for CompressionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut ds = f.debug_struct("CompressionContext");

        #[cfg(feature = "zstd")]
        ds.field(
            "compressor",
            &self.compressor.as_ref().map(|_| "zstd::bulk::Compressor"),
        );

        ds.finish()
    }
}

/// Additional context that may be needed for decompression.
///
/// In the case of zstd, this will contain the zstd decompression context, which can be reused
/// between subsequent decompression calls to avoid the performance overhead of initialising a new
/// context for every decompression.
pub struct DecompressionContext {
    #[cfg(feature = "zstd")]
    decompressor: Option<zstd::bulk::Decompressor<'static>>,
}

impl DecompressionContext {
    pub(crate) fn new() -> Self {
        Default::default()
    }

    #[cfg(feature = "zstd")]
    fn zstd_decompressor(&mut self) -> &mut zstd::bulk::Decompressor<'static> {
        self.decompressor.get_or_insert_with(|| {
            zstd::bulk::Decompressor::new().expect("can create zstd decompressor")
        })
    }
}

#[allow(clippy::derivable_impls)]
impl Default for DecompressionContext {
    fn default() -> Self {
        DecompressionContext {
            #[cfg(feature = "zstd")]
            decompressor: None,
        }
    }
}

impl std::fmt::Debug for DecompressionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut ds = f.debug_struct("DecompressionContext");

        #[cfg(feature = "zstd")]
        ds.field(
            "decompressor",
            &self
                .decompressor
                .as_ref()
                .map(|_| "zstd::bulk::Decompressor"),
        );

        ds.finish()
    }
}

/// Represents compressing a ipc stream using a particular compression algorithm
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompressionCodec {
    /// The LZ4 frame format.
    Lz4Frame,
    /// Zstandard.
    Zstd,
}

impl TryFrom<CompressionType> for CompressionCodec {
    type Error = ArrowError;

    fn try_from(compression_type: CompressionType) -> Result<Self, ArrowError> {
        match compression_type {
            CompressionType::ZSTD => Ok(CompressionCodec::Zstd),
            CompressionType::LZ4_FRAME => Ok(CompressionCodec::Lz4Frame),
            other_type => Err(ArrowError::NotYetImplemented(format!(
                "compression type {other_type:?} not supported "
            ))),
        }
    }
}

impl CompressionCodec {
    /// Compresses the data in `input` to `output` and appends the
    /// data using the specified compression mechanism.
    ///
    /// returns the number of bytes written to the stream
    ///
    /// Writes this format to output:
    /// ```text
    /// [8 bytes]:         uncompressed length
    /// [remaining bytes]: compressed data stream
    /// ```
    pub(crate) fn compress_to_vec(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
        context: &mut CompressionContext,
    ) -> Result<usize, ArrowError> {
        let uncompressed_data_len = input.len();
        let original_output_len = output.len();

        if input.is_empty() {
            // empty input, nothing to do
        } else {
            // write compressed data directly into the output buffer
            output.extend_from_slice(&uncompressed_data_len.to_le_bytes());
            self.compress(input, output, context)?;

            let compression_len = output.len() - original_output_len;
            if compression_len > uncompressed_data_len {
                // length of compressed data was larger than
                // uncompressed data, use the uncompressed data with
                // length -1 to indicate that we don't compress the
                // data
                output.truncate(original_output_len);
                output.extend_from_slice(&LENGTH_NO_COMPRESSED_DATA.to_le_bytes());
                output.extend_from_slice(input);
            }
        }
        Ok(output.len() - original_output_len)
    }

    /// Decompresses the input into a [`Buffer`]
    ///
    /// The input should look like:
    /// ```text
    /// [8 bytes]:         uncompressed length
    /// [remaining bytes]: compressed data stream
    /// ```
    pub(crate) fn decompress_to_buffer<'alloc>(
        &self,
        input: &Buffer,
        context: &mut DecompressionContext,
        allocator: Option<&mut (dyn BufferAllocator + 'alloc)>,
    ) -> Result<Buffer, ArrowError> {
        // read the first 8 bytes to determine if the data is
        // compressed
        let decompressed_length = read_uncompressed_size(input)?;
        let buffer = if decompressed_length == 0 {
            // empty
            Buffer::from([])
        } else if decompressed_length == LENGTH_NO_COMPRESSED_DATA {
            // no compression
            input.slice(LENGTH_OF_PREFIX_DATA as usize)
        } else if let Some(decompressed_length) = crate::compressed_output_size(decompressed_length) {
            // decompress data using the codec
            let input_data = &input[(LENGTH_OF_PREFIX_DATA as usize)..];
            if let Some(allocator) = allocator {
                // RTDB: allocate decompressed bytes directly into the caller's funded buffer.
                let codec = *self;
                allocator.allocate_aligned(decompressed_length, 64, &mut |dst| {
                    codec.decompress_into(input_data, dst, context)
                })?
            } else {
                let v = self.decompress(input_data, decompressed_length as _, context)?;
                Buffer::from_vec(v)
            }
        } else {
            return Err(ArrowError::IpcError(format!(
                "Invalid uncompressed length: {decompressed_length}"
            )));
        };
        Ok(buffer)
    }

    /// Compress the data in input buffer and append it to output buffer
    /// using the specified compression, without the length that precedes it in a message
    pub fn compress(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
        context: &mut CompressionContext,
    ) -> Result<(), ArrowError> {
        match self {
            CompressionCodec::Lz4Frame => compress_lz4(input, output),
            CompressionCodec::Zstd => compress_zstd(input, output, context),
        }
    }

    /// RTDB: Decompresses `input`, which no length precedes, into the room that the caller reserved in `output`.
    /// An LZ4 frame stops at `limit` bytes, and Zstandard at the capacity of `output`. The caller compares the length it
    /// gets with the length it was told.
    pub fn decompress_into_room(
        &self,
        input: &[u8],
        output: &mut Vec<u8>,
        limit: u64,
        context: &mut DecompressionContext,
    ) -> Result<(), ArrowError> {
        match self {
            CompressionCodec::Lz4Frame => read_lz4(input, output, limit),
            CompressionCodec::Zstd => read_zstd(input, output, context),
        }
    }

    /// Decompress the data in input buffer and write to output buffer
    /// using the specified compression
    fn decompress(
        &self,
        input: &[u8],
        decompressed_size: usize,
        context: &mut DecompressionContext,
    ) -> Result<Vec<u8>, ArrowError> {
        let ret = match self {
            CompressionCodec::Lz4Frame => decompress_lz4(input, decompressed_size)?,
            CompressionCodec::Zstd => decompress_zstd(input, decompressed_size, context)?,
        };
        if ret.len() != decompressed_size {
            return Err(ArrowError::IpcError(format!(
                "Expected compressed length of {decompressed_size} got {}",
                ret.len()
            )));
        }
        Ok(ret)
    }

    /// RTDB: Decompresses `input` directly into caller-allocated `output` (exact length required).
    fn decompress_into(
        &self,
        input: &[u8],
        output: &mut [u8],
        context: &mut DecompressionContext,
    ) -> Result<(), ArrowError> {
        match self {
            CompressionCodec::Lz4Frame => decompress_lz4_into(input, output),
            CompressionCodec::Zstd => decompress_zstd_into(input, output, context),
        }
    }
}

#[cfg(feature = "lz4")]
fn compress_lz4(input: &[u8], output: &mut Vec<u8>) -> Result<(), ArrowError> {
    use std::io::Write;
    let mut encoder = lz4_flex::frame::FrameEncoder::new(output);
    encoder.write_all(input)?;
    encoder
        .finish()
        .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
    Ok(())
}

#[cfg(not(feature = "lz4"))]
#[allow(clippy::ptr_arg)]
fn compress_lz4(_input: &[u8], _output: &mut Vec<u8>) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "lz4 IPC compression requires the lz4 feature".to_string(),
    ))
}

#[cfg(feature = "lz4")]
fn decompress_lz4(input: &[u8], decompressed_size: usize) -> Result<Vec<u8>, ArrowError> {
    // RTDB: the stated size makes no more room than its content justifies. One byte past it shows a frame that holds more.
    let mut output = Vec::with_capacity(decompressed_size.min(justified_room(input)));
    let limit = (decompressed_size as u64).saturating_add(1);
    read_lz4(input, &mut output, limit)?;
    Ok(output)
}

#[cfg(feature = "lz4")]
fn read_lz4(input: &[u8], output: &mut Vec<u8>, limit: u64) -> Result<(), ArrowError> {
    use std::io::Read;
    lz4_flex::frame::FrameDecoder::new(input).take(limit).read_to_end(output)?;
    Ok(())
}

/// RTDB: the blocks of one LZ4 frame, decoded one after another into the memory of the decoder alone. It measures a frame
/// before anything makes room for its content.
#[cfg(feature = "lz4")]
pub struct Lz4Blocks<'a> {
    decoder: lz4_flex::frame::FrameDecoder<&'a [u8]>,
    held: usize,
}

#[cfg(feature = "lz4")]
impl<'a> Lz4Blocks<'a> {
    /// The blocks of `frame`.
    pub fn new(frame: &'a [u8]) -> Self {
        Self { decoder: lz4_flex::frame::FrameDecoder::new(frame), held: 0 }
    }

    /// Decodes the next block and gives its length, which is zero only at the end of the frame.
    pub fn next_length(&mut self) -> std::io::Result<usize> {
        use std::io::BufRead;
        self.decoder.consume(std::mem::take(&mut self.held));
        self.held = self.decoder.fill_buf()?.len();
        Ok(self.held)
    }
}

#[cfg(not(feature = "lz4"))]
pub struct Lz4Blocks<'a>(std::marker::PhantomData<&'a [u8]>);

#[cfg(not(feature = "lz4"))]
impl<'a> Lz4Blocks<'a> {
    /// The blocks of `frame`.
    pub fn new(_frame: &'a [u8]) -> Self { Self(std::marker::PhantomData) }

    /// Decodes the next block and gives its length, which is zero only at the end of the frame.
    pub fn next_length(&mut self) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "lz4 IPC decompression requires the lz4 feature",
        ))
    }
}

#[cfg(feature = "lz4")]
fn decompress_lz4_into(input: &[u8], output: &mut [u8]) -> Result<(), ArrowError> {
    use std::io::Read;
    let mut decoder = lz4_flex::frame::FrameDecoder::new(input);
    let mut written = 0usize;
    while written < output.len() {
        let read = decoder.read(&mut output[written..])?;
        if read == 0 {
            return Err(ArrowError::IpcError(format!(
                "Expected compressed length of {} got {written}",
                output.len()
            )));
        }
        written += read;
    }
    let mut trailing = [0u8; 1];
    if decoder.read(&mut trailing)? != 0 {
        return Err(ArrowError::IpcError(format!(
            "Expected compressed length of {} got more bytes",
            output.len()
        )));
    }
    Ok(())
}

#[cfg(not(feature = "lz4"))]
#[allow(clippy::ptr_arg)]
fn decompress_lz4(_input: &[u8], _decompressed_size: usize) -> Result<Vec<u8>, ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "lz4 IPC decompression requires the lz4 feature".to_string(),
    ))
}

#[cfg(not(feature = "lz4"))]
#[allow(clippy::ptr_arg)]
fn read_lz4(_input: &[u8], _output: &mut Vec<u8>, _limit: u64) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "lz4 IPC decompression requires the lz4 feature".to_string(),
    ))
}

#[cfg(not(feature = "lz4"))]
fn decompress_lz4_into(_input: &[u8], _output: &mut [u8]) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "lz4 IPC decompression requires the lz4 feature".to_string(),
    ))
}

#[cfg(feature = "zstd")]
fn compress_zstd(
    input: &[u8],
    output: &mut Vec<u8>,
    context: &mut CompressionContext,
) -> Result<(), ArrowError> {
    let result = context.zstd_compressor().compress(input)?;
    output.extend_from_slice(&result);
    Ok(())
}

#[cfg(not(feature = "zstd"))]
#[allow(clippy::ptr_arg)]
fn compress_zstd(
    _input: &[u8],
    _output: &mut Vec<u8>,
    _context: &mut CompressionContext,
) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "zstd IPC compression requires the zstd feature".to_string(),
    ))
}

#[cfg(feature = "zstd")]
fn decompress_zstd(
    input: &[u8],
    decompressed_size: usize,
    context: &mut DecompressionContext,
) -> Result<Vec<u8>, ArrowError> {
    if decompressed_size <= justified_room(input) {
        return Ok(context.zstd_decompressor().decompress(input, decompressed_size)?);
    }
    // RTDB: a size that its content hardly gives makes room as the bytes come. One byte past it shows a frame that holds more.
    use std::io::Read;
    let mut output = Vec::new();
    let limit = (decompressed_size as u64).saturating_add(1);
    zstd::stream::read::Decoder::new(input)?.take(limit).read_to_end(&mut output)?;
    Ok(output)
}

#[cfg(feature = "zstd")]
fn read_zstd(input: &[u8], output: &mut Vec<u8>, context: &mut DecompressionContext) -> Result<(), ArrowError> {
    context.zstd_decompressor().decompress_to_buffer(input, output)?;
    Ok(())
}

#[cfg(feature = "zstd")]
fn decompress_zstd_into(
    input: &[u8],
    output: &mut [u8],
    context: &mut DecompressionContext,
) -> Result<(), ArrowError> {
    let written = context
        .zstd_decompressor()
        .decompress_to_buffer(input, output)?;
    if written != output.len() {
        return Err(ArrowError::IpcError(format!(
            "Expected compressed length of {} got {written}",
            output.len()
        )));
    }
    Ok(())
}

#[cfg(not(feature = "zstd"))]
#[allow(clippy::ptr_arg)]
fn decompress_zstd(
    _input: &[u8],
    _decompressed_size: usize,
    _context: &mut DecompressionContext,
) -> Result<Vec<u8>, ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "zstd IPC decompression requires the zstd feature".to_string(),
    ))
}

#[cfg(not(feature = "zstd"))]
#[allow(clippy::ptr_arg)]
fn read_zstd(_input: &[u8], _output: &mut Vec<u8>, _context: &mut DecompressionContext) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "zstd IPC decompression requires the zstd feature".to_string(),
    ))
}

#[cfg(not(feature = "zstd"))]
fn decompress_zstd_into(
    _input: &[u8],
    _output: &mut [u8],
    _context: &mut DecompressionContext,
) -> Result<(), ArrowError> {
    Err(ArrowError::InvalidArgumentError(
        "zstd IPC decompression requires the zstd feature".to_string(),
    ))
}

/// RTDB: the bytes that may be allocated for `input` on the word of its prefix. More are allocated only as they are decoded.
#[cfg(any(feature = "lz4", feature = "zstd"))]
fn justified_room(input: &[u8]) -> usize {
    input.len().saturating_mul(64).saturating_add(64 << 10)
}

/// Get the uncompressed length
/// Notes:
///   LENGTH_NO_COMPRESSED_DATA: indicate that the data that follows is not compressed
///    0: indicate that there is no data
///   positive number: indicate the uncompressed length for the following data
/// Returns an error if the input buffer is shorter than 8 bytes
#[inline]
fn read_uncompressed_size(buffer: &[u8]) -> Result<i64, ArrowError> {
    let len_buffer = crate::compression_prefix(buffer.len())
        .and_then(|end| buffer.get(..end))
        .and_then(|header| <[u8; 8]>::try_from(header).ok())
        .ok_or_else(|| {
            ArrowError::IpcError(format!(
                "Compressed IPC buffer is too short: expected at least {LENGTH_OF_PREFIX_DATA} bytes, got {}",
                buffer.len()
            ))
        })?;
    Ok(i64::from_le_bytes(len_buffer))
}

#[cfg(test)]
mod tests {
    #[test]
    #[cfg(feature = "lz4")]
    fn test_lz4_compression() {
        let input_bytes = b"hello lz4";
        let codec = super::CompressionCodec::Lz4Frame;
        let mut output_bytes: Vec<u8> = Vec::new();
        codec
            .compress(input_bytes, &mut output_bytes, &mut Default::default())
            .unwrap();
        let result = codec
            .decompress(
                output_bytes.as_slice(),
                input_bytes.len(),
                &mut Default::default(),
            )
            .unwrap();
        assert_eq!(input_bytes, result.as_slice());
    }

    #[test]
    #[cfg(feature = "zstd")]
    fn test_zstd_compression() {
        let input_bytes = b"hello zstd";
        let codec = super::CompressionCodec::Zstd;
        let mut output_bytes: Vec<u8> = Vec::new();
        codec
            .compress(input_bytes, &mut output_bytes, &mut Default::default())
            .unwrap();
        let result = codec
            .decompress(
                output_bytes.as_slice(),
                input_bytes.len(),
                &mut Default::default(),
            )
            .unwrap();
        assert_eq!(input_bytes, result.as_slice());
    }

    /// RTDB: a prefix that states 64 TiB in front of a short content is an error, and not a failed allocation.
    #[test]
    #[cfg(all(feature = "lz4", feature = "zstd"))]
    fn a_size_that_the_content_does_not_give_is_refused() {
        for codec in [super::CompressionCodec::Lz4Frame, super::CompressionCodec::Zstd] {
            let mut packed = Vec::new();
            codec.compress(b"short", &mut packed, &mut Default::default()).unwrap();
            for stated in [1i64 << 46, i64::MAX, 6, 4] {
                let input = arrow_buffer::Buffer::from([stated.to_le_bytes().as_slice(), &packed].concat());
                assert!(codec.decompress_to_buffer(&input, &mut Default::default(), None).is_err(), "{codec:?} {stated}");
            }
            let zeros = vec![0u8; 1 << 20];
            let mut packed = (zeros.len() as i64).to_le_bytes().to_vec();
            codec.compress(&zeros, &mut packed, &mut Default::default()).unwrap();
            let read = codec.decompress_to_buffer(&arrow_buffer::Buffer::from(packed), &mut Default::default(), None).unwrap();
            assert_eq!(read.as_slice(), zeros);
        }
    }

    #[test]
    #[cfg(feature = "lz4")]
    fn the_blocks_of_a_frame_sum_to_its_content() {
        let content: Vec<u8> = (0..300_000u32).map(|byte| (byte % 251) as u8).collect();
        let mut frame = Vec::new();
        super::CompressionCodec::Lz4Frame.compress(&content, &mut frame, &mut Default::default()).unwrap();
        let mut blocks = super::Lz4Blocks::new(&frame);
        let mut total = 0;
        loop {
            let block = blocks.next_length().unwrap();
            if block == 0 { break; }
            total += block;
        }
        assert_eq!(total, content.len());
        assert_eq!(blocks.next_length().unwrap(), 0);
        let mut cut = super::Lz4Blocks::new(&frame[..frame.len() / 2]);
        assert!((0..frame.len()).any(|_| cut.next_length().is_err()));
    }

    #[test]
    #[cfg(all(feature = "lz4", feature = "zstd"))]
    fn a_codec_reads_into_the_reserved_room() {
        for codec in [super::CompressionCodec::Lz4Frame, super::CompressionCodec::Zstd] {
            let mut packed = Vec::new();
            codec.compress(b"validity", &mut packed, &mut Default::default()).unwrap();
            let mut room = Vec::with_capacity(8);
            codec.decompress_into_room(&packed, &mut room, 9, &mut Default::default()).unwrap();
            assert_eq!(room, b"validity");
        }
    }

    #[test]
    fn test_read_uncompressed_size_rejects_short_prefix() {
        let err = super::read_uncompressed_size(&[1, 2, 3, 4, 5, 6, 7])
            .expect_err("short compressed IPC prefix should return an error");

        assert!(
            err.to_string()
                .contains("Compressed IPC buffer is too short"),
            "unexpected error: {err}"
        );
    }
}
