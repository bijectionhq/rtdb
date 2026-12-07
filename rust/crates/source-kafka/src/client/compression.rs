//! Pure-Rust RecordBatch v2 Castagnoli CRC32C and compression codec support (None, Gzip, Snappy,
//! LZ4, Zstd) with zero C/OpenSSL/rdkafka dependencies (Pass F M18).

use std::io::Read;

use flate2::read::GzDecoder;

/// Kafka RecordBatch v2 compression type (bits 0..=2 of `attributes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompressionCodec {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl CompressionCodec {
    pub fn from_attributes(attributes: i16) -> Result<Self, &'static str> {
        match attributes & 0x07 {
            0 => Ok(Self::None),
            1 => Ok(Self::Gzip),
            2 => Ok(Self::Snappy),
            3 => Ok(Self::Lz4),
            4 => Ok(Self::Zstd),
            _ => Err("Unknown Kafka compression codec"),
        }
    }
}

/// Pure-Rust IEEE Castagnoli CRC32C (`0x82F63B78`) used by Kafka RecordBatch v2.
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0x82f6_3b78 & mask);
        }
    }
    !crc
}

/// Decompresses a Kafka RecordBatch v2 records payload with a hard output size cap.
pub fn decompress(
    codec: CompressionCodec,
    input: &[u8],
    max_output: usize,
) -> Result<Vec<u8>, String> {
    match codec {
        CompressionCodec::None => {
            if input.len() > max_output {
                return Err("Uncompressed record batch exceeds limit".into());
            }
            Ok(input.to_vec())
        }
        CompressionCodec::Gzip => {
            let mut decoder = GzDecoder::new(input);
            read_bounded(&mut decoder, max_output)
        }
        CompressionCodec::Snappy => decompress_kafka_snappy(input, max_output),
        CompressionCodec::Lz4 => {
            let mut decoder = lz4_flex::frame::FrameDecoder::new(input);
            read_bounded(&mut decoder, max_output)
        }
        CompressionCodec::Zstd => {
            let mut decoder = zstd::stream::read::Decoder::new(input)
                .map_err(|e| format!("Zstd init failed: {e}"))?;
            read_bounded(&mut decoder, max_output)
        }
    }
}

fn read_bounded(reader: &mut impl Read, max_output: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut limited = reader.take((max_output as u64).saturating_add(1));
    limited
        .read_to_end(&mut out)
        .map_err(|e| format!("Decompression failed: {e}"))?;
    if out.len() > max_output {
        return Err("Decompressed record batch exceeds size limit".into());
    }
    Ok(out)
}

/// Kafka Snappy uses either Java xerial framing (`\x82SNAPPY\0` + version(4) + compat(4) +
/// repeated `[chunk_len: u32_be][raw_snappy_block]`) or a single raw Snappy block.
fn decompress_kafka_snappy(input: &[u8], max_output: usize) -> Result<Vec<u8>, String> {
    const XERIAL_MAGIC: &[u8; 8] = b"\x82SNAPPY\0";
    if input.len() >= 16 && &input[..8] == XERIAL_MAGIC {
        let mut cur = &input[16..];
        let mut out = Vec::new();
        while !cur.is_empty() {
            if cur.len() < 4 {
                return Err("Truncated xerial Snappy chunk header".into());
            }
            let chunk_len = u32::from_be_bytes(cur[0..4].try_into().unwrap()) as usize;
            cur = &cur[4..];
            if cur.len() < chunk_len {
                return Err("Truncated xerial Snappy chunk body".into());
            }
            let block = decompress_snappy_block(&cur[..chunk_len], max_output - out.len())?;
            out.extend_from_slice(&block);
            cur = &cur[chunk_len..];
        }
        Ok(out)
    } else {
        decompress_snappy_block(input, max_output)
    }
}

/// Pure-Rust raw Snappy block decompressor (RFC / Google Snappy format specification).
fn decompress_snappy_block(input: &[u8], max_output: usize) -> Result<Vec<u8>, String> {
    let (uncompressed_len, mut pos) = read_uvarint(input)?;
    if uncompressed_len > max_output {
        return Err("Snappy block exceeds size limit".into());
    }
    let mut out = Vec::with_capacity(uncompressed_len);
    while pos < input.len() {
        let tag = input[pos];
        pos += 1;
        match tag & 0x03 {
            0 => {
                // Literal
                let len_code = (tag >> 2) as usize;
                let lit_len = if len_code < 60 {
                    len_code + 1
                } else {
                    let extra_bytes = len_code - 59;
                    if pos + extra_bytes > input.len() {
                        return Err("Truncated Snappy literal length".into());
                    }
                    let mut n = 0usize;
                    for i in 0..extra_bytes {
                        n |= (input[pos + i] as usize) << (8 * i);
                    }
                    pos += extra_bytes;
                    n + 1
                };
                if pos + lit_len > input.len() || out.len() + lit_len > uncompressed_len {
                    return Err("Snappy literal out of bounds".into());
                }
                out.extend_from_slice(&input[pos..pos + lit_len]);
                pos += lit_len;
            }
            1 => {
                // Copy with 1-byte offset
                if pos >= input.len() {
                    return Err("Truncated Snappy copy-1".into());
                }
                let copy_len = (((tag >> 2) & 0x07) as usize) + 4;
                let offset = ((((tag >> 5) & 0x07) as usize) << 8) | (input[pos] as usize);
                pos += 1;
                snappy_copy(&mut out, offset, copy_len, uncompressed_len)?;
            }
            2 => {
                // Copy with 2-byte offset
                if pos + 2 > input.len() {
                    return Err("Truncated Snappy copy-2".into());
                }
                let copy_len = ((tag >> 2) as usize) + 1;
                let offset = u16::from_le_bytes([input[pos], input[pos + 1]]) as usize;
                pos += 2;
                snappy_copy(&mut out, offset, copy_len, uncompressed_len)?;
            }
            3 => {
                // Copy with 4-byte offset
                if pos + 4 > input.len() {
                    return Err("Truncated Snappy copy-4".into());
                }
                let copy_len = ((tag >> 2) as usize) + 1;
                let offset = u32::from_le_bytes([
                    input[pos],
                    input[pos + 1],
                    input[pos + 2],
                    input[pos + 3],
                ]) as usize;
                pos += 4;
                snappy_copy(&mut out, offset, copy_len, uncompressed_len)?;
            }
            _ => unreachable!(),
        }
    }
    if out.len() != uncompressed_len {
        return Err("Snappy output length mismatch".into());
    }
    Ok(out)
}

fn snappy_copy(
    out: &mut Vec<u8>,
    offset: usize,
    length: usize,
    limit: usize,
) -> Result<(), String> {
    if offset == 0 || offset > out.len() || out.len() + length > limit {
        return Err("Invalid Snappy copy offset/length".into());
    }
    for _ in 0..length {
        let byte = out[out.len() - offset];
        out.push(byte);
    }
    Ok(())
}

fn read_uvarint(input: &[u8]) -> Result<(usize, usize), String> {
    let mut val = 0usize;
    let mut shift = 0u32;
    for (idx, &b) in input.iter().enumerate() {
        val |= ((b & 0x7f) as usize) << shift;
        if (b & 0x80) == 0 {
            return Ok((val, idx + 1));
        }
        shift += 7;
        if shift >= 64 {
            return Err("Snappy varint overflow".into());
        }
    }
    Err("Truncated Snappy varint".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32c_matches_rfc3720_check_value_and_snappy_decodes_literals_and_copies() {
        assert_eq!(crc32c(b"123456789"), 0xe306_9283);
        // Raw Snappy encoding of "abababab" (len=8, literal "ab", copy-1 offset=2 len=6).
        let encoded = [8u8, (1 << 2), b'a', b'b', ((6 - 4) << 2) | 1, 2];
        assert_eq!(
            decompress(CompressionCodec::Snappy, &encoded, 64).unwrap(),
            b"abababab"
        );
    }
}
