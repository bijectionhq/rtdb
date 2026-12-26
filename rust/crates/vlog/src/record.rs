use std::io::{Read, Write};

use anyhow::{ensure, Result};
use sha2::{Digest, Sha256};

use crate::{manifest::Segment, ValueKey, ValuePtr};

const HEADER_BYTES: u64 = 4 + 4 + 32 + 32;

pub(crate) fn encoded_len(key_len: u32, value_len: u32) -> u64 {
    HEADER_BYTES + u64::from(key_len) + u64::from(value_len)
}

// Bind the lookup key and location as well as both lengths. GC can validate
// this metadata without fetching a stale payload.
fn checksum(key: &ValueKey, key_len: u32, ptr: ValuePtr) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"BIJVLOG1")
        .chain_update(key.unit.0.to_le_bytes())
        .chain_update(ptr.segment_id.to_le_bytes())
        .chain_update(ptr.offset.to_le_bytes())
        .chain_update(key_len.to_le_bytes())
        .chain_update(ptr.len.to_le_bytes())
        .chain_update(ptr.value_sha256)
        .chain_update(&key.key)
        .finalize()
        .into()
}

pub(crate) fn write(
    out: &mut impl Write,
    key: &ValueKey,
    ptr: ValuePtr,
    value: &[u8],
) -> Result<()> {
    let key_len = u32::try_from(key.key.len())?;
    out.write_all(&key_len.to_le_bytes())?;
    out.write_all(&ptr.len.to_le_bytes())?;
    out.write_all(&ptr.value_sha256)?;
    out.write_all(&checksum(key, key_len, ptr))?;
    out.write_all(&key.key)?;
    out.write_all(value)?;
    Ok(())
}

pub(crate) struct Record {
    pub key: ValueKey,
    pub ptr: ValuePtr,
    pub end: u64,
}

fn field<const N: usize>(input: &mut impl Read) -> Result<[u8; N]> {
    let mut bytes = [0; N];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn bytes(input: &mut impl Read, len: u32) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let count = input.take(u64::from(len)).read_to_end(&mut buf)?;
    ensure!(count == usize::try_from(len)?, "short value log record");
    Ok(buf)
}

impl Record {
    /// Read at a record boundary and leave the cursor on the first value byte.
    pub fn read(
        input: &mut impl Read,
        segment_id: u32,
        segment: Segment,
        offset: u64,
    ) -> Result<Self> {
        let key_len = u32::from_le_bytes(field(input)?);
        let len = u32::from_le_bytes(field(input)?);
        let ptr = ValuePtr {
            segment_id,
            offset,
            len,
            value_sha256: field(input)?,
        };
        let stored = field::<32>(input)?;
        let size = encoded_len(key_len, len);
        ensure!(
            offset <= segment.len && size <= segment.len - offset,
            "invalid record extent"
        );
        let key = ValueKey {
            unit: segment.unit,
            key: bytes(input, key_len)?,
        };
        ensure!(
            stored == checksum(&key, key_len, ptr),
            "damaged record header"
        );
        Ok(Self {
            key,
            ptr,
            end: offset + size,
        })
    }

    pub fn read_value(&self, input: &mut impl Read) -> Result<Vec<u8>> {
        let value = bytes(input, self.ptr.len)?;
        let digest: [u8; 32] = Sha256::digest(&value).into();
        ensure!(digest == self.ptr.value_sha256, "value SHA-256 mismatch");
        Ok(value)
    }
}
