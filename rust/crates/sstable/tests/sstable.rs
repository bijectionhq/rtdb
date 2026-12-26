#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use rtdb_sstable::{
    BlockBuilder, BlockReader, SstBuilder, SstError, SstReader, BLOCK_SIZE, RESTART_INTERVAL,
};
use sha2::{Digest, Sha256};

fn row(number: u32) -> Vec<u8> {
    format!("inst/table/row_{number:06}").into_bytes()
}

fn compare_range(
    reader: &SstReader<'_>,
    oracle: &BTreeMap<Vec<u8>, Vec<u8>>,
    start: &[u8],
    end: &[u8],
) -> Result<()> {
    let mut actual = reader.range(start..end);
    for (key, value) in oracle.range(start.to_vec()..end.to_vec()) {
        let (found, bytes) = actual.next().context("range ended early")??;
        assert_eq!(&found, key);
        assert_eq!(bytes, value.as_slice());
    }
    assert_eq!(actual.next(), None);
    Ok(())
}

#[test]
fn ten_thousand_rows_match_btree_map_and_save_space() -> Result<()> {
    let oracle: BTreeMap<_, _> = (0..10_000u32)
        .map(|n| (row(n), n.to_be_bytes().to_vec()))
        .collect();
    let mut builder = SstBuilder::new();
    let mut raw = 0;
    for (key, value) in &oracle {
        builder.add(key, value)?;
        raw += key.len() + value.len();
    }
    let bytes = builder.finish()?;
    // Even including all metadata, save at least a quarter of the raw payload.
    assert!(bytes.len() * 4 < raw * 3);
    let reader = SstReader::open(&bytes)?;
    assert_eq!(reader.len(), 10_000);
    assert!(reader.block_count() > 1);
    for (key, value) in &oracle {
        assert!(reader.may_contain(key));
        assert_eq!(reader.get(key)?, Some(value.as_slice()));
    }
    compare_range(&reader, &oracle, b"", b"\xff")?;
    compare_range(&reader, &oracle, &row(15), &row(9_997))?;
    compare_range(&reader, &oracle, &row(16), &row(17))?;
    compare_range(&reader, &oracle, &row(9_999), &row(10_000))?;
    compare_range(
        &reader,
        &oracle,
        b"inst/table/row_000017x",
        b"inst/table/row_008017x",
    )?;
    compare_range(&reader, &oracle, &row(555), &row(555))?;
    compare_range(&reader, &oracle, &row(10_000), b"\xff")?;
    assert_eq!(reader.range(b"z"..b"a").next(), None);

    let mut negatives = 0;
    for n in 0..10_000 {
        let mut missing = row(n);
        missing.push(0);
        if !reader.may_contain(&missing) {
            negatives += 1;
        }
        assert_eq!(reader.get(&missing)?, None);
    }
    assert!(negatives > 9_000);
    Ok(())
}

fn word(bytes: &[u8], offset: usize) -> Result<usize> {
    Ok(u32::from_le_bytes(bytes[offset..offset + 4].try_into()?) as usize)
}

#[test]
fn full_keys_restart_every_sixteen_rows_with_multibyte_lengths() -> Result<()> {
    assert_eq!(RESTART_INTERVAL, 16);
    let mut builder = BlockBuilder::new();
    let mut key = vec![b'x'; 171];
    for n in 0..65u8 {
        key[170] = n;
        builder.add(&key, &[n])?;
    }
    let encoded_len = builder.encoded_len();
    let bytes = builder.finish();
    assert_eq!(bytes.len(), encoded_len);
    assert!(bytes.len() < 65 * key.len() / 4);
    let count_at = bytes.len() - 32 - 4;
    assert_eq!(word(&bytes, count_at)?, 5);
    for slot in 0..5 {
        let offset = word(&bytes, count_at - 5 * 4 + slot * 4)?;
        key[170] = (slot * RESTART_INTERVAL) as u8;
        // A 171-byte suffix uses the canonical two-byte varint ab 01.
        assert_eq!(&bytes[offset..offset + 4], &[0, 0xab, 1, 1]);
        assert_eq!(&bytes[offset + 4..offset + 4 + key.len()], key.as_slice());
    }
    let block = BlockReader::open(&bytes)?;
    assert_eq!(block.len(), 65);
    for n in 0..65u8 {
        key[170] = n;
        assert_eq!(block.get(&key)?, Some([n].as_slice()));
    }
    key[170] = 65;
    assert_eq!(block.get(&key)?, None);
    assert_eq!(block.get(b"")?, None);
    Ok(())
}

#[test]
fn exact_block_limit_and_bloom_skip_on_a_corrupt_second_block() -> Result<()> {
    assert_eq!(BLOCK_SIZE, 4096);
    // One key byte, four header bytes, eight directory bytes, 32 digest bytes.
    let payload = vec![1; BLOCK_SIZE - 45];
    let mut builder = SstBuilder::new();
    builder.add(b"a", &payload)?;
    assert_eq!(builder.add(b"a", b""), Err(SstError::KeyOrder));
    assert_eq!(builder.add(b"0", b""), Err(SstError::KeyOrder));
    assert_eq!(
        builder.add(b"b", &[0; BLOCK_SIZE - 44]),
        Err(SstError::BlockFull)
    );
    builder.add(b"z", b"last")?;
    let mut bytes = builder.finish()?;
    {
        let clean = SstReader::open(&bytes)?;
        assert_eq!(clean.len(), 2);
        assert_eq!(clean.block_count(), 2);
        assert_eq!(clean.get(b"z")?, Some(b"last".as_slice()));
    }

    bytes[BLOCK_SIZE] ^= 1;
    let reader = SstReader::open(&bytes)?;
    // Every candidate routes to the damaged block if the filter is bypassed.
    let absent = (0..256)
        .map(|n| format!("m{n}"))
        .find(|key| !reader.may_contain(key.as_bytes()))
        .context("no in-range Bloom negative")?;
    assert_eq!(reader.get(absent.as_bytes())?, None);
    assert_eq!(reader.get(b"z"), Err(SstError::ChecksumMismatch));
    assert_eq!(reader.get(b"a")?, Some(payload.as_slice()));
    let mut scan = reader.range(b"a"..b"zz");
    assert_eq!(scan.next(), Some(Ok((b"a".to_vec(), payload.as_slice()))));
    assert_eq!(scan.next(), Some(Err(SstError::ChecksumMismatch)));
    assert_eq!(scan.next(), None);
    Ok(())
}

#[test]
fn empty_tables_and_binary_keys() -> Result<()> {
    let empty = SstBuilder::new().finish()?;
    let reader = SstReader::open(&empty)?;
    assert!(reader.is_empty());
    assert_eq!(reader.block_count(), 0);
    assert_eq!(reader.get(b"")?, None);
    assert_eq!(reader.range(b""..b"\xff").next(), None);
    let mut builder = SstBuilder::new();
    builder.add(b"", b"")?;
    builder.add(b"\0", b"\xff")?;
    builder.add(b"\0\xff", b"tail")?;
    builder.add(b"\xff", b"end")?;
    let bytes = builder.finish()?;
    let reader = SstReader::open(&bytes)?;
    assert_eq!(reader.get(b"")?, Some(b"".as_slice()));
    assert_eq!(reader.get(b"\xff")?, Some(b"end".as_slice()));
    let middle = reader
        .range(b"\0"..b"\xff")
        .collect::<rtdb_sstable::Result<Vec<_>>>()?;
    assert_eq!(
        middle,
        vec![
            (vec![0], b"\xff".as_slice()),
            (vec![0, 255], b"tail".as_slice())
        ]
    );
    Ok(())
}

// Recompute a trailer to exercise structural checks independently of SHA-256.
fn reseal(bytes: &mut [u8]) {
    let (body, digest) = bytes.split_at_mut(bytes.len() - 32);
    digest.copy_from_slice(&Sha256::digest(body));
}

#[test]
fn bloom_false_positives_still_require_an_exact_match() -> Result<()> {
    let mut builder = SstBuilder::new();
    builder.add(b"a", b"first")?;
    builder.add(b"z", b"last")?;
    let mut bytes = builder.finish()?;
    let footer = bytes.len() - 64;
    let index = word(&bytes, footer + 8)?;
    let filter = word(&bytes, footer + 16)?;
    bytes[filter..index - 32].fill(0xff);
    reseal(&mut bytes[filter..index]);
    let reader = SstReader::open(&bytes)?;
    assert!(reader.may_contain(b"m"));
    assert_eq!(reader.get(b"m")?, None);
    assert_eq!(reader.get(b"zz")?, None);
    Ok(())
}

#[test]
fn footer_filter_and_index_corruption_is_rejected_at_open() -> Result<()> {
    let mut builder = SstBuilder::new();
    builder.add(b"k", b"v")?;
    let bytes = builder.finish()?;
    let footer = bytes.len() - 64;
    assert_eq!(&bytes[footer..footer + 8], b"BIJSST01");
    let index = word(&bytes, footer + 8)?;
    let filter = word(&bytes, footer + 16)?;
    for offset in [filter, index, footer, footer + 24, footer + 63] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(matches!(
            SstReader::open(&damaged),
            Err(SstError::ChecksumMismatch)
        ));
    }
    for offset in [footer, footer + 8, footer + 16] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        reseal(&mut damaged[footer..]);
        assert!(matches!(
            SstReader::open(&damaged),
            Err(SstError::InvalidFooter)
        ));
    }
    let mut damaged = bytes.clone();
    damaged[index + 5] ^= 1; // First handle must start at zero.
    reseal(&mut damaged[index..footer]);
    assert!(matches!(
        SstReader::open(&damaged),
        Err(SstError::InvalidIndex)
    ));
    for len in 0..bytes.len() {
        assert!(SstReader::open(&bytes[..len]).is_err());
    }
    Ok(())
}

#[test]
fn invalid_restart_offsets_prefixes_and_varints_are_rejected() -> Result<()> {
    let mut block = BlockBuilder::new();
    block.add(b"a", b"")?;
    block.add(b"ab", b"")?;
    let bytes = block.finish();
    for (offset, bad_byte) in [(0, 1), (4, 2), (bytes.len() - 40, 1), (bytes.len() - 36, 2)] {
        let mut damaged = bytes.clone();
        damaged[offset] = bad_byte;
        reseal(&mut damaged);
        assert!(matches!(
            BlockReader::open(&damaged),
            Err(SstError::InvalidBlock)
        ));
    }
    let mut damaged = bytes;
    damaged[0..2].copy_from_slice(&[0x80, 0x80]);
    reseal(&mut damaged);
    assert!(matches!(
        BlockReader::open(&damaged),
        Err(SstError::InvalidBlock)
    ));
    Ok(())
}
