//! In-memory FSST-style byte columns. Only the encoder constructs streams,
//! so every row has a canonical representation under its own table.
#![allow(clippy::disallowed_types, reason = "codes are looked up by symbol, and the counts are ranked by score and content before anything is taken from them")]

use std::collections::HashMap;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stream;
use stream::{ESC, Piece};

const WIDTH: usize = 8;
const SAMPLE: usize = 2048;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Ord, PartialOrd)]
struct Symbol {
    bytes: [u8; WIDTH],
    len: u8,
}

impl Symbol {
    fn new(bytes: &[u8]) -> Self {
        let mut symbol = Self { bytes: [0; WIDTH], len: bytes.len() as u8 };
        for (to, from) in symbol.bytes.iter_mut().zip(bytes) { *to = *from; }
        symbol
    }

    #[allow(clippy::indexing_slicing, reason = "A symbol is cut from a row with a length of 1 to WIDTH.")]
    fn slice(&self) -> &[u8] { &self.bytes[..self.len as usize] }
}

#[derive(Debug)]
pub struct FsstSymbolTable {
    symbols: Vec<Symbol>,
    codes: HashMap<Symbol, u8>,
    lengths: [u8; 256],
}

impl FsstSymbolTable {
    /// Count overlapping candidates in a bounded sample. Break score ties
    /// by symbol contents, independently of the hash seed and iteration order.
    #[allow(clippy::indexing_slicing, reason = "The table of lengths has a place for every byte.")]
    pub fn train(rows: &[impl AsRef<[u8]>]) -> Self {
        let mut counts = HashMap::<Symbol, usize>::new();
        let mut budget = SAMPLE;
        for row in rows {
            let bytes = row.as_ref();
            let sample = bytes.get(..budget).unwrap_or(bytes);
            for start in 0..sample.len() {
                for symbol in (1..=WIDTH).map_while(|len| sample.get(start..start + len)) {
                    *counts.entry(Symbol::new(symbol)).or_default() += 1;
                }
            }
            budget -= sample.len();
            if budget == 0 { break; }
        }
        let mut ranked: Vec<_> = counts.into_iter().filter(|(_, n)| *n > 1)
            .map(|(s, n)| ((2 * s.len as usize - 1) * (n - 1), s)).collect();
        ranked.sort_unstable_by(|a, b| b.cmp(a));
        let symbols: Vec<_> = ranked.into_iter().take(ESC as usize).map(|(_, s)| s).collect();
        let mut lengths = [0; 256];
        let mut codes = HashMap::new();
        for (code, &symbol) in symbols.iter().enumerate() {
            codes.insert(symbol, code as u8);
            lengths[symbol.bytes[0] as usize] |= 1 << (symbol.len - 1);
        }
        Self { symbols, codes, lengths }
    }

    #[allow(clippy::indexing_slicing, reason = "The table of lengths has a place for every byte.")]
    fn append(&self, mut bytes: &[u8], output: &mut Vec<u8>) {
        while let Some((&first, mut rest)) = bytes.split_first() {
            let mut lengths = self.lengths[first as usize];
            let mut code = ESC;
            while lengths != 0 {
                let n = 8 - lengths.leading_zeros() as usize;
                lengths ^= 1 << (n - 1);
                if let Some((symbol, after)) = bytes.split_at_checked(n)
                    && let Some(&id) = self.codes.get(&Symbol::new(symbol)) {
                    rest = after;
                    code = id;
                    break;
                }
            }
            stream::write(output, code, first);
            bytes = rest;
        }
    }

    pub fn compress(&self, bytes: &[u8]) -> Vec<u8> {
        let mut output = Vec::new();
        self.append(bytes, &mut output);
        output
    }

    fn visit(&self, mut encoded: &[u8], mut emit: impl FnMut(&[u8])) -> Option<()> {
        while !encoded.is_empty() {
            let (piece, rest) = stream::read(encoded, self.symbols.len())?;
            emit(match piece {
                Piece::Literal(bytes) => bytes,
                Piece::Symbol(slot) => self.symbols.get(slot)?.slice(),
            });
            encoded = rest;
        }
        Some(())
    }

    /// Reject a dangling escape or a code missing from this table.
    pub fn decompress(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        let mut output = Vec::new();
        self.visit(encoded, |bytes| output.extend_from_slice(bytes))?;
        Some(output)
    }

    fn compare(&self, encoded: &[u8], literal: &[u8], prefix: bool) -> Option<bool> {
        // A mismatch settles the value, but only a complete stream settles validity.
        let mut remaining = Some(literal);
        self.visit(encoded, |bytes| {
            remaining = remaining.and_then(|rest| stream::advance(rest, bytes, prefix));
        })?;
        Some(stream::finished(remaining))
    }
}

#[derive(Debug)]
pub struct FsstStringColumn {
    table: FsstSymbolTable,
    offsets: Vec<usize>,
    data: Vec<u8>,
}

impl FsstStringColumn {
    pub fn new(rows: &[impl AsRef<[u8]>]) -> Self {
        let table = FsstSymbolTable::train(rows);
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        let mut data = Vec::new();
        offsets.push(0);
        for row in rows {
            table.append(row.as_ref(), &mut data);
            offsets.push(data.len());
        }
        Self { table, offsets, data }
    }

    pub fn encoded_bytes(&self) -> usize { self.data.len() }

    fn encoded(&self, row: usize) -> Option<&[u8]> {
        stream::row(&self.data, &self.offsets, row)
    }

    pub fn decode(&self, row: usize) -> Option<Vec<u8>> {
        self.table.decompress(self.encoded(row)?)
    }

    pub fn retained_bound(&self) -> usize {
        self.data.capacity() + self.offsets.capacity() * size_of::<usize>() + 32768
    }

    /// None invalidates the entire speculative selection, including earlier bits.
    pub fn matches(&self, row: usize, literal: &[u8], prefix: bool) -> Option<bool> {
        self.table.compare(self.encoded(row)?, literal, prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn comparison_uses_the_local_dictionary_and_validates_the_whole_row() {
        let a = FsstSymbolTable::train(&["café☀"; 4]);
        let b = FsstSymbolTable::train(&["abcdefgh"; 4]);
        let word = "café☀".as_bytes();
        let code = a.compress(word);
        assert_eq!(code, b.compress(b"abcdefgh"));
        assert_eq!(a.compare(&code, "café".as_bytes(), true), Some(true));
        assert_eq!(b.compare(&code, "café".as_bytes(), true), Some(false));
        let escaped: Vec<_> = word.iter().flat_map(|&byte| [ESC, byte]).collect();
        assert_eq!(a.compare(&escaped, word, false), Some(true));
        for n in 0..=word.len() {
            assert_eq!(a.compare(&code, &word[..n], true), Some(true));
            assert_eq!(a.compare(&code, &word[..n], false), Some(n == word.len()));
        }
        let empty = FsstStringColumn::new(&[b""]);
        assert_eq!(empty.matches(0, b"", false), Some(true));
        assert_eq!(empty.matches(usize::MAX, b"", true), None);
        for bad in [vec![ESC, b'a', ESC], vec![ESC, b'a', 0]] {
            assert_eq!(empty.table.compare(&bad, b"a", true), None);
            assert_eq!(empty.table.compare(&bad, b"x", false), None);
        }
    }

    #[test]
    fn escaped_binary_and_invalid_streams() {
        let table = FsstSymbolTable::train(&[b""]);
        let bytes: Vec<_> = (0..=255).collect();
        let encoded = table.compress(&bytes);
        assert_eq!(encoded.len(), 512);
        assert_eq!(table.decompress(&encoded), Some(bytes));
        assert_eq!(table.decompress(&[ESC]), None);
        assert_eq!(table.decompress(&[0]), None);
    }

    #[test]
    fn repeated_symbols_are_compact_and_deterministic() {
        let rows = vec![b"abcdefgh".repeat(128); 64];
        let a = FsstStringColumn::new(&rows);
        let b = FsstStringColumn::new(&rows);
        assert_eq!(a.data, b.data);
        assert_eq!(a.encoded_bytes(), 64 * 128);
        for n in 0..=32 {
            assert!((0..rows.len()).all(|i| a.matches(i, &rows[0][..n], true) == Some(true)));
        }
    }

    #[test]
    fn raw_and_compressed_scans_agree_at_every_byte_boundary() {
        let mut rows = vec![vec![], vec![255], vec![255, 0, 255], "café🌍".as_bytes().to_vec()];
        let mut state = 17u32;
        for n in 0..160 {
            let mut row = if n % 2 == 0 { b"common-prefix".to_vec() } else { vec![] };
            for _ in 0..n % 51 {
                state = state.wrapping_mul(1664525).wrapping_add(1013904223);
                row.push((state >> 24) as u8);
            }
            rows.push(row);
        }
        let column = FsstStringColumn::new(&rows);
        assert_eq!(column.decode(rows.len()), None);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(column.decode(i).as_ref(), Some(row));
            for n in 0..=row.len() {
                let key = &row[..n];
                for (j, value) in rows.iter().enumerate() {
                    assert_eq!(column.matches(j, key, false), Some(value.as_slice() == key));
                    assert_eq!(column.matches(j, key, true), Some(value.starts_with(key)));
                }
            }
        }
    }
}
