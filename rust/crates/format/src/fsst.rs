//! In-memory FSST-style byte columns. Only the encoder constructs streams,
//! so every row has a canonical representation under its own table.
use std::collections::HashMap;

const ESC: u8 = 255;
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
        symbol.bytes[..bytes.len()].copy_from_slice(bytes);
        symbol
    }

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
    pub fn train(rows: &[impl AsRef<[u8]>]) -> Self {
        let mut counts = HashMap::<Symbol, usize>::new();
        let mut budget = SAMPLE;
        for row in rows {
            let bytes = row.as_ref();
            let sample = &bytes[..bytes.len().min(budget)];
            for start in 0..sample.len() {
                for len in 1..=WIDTH.min(sample.len() - start) {
                    *counts.entry(Symbol::new(&sample[start..start + len])).or_default() += 1;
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

    fn append(&self, mut bytes: &[u8], output: &mut Vec<u8>) {
        while let Some(&first) = bytes.first() {
            let mut lengths = self.lengths[first as usize];
            let mut width = 1;
            let mut code = ESC;
            while lengths != 0 {
                let n = 8 - lengths.leading_zeros() as usize;
                lengths ^= 1 << (n - 1);
                if n <= bytes.len() && let Some(&id) = self.codes.get(&Symbol::new(&bytes[..n])) {
                    width = n;
                    code = id;
                    break;
                }
            }
            output.push(code);
            if code == ESC { output.push(first); }
            bytes = &bytes[width..];
        }
    }

    pub fn compress(&self, bytes: &[u8]) -> Vec<u8> {
        let mut output = Vec::new();
        self.append(bytes, &mut output);
        output
    }

    /// Reject a dangling escape or a code missing from this table.
    pub fn decompress(&self, encoded: &[u8]) -> Option<Vec<u8>> {
        let mut output = Vec::new();
        let mut stream = encoded.iter();
        while let Some(&code) = stream.next() {
            if code == ESC {
                output.push(*stream.next()?);
            } else {
                output.extend_from_slice(self.symbols.get(code as usize)?.slice());
            }
        }
        Some(output)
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

    pub fn decode(&self, row: usize) -> Option<Vec<u8>> {
        let start = *self.offsets.get(row)?;
        self.table.decompress(&self.data[start..*self.offsets.get(row + 1)?])
    }

    pub fn retained_bound(&self) -> usize {
        self.data.capacity() + self.offsets.capacity() * size_of::<usize>() + 32768
    }

    pub fn equal(&self, literal: &[u8]) -> impl Iterator<Item = usize> + '_ {
        let matches = self.prepare(literal, false);
        (0..self.offsets.len() - 1).filter(move |&i| matches(i))
    }

    pub fn prefix(&self, literal: &[u8]) -> impl Iterator<Item = usize> + '_ {
        let matches = self.prepare(literal, true);
        (0..self.offsets.len() - 1).filter(move |&i| matches(i))
    }

    /// The returned predicate accepts physical row offsets in this column.
    pub fn prepare<'a>(&'a self, literal: &[u8], prefix: bool) -> impl Fn(usize) -> bool + use<'a> {
        let encoded = self.table.compress(literal);
        // Longest-match encoding can first diverge only at a token spanning
        // the end of the literal. Compile those alternatives once per scan.
        let mut crossings = Vec::new();
        let (mut raw, mut pos) = (0, 0);
        while prefix && pos < encoded.len() {
            let suffix = &literal[raw..];
            if suffix.len() < WIDTH {
                let mut allowed = [false; 256];
                for (id, symbol) in self.table.symbols.iter().enumerate() {
                    let bytes = symbol.slice();
                    allowed[id] = bytes.len() > suffix.len() && bytes.starts_with(suffix);
                }
                crossings.push((pos, allowed));
            }
            if encoded[pos] == ESC {
                pos += 2;
                raw += 1;
            } else {
                raw += self.table.symbols[encoded[pos] as usize].len as usize;
                pos += 1;
            }
        }
        move |i| {
            let Some(&start) = self.offsets.get(i) else { return false };
            let Some(&end) = self.offsets.get(i + 1) else { return false };
            let row = &self.data[start..end];
            if !prefix { return row == encoded.as_slice(); }
            row.starts_with(&encoded) || crossings.iter().any(|(at, allowed)| {
                row.get(*at).is_some_and(|&code| allowed[code as usize]) && row[..*at] == encoded[..*at]
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
            assert_eq!(a.prefix(&rows[0][..n]).count(), rows.len());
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
                assert!(column.equal(key).eq((0..rows.len()).filter(|&j| rows[j].as_slice() == key)));
                assert!(column.prefix(key).eq((0..rows.len()).filter(|&j| rows[j].starts_with(key))));
            }
        }
    }
}
