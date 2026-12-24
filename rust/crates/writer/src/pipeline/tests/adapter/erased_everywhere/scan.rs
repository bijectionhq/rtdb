//! A search for markers in stored bytes. It knows no format of RTDB: it only decompresses what looks compressed.
//!
//! A marker is found by any [`WINDOW`] of its bytes, so a stored form that cuts it into pieces of that length or longer
//! does not hide it. It is searched as it is, in hex, in base64, as a list of numbers, and by its SHA-256 digest.

use std::{collections::{BTreeSet, HashMap}, io::Read};

use sha2::{Digest, Sha256};

const WINDOW: usize = 8;
/// How many compressed layers are opened inside each other.
const LAYERS: usize = 4;
/// The most bytes that one compressed frame is opened to.
const OPENED: u64 = 64 << 20;
/// How much of a wrapped part is looked for at a time, and how many such pieces.
const PIECE: usize = 32;
const PIECES: usize = 4;
const ZSTD: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
const LZ4: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];
const BASE64: [&[u8; 64]; 2] = [
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/",
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_",
];

pub struct Needles {
    windows: HashMap<[u8; WINDOW], BTreeSet<String>>,
    /// The first window of each form that a marker can be written in.
    forms: HashMap<[u8; WINDOW], BTreeSet<String>>,
    /// Whether a window begins with these two bytes, so that long runs of other bytes are passed fast.
    starts: Vec<bool>,
}

impl Default for Needles {
    fn default() -> Self { Self { windows: HashMap::new(), forms: HashMap::new(), starts: vec![false; 1 << 16] } }
}

impl Needles {
    /// Searches for `marker` under `name`, and for its digest under `name` and "digest".
    pub fn text(&mut self, name: &str, marker: &[u8]) {
        self.raw(name, marker);
        self.digest(&format!("{name} digest"), Sha256::digest(marker).as_slice());
    }

    /// Searches for the bytes of a digest, whole or shortened.
    pub fn digest(&mut self, name: &str, digest: &[u8]) { self.raw(name, digest); }

    /// Searches for an eight-byte number in both byte orders, and as an ordered key writes it.
    pub fn number(&mut self, name: &str, bits: u64) {
        let sign = 1 << 63;
        for form in [bits.to_le_bytes(), bits.to_be_bytes(), (bits ^ sign).to_be_bytes()] { self.exact(name, &form); }
    }

    /// Searches for a list of four-byte numbers in both byte orders. Two that follow each other are found.
    pub fn numbers(&mut self, name: &str, values: &[f32]) {
        self.exact(name, &values.iter().flat_map(|value| value.to_le_bytes()).collect::<Vec<_>>());
        self.exact(name, &values.iter().flat_map(|value| value.to_be_bytes()).collect::<Vec<_>>());
    }

    fn raw(&mut self, name: &str, bytes: &[u8]) {
        self.exact(name, bytes);
        let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        self.exact(name, hex.as_bytes());
        self.exact(name, hex.to_uppercase().as_bytes());
        // CBOR writes a list of bytes as one number each, with a prefix from 24 on.
        self.exact(name, &bytes.iter().flat_map(|&byte| [0x18, byte].into_iter().skip(usize::from(byte < 24))).collect::<Vec<_>>());
        for alphabet in BASE64 {
            // The digits depend on where the marker begins in a group of three bytes.
            for start in 0..3 {
                let whole = &bytes[start..];
                let digits: Vec<u8> = whole.chunks_exact(3).flat_map(|group| {
                    let bits = u32::from_be_bytes([0, group[0], group[1], group[2]]);
                    [18, 12, 6, 0].map(|shift| alphabet[(bits >> shift) as usize & 63])
                }).collect();
                self.exact(name, &digits);
            }
        }
    }

    fn exact(&mut self, name: &str, bytes: &[u8]) {
        assert!(bytes.len() >= WINDOW, "{name} is too short to be told from chance");
        self.forms.entry(bytes[..WINDOW].try_into().unwrap()).or_default().insert(name.to_owned());
        for window in bytes.windows(WINDOW) {
            self.starts[start_of(window)] = true;
            self.windows.entry(window.try_into().unwrap()).or_default().insert(name.to_owned());
        }
    }

    /// The names of the markers that something finds which can only look for bytes, with the places that it names.
    pub fn found_by(&self, holding: impl Fn(&[u8]) -> Vec<String>) -> impl Iterator<Item = (String, Vec<String>)> {
        self.forms.iter().filter_map(move |(form, names)| {
            let places = holding(form);
            (!places.is_empty()).then(|| names.iter().map(|name| (name.clone(), places.clone())).collect::<Vec<_>>())
        }).flatten()
    }

    /// The names of the markers that `bytes` hold, in a compressed part of them too.
    pub fn found_in(&self, bytes: &[u8]) -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        self.search(bytes, LAYERS, &mut found);
        found
    }

    fn search(&self, bytes: &[u8], layers: usize, found: &mut BTreeSet<String>) {
        for window in bytes.windows(WINDOW) {
            if self.starts[start_of(window)] && let Some(names) = self.windows.get(window) { found.extend(names.iter().cloned()); }
        }
        if layers == 0 { return; }
        for list in listed(bytes) { self.search(&list, layers - 1, found); }
        for at in 0..bytes.len() {
            let opened = opened_at(bytes, at);
            if !opened.is_empty() { self.search(&opened, layers - 1, found); }
        }
    }

    /// The parts of `bytes` that hold a marker only once they are opened, a compressed frame or a list of numbers, each as some
    /// pieces of what is written, with the names of the markers in it. Something that can only look for bytes finds it by them.
    pub fn wrapped_in<'a>(&self, bytes: &'a [u8]) -> Vec<(BTreeSet<String>, &'a [u8])> {
        let frames = (0..bytes.len()).filter_map(|at| {
            let opened = opened_at(bytes, at);
            (!opened.is_empty()).then(|| (self.found_in(&opened), &bytes[at..]))
        });
        let lists = runs(bytes).map(|run| {
            let mut found = BTreeSet::new();
            for list in numbers(run) { self.search(&list, 0, &mut found); }
            (found, run)
        });
        frames.chain(lists).filter(|(names, _)| !names.is_empty())
            .flat_map(|(names, written)| written.chunks(PIECE).take(PIECES)
                .filter(|piece| piece.len() >= WINDOW).map(move |piece| (names.clone(), piece)).collect::<Vec<_>>())
            .collect()
    }
}

/// What the compressed frame that begins at `at` holds, or nothing. A frame that ends early or in error still gives what came
/// before.
fn opened_at(bytes: &[u8], at: usize) -> Vec<u8> {
    let mut opened = Vec::new();
    let written = &bytes[at..];
    if written.starts_with(&ZSTD) {
        if let Ok(decoder) = zstd::stream::read::Decoder::with_buffer(written) {
            let _ = decoder.single_frame().take(OPENED).read_to_end(&mut opened);
        }
    } else if written.starts_with(&LZ4) {
        let _ = lz4_flex::frame::FrameDecoder::new(written).take(OPENED).read_to_end(&mut opened);
    }
    opened
}

/// The runs of `text` that can be a list of [`WINDOW`] numbers or more.
fn runs(text: &[u8]) -> impl Iterator<Item = &[u8]> {
    text.split(|byte| !byte.is_ascii_digit() && *byte != b',').filter(|run| run.len() >= 2 * WINDOW - 1)
}

/// The bytes that `text` writes as lists of numbers, as JSON does with a list of bytes.
fn listed(text: &[u8]) -> Vec<Vec<u8>> { runs(text).flat_map(numbers).collect() }

fn numbers(run: &[u8]) -> Vec<Vec<u8>> {
    let mut lists = Vec::new();
    let mut list = Vec::new();
    for number in run.split(|byte| *byte == b',') {
        match std::str::from_utf8(number).ok().and_then(|number| number.parse::<u8>().ok()) {
            Some(byte) => list.push(byte),
            None => lists.push(std::mem::take(&mut list)),
        }
    }
    lists.push(list);
    lists.retain(|list| list.len() >= WINDOW);
    lists
}

fn start_of(window: &[u8]) -> usize { usize::from(u16::from_be_bytes([window[0], window[1]])) }

#[test]
fn a_marker_is_found_in_every_form_that_the_search_names() {
    let marker = b"q7w8e9r0t1y2u3i4o5p6a7s8d9f0g1h2";
    let mut needles = Needles::default();
    needles.text("marker", marker);
    needles.number("number", 0x3ff1_2345_6789_abcd);
    let holds = |bytes: &[u8], name: &str| needles.found_in(bytes).contains(name);
    let around = |bytes: &[u8]| [b"before".as_slice(), bytes, b"after"].concat();

    assert!(needles.found_in(b"a page that holds nothing of the marker").is_empty());
    assert!(holds(&around(&marker[5..13]), "marker"), "a piece");
    assert!(!holds(&around(&marker[6..13]), "marker"), "a shorter piece is not told from chance");
    let hex: String = marker.iter().map(|byte| format!("{byte:02x}")).collect();
    assert!(holds(&around(hex.as_bytes()), "marker"));
    // The base64 form of the first twelve bytes of the marker.
    assert!(holds(b"cTd3OGU5cjB0MXky", "marker"));
    assert!(holds(&around(&Sha256::digest(marker)[..16]), "marker digest"), "a shortened digest");
    assert!(holds(&around(&0x3ff1_2345_6789_abcd_u64.to_le_bytes()), "number"));

    let digest = Sha256::digest(marker);
    let numbers = digest.iter().map(u8::to_string).collect::<Vec<_>>().join(",");
    assert!(holds(format!("{{\"units\":[[1,2],[{numbers}]]}}").as_bytes(), "marker digest"), "a list in JSON");
    let numbers: Vec<u8> = digest.iter().flat_map(|&byte| if byte < 24 { vec![byte] } else { vec![0x18, byte] }).collect();
    assert!(holds(&around(&numbers), "marker digest"), "a list in CBOR");

    let packed = zstd::bulk::compress(&around(marker), 1).unwrap();
    assert!(holds(&around(&packed), "marker"));
    let mut twice = lz4_flex::frame::FrameEncoder::new(Vec::new());
    std::io::Write::write_all(&mut twice, &around(&packed)).unwrap();
    let twice = around(&twice.finish().unwrap());
    assert!(holds(&twice, "marker"), "a frame inside a frame");

    let wrapped = |bytes: &[u8]| needles.wrapped_in(bytes).into_iter()
        .filter(|(_, piece)| bytes.windows(piece.len()).any(|window| window == *piece))
        .flat_map(|(names, _)| names).collect::<BTreeSet<_>>();
    assert!(wrapped(&twice).contains("marker"), "a frame is named by its own bytes");
    assert!(wrapped(format!("[{}]", digest.iter().map(u8::to_string).collect::<Vec<_>>().join(",")).as_bytes()).contains("marker digest"));
    assert!(wrapped(&around(marker)).is_empty(), "a plain marker is found as it is");
}
