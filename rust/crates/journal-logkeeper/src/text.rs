//! The text forms of stream IDs and geneses in RTDB's JSON files and records:
//! lowercase hexadecimal, so a stream ID is 32 digits and a genesis is two
//! digits per byte of its canonical encoding.

use journal_contract::{Genesis, StreamId};

pub fn stream_to_text(stream: StreamId) -> String {
    format!("{:032x}", stream.0)
}

pub fn stream_from_text(text: &str) -> Option<StreamId> {
    (text.len() == 32 && text.bytes().all(is_digit))
        .then(|| u128::from_str_radix(text, 16).ok().map(StreamId))
        .flatten()
}

pub fn genesis_to_text(genesis: &Genesis) -> String {
    genesis
        .bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub fn genesis_from_text(text: &str) -> Option<Genesis> {
    if text.is_empty() || text.len() % 2 != 0 || !text.bytes().all(is_digit) {
        return None;
    }
    let bytes = (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok())
        .collect::<Option<Vec<_>>>()?;
    Genesis::decode(&bytes)
}

fn is_digit(byte: u8) -> bool {
    byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_text_round_trips_and_refuses_anything_else() {
        let stream = StreamId(0xabc);
        assert_eq!(stream_to_text(stream), "00000000000000000000000000000abc");
        assert_eq!(stream_from_text(&stream_to_text(stream)), Some(stream));
        for bad in [
            "",
            "abc",
            "ABCDEFABCDEFABCDEFABCDEFABCDEFAB",
            "+0000000000000000000000000000abc",
        ] {
            assert_eq!(stream_from_text(bad), None, "{bad}");
        }
        for bad in ["", "0", "zz", "0A"] {
            assert_eq!(genesis_from_text(bad), None, "{bad}");
        }
    }
}
