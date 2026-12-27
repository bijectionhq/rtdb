use std::iter::Peekable;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod utf8_step;

/// Decode `bytes` as Java does: each ill-formed group becomes one replacement character.
pub fn append_java_utf8(output: &mut String, bytes: impl Iterator<Item = u8>) {
    let mut bytes = bytes.peekable();
    while let Some(first) = bytes.next() { output.push(group(first, &mut bytes)); }
}

/// The character of the group that `first` begins. It takes from `rest` only the bytes that go on with the group.
fn group(first: u8, rest: &mut Peekable<impl Iterator<Item = u8>>) -> char {
    let width = utf8_step::width(first);
    let mut code = utf8_step::lead_bits(first, width);
    let mut consumed = 1;
    while utf8_step::lacks(consumed, width) {
        let Some(next) = rest.next_if(|next| utf8_step::continues(first, consumed, *next)) else { break };
        code = utf8_step::extended(code, next);
        consumed += 1;
    }
    utf8_step::whole(consumed, width, code).and_then(char::from_u32).unwrap_or('\u{fffd}')
}

#[cfg(test)]
mod tests {
    use super::append_java_utf8;

    #[test]
    fn java_utf8_replacement_groups_encoded_surrogates_and_truncated_prefixes() {
        for (bytes, text) in [
            (&b"plain"[..], "plain"), (&[0xed, 0xa0, 0x80][..], "\u{fffd}"), (&[0xe1, 0x80][..], "\u{fffd}"),
            (&[0xe1, 0x80, b'x'][..], "\u{fffd}x"), (&[0xe0, 0x80, 0x80][..], "\u{fffd}\u{fffd}\u{fffd}"),
            (&[0xf4, 0x90, 0x80, 0x80][..], "\u{fffd}\u{fffd}\u{fffd}\u{fffd}"),
            (&[0xf0, 0x9f, 0x98, 0x80][..], "\u{1f600}"),
        ] {
            let mut decoded = String::new();
            append_java_utf8(&mut decoded, bytes.iter().copied());
            assert_eq!(decoded, text);
        }
    }
}
