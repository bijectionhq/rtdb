/// Decode `bytes` as Java does: each ill-formed group becomes one replacement character.
pub fn append_java_utf8(output: &mut String,bytes: impl Iterator<Item = u8>) {
    let mut bytes = bytes.peekable();
    while let Some(first) = bytes.next() {
        let width = match first { 0..=0x7f => 1,0xc2..=0xdf => 2,0xe0..=0xef => 3,0xf0..=0xf4 => 4,_ => 0 };
        if width == 0 { output.push('\u{fffd}');continue; }
        let mut consumed = 1;
        let mut code = if width == 1 { u32::from(first) } else { u32::from(first & (0x7f >> width)) };
        while consumed < width {
            let continues = |next: &u8| (0x80..=0xbf).contains(next)
                && !(consumed == 1 && ((first == 0xe0 && *next < 0xa0) || (first == 0xf0 && *next < 0x90) || (first == 0xf4 && *next > 0x8f)));
            let Some(next) = bytes.next_if(continues) else { break; };
            code = (code << 6) | u32::from(next & 0x3f);consumed += 1;
        }
        output.push(if consumed == width { char::from_u32(code).unwrap_or('\u{fffd}') } else { '\u{fffd}' });
    }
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
