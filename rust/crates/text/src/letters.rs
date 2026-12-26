//! Which characters are letters, and their lowercase, as Unicode 17.0.0 states them.
//!
//! These functions decide tokens, and tokens are stored. The standard library answers the same questions from the tables of
//! its own release, so its answers change with the compiler. These do not.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod letters_step;
mod tables;
use crate::text_step::in_ranges;

/// Whether `character` is alphabetic or numeric.
pub(crate) fn is_alphanumeric(character: char) -> bool {
    let code = u32::from(character);
    if letters_step::is_ascii(code) { letters_step::ascii_alphanumeric(code) } else { in_ranges(tables::ALPHANUMERIC, code) }
}

/// The lowercase mapping of one character, whatever stands around it.
pub(crate) fn lowercase(character: char) -> impl Iterator<Item = char> {
    let (first, second) = letters_step::lower_pair(character, tables::LOWERCASE);
    std::iter::once(first).chain(second)
}

/// The lowercase of a word. A capital sigma that ends a cased word becomes a final sigma, the one mapping of Unicode that
/// looks at the characters around it and holds in every language.
pub(crate) fn lowercase_word(word: &str, mut push: impl FnMut(char)) {
    for (at, character) in word.char_indices() {
        if letters_step::is_capital_sigma(u32::from(character)) {
            let (before, from) = word.split_at(at);
            push(letters_step::sigma(meets_cased(before.chars().rev()), meets_cased(from.chars().skip(1))));
        } else {
            lowercase(character).for_each(&mut push);
        }
    }
}

/// Whether the first character that case does not pass over is cased.
fn meets_cased(mut characters: impl Iterator<Item = char>) -> bool {
    characters.find(|character| !is_case_ignorable(*character)).is_some_and(is_cased)
}

fn is_cased(character: char) -> bool {
    let code = u32::from(character);
    if letters_step::is_ascii(code) { letters_step::ascii_letter(code) } else { in_ranges(tables::CASED, code) }
}

fn is_case_ignorable(character: char) -> bool {
    let code = u32::from(character);
    if letters_step::is_ascii(code) { letters_step::ascii_passed_over(code) } else { in_ranges(tables::CASE_IGNORABLE, code) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lookup_uses_the_mate_of_the_exact_character_or_keeps_the_input() {
        assert!(tables::LOWERCASE.windows(2).all(|pair| pair[0].0 < pair[1].0));
        let pairs = [('Ä', 'ä'), ('Ω', 'ω')];
        for (input, output) in [('Ä', 'ä'), ('Ω', 'ω'), ('Ö', 'Ö'), ('Z', 'z')] {
            assert_eq!(letters_step::lower_pair(input, &pairs), (output, None));
        }
        assert_eq!(letters_step::lower_pair('İ', &pairs), ('i', Some('\u{307}')));
    }

    #[test]
    fn unicode_ranges_are_disjoint_in_order_and_include_both_endpoints() {
        for ranges in [tables::ALPHANUMERIC, tables::CASED, tables::CASE_IGNORABLE] {
            assert!(ranges.windows(2).all(|pair| pair[0].1 < pair[1].0));
            for &(first, last) in ranges {
                assert!(first <= last);
                assert!(in_ranges(ranges, first) && in_ranges(ranges, last));
            }
        }
        assert!(!in_ranges(&[], 0));
        assert!(!in_ranges(&[(0, 1), (3, 5)], 2));
    }

    /// The first four have a lowercase mapping in Unicode 18, and the last is alphabetic there.
    const LATER: [char; 5] = ['\u{a7dd}', '\u{a7e2}', '\u{ab6c}', '\u{1df40}', '\u{558}'];

    /// FNV-1a over what is asked of every character. The number comes from the files of Unicode 17.0.0, and the tables of the
    /// standard library of Rust 1.94.1 give the same one. A change of it changes tokens that are stored: raise
    /// `ANALYZER_VERSION`, and add the old version to `KNOWN_ANALYZERS`.
    #[test]
    fn every_character_answers_as_in_unicode_17() {
        let mut hash = 0xcbf2_9ce4_8422_2325_u64;
        let mut feed = |byte: u8| hash = (hash ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
        for character in '\0'..=char::MAX {
            let lower: Vec<_> = lowercase(character).collect();
            let length = u8::try_from(lower.len()).unwrap();
            feed(u8::from(is_alphanumeric(character)) | u8::from(is_cased(character)) << 1
                | u8::from(is_case_ignorable(character)) << 2 | length << 3);
            for byte in lower.into_iter().flat_map(|lower| u32::from(lower).to_be_bytes()) { feed(byte); }
        }
        assert_eq!(hash, 0xa457_8a92_4c35_43ec);
    }

    #[test]
    fn a_character_of_a_later_unicode_is_no_letter_here() {
        // U+088F came with Unicode 17.
        assert!(is_alphanumeric('\u{88f}'));
        for later in LATER {
            assert!(!is_alphanumeric(later) && !is_cased(later));
            assert_eq!(lowercase(later).collect::<String>(), later.to_string());
        }
    }

    #[test]
    fn a_capital_sigma_is_final_only_at_the_end_of_a_cased_word() {
        for (word, expected) in [
            ("ΟΣ", "ος"), ("ΟΣΑ", "οσα"), ("Σ", "σ"), ("ΑΣ1Σ", "ας1σ"), ("Α\u{301}Σ", "α\u{301}ς"), ("ΑΣ\u{301}", "ας\u{301}"),
            ("ΑΣ\u{301}Α", "ασ\u{301}α"), ("1Σ", "1σ"), ("ΑΣ1", "ας1"), ("İΣ", "i\u{307}ς"), ("AbC", "abc"),
        ] {
            let mut lowered = String::new();
            lowercase_word(word, |character| lowered.push(character));
            assert_eq!(lowered, expected, "{word}");
        }
    }
}
