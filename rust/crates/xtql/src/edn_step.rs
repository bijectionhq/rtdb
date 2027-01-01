//! Which EDN form a character opens, where a token ends, and which digits an escape, a character and a number may have.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most digits of an exact number. The time to read one grows with the square of its digits.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_DIGITS: usize = 1024;

/// A form between brackets.
pub(super) enum Collection {
    List,
    Vector,
    Map,
}

/// A form that its first character names and that nests no other.
pub(super) enum Literal {
    Text,
    Keyword,
    Character,
}

/// What the first character of a form says of the rest.
pub(super) enum Form {
    Collection(Collection),
    Literal(Literal),
    /// The character after `#` decides.
    Dispatch,
    Quote,
    Metadata,
    /// A closing bracket that nothing opened.
    Closing,
    /// A number, a name, or a word such as `nil`.
    Token,
}

/// A form after `#` that is no EDN value.
pub(super) enum Unread {
    Evaluation,
    Conditional,
    Regex,
    Object,
}

/// What the character after `#` says of the form.
pub(super) enum Dispatch {
    NamespacedMap,
    Set,
    Function,
    Symbolic,
    Metadata,
    Unread(Unread),
    Tagged,
}

/// How a character literal writes its number.
pub(super) enum CharDigits {
    Unicode,
    Octal,
    Neither,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The characters that end a token and start or end a form.
pub(crate) open spec fn is_reader_macro(ch: char) -> bool {
    ch == '(' || ch == ')' || ch == '[' || ch == ']' || ch == '{' || ch == '}' || ch == '"' || ch == ';' || ch == '^'
        || ch == '\\' || ch == '#'
}

/// A comma stands between forms as white space does.
pub(crate) open spec fn is_separator(ch: char, whitespace: bool) -> bool { whitespace || ch == ',' }

/// The number `value` with one more digit behind it.
pub(crate) open spec fn with_digit(value: int, hexadecimal: bool, digit: int) -> int {
    if hexadecimal { value * 16 + digit } else { value * 8 + digit }
}

/// The power of ten behind the digits of a decimal whose last `zeroes` digits were cut off.
pub(crate) open spec fn power_of(scale: int, zeroes: int) -> int { zeroes - scale }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Form::Collection(Collection::List) <==> ch == '(',
    out == Form::Collection(Collection::Vector) <==> ch == '[',
    out == Form::Collection(Collection::Map) <==> ch == '{',
    out == Form::Literal(Literal::Text) <==> ch == '"',
    out == Form::Literal(Literal::Keyword) <==> ch == ':',
    out == Form::Literal(Literal::Character) <==> ch == '\\',
    out is Dispatch <==> ch == '#',
    out is Quote <==> ch == '\'',
    out is Metadata <==> ch == '^',
    out is Closing <==> ch == ')' || ch == ']' || ch == '}',
))]
pub(super) fn form_kind(ch: char) -> Form {
    if ch == '(' {
        Form::Collection(Collection::List)
    } else if ch == '[' {
        Form::Collection(Collection::Vector)
    } else if ch == '{' {
        Form::Collection(Collection::Map)
    } else if ch == '"' {
        Form::Literal(Literal::Text)
    } else if ch == ':' {
        Form::Literal(Literal::Keyword)
    } else if ch == '\\' {
        Form::Literal(Literal::Character)
    } else if ch == '#' {
        Form::Dispatch
    } else if ch == '\'' {
        Form::Quote
    } else if ch == '^' {
        Form::Metadata
    } else if ch == ')' || ch == ']' || ch == '}' {
        Form::Closing
    } else {
        Form::Token
    }
}

/// `next` is the character after `#`. Any that has no meaning of its own starts a tag, and so does the end of the source,
/// where the tag is then found empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NamespacedMap <==> next == Some(':'),
    out is Set <==> next == Some('{'),
    out is Function <==> next == Some('('),
    out is Symbolic <==> next == Some('#'),
    out is Metadata <==> next == Some('^'),
    out == Dispatch::Unread(Unread::Evaluation) <==> next == Some('='),
    out == Dispatch::Unread(Unread::Conditional) <==> next == Some('?'),
    out == Dispatch::Unread(Unread::Regex) <==> next == Some('"'),
    out == Dispatch::Unread(Unread::Object) <==> next == Some('<'),
))]
pub(super) fn dispatch(next: Option<char>) -> Dispatch {
    let ch = match next {
        Some(ch) => ch,
        None => return Dispatch::Tagged,
    };
    if ch == ':' {
        Dispatch::NamespacedMap
    } else if ch == '{' {
        Dispatch::Set
    } else if ch == '(' {
        Dispatch::Function
    } else if ch == '#' {
        Dispatch::Symbolic
    } else if ch == '^' {
        Dispatch::Metadata
    } else if ch == '=' {
        Dispatch::Unread(Unread::Evaluation)
    } else if ch == '?' {
        Dispatch::Unread(Unread::Conditional)
    } else if ch == '"' {
        Dispatch::Unread(Unread::Regex)
    } else if ch == '<' {
        Dispatch::Unread(Unread::Object)
    } else {
        Dispatch::Tagged
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_reader_macro(ch)))]
fn reader_macro(ch: char) -> bool {
    ch == '(' || ch == ')' || ch == '[' || ch == ']' || ch == '{' || ch == '}' || ch == '"' || ch == ';' || ch == '^'
        || ch == '\\' || ch == '#'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_separator(ch, whitespace)))]
pub(super) fn separates(ch: char, whitespace: bool) -> bool {
    whitespace || ch == ','
}

/// Whether a token goes on over `ch`. Only a token that `takes_hash` holds a `#`, and an octal escape does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !is_separator(ch, whitespace) && (is_reader_macro(ch) ==> takes_hash && ch == '#'),
))]
pub(super) fn continues_token(ch: char, whitespace: bool, takes_hash: bool) -> bool {
    !separates(ch, whitespace) && (!reader_macro(ch) || (takes_hash && ch == '#'))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ch == '\n' || ch == '\r'))]
pub(super) fn ends_comment(ch: char) -> bool {
    ch == '\n' || ch == '\r'
}

/// The value of a full-width letter from A to F, in either case, by its code point.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    0xff21 <= code <= 0xff26 ==> out == Some((code - 0xff21 + 10) as u32),
    0xff41 <= code <= 0xff46 ==> out == Some((code - 0xff41 + 10) as u32),
    out is Some <==> 0xff21 <= code <= 0xff26 || 0xff41 <= code <= 0xff46,
))]
pub(super) fn full_width_letter(code: u32) -> Option<u32> {
    if 0xff21 <= code && code <= 0xff26 {
        Some(code - 0xff21 + 10)
    } else if 0xff41 <= code && code <= 0xff46 {
        Some(code - 0xff41 + 10)
    } else {
        None
    }
}

/// `value` with one more digit behind it, unless 32 bits do not hold that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sum) ==> sum == with_digit(value as int, hexadecimal, digit as int),
    out is None <==> with_digit(value as int, hexadecimal, digit as int) > u32::MAX,
))]
pub(super) fn shifted(value: u32, hexadecimal: bool, digit: u32) -> Option<u32> {
    let sum: u64 = if hexadecimal { value as u64 * 16 + digit as u64 } else { value as u64 * 8 + digit as u64 };
    if sum <= u32::MAX as u64 { Some(sum as u32) } else { None }
}

/// The character that a backslash and one letter write in a string.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ch == 'n' ==> out == Some('\n'),
    ch == 'r' ==> out == Some('\r'),
    ch == 't' ==> out == Some('\t'),
    ch == 'b' ==> out == Some('\u{8}'),
    ch == 'f' ==> out == Some('\u{c}'),
    ch == '"' || ch == '\\' ==> out == Some(ch),
    out is Some <==> ch == 'n' || ch == 'r' || ch == 't' || ch == 'b' || ch == 'f' || ch == '"' || ch == '\\',
))]
pub(super) fn letter_escape(ch: char) -> Option<char> {
    if ch == 'n' {
        Some('\n')
    } else if ch == 'r' {
        Some('\r')
    } else if ch == 't' {
        Some('\t')
    } else if ch == 'b' {
        Some('\u{8}')
    } else if ch == 'f' {
        Some('\u{c}')
    } else if ch == '"' || ch == '\\' {
        Some(ch)
    } else {
        None
    }
}

/// A character literal names a code unit by `u` and four digits, or an octal number by `o` and at most three.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unicode <==> first == 'u' && digits == 4,
    out is Octal <==> first == 'o' && digits <= 3,
))]
pub(super) fn char_digits(first: char, digits: usize) -> CharDigits {
    if first == 'u' && digits == 4 {
        CharDigits::Unicode
    } else if first == 'o' && digits <= 3 {
        CharDigits::Octal
    } else {
        CharDigits::Neither
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digits <= MAX_DIGITS))]
pub(super) fn digits_fit(digits: usize) -> bool {
    digits <= MAX_DIGITS
}

/// Whether an operand of a ratio is wider than 64 bits with a sign. An integral ratio is then a big integer, however small.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> numerator_bits > 63 || denominator_bits > 63))]
pub(super) fn ratio_is_wide(numerator_bits: u64, denominator_bits: u64) -> bool {
    numerator_bits > 63 || denominator_bits > 63
}

/// Whether the text before an `r` can be a radix: one or two decimal digits, the first of them not zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= len <= 2 && !leading_zero && decimal))]
pub(super) fn radix_text(len: usize, leading_zero: bool, decimal: bool) -> bool {
    1 <= len && len <= 2 && !leading_zero && decimal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 2 <= radix <= 36))]
pub(super) fn radix_allowed(radix: u32) -> bool {
    2 <= radix && radix <= 36
}

/// The work spent after `units` more, unless that is above the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> spent + units > limit,
    out matches Some(total) ==> total == spent + units && total <= limit,
))]
pub(super) fn work_after(spent: usize, units: usize, limit: usize) -> Option<usize> {
    if spent > limit || units > limit - spent { None } else { Some(spent + units) }
}

/// Where the digits of a number start and end without the zeroes on both sides. Zero itself has none.
#[allow(clippy::indexing_slicing, reason = "The loop guards bound the indexes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (forall|i: int| 0 <= i < digits@.len() ==> #[trigger] digits@[i] == 48),
    out matches Some((start, end)) ==> start < end && end <= digits@.len()
        && digits@[start as int] != 48 && digits@[end - 1] != 48
        && (forall|i: int| 0 <= i < start ==> #[trigger] digits@[i] == 48)
        && (forall|i: int| end <= i < digits@.len() ==> #[trigger] digits@[i] == 48),
))]
pub(super) fn significant(digits: &[u8]) -> Option<(usize, usize)> {
    let mut start = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= digits@.len(),
            forall|i: int| 0 <= i < start ==> #[trigger] digits@[i] == 48,
        decreases digits@.len() - start,
    ))]
    while start < digits.len() && digits[start] == 48 {
        start += 1;
    }
    if start == digits.len() {
        return None;
    }
    let mut end = digits.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start < end <= digits@.len(),
            digits@[start as int] != 48,
            forall|i: int| end <= i < digits@.len() ==> #[trigger] digits@[i] == 48,
        decreases end,
    ))]
    while digits[end - 1] == 48 {
        end -= 1;
    }
    Some((start, end))
}

/// The power of ten behind the digits that `significant` keeps, for a decimal of this scale. It never saturates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == power_of(scale as int, zeroes as int)))]
pub(super) fn decimal_power(scale: i32, zeroes: usize) -> i128 {
    zeroes as i128 - scale as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !empty && !doubled,
))]
pub(crate) fn explicit_keyword(empty: bool, doubled: bool) -> bool {
    !empty && !doubled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !empty && valid,
))]
pub(crate) fn valid_digits(empty: bool, valid: bool) -> bool {
    !empty && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> numerator && denominator,
))]
pub(crate) fn ratio_syntax(numerator: bool, denominator: bool) -> bool {
    numerator && denominator
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if comment { Some(false) } else if discard { Some(true) } else { None }),
))]
pub(crate) fn skip_form(comment: bool, discard: bool) -> Option<bool> {
    if comment { Some(false) } else if discard { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if newline { Some('\n') } else if space { Some(' ') } else if tab { Some('\t') } else if carriage { Some('\r') } else if backspace { Some('\u{8}') } else if feed { Some('\u{c}') } else { None }),
))]
pub(crate) fn character_name(newline: bool, space: bool, tab: bool, carriage: bool, backspace: bool, feed: bool) -> Option<char> {
    if newline { Some('\n') }
    else if space { Some(' ') }
    else if tab { Some('\t') }
    else if carriage { Some('\r') }
    else if backspace { Some('\u{8}') }
    else if feed { Some('\u{c}') }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if yes { Some(true) } else if no { Some(false) } else { None }),
))]
pub(crate) fn boolean_word(yes: bool, no: bool) -> Option<bool> {
    if yes { Some(true) } else if no { Some(false) } else { None }
}

pub(super) enum ReadKind {
    Prefix(Prefix),
    Collection(Collection),
    Literal(Literal),
    Closing,
    Token,
}

pub(super) enum Prefix {
    Dispatch,
    Quote,
    Metadata,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match kind {
        Form::Collection(value) => out == ReadKind::Collection(value),
        Form::Literal(value) => out == ReadKind::Literal(value),
        Form::Closing => out == ReadKind::Closing,
        Form::Token => out == ReadKind::Token,
        Form::Dispatch => out == ReadKind::Prefix(Prefix::Dispatch),
        Form::Quote => out == ReadKind::Prefix(Prefix::Quote),
        Form::Metadata => out == ReadKind::Prefix(Prefix::Metadata),
    },
))]
pub(super) fn read_kind(kind: Form) -> ReadKind {
    match kind {
        Form::Collection(value) => ReadKind::Collection(value),
        Form::Literal(value) => ReadKind::Literal(value),
        Form::Closing => ReadKind::Closing,
        Form::Token => ReadKind::Token,
        Form::Dispatch => ReadKind::Prefix(Prefix::Dispatch),
        Form::Quote => ReadKind::Prefix(Prefix::Quote),
        Form::Metadata => ReadKind::Prefix(Prefix::Metadata),
    }
}

pub(super) enum HashKind {
    HashForm(HashForm),
    NamespacedMap,
    Set,
    Unread(Unread),
}

pub(super) enum HashForm {
    Function,
    Symbolic,
    Metadata,
    Tagged,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match kind {
        Dispatch::NamespacedMap => out == HashKind::NamespacedMap,
        Dispatch::Set => out == HashKind::Set,
        Dispatch::Unread(value) => out == HashKind::Unread(value),
        Dispatch::Function => out == HashKind::HashForm(HashForm::Function),
        Dispatch::Symbolic => out == HashKind::HashForm(HashForm::Symbolic),
        Dispatch::Metadata => out == HashKind::HashForm(HashForm::Metadata),
        Dispatch::Tagged => out == HashKind::HashForm(HashForm::Tagged),
    },
))]
pub(super) fn hash_kind(kind: Dispatch) -> HashKind {
    match kind {
        Dispatch::NamespacedMap => HashKind::NamespacedMap,
        Dispatch::Set => HashKind::Set,
        Dispatch::Unread(value) => HashKind::Unread(value),
        Dispatch::Function => HashKind::HashForm(HashForm::Function),
        Dispatch::Symbolic => HashKind::HashForm(HashForm::Symbolic),
        Dispatch::Metadata => HashKind::HashForm(HashForm::Metadata),
        Dispatch::Tagged => HashKind::HashForm(HashForm::Tagged),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_hash_goes_on_a_token_and_ends_an_octal_escape() {
        assert!(continues_token('#', false, true) && !continues_token('#', false, false));
        assert!(!continues_token('(', false, true) && !continues_token(',', false, true) && !continues_token(' ', true, true));
        assert!(continues_token('a', false, false));
    }

    #[test]
    fn a_number_that_32_bits_do_not_hold_is_none() {
        assert_eq!(shifted(0x0fff_ffff, true, 15), Some(u32::MAX));
        assert_eq!(shifted(0x1000_0000, true, 0), None);
        assert_eq!(shifted(0o37, false, 7), Some(0o377));
    }

    #[test]
    fn full_width_letters_have_the_values_of_the_narrow_ones() {
        for (narrow, (upper, lower)) in ('a'..='f').zip(('Ａ'..='Ｆ').zip('ａ'..='ｆ')) {
            assert_eq!(full_width_letter(u32::from(upper)), narrow.to_digit(16));
            assert_eq!(full_width_letter(u32::from(lower)), narrow.to_digit(16));
        }
        for outside in ['ａ' as u32 - 1, 'ｆ' as u32 + 1, 'Ａ' as u32 - 1, 'Ｆ' as u32 + 1, 'a' as u32] {
            assert_eq!(full_width_letter(outside), None);
        }
    }

    #[test]
    fn work_may_reach_its_limit_and_not_pass_it() {
        assert_eq!(work_after(7, 3, 10), Some(10));
        assert_eq!(work_after(7, 4, 10), None);
        assert_eq!(work_after(usize::MAX, 1, usize::MAX), None);
    }

    #[test]
    fn zeroes_on_both_sides_are_not_significant() {
        assert_eq!(significant(b"0010200"), Some((2, 5)));
        assert_eq!(significant(b"7"), Some((0, 1)));
        assert_eq!(significant(b"000"), None);
        assert_eq!(significant(b""), None);
    }

    #[test]
    fn a_power_at_the_least_scale_does_not_saturate() {
        assert_eq!(decimal_power(i32::MIN, 1), 2_147_483_649);
        assert_eq!(decimal_power(2, 2), 0);
    }
}
