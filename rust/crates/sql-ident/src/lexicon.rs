//! The keyword lookup over bytes: which entry of the keyword table a word spells.
//!
//! A word spells a table entry when it has the entry's length and each of its bytes, uppercased as ASCII, is the
//! entry's byte (`spells`). `position` scans the table and answers the first entry the word spells, or `None` when it
//! spells none; with the table's spellings distinct (a compile-time assertion in `lib.rs`), that entry is the only
//! one. The table is generated from the single source list by `lib.rs`'s `lexicon_table!`, so the lookup decides
//! exactly the generated table and no second copy of it. Verus area `sql_ident`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// ASCII uppercase of one byte.
pub open spec fn upper(byte: u8) -> u8 {
    if 97 <= byte && byte <= 122 { (byte - 32) as u8 } else { byte }
}

/// `word` spells `spelling`: the same length, and every byte of `word` uppercased is the byte of `spelling`.
pub open spec fn spells(word: Seq<u8>, spelling: Seq<u8>) -> bool {
    word.len() == spelling.len() && forall|k: int| 0 <= k < word.len() ==> upper(word[k]) == #[trigger] spelling[k]
}

/// The entry `at` is the first entry of `table` that `word` spells.
pub open spec fn first_spelled(table: Seq<&[u8]>, word: Seq<u8>, at: int) -> bool {
    0 <= at < table.len() && spells(word, table[at]@)
        && forall|j: int| 0 <= j < at ==> !spells(word, #[trigger] table[j]@)
}

/// No entry of `table` is spelled by `word`.
pub open spec fn spells_none(table: Seq<&[u8]>, word: Seq<u8>) -> bool {
    forall|j: int| 0 <= j < table.len() ==> !spells(word, #[trigger] table[j]@)
}

/// With distinct spellings, the first entry a word spells is the only one.
pub proof fn first_is_only(table: Seq<&[u8]>, word: Seq<u8>, at: int, other: int)
    requires
        first_spelled(table, word, at),
        0 <= other < table.len(),
        spells(word, table[other]@),
        forall|a: int, b: int| 0 <= a < table.len() && 0 <= b < table.len() && a != b ==> table[a]@ != table[b]@,
    ensures other == at,
{
    if other != at {
        assert(table[other]@ =~= table[at]@);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == upper(byte),
))]
fn upper_byte(byte: u8) -> u8 {
    if byte >= b'a' && byte <= b'z' { byte - 32 } else { byte }
}

/// Whether `word` spells `spelling`, ASCII case-insensitively for `word`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == spells(word@, spelling@),
))]
pub fn spells_keyword(word: &[u8], spelling: &[u8]) -> bool {
    if word.len() != spelling.len() {
        return false;
    }
    let mut k = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            k <= word@.len(),
            word@.len() == spelling@.len(),
            forall|j: int| 0 <= j < k ==> upper(word@[j]) == #[trigger] spelling@[j],
        decreases word@.len() - k,
    ))]
    while k < word.len() {
        if upper_byte(word[k]) != spelling[k] {
            return false;
        }
        k += 1;
    }
    true
}

/// The first entry of `table` that `word` spells, or `None` when it spells none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some(at) => first_spelled(table@, word@, at as int),
            None => spells_none(table@, word@),
        },
))]
pub fn position(table: &[&[u8]], word: &[u8]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= table@.len(),
            forall|j: int| 0 <= j < at ==> !spells(word@, #[trigger] table@[j]@),
        decreases table@.len() - at,
    ))]
    while at < table.len() {
        if spells_keyword(word, table[at]) {
            return Some(at);
        }
        at += 1;
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_word_spells_an_entry_case_insensitively() {
        let table: &[&[u8]] = &[b"SELECT", b"FROM", b"CURRENT_TIMESTAMP"];
        assert_eq!(position(table, b"select"), Some(0));
        assert_eq!(position(table, b"CuRrEnT_tImEsTaMp"), Some(2));
        assert_eq!(position(table, b"fro"), None);
        assert_eq!(position(table, b"s\xc3\xa9lect"), None);
        assert!(!spells_keyword(b"SELECT", b"select"));
    }
}
