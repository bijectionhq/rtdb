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

/// Classification of an SQL keyword in the RTDB grammar.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum KeywordClass {
    /// Reserved SQL keyword (cannot be used as an unquoted column/table identifier without special context).
    Reserved,
    /// Unreserved keyword (recognized in keyword positions, usable as an identifier elsewhere).
    Unreserved,
    /// Built-in SQL type name keyword.
    TypeName,
    /// Built-in SQL keyword-syntax function name (`COALESCE`, `EXTRACT`, `POSITION`, `SUBSTRING`, `TRIM`, ...).
    FunctionName,
}

/// Static RTDB SQL keyword vocabulary.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Keyword {
    pub canonical: &'static str,
    pub class: KeywordClass,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Keyword {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> (self.class is Reserved),
    ))]
    pub const fn is_reserved(self) -> bool {
        match self.class {
            KeywordClass::Reserved => true,
            KeywordClass::Unreserved | KeywordClass::TypeName | KeywordClass::FunctionName => false,
        }
    }
}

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

/// Every two distinct entries of `table` have distinct byte spellings.
pub open spec fn distinct_spellings(table: Seq<&[u8]>) -> bool {
    forall|a: int, b: int| 0 <= a < table.len() && 0 <= b < table.len() && a != b ==> table[a]@ != table[b]@
}

/// With distinct spellings, the first entry a word spells is the only one.
pub proof fn first_is_only(table: Seq<&[u8]>, word: Seq<u8>, at: int, other: int)
    requires
        first_spelled(table, word, at),
        0 <= other < table.len(),
        spells(word, table[other]@),
        distinct_spellings(table),
    ensures other == at,
{
    if other != at {
        assert(table[other]@ =~= table[at]@);
    }
}

}

/// Whether two spellings are the same bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> a@ == b@,
))]
pub const fn same_spelling(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut k = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            k <= a@.len(),
            a@.len() == b@.len(),
            forall|j: int| 0 <= j < k ==> a@[j] == b@[j],
        decreases a@.len() - k,
    ))]
    while k < a.len() {
        if a[k] != b[k] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(a@[k as int] != b@[k as int]); }
            return false;
        }
        k += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

/// Whether every keyword is spelled once, so the first entry a word spells is the only one (`first_is_only`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> distinct_spellings(spellings@),
))]
pub const fn spellings_distinct(spellings: &[&[u8]]) -> bool {
    let mut a = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            a <= spellings@.len(),
            forall|i: int, j: int| 0 <= i < a && i < j < spellings@.len() ==> spellings@[i]@ != spellings@[j]@,
        decreases spellings@.len() - a,
    ))]
    while a < spellings.len() {
        let mut b = a + 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                a < b <= spellings@.len(),
                forall|i: int, j: int| 0 <= i < a && i < j < spellings@.len() ==> spellings@[i]@ != spellings@[j]@,
                forall|j: int| a < j < b ==> spellings@[a as int]@ != spellings@[j]@,
            decreases spellings@.len() - b,
        ))]
        while b < spellings.len() {
            if same_spelling(spellings[a], spellings[b]) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(0 <= a < spellings@.len() && 0 <= b < spellings@.len() && a != b && spellings@[a as int]@ == spellings@[b as int]@);
                }
                return false;
            }
            b += 1;
        }
        a += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < spellings@.len() && 0 <= j < spellings@.len() && i != j implies spellings@[i]@ != spellings@[j]@ by {
            if i < j {
                assert(spellings@[i]@ != spellings@[j]@);
            } else {
                assert(spellings@[j]@ != spellings@[i]@);
            }
        };
    }
    true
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

/// The keyword entry of `keywords` spelled by `word`, given parallel `spellings`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires keywords@.len() == spellings@.len(),
    ensures
        match out {
            Some(kw) => exists|at: int| first_spelled(spellings@, word@, at) && kw == keywords@[at],
            None => spells_none(spellings@, word@),
        },
))]
pub fn lookup_in(keywords: &[Keyword], spellings: &[&[u8]], word: &[u8]) -> Option<Keyword> {
    match position(spellings, word) {
        Some(at) => Some(keywords[at]),
        None => None,
    }
}

/// Whether `word` spells any entry of `spellings`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !spells_none(spellings@, word@),
))]
pub fn is_keyword_in(spellings: &[&[u8]], word: &[u8]) -> bool {
    match position(spellings, word) {
        Some(at) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(spells(word@, spellings@[at as int]@));
            }
            true
        }
        None => false,
    }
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
