//! Which spellings of a configuration value name a secret, and which bytes of a file are the secret.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a secret reference reads its value.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Source {
    Env,
    File,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `text` ends from `at` on with "env", whose first letter is given.
pub(crate) open spec fn spells_env(text: Seq<u8>, at: int, first: u8) -> bool {
    text.len() == at + 3 && text[at] == first && text[at + 1] == 110 && text[at + 2] == 118
}

/// `text` ends from `at` on with "file", whose first letter is given.
pub(crate) open spec fn spells_file(text: Seq<u8>, at: int, first: u8) -> bool {
    text.len() == at + 4 && text[at] == first && text[at + 1] == 105 && text[at + 2] == 108 && text[at + 3] == 101
}

/// The source that a key names: `env` or `file`.
pub(crate) open spec fn keyed(key: Seq<u8>) -> Option<Source> {
    if spells_env(key, 0, 101) { Some(Source::Env) } else if spells_file(key, 0, 102) { Some(Source::File) } else { None }
}

/// The source that a tag names: `!Env` or `!File`.
pub(crate) open spec fn tagged(tag: Seq<u8>) -> Option<Source> {
    if tag.len() == 0 || tag[0] != 33 { None }
    else if spells_env(tag, 1, 69) { Some(Source::Env) }
    else if spells_file(tag, 1, 70) { Some(Source::File) }
    else { None }
}

/// The length of `raw` without one line ending, `\n` or `\r\n`.
pub(crate) open spec fn without_ending(raw: Seq<u8>) -> int {
    if raw.len() == 0 || raw[raw.len() - 1] != 10 { raw.len() as int }
    else if raw.len() >= 2 && raw[raw.len() - 2] == 13 { raw.len() - 2 }
    else { raw.len() - 1 }
}

}

/// Whether a reference names anything, given the length of what it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > 0))]
pub(crate) fn names_something(length: usize) -> bool {
    length != 0
}

/// Whether a mapping can be a reference: one that holds a single entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> entries == 1))]
pub(crate) fn is_single(entries: usize) -> bool {
    entries == 1
}

/// The source that the key of a reference names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == keyed(key@)))]
pub(crate) fn keyed_source(key: &[u8]) -> Option<Source> {
    if key.len() == 3 && key[0] == 101 && key[1] == 110 && key[2] == 118 {
        Some(Source::Env)
    } else if key.len() == 4 && key[0] == 102 && key[1] == 105 && key[2] == 108 && key[3] == 101 {
        Some(Source::File)
    } else {
        None
    }
}

/// The source that a tag names, as it is written: with its exclamation mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tagged(tag@)))]
pub(crate) fn tagged_source(tag: &[u8]) -> Option<Source> {
    if tag.len() == 4 && tag[0] == 33 && tag[1] == 69 && tag[2] == 110 && tag[3] == 118 {
        Some(Source::Env)
    } else if tag.len() == 5 && tag[0] == 33 && tag[1] == 70 && tag[2] == 105 && tag[3] == 108 && tag[4] == 101 {
        Some(Source::File)
    } else {
        None
    }
}

/// How many bytes of a file are the secret: all but one line ending.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == without_ending(raw@),
        out <= raw@.len(),
        forall|at: int| out <= at < raw@.len() ==> #[trigger] raw@[at] == 10 || raw@[at] == 13,
))]
pub(crate) fn secret_length(raw: &[u8]) -> usize {
    let length = raw.len();
    if length == 0 || raw[length - 1] != 10 {
        length
    } else if length >= 2 && raw[length - 2] == 13 {
        length - 2
    } else {
        length - 1
    }
}
