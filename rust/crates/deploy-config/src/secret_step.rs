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

/// Only the mapping length and the YAML variant matter before reading a reference.
/// Payloads stay with the caller so recognizing a plain string never copies its contents.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Node<S, N, T, M> {
    Null,
    Text(S),
    Boolean(bool),
    Number(N),
    Sequence,
    Tagged(T),
    Mapping(usize, M),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reference<T, M> {
    Plain,
    Tag(T),
    Entry(M),
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match node {
        Node::Null | Node::Text(_) => out == Reference::<T, M>::Plain,
        Node::Tagged(tag) => out == Reference::<T, M>::Tag(tag),
        Node::Mapping(count, entries) => if count == 1 { out == Reference::<T, M>::Entry(entries) }
            else { out == Reference::<T, M>::Invalid },
        Node::Boolean(_) | Node::Number(_) | Node::Sequence => out == Reference::<T, M>::Invalid,
    },
))]
pub(super) fn reference<S, N, T, M>(node: Node<S, N, T, M>) -> Reference<T, M> {
    match node {
        Node::Null | Node::Text(_) => Reference::Plain,
        Node::Tagged(tag) => Reference::Tag(tag),
        Node::Mapping(count, entries) => {
            if is_single(count) { Reference::Entry(entries) } else { Reference::Invalid }
        }
        Node::Boolean(_) | Node::Number(_) | Node::Sequence => Reference::Invalid,
    }
}

/// Inside a reference, a boolean or number can also spell a name.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Scalar<S, N> {
    Text(S),
    Boolean(bool),
    Number(N),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match node {
        Node::Text(s) => out == Some(Scalar::<S, N>::Text(s)),
        Node::Boolean(b) => out == Some(Scalar::<S, N>::Boolean(b)),
        Node::Number(n) => out == Some(Scalar::<S, N>::Number(n)),
        Node::Null | Node::Sequence | Node::Tagged(_) | Node::Mapping(_, _) => out is None,
    },
))]
pub(super) fn scalar<S, N, T, M>(node: Node<S, N, T, M>) -> Option<Scalar<S, N>> {
    match node {
        Node::Text(s) => Some(Scalar::Text(s)),
        Node::Boolean(b) => Some(Scalar::Boolean(b)),
        Node::Number(n) => Some(Scalar::Number(n)),
        Node::Null | Node::Sequence | Node::Tagged(_) | Node::Mapping(_, _) => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Root<M> {
    Empty,
    Sections(M),
    CheckTags,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Empty) <==> null,
        (out is CheckTags) <==> (!null && mapping is None),
        !null ==> match mapping {
            Some(entries) => out == Root::<M>::Sections(entries),
            None => out is CheckTags,
        },
))]
pub(super) fn engine_root<M>(null: bool, mapping: Option<M>) -> Root<M> {
    if null {
        return Root::Empty;
    }
    match mapping {
        Some(entries) => Root::Sections(entries),
        None => Root::CheckTags,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> name@ == "authn"@))]
pub(super) fn is_authn(name: &str) -> bool {
    name == "authn"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        (tag@ == "!SingleRootUser"@ && field@ == "password"@)
        || (tag@ == "!OpenIdConnect"@ && field@ == "clientSecret"@)
    ),
))]
pub(super) fn secret_field(tag: &str, field: &str) -> bool {
    (tag == "!SingleRootUser" && field == "password")
        || (tag == "!OpenIdConnect" && field == "clientSecret")
}

/// What a section of the engine mapping may hold. Only the provider section may hold secrets.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Section<'a> {
    Authn,
    Named(&'a str),
    /// Its key is no string.
    Unnamed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match name {
        Some(name) => if name@ == "authn"@ { Section::Authn } else { Section::Named(name) },
        None => Section::Unnamed,
    },
))]
pub(super) fn section(name: Option<&str>) -> Section<'_> {
    match name {
        Some(name) => if is_authn(name) { Section::Authn } else { Section::Named(name) },
        None => Section::Unnamed,
    }
}

/// What a field of a provider may hold.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Field<'a> {
    Secret,
    Named(&'a str),
    /// Its key is no string.
    Unnamed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match name {
        Some(name) => if (tag@ == "!SingleRootUser"@ && name@ == "password"@)
            || (tag@ == "!OpenIdConnect"@ && name@ == "clientSecret"@) { Field::Secret } else { Field::Named(name) },
        None => Field::Unnamed,
    },
))]
pub(super) fn field<'a>(tag: &str, name: Option<&'a str>) -> Field<'a> {
    match name {
        Some(name) => if secret_field(tag, name) { Field::Secret } else { Field::Named(name) },
        None => Field::Unnamed,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first {
        Some((Some(key), value)) => match keyed(key@) {
            Some(source) => Some((source, value)),
            None => None,
        },
        _ => None,
    },
))]
pub(super) fn from_entry<T>(first: Option<(Option<&[u8]>, T)>) -> Option<(Source, T)> {
    match first {
        Some((Some(key), value)) => match keyed_source(key) {
            Some(source) => Some((source, value)),
            None => None,
        },
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if source is Env { "!Env expects a variable name"@ } else { "!File expects a file path"@ },
))]
pub(super) fn tag_expectation(source: Source) -> &'static str {
    match source {
        Source::Env => "!Env expects a variable name",
        Source::File => "!File expects a file path",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if source is Env {
        "SecretRef env expects a variable name"@
    } else {
        "SecretRef file expects a file path"@
    },
))]
pub(super) fn key_expectation(source: Source) -> &'static str {
    match source {
        Source::Env => "SecretRef env expects a variable name",
        Source::File => "SecretRef file expects a file path",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tagged(tag@) is Some))]
pub(super) fn forbidden_tag(tag: &[u8]) -> bool {
    tagged_source(tag).is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match tagged(tag@) {
        Some(source) => Some((source, value)),
        None => None,
    },
))]
pub(super) fn from_tagged<T>(tag: &[u8], value: T) -> Option<(Source, T)> {
    match tagged_source(tag) {
        Some(source) => Some((source, value)),
        None => None,
    }
}

/// Trimming is only a validity check. Keep the original scalar and its source.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match scalar {
        Some((text, length)) => if length > 0 { Some((source, text)) } else { None },
        None => None,
    },
))]
pub(super) fn named<T>(source: Source, scalar: Option<(T, usize)>) -> Option<(Source, T)> {
    match scalar {
        Some((text, length)) if names_something(length) => Some((source, text)),
        _ => None,
    }
}
