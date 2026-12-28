//! The name and envelope of a wrapped pool key, and whose key a generation has.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn begins(bytes: Seq<u8>, format: Seq<u8>) -> bool {
    &&& format.len() <= bytes.len()
    &&& forall|i: int| 0 <= i < format.len() ==> #[trigger] bytes[i] == format[i]
}

/// Whether `wrapped` is an envelope of `format`: the format, and at least one byte after it.
pub open spec fn enveloped(wrapped: Seq<u8>, format: Seq<u8>) -> bool {
    begins(wrapped, format) && format.len() < wrapped.len()
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> begins(bytes@, format@),
))]
pub(super) fn has_format(bytes: &[u8], format: &[u8]) -> bool {
    if bytes.len() < format.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= format@.len(),
            format@.len() <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == format@[k],
        decreases format@.len() - i,
    ))]
    while i < format.len() {
        if bytes[i] != format[i] { return false; }
        i += 1;
    }
    true
}

/// Where the wrapped key begins in its envelope. An envelope without one is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> enveloped(wrapped@, format@),
        out matches Some(start) ==> start == format@.len(),
))]
pub(super) fn key_start(wrapped: &[u8], format: &[u8]) -> Option<usize> {
    if has_format(wrapped, format) && format.len() < wrapped.len() { Some(format.len()) } else { None }
}

/// Pass the KMS exactly the nonempty suffix of a correctly tagged envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> enveloped(wrapped@, format@),
        out matches Some(bytes) ==> bytes@ == wrapped@.skip(format@.len() as int) && bytes@.len() > 0,
))]
pub(super) fn ciphertext<'a>(wrapped: &'a [u8], format: &[u8]) -> Option<&'a [u8]> {
    let Some(start) = key_start(wrapped, format) else { return None; };
    let (_, bytes) = wrapped.split_at(start);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= wrapped@.skip(start as int)); }
    Some(bytes)
}

/// The access policy and the key home use the same purpose, cell and pool order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == purpose@ + "/v1/"@ + cell@ + "/"@ + pool@,
))]
pub(super) fn pool_directory(purpose: &str, cell: &str, pool: &str) -> String {
    let mut directory = String::new();
    directory.push_str(purpose);
    #[cfg(verus_keep_ghost)]
    proof! { assert(directory@ =~= purpose@); }
    directory.push_str("/v1/");
    directory.push_str(cell);
    directory.push_str("/");
    directory.push_str(pool);
    directory
}

/// Keep every digit of the generation below the directory named by the grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == directory@ + "/"@ + digits@,
))]
pub(super) fn generation_path(directory: &str, digits: &str) -> String {
    let mut path = String::new();
    path.push_str(directory);
    #[cfg(verus_keep_ghost)]
    proof! { assert(path@ =~= directory@); }
    path.push_str("/");
    path.push_str(digits);
    path
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ROOT: &[u8; 5] = b"keys/";

/// Bind the purpose to the entire object name, including the storage domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == purpose@ + ROOT@ + domain@ + seq![b'/'] + path@,
))]
pub(super) fn wrapping_context(purpose: &[u8], domain: &[u8], path: &[u8]) -> Vec<u8> {
    let mut binding = Vec::new();
    binding.extend_from_slice(purpose);
    binding.extend_from_slice(ROOT);
    binding.extend_from_slice(domain);
    binding.push(b'/');
    binding.extend_from_slice(path);
    #[cfg(verus_keep_ghost)]
    proof! { assert(binding@ =~= purpose@ + ROOT@ + domain@ + seq![b'/'] + path@); }
    binding
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == format@ + ciphertext@,
))]
pub(super) fn envelope(format: &[u8], ciphertext: &[u8]) -> Vec<u8> {
    let mut wrapped = Vec::new();
    wrapped.extend_from_slice(format);
    wrapped.extend_from_slice(ciphertext);
    #[cfg(verus_keep_ghost)]
    proof! { assert(wrapped@ =~= format@ + ciphertext@); }
    wrapped
}

/// A read of an existing generation cannot authorize a draw.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Lookup<T, E> {
    Open(T),
    Missing,
    Failed(E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Missing <==> read == Ok(None),
        read matches Ok(Some(stored)) ==> out == Lookup::Open(stored),
        read matches Err(error) ==> out == Lookup::Failed(error),
))]
pub(super) fn lookup<T, E>(read: Result<Option<T>, E>) -> Lookup<T, E> {
    match read {
        Ok(Some(stored)) => Lookup::Open(stored),
        Ok(None) => Lookup::Missing,
        Err(error) => Lookup::Failed(error),
    }
}

/// The primary's answer, retaining the exact stored envelope when live.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Slot<T> {
    Live(T),
    Retired,
    Absent,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Prepare<T> {
    Open(T),
    Punctured,
    Draw,
}

/// Only an absence before the create permits a draw.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Draw <==> held is Absent,
        out is Punctured <==> held is Retired,
        held matches Slot::Live(stored) ==> out == Prepare::Open(stored),
))]
pub(super) fn prepare<T>(held: Slot<T>) -> Prepare<T> {
    match held {
        Slot::Live(stored) => Prepare::Open(stored),
        Slot::Retired => Prepare::Punctured,
        Slot::Absent => Prepare::Draw,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resolution<K, T> {
    Drawn(K),
    Open(T),
    Punctured,
    Missing,
}

/// A lost create can only open the primary's winner or fail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Drawn <==> won,
        won ==> out == Resolution::Drawn(drawn),
        out is Punctured <==> !won && held is Retired,
        out is Missing <==> !won && held is Absent,
        held matches Slot::Live(stored) ==> (!won ==> out == Resolution::Open(stored)),
))]
pub(super) fn resolve<K, T>(won: bool, drawn: K, held: Slot<T>) -> Resolution<K, T> {
    if won { return Resolution::Drawn(drawn); }
    match held {
        Slot::Live(stored) => Resolution::Open(stored),
        Slot::Retired => Resolution::Punctured,
        Slot::Absent => Resolution::Missing,
    }
}

#[cfg(test)]
#[test]
fn wrapping_binds_the_full_path_and_opening_strips_only_the_format() {
    let path = b"session-state/v1/cell/pool/42";
    let binding = wrapping_context(b"purpose\0", b"domain", path);
    assert_eq!(binding.as_slice(), b"purpose\0keys/domain/session-state/v1/cell/pool/42");
    let wrapped = envelope(b"RSS1", b"\0payload");
    assert_eq!(ciphertext(&wrapped, b"RSS1"), Some(b"\0payload".as_slice()));
    assert_eq!(ciphertext(&wrapped, b"RDS1"), None);
    assert_eq!(ciphertext(b"RSS1", b"RSS1"), None);
    assert_eq!(ciphertext(b"RSS", b"RSS1"), None);
}

#[cfg(test)]
#[test]
fn only_a_successful_empty_generation_read_is_missing() {
    assert!(matches!(lookup::<_, u8>(Ok(Some(7))), Lookup::Open(7)));
    assert!(matches!(lookup::<u8, u8>(Ok(None)), Lookup::Missing));
    assert!(matches!(lookup::<u8, _>(Err(9)), Lookup::Failed(9)));
}

#[cfg(test)]
#[test]
fn only_initial_absence_draws_and_only_a_winning_create_keeps_the_draw() {
    assert!(matches!(prepare(Slot::Live(7)), Prepare::Open(7)));
    assert!(matches!(prepare(Slot::<u8>::Retired), Prepare::Punctured));
    assert!(matches!(prepare(Slot::<u8>::Absent), Prepare::Draw));
    assert!(matches!(resolve(true, 3, Slot::Live(7)), Resolution::Drawn(3)));
    assert!(matches!(resolve(false, 3, Slot::Live(7)), Resolution::Open(7)));
    assert!(matches!(resolve(false, 3, Slot::<u8>::Retired), Resolution::Punctured));
    assert!(matches!(resolve(false, 3, Slot::<u8>::Absent), Resolution::Missing));
}
