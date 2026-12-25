//! What an answer of the store says of an object, without the asking.
//!
//! A read that failed says nothing of the object: neither that it is gone nor that it is there. So an answer is the value,
//! the one refusal that its caller knows by name, or an error, and only the first two decide anything. An object that stands
//! under a name counts as the caller's own only where its size and its digest are those that the caller would store.
//! `verification/verus/unit_publication` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use crate::digest_step::digest_is;

/// `None` for the one refusal that `known` names. Every other error stays one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires answer matches Err(error) ==> call_requires(known, (&error,)),
    ensures
        answer matches Ok(value) ==> out == Ok::<Option<T>, E>(Some(value)),
        answer matches Err(error) ==> {
            ||| call_ensures(known, (&error,), true) && out == Ok::<Option<T>, E>(None)
            ||| call_ensures(known, (&error,), false) && out == Err::<Option<T>, E>(error)
        },
))]
pub(crate) fn unless<T, E>(answer: Result<T, E>, known: impl FnOnce(&E) -> bool) -> Result<Option<T>, E> {
    match answer {
        Ok(value) => Ok(Some(value)),
        Err(error) => if known(&error) { Ok(None) } else { Err(error) },
    }
}

/// What a fresh read found under a name: `None` where the provider answered that it has no such object.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
pub(crate) fn found<T>(read: rtdb_blob::error::Result<T>) -> rtdb_blob::error::Result<Option<T>> {
    unless(read, |error| matches!(error, rtdb_blob::error::Error::MissingObject(_)))
}

/// What stands under a name, against the content that a caller would store there.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Content {
    /// The same size and the same digest.
    Same,
    Other,
    /// Nothing shows the digest yet.
    Unread,
}

/// Compares what the provider lists of an object. It need not know a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Same) == (size == own_size && (listed matches Some(digest) && digest@ =~= own@)),
        (out is Unread) == (size == own_size && listed is None),
))]
pub(crate) fn compared(size: u64, listed: Option<&[u8; 32]>, own_size: u64, own: &[u8; 32]) -> Content {
    if size != own_size { return Content::Other; }
    match listed {
        Some(digest) => if digest_is(digest, own) { Content::Same } else { Content::Other },
        None => Content::Unread,
    }
}

/// Compares the bytes of a read. `same` says that the read saw the object that was listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Same) == (same && size == own_size && digest@ =~= own@),
        (out is Unread) == !same,
))]
pub(crate) fn read_back(same: bool, size: u64, digest: &[u8; 32], own_size: u64, own: &[u8; 32]) -> Content {
    if !same { return Content::Unread; }
    compared(size, Some(digest), own_size, own)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_blob::error::Error;
    use super::*;

    #[test]
    fn only_a_missing_object_reads_as_none() {
        assert_eq!(found(Ok(3)).unwrap(), Some(3));
        assert_eq!(found::<u8>(Err(Error::MissingObject("a".into()))).unwrap(), None);
        assert!(matches!(found::<u8>(Err(Error::ReadQueueFull)), Err(Error::ReadQueueFull)));
    }

    #[test]
    fn an_object_is_the_callers_only_with_its_size_and_its_digest() {
        let (own, other) = ([7; 32], [8; 32]);
        assert_eq!(compared(3, Some(&own), 3, &own), Content::Same);
        assert_eq!(compared(4, Some(&own), 3, &own), Content::Other);
        assert_eq!(compared(3, Some(&other), 3, &own), Content::Other);
        assert_eq!(compared(3, None, 3, &own), Content::Unread);
        assert_eq!(compared(4, None, 3, &own), Content::Other);
        assert_eq!(read_back(true, 3, &own, 3, &own), Content::Same);
        assert_eq!(read_back(true, 3, &other, 3, &own), Content::Other);
        assert_eq!(read_back(false, 3, &own, 3, &own), Content::Unread);
    }
}
