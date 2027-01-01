//! The tag of one register's write, which stays with the register's key.

use std::sync::Arc;

use rtdb_value::error::{Anomaly, Result};

use super::RegisterKey;

/// One write of one register: the register's key, and the tag that the provider gave this write.
///
/// A read or a write of the key forms one, and the store takes it in place of a key and a tag. So a tag of one register
/// cannot replace, delete or re-read another. The one other way to form it is [`Tag::told_by_peer`].
///
/// ```compile_fail,E0451
/// let tag = rtdb_store::register::Tag { key: "rtdb/a".into(), object: rtdb_blob::Tag("1".into()) };
/// ```
///
/// ```compile_fail,E0308
/// # async fn over(store: rtdb_store::register::RegisterStore, bare: rtdb_blob::Tag) {
/// store.cas(rtdb_store::register::Expected::held(&bare), "next").await.unwrap();
/// # }
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag {
    key: Arc<str>,
    object: rtdb_blob::Tag,
}

impl Tag {
    /// The write under `key` that the provider answered as `object`. For the reads and writes of the store alone.
    pub(super) fn answered(key: &str, object: rtdb_blob::Tag) -> Self { Self { key: key.into(), object } }

    /// The provider answered a conditional read or replacement of this same key.
    pub(super) fn answered_again(&self, object: rtdb_blob::Tag) -> Self {
        Self { key: Arc::clone(&self.key), object }
    }

    /// The tag of a write under `key` that another process read, as [`Self::wire`] gave it there.
    ///
    /// Membership gossip needs it: the reader of a peer's copy polls the register, and may write over it, without a read of
    /// its own. The peer is trusted for no more than that. A tag that no write of `key` has makes the poll read the record
    /// again, and makes the write a conflict.
    pub fn told_by_peer(key: &RegisterKey, wire: String) -> Self { Self::answered(key.as_str(), rtdb_blob::Tag(wire)) }

    /// The provider's tag, for a peer that reads the same key.
    pub fn wire(&self) -> &str { &self.object.0 }

    pub fn key(&self) -> &str { &self.key }

    pub(super) fn object(&self) -> &rtdb_blob::Tag { &self.object }

    /// This tag, where it is of the register `key`. For a caller that has the key from names and the tag from another place.
    pub fn at(&self, key: &(impl AsRef<str> + ?Sized)) -> Result<&Self> {
        if super::key_step::same_bytes(self.key.as_bytes(), key.as_ref().as_bytes()) { return Ok(self); }
        Err(Anomaly::from_code(crate::errors::KEY, format!("A tag of {} is not one of {}", self.key, key.as_ref())))
    }
}

/// What a conditional write expects: a key that holds nothing, or one that still holds a write that was read.
#[derive(Clone, Copy, Debug)]
pub struct Expected<'a>(Standing<'a>);

#[derive(Clone, Copy, Debug)]
pub(super) enum Standing<'a> {
    Absent(&'a str),
    Held(&'a Tag),
}

impl<'a> Expected<'a> {
    /// The write of `tag`, under the key of `tag`.
    pub fn held(tag: &'a Tag) -> Self { Self(Standing::Held(tag)) }

    /// What was read under `key`: nothing, or the write of `read`. A tag of another key is refused, and nothing is written.
    pub fn at(key: &'a (impl AsRef<str> + ?Sized), read: Option<&'a Tag>) -> Result<Self> {
        Ok(Self(match read {
            None => Standing::Absent(key.as_ref()),
            Some(tag) => Standing::Held(tag.at(key)?),
        }))
    }

    pub(super) fn standing(self) -> Standing<'a> { self.0 }

    pub(super) fn key(self) -> &'a str {
        match self.0 {
            Standing::Absent(key) => key,
            Standing::Held(tag) => tag.key(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn another_answer_reuses_only_the_register_name() {
        let held = Tag::answered("rtdb/a", rtdb_blob::Tag("before".into()));
        let next = held.answered_again(rtdb_blob::Tag("after".into()));
        assert!(Arc::ptr_eq(&held.key, &next.key));
        assert_ne!(held, next);
        assert_eq!(held.wire(), "before");
        drop(held);
        assert_eq!(next.at("rtdb/a").unwrap().wire(), "after");
        assert!(next.at("rtdb/b").is_err());
    }

    #[test]
    fn a_tag_is_refused_for_another_key() {
        let tag = Tag::answered("rtdb/a", rtdb_blob::Tag("1".into()));
        assert_eq!(tag.at("rtdb/a").unwrap(), &tag);
        assert_eq!(Expected::at("rtdb/a", Some(&tag)).unwrap().key(), "rtdb/a");
        assert_eq!(Expected::at("rtdb/b", None).unwrap().key(), "rtdb/b");
        for refused in [tag.at("rtdb/b").err(), Expected::at("rtdb/b", Some(&tag)).err()] {
            assert_eq!(refused.unwrap().code, crate::errors::KEY);
        }
        assert_ne!(tag, Tag::answered("rtdb/b", rtdb_blob::Tag("1".into())), "the same provider tag under two keys is two writes");
    }
}
