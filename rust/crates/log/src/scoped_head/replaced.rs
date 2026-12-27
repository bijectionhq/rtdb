//! One head object, and what one write of head bytes replaces.
//!
//! A [`HeadObject`] is a key, the bytes at it and the tag that names those bytes, all from one read or from one write that
//! succeeded. `commit_head` takes a [`Replaced`] and conditions its write on exactly the object inside. Only this file forms
//! either, so no write can join the bytes it judged to the tag or the key of another object, and a seal cannot reach a head
//! whose mark was read from another object, or was never read.

#[path = "replaced_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced_step;

use bytes::Bytes;
use replaced_step::Over;
use bijection_object_store::{Condition, RegisterError, Tag};
use logkeeper_proto::Cause;
use bijection_object_store::put_if_exact;

use super::{HeadRecord, ScopedHeadRegisters, Unwritten, decode, malformed, ownership, restore, revision};

/// Only [`ScopedHeadRegisters::head_object`], [`ScopedHeadRegisters::published`] and
/// [`ScopedHeadRegisters::commit_head`] form one.
#[derive(Clone, PartialEq, Eq)]
pub(super) struct HeadObject {
    key: String,
    stored: Bytes,
    tag: Tag,
    /// The generation of the birth gate that `tag` names, while `stored` is the initial head inside it. A write finishes
    /// that birth before it replaces the head.
    gate: Option<u64>,
}

impl HeadObject {
    pub(super) fn key(&self) -> &str { &self.key }

    pub(super) fn bytes(&self) -> &Bytes { &self.stored }

    pub(super) fn tag(&self) -> &Tag { &self.tag }

    pub(super) fn into_tag(self) -> Tag { self.tag }

    /// Whether the birth of this head is still unfinished, so the slots beside it may be missing.
    pub(super) fn is_gated(&self) -> bool { self.gate.is_some() }
}

pub(super) struct Replaced<'a>(Over<&'a str, &'a HeadObject>);

impl<'a> Replaced<'a> {
    /// For a create-only write at `key`, which replaces no head.
    pub(super) fn nothing(key: &'a str) -> Self { Self(replaced_step::nothing(key)) }

    /// For a write that seals nothing: an annex or control edit, birth evidence, and the mark, the exposure or the
    /// cancellation of a private restore. `commit_head` refuses it if it changes the public tenure. A restore starts only
    /// over a head without a mark.
    pub(super) fn unsealed(object: &'a HeadObject) -> Self { Self(replaced_step::unsealed(object)) }

    fn object(&self) -> Option<&'a HeadObject> {
        replaced_step::object(self.0)
    }

    fn key(&self) -> &'a str {
        match self.0 {
            Over::Nothing(key) => key,
            Over::Unjudged(object) | Over::Judged(object) => &object.key,
        }
    }
}

/// Whether `next` keeps the tenure that `before` shows the public, or publishes the private restore inside it.
fn leaves_tenure(before: &[u8], next: &[u8]) -> Result<bool, RegisterError> {
    fn public(bytes: &[u8]) -> Result<(HeadRecord, (u64, u64), bool), RegisterError> {
        let (selected, private) = replaced_step::public_view(restore::select(bytes, true)).ok_or_else(malformed)?;
        let (head, epoch, last_seal) = replaced_step::header(decode(selected)).ok_or_else(malformed)?;
        Ok((head, replaced_step::tenure(epoch, last_seal.0), private))
    }
    let (held, at, was_private) = public(before)?;
    let (head, then, private) = public(next)?;
    let same = replaced_step::same_head(held.log_ref == head.log_ref, held.head == head.head);
    Ok(ownership::unsealed(at, then, same, was_private, private))
}

/// `next` with the revision after the one that `prior` has, or the first one.
pub(super) fn stamped(prior: Option<&Bytes>, next: Bytes) -> Result<Bytes, Unwritten> {
    let mut next = bytes::BytesMut::from(next);
    revision::stamp(prior.map(AsRef::as_ref), &mut next).map_err(|error| match error {
        revision::Failure::Short => Unwritten::from(malformed()),
        revision::Failure::Exhausted => Cause::Exhausted.into(),
    })?;
    Ok(next.freeze())
}

impl ScopedHeadRegisters {
    /// The head at `key`, if it is still the one that `expected` names, once its birth is finished.
    pub(super) async fn matching_head(&self, key: &str, expected: &Tag) -> Result<HeadObject, RegisterError> {
        let object = self.head_object(key).await?.ok_or(RegisterError::Lost)?;
        if object.tag != *expected { return Err(RegisterError::Lost); }
        self.published(object).await
    }

    /// The tagged head object at `key`. It writes nothing: under a birth gate it is the initial head with the gate's tag.
    pub(super) async fn head_object(&self, key: &str) -> Result<Option<HeadObject>, RegisterError> {
        let read = replaced_step::bind(key, self.load_head(key).await?.map(|read| ((read.head, read.gate), read.tag)));
        Ok(read.map(|(key, (stored, gate), tag)| HeadObject { key: key.to_owned(), stored, tag, gate }))
    }

    /// The same head once its birth is finished, so the slots beside it stand. `Lost` when another head replaced it.
    pub(super) async fn published(&self, object: HeadObject) -> Result<HeadObject, RegisterError> {
        let Some(generation) = object.gate else { return Ok(object) };
        let tag = self.publish_read_birth(&object.key, generation, &object.stored, &object.tag).await?;
        Ok(HeadObject { tag, gate: None, ..object })
    }

    /// The revision comes from the complete object named by the condition.
    /// The selected restore view can have a much older version and header.
    ///
    /// Every write over a head goes through here. A seal brings a `replaced` that was judged on this object, and no other
    /// write changes the public tenure. The answer is the object that the write installed.
    pub(super) async fn commit_head(&self, replaced: Replaced<'_>, bytes: Bytes) -> Result<HeadObject, Unwritten> {
        let key = replaced.key();
        let held = replaced.object();
        if let Over::Unjudged(object) = replaced.0 && !leaves_tenure(&object.stored, &bytes)? {
            return Err(malformed().into());
        }
        let stored = stamped(held.map(|object| &object.stored), bytes)?;
        let tag = match held {
            None => self.publish_birth_head(key, stored.clone()).await?,
            Some(object) => {
                let condition = Condition::Matches(self.published(object.clone()).await?.tag);
                put_if_exact(self.store.as_ref(), key, stored.clone(), condition).await?
            }
        };
        Ok(HeadObject { key: key.to_owned(), stored, tag, gate: None })
    }

    /// Leave for a seal to replace the head in `object`. The control and the quarantine are read here, from the bytes that the
    /// write names, so every wake, roll, takeover and park is compared, whoever sends it. Under a restore they are those of
    /// the parked base.
    ///
    /// `controlled` says that the seal consumes the Move or the Resume that this head selects.
    pub(super) fn release<'a>(
        &self, object: &'a HeadObject, controlled: bool, ending: bool, recovers: bool,
    ) -> Result<Replaced<'a>, Unwritten> {
        let (public, _) = restore::select(&object.stored, true).ok_or_else(malformed)?;
        let (judged, ..) = decode(public).ok_or_else(malformed)?;
        Self::passes(&judged.annex, controlled, ending, recovers)?;
        Ok(Replaced(Over::Judged(object)))
    }
}
