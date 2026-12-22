//! What one write of head bytes replaces.
//!
//! `commit_head` takes a [`Replaced`] and conditions its write on exactly the object inside. Only this file forms one, so
//! a seal cannot reach a head whose mark was read from another object, or was never read.

use logkeeper::{RegisterError, Tag};
use logkeeper_contract::{Head, SealEnvelope};

use super::{HeadRecord, HeadView, RestoreTurn, ScopedHeadRegisters, malformed, ownership, quarantine_register_refusal, restore, visible};
use crate::head_annex::{ControlKind, HeadAnnex};

pub(super) struct Replaced<'a>(Option<(&'a [u8], &'a Tag)>);

impl<'a> Replaced<'a> {
    /// For a create-only write, which replaces no head.
    pub(super) fn nothing() -> Self { Self(None) }

    /// For a write that seals nothing: an annex or control edit, birth evidence, and a private restore's staging,
    /// exposure or cancellation. The segments it leaves open are compared in `commit_head`, and a restore starts only over
    /// a head without a mark.
    pub(super) fn unsealed(raw: &'a [u8], tag: &'a Tag) -> Self { Self(Some((raw, tag))) }

    pub(super) fn object(&self) -> Option<(&'a [u8], &'a Tag)> { self.0 }
}

impl ScopedHeadRegisters {
    /// Leave for `envelope` to install `next` over the head in `object`. The judged head is decoded here, from the bytes
    /// that the write names, so every wake, roll, takeover, park and private restore is compared, whoever sends it.
    ///
    /// `controlled` says that the seal consumes the Move or the Resume that this head selects. A head has one control
    /// slot, and an incident recorded against a Move or a Resume takes that slot for the marked Standing, so a head that
    /// still selects one carries no mark.
    pub(super) async fn release<'a>(
        &self, object: (&'a [u8], &'a Tag), envelope: &SealEnvelope, next: &HeadRecord, controlled: bool,
    ) -> Result<Replaced<'a>, RegisterError> {
        let (raw, tag) = object;
        let turn = RestoreTurn::from_seal(envelope)?;
        let (current, ..) = visible(raw, HeadView::Current(turn.as_ref()))?;
        if current.version != envelope.expected() { return Err(RegisterError::Lost); }
        // A private restore seals over its own working head, and the mark is on the public one.
        let judged = match restore::decode(raw) {
            Some(pending) => pending.base(&current.db).ok_or_else(malformed)?.0,
            None => current,
        };
        if controlled {
            let selected = HeadAnnex::decode(&judged.annex).ok_or_else(malformed)?.control_digest;
            if !selected.is_some_and(|control| matches!(control.kind, ControlKind::Move | ControlKind::Resume)) {
                return Err(malformed());
            }
            return Ok(Replaced(Some((raw, tag))));
        }
        let annex = self.require_unfenced_write(&judged).await?;
        // A resolution passes whatever the mark says, so it spends no read on it.
        let ending = matches!(&next.head, Head::End { .. });
        let recovers = envelope.recovery().is_some();
        let marked = !ending && !recovers && self.marked(&judged.db, annex).await?;
        if ownership::held_back(marked, ending, recovers) {
            return Err(quarantine_register_refusal());
        }
        Ok(Replaced(Some((raw, tag))))
    }
}
