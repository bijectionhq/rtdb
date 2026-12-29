//! How a call that asked for a write ends without its answer.
//!
//! The outermost place of a service that takes writes answers `Result<_, WriteEnd>`. A plain [`Anomaly`] does not turn into
//! one, so each path that leaves the service says what is known: [`WriteEnd::before`] a write of this call, with the state
//! of its key, [`WriteEnd::behind`] a write that may stand, or [`WriteEnd::answered`] by whoever looked the key up. There
//! is no default. The effect on the wire comes from here alone.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Anomaly, Key, MayStand, OutcomeEffect};

/// The end of a write call that its caller hears in place of an answer.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[must_use]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub struct WriteEnd(Anomaly);

#[cfg(verus_keep_ghost)]
verus! {

impl WriteEnd {
    /// What the caller hears.
    pub closed spec fn told(self) -> Anomaly { self.0 }
}

impl vstd::std_specs::convert::FromSpecImpl<MayStand> for WriteEnd {
    open spec fn obeys_from_spec() -> bool { true }
    closed spec fn from_spec(failed: MayStand) -> Self { Self(failed.told()) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriteEnd {
    /// `refusal` before any write of this call. An earlier call under the same key may stand, so "not applied" is said only
    /// where the call has no key or somebody looked it up. A caller who may no longer ask is told the same.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        key is Uncompared ==> out.told().leaves_open(),
        !(key is Uncompared) ==> out.told() == refusal,
        refusal.leaves_open() ==> out.told().leaves_open(),
        out.told().kind == refusal.kind, out.told().code == refusal.code, out.told().message == refusal.message,
    ))]
    pub fn before(refusal: Anomaly, key: Key) -> Self { Self(refusal.with_key(key)) }

    /// `failed` once a write of this call may stand, whatever its kind says of its own attempt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.told().leaves_open(),
        out.told().kind == failed.kind, out.told().code == failed.code, out.told().message == failed.message,
    ))]
    pub fn behind(failed: Anomaly) -> Self { Self(MayStand::behind(failed).into_anomaly()) }

    /// The word of whoever looked the key up, or knows that no call can have used it. It marks its own doubt, and this adds
    /// none. Only the functions that have the key looked up may call it, and the shell rule
    /// `authz-receipt-birth` names their files: an unmarked refusal says that no call under the key was applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.told() == answer))]
    pub fn answered(answer: Anomaly) -> Self { Self(answer) }

    /// Whether the write can stand.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is MayHaveApplied <==> self.told().leaves_open()))]
    pub fn effect(&self) -> OutcomeEffect { self.0.effect() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.told()))]
    pub fn into_anomaly(self) -> Anomaly { self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl From<MayStand> for WriteEnd {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.told() == failed.told(), out.told().leaves_open()))]
    fn from(failed: MayStand) -> Self { Self(failed.into_anomaly()) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::error::{ForbiddenKind, Kind};

    #[test]
    fn both_exits_from_after_apply_preserve_the_marked_failure() {
        let failed = Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "The right is gone");
        let expected = failed.clone().with_prior_use_unknown();
        assert_eq!(Anomaly::from(MayStand::from(failed.clone())), expected);
        assert_eq!(WriteEnd::from(MayStand::from(failed)).into_anomaly(), expected);
    }

    /// (Unrun.)
    #[test]
    fn a_write_is_told_as_not_applied_only_after_somebody_looked_its_key_up() {
        let refused = || Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "The right is gone");
        assert_eq!(refused().effect(), OutcomeEffect::NotApplied);
        for (end, effect) in [
            (WriteEnd::before(refused(), Key::Uncompared), OutcomeEffect::MayHaveApplied),
            (WriteEnd::before(refused(), Key::Absent), OutcomeEffect::NotApplied),
            (WriteEnd::before(refused(), Key::Compared), OutcomeEffect::NotApplied),
            (WriteEnd::behind(refused()), OutcomeEffect::MayHaveApplied),
            (WriteEnd::answered(refused()), OutcomeEffect::NotApplied),
            (WriteEnd::answered(refused().with_prior_use_unknown()), OutcomeEffect::MayHaveApplied),
        ] {
            assert_eq!(end.effect(), effect);
            let told = end.into_anomaly();
            assert_eq!((told.effect(), told.code), (effect, refused().code));
        }
    }
}
