//! A typed refusal and the knowledge of earlier attempts that travels with it.

#![allow(unexpected_cfgs)]

use super::{Code, Diagnostics, Key, Kind, OutcomeEffect};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use super::Carried;
#[cfg(verus_keep_ghost)]
use super::same_kind::{a_clone_is_of_one_kind, one_kind};
use serde_json::Value;
use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::btree_map_insert_ensures};

pub type Result<T> = std::result::Result<T, Anomaly>;

/// The kind determines the fate of a send. The public detail identifies the refusal within that kind.
/// The producer name and message are diagnostic.
/// The kind supplies the default effect and retry action. A keyed refusal can also attest that prior use is unknown.
/// `code` is the declared code it was raised from, whose kind is `kind` (a route or overload code carries the route's
/// payload or the dimension in it). A decoded anomaly holds the canonical [`Code::public_code`].
/// The declared Busy code can travel as a diagnostic without becoming a local `Code`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(into = "Carried", try_from = "Carried"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct Anomaly {
    pub kind: Kind,
    pub code: Code,
    pub message: Option<String>,
    pub context: BTreeMap<String, Value>,
    pub diagnostics: Diagnostics,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Anomaly {
    /// It says what `code` says: the code, its kind, and nothing that a caller would have to resolve. The words of the
    /// message are for people, and nothing is claimed of them.
    pub open spec fn raised_by(self, code: Code) -> bool {
        &&& self.refuses_with(code)
        &&& self.context@ == Map::<String, Value>::empty()
    }

    /// As [`Self::raised_by`], whatever its context holds.
    pub open spec fn refuses_with(self, code: Code) -> bool {
        &&& self.code == code
        &&& one_kind(code.kind, self.kind)
        &&& self.waits_for_nothing()
        &&& self.without_doubt()
    }

    /// It names no time after which to try again.
    pub closed spec fn waits_for_nothing(self) -> bool { self.diagnostics.retry_after is None }

    /// Somebody doubts an earlier use of the key.
    pub closed spec fn is_doubted(self) -> bool { self.diagnostics.prior_use_unknown }

    pub closed spec fn marked_unknown(self) -> Self {
        Self { diagnostics: Diagnostics { prior_use_unknown: true, ..self.diagnostics }, ..self }
    }

    /// Its reader has to take the attempt, or an earlier one under the key, for one that may have applied.
    pub closed spec fn leaves_open(self) -> bool { self.diagnostics.prior_use_unknown || self.kind.may_have_applied() }

    /// Nobody doubts an earlier use of the key, and no other producer named the refusal.
    pub closed spec fn without_doubt(self) -> bool {
        !self.diagnostics.prior_use_unknown && self.diagnostics.busy_code is None
    }
}

}

/// A text, borrowed or owned: what a refusal says, or a name. Only strings have it, so no conversion with a decision of its
/// own runs between a caller and the text it gives.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Wording {
    fn worded(self) -> String;
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for String {
    fn worded(self) -> String { self }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for &String {
    fn worded(self) -> String { self.clone() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for &str {
    fn worded(self) -> String { self.to_owned() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    /// One typed construction point binding an owner-declared `Code` (and its fixed `Kind`) to a message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(code), out.message is Some))]
    pub fn from_code(code: Code, message: impl Wording) -> Self {
        let kind = code.kind.clone();
        #[cfg(verus_keep_ghost)]
        proof! { a_clone_is_of_one_kind(code.kind, kind); }
        let diagnostics = Diagnostics::default();
        #[cfg(verus_keep_ghost)]
        proof! { diagnostics.blank_fields(); }
        Self { kind, code, message: Some(message.worded()), context: BTreeMap::new(), diagnostics }
    }

    /// Adds what is known under `key`, leaving even an existing entry alone when nothing is known.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.diagnostics == self.diagnostics,
        known is None ==> out == self,
        known matches Some(value) ==> exists|name: String, previous: Option<Value>| name@ == key@
            && #[trigger] btree_map_insert_ensures(&self.context, &out.context, name, value, previous),
    ))]
    pub(super) fn with_known(mut self, key: &str, known: Option<Value>) -> Self {
        if let Some(value) = known {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = self.context; }
            let name = key.to_owned();
            let previous = self.context.insert(name, value);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(btree_map_insert_ensures(&before, &self.context, name, value, previous));
            }
        }
        self
    }

    /// A fact beside the message. It changes nothing of what is refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind == self.kind, out.code == self.code, out.message == self.message,
        out.diagnostics == self.diagnostics, out.leaves_open() == self.leaves_open(),
        out.waits_for_nothing() == self.waits_for_nothing(), out.without_doubt() == self.without_doubt(),
    ))]
    pub fn with_context(mut self, key: impl Wording, value: Value) -> Self {
        self.context.insert(key.worded(), value);
        self
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_doubted()))]
    pub fn prior_use_unknown(&self) -> bool {
        self.diagnostics.prior_use_unknown()
    }

    /// Preserves the refusal's reason and marks the outcome of the key indeterminate.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.marked_unknown(),
        out.is_doubted(), out.leaves_open(), out.kind == self.kind, out.code == self.code, out.message == self.message,
        out.context == self.context, out.waits_for_nothing() == self.waits_for_nothing(),
    ))]
    pub fn with_prior_use_unknown(mut self) -> Self {
        self.diagnostics.mark_prior_use_unknown();
        self
    }

    /// This refusal as the end of a request whose key stands at `key`: marked exactly where nobody compared it. It takes no
    /// mark away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        key is Uncompared ==> out.is_doubted() && out.leaves_open(),
        !(key is Uncompared) ==> out == self,
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn with_key(self, key: Key) -> Self {
        key.left(self, Self::with_prior_use_unknown)
    }

    /// This refusal in the place of `refusal`, which the writer answered: whoever hears it learns as much of the key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        refusal.is_doubted() ==> out.is_doubted(),
        !refusal.is_doubted() ==> out == self,
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn in_place_of(self, refusal: &Self) -> Self {
        self.with_key(Key::after(refusal.prior_use_unknown()))
    }

    /// The end of a write that was sent to one place after another: this end, and then `later`. The caller hears the reason of
    /// the later one. What an earlier place may have done is not taken back by what a later one says, so the write is told as
    /// not applied only where both ends say so. Every loop that sends one write on joins its ends here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.leaves_open() <==> self.leaves_open() || later.leaves_open(),
        !self.leaves_open() ==> out == later,
        out.kind == later.kind, out.code == later.code, out.message == later.message, out.context == later.context,
    ))]
    pub fn then(self, later: Self) -> Self {
        match self.effect() {
            OutcomeEffect::MayHaveApplied => later.with_prior_use_unknown(),
            OutcomeEffect::NotApplied => later,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is MayHaveApplied <==> self.leaves_open()))]
    pub fn effect(&self) -> OutcomeEffect {
        self.kind.effect_under(self.prior_use_unknown())
    }
}
