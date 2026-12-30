//! One ordered decision across native outcomes and their two durable owners.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub type Outcome = Ordered<Vec<usize>, rtdb_value::error::Anomaly>;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename = "Outcome"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Ordered<G, E> {
    Then,
    Otherwise { failed: G },
    Refused { error: E },
}

pub enum Adapter<A, R = A> {
    Applied(A),
    Refused(R),
}

/// Only an original decision can enter either durable owner. The replay
/// indication, a failed reservation guard and a transient adapter answer are
/// each sufficient evidence that the object is already a caller reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out == (!replayed && guard.is_none() && !transient),
))]
pub(crate) fn request_only<G>(replayed: bool, guard: &Option<G>, transient: bool) -> bool {
    replayed || guard.is_some() || transient
}

#[cfg(verus_keep_ghost)]
verus! {
impl<G, E> Ordered<G, E> {
    pub open spec fn agrees<A, R>(self, adapter: Adapter<A, R>) -> bool {
        (self is Then && adapter is Applied) || (self is Refused && adapter is Refused)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<G, E> Ordered<G, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match *self {
            Ordered::Then => out is Then,
            Ordered::Otherwise { failed } => out matches Ordered::Otherwise { failed: x } && *x == failed,
            Ordered::Refused { error } => out matches Ordered::Refused { error: x } && *x == error,
        },
    ))]
    pub fn as_ref(&self) -> Ordered<&G, &E> {
        match self {
            Self::Then => Ordered::Then,
            Self::Otherwise { failed } => Ordered::Otherwise { failed },
            Self::Refused { error } => Ordered::Refused { error },
        }
    }

    /// Only the active branch invokes its codec. An error there stops
    /// conversion without changing the branch to a different decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            self matches Ordered::Otherwise { failed } ==> call_requires(guards, (failed,)),
            self matches Ordered::Refused { error } ==> call_requires(refusal, (error,)),
        ensures match self {
            Ordered::Then => out == Ok(Ordered::Then),
            Ordered::Otherwise { failed } => match out {
                Ok(Ordered::Otherwise { failed: x }) => call_ensures(guards, (failed,), Ok(x)),
                Err(e) => call_ensures(guards, (failed,), Err(e)),
                _ => false,
            },
            Ordered::Refused { error } => match out {
                Ok(Ordered::Refused { error: x }) => call_ensures(refusal, (error,), Ok(x)),
                Err(e) => call_ensures(refusal, (error,), Err(e)),
                _ => false,
            },
        },
    ))]
    pub fn try_map<T, U, X, F: FnOnce(G) -> Result<T, X>, H: FnOnce(E) -> Result<U, X>>(
        self, guards: F, refusal: H,
    ) -> Result<Ordered<T, U>, X> {
        Ok(match self {
            Self::Then => Ordered::Then,
            Self::Otherwise { failed } => Ordered::Otherwise { failed: guards(failed)? },
            Self::Refused { error } => Ordered::Refused { error: refusal(error)? },
        })
    }

    /// An applied adapter result belongs only to a successful native
    /// outcome. A refused one must be checked against the exact error.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.agrees(adapter),
        out matches Some(Adapter::Applied(a)) ==> adapter == Adapter::Applied(a),
        out matches Some(Adapter::Refused((e, r))) ==> adapter == Adapter::Refused(r) &&
            *self == (Ordered::<G, E>::Refused { error: *e }),
    ))]
    pub fn paired<A, R>(&self, adapter: Adapter<A, R>) -> Option<Adapter<A, (&E, R)>> {
        match (self, adapter) {
            (Self::Then, Adapter::Applied(value)) => Some(Adapter::Applied(value)),
            (Self::Refused { error }, Adapter::Refused(cause)) => Some(Adapter::Refused((error, cause))),
            _ => None,
        }
    }
}

#[cfg(test)]
#[test]
fn ordered_outcomes_keep_their_receipt_representation() {
    assert_eq!(serde_json::to_value(Outcome::Otherwise { failed: vec![1, 3] }).unwrap(),
        serde_json::json!({"Otherwise": {"failed": [1, 3]}}));
}
