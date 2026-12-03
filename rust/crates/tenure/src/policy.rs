//! Activation classification (SPEC §5.1 A5–A6): a pure function of one
//! `head_lin` view. It decides where to go, never whether a claim is safe;
//! the keepers decide that (L1).

use crate::policy_rules::{Decision, classify};
use crate::port::{HeadView, TenureKind};

/// What an activating candidate does after `head_lin`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Classification<N> {
    /// The log ended: answer `Gone`.
    Gone,
    /// This session already holds the Writer tenure.
    Serving,
    /// Released to another node, or held by a node this candidate can reach:
    /// answer `Redirect{to}`.
    Redirect { to: N },
    /// Released to this node or to nobody, or never claimed: the claim is
    /// granted at once.
    Wake,
    /// An unreleased tenure whose holder is unknown or unreachable: the claim
    /// waits for the keepers' `q_W`, and draws on the reserved failover share.
    Failover,
}

/// Classify a linearizable head for the candidate `me`. `reachable` says
/// whether this candidate can reach a node; it is asked only about a Writer
/// holder other than `me`.
pub fn plan<N: Eq + Clone>(
    view: &HeadView<N>,
    me: &N,
    reachable: impl FnOnce(&N) -> bool,
) -> Classification<N> {
    let head = &view.head;
    let never_claimed = head.tenure.is_none();
    let released = view.released || never_claimed;
    let released_elsewhere = view.released && view.released_to.as_ref().is_some_and(|to| to != me);
    let writer = head.tenure == Some(TenureKind::Writer);
    let other_holder = view
        .holder_node
        .as_ref()
        .filter(|holder| writer && !released && !head.mine && *holder != me);
    let holder_reachable = other_holder.is_some_and(reachable);
    match classify(
        head.ended,
        head.mine && writer,
        released,
        released_elsewhere,
        writer,
        holder_reachable,
    ) {
        Decision::Gone => Classification::Gone,
        Decision::Serving => Classification::Serving,
        Decision::RedirectReleased => Classification::Redirect {
            to: view.released_to.clone().expect("released elsewhere names its addressee"),
        },
        Decision::RedirectHolder => Classification::Redirect {
            to: other_holder.cloned().expect("a reachable holder is named"),
        },
        Decision::Wake => Classification::Wake,
        Decision::Failover => Classification::Failover,
    }
}

