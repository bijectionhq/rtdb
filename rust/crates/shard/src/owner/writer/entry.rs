//! What each kind of write adds to a shard writer's decision (SHARD-v1 §3): an ordinary transaction, or a granted
//! serving write whose workload grant must outlive its decision.

use std::borrow::Cow;

use rtdb_tx::transact::{GuardedWrite, WriteAuthority};
use rtdb_value::{error::{Anomaly, Result}, labels::DecisionVisibility, timestamp::Timestamp};

use super::ShardWriter;

/// A request routed to a shard writer.
pub enum ShardRequest {
    /// An ordinary transaction.
    Plain(GuardedWrite),
    /// A transaction with admitted decision visibility or an authenticated native receipt namespace.
    /// The caller's visibility restricts reads at every participating owner.
    Restricted { transact: GuardedWrite, visibility: DecisionVisibility, namespace: Option<[u8; 32]> },
    /// A serving write under a workload grant, refused once the grant expires before its decision.
    Granted { transact: GuardedWrite, expiry: Timestamp },
}

impl ShardRequest {
    /// `transact` admitted under `visibility`: an unrestricted visibility that asserts no reader scope is an ordinary
    /// transaction. An admitted reader-scope token (SHARD-v2 R64) is never dropped with the row restriction: it stays with the
    /// request through every owner retry and handoff, and its absence is the least clearance.
    pub fn admitted(transact: GuardedWrite, visibility: DecisionVisibility) -> Self {
        if visibility.is_unrestricted() && visibility.reader_scope_token().is_none() { Self::Plain(transact) } else { Self::Restricted { transact, visibility, namespace: None } }
    }

    pub fn native(transact: GuardedWrite, visibility: DecisionVisibility, namespace: [u8; 32]) -> Self {
        Self::Restricted { transact, visibility, namespace: Some(namespace) }
    }

    /// The transaction the request runs.
    pub fn transact(&self) -> &GuardedWrite {
        match self {
            Self::Plain(transact) | Self::Restricted { transact, .. } | Self::Granted { transact, .. } => transact,
        }
    }

    pub(crate) fn admit_span(&mut self, grant: rtdb_tx::transact::SpanGrant) {
        self.transact_mut().admit_span(grant);
    }

    pub(crate) fn transact_mut(&mut self) -> &mut GuardedWrite {
        match self {
            Self::Plain(transact) | Self::Restricted { transact, .. } | Self::Granted { transact, .. } => transact,
        }
    }

    /// The reservation turn the request's decision is ordered by (SHARD-v2 R40): the caller's attempt and the class tokens it
    /// yields to, carried on its transaction. `None` where it holds none and yields to nothing.
    pub fn turn(&self) -> Option<&rtdb_typed::reservation::Turn> { self.transact().turn() }
}

/// A request ready to decide.
pub(super) struct Ready<'a> {
    pub(super) transact: Cow<'a, GuardedWrite>,
    pub(super) kind: Kind,
    /// The restricting visibility the decision reads under (SHARD-v2 §4), the admitted caller's.
    pub(super) visibility: Option<&'a DecisionVisibility>,
    pub(super) authority: Option<WriteAuthority<'a>>,
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Plain,
    Granted { expiry: Timestamp },
}

impl Ready<'_> {
    /// The same request, ready to decide again (SHARD-v2 §5.1 K10).
    pub(super) fn again(&self) -> Ready<'_> {
        Ready { transact: std::borrow::Cow::Borrowed(&*self.transact), kind: self.kind, visibility: self.visibility, authority: self.authority }
    }
}

impl Kind {
    /// A granted serving write's grant must outlive its decision.
    pub(super) fn check_grant(&self, now: Timestamp) -> Result<()> {
        match self {
            Self::Granted { expiry } if now >= *expiry => Err(Anomaly::from_code(rtdb_writer::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision").with_prior_use_unknown()),
            _ => Ok(()),
        }
    }
}

impl ShardWriter {
    /// `request` ready to decide.
    pub(super) fn ready<'a>(&self, request: &'a ShardRequest) -> Ready<'a> {
        let (kind, visibility, authority) = match request {
            ShardRequest::Plain(_) => (Kind::Plain, None, None),
            ShardRequest::Restricted { visibility, namespace, .. } =>
                (Kind::Plain, Some(visibility), namespace.map(WriteAuthority::all_labels)),
            ShardRequest::Granted { expiry, .. } => (Kind::Granted { expiry: *expiry }, None, None),
        };
        Ready { transact: Cow::Borrowed(request.transact()), kind, visibility, authority }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::labels::ReaderScopeToken;

    use super::*;

    fn write() -> GuardedWrite {
        GuardedWrite::adapter([4; 32], rtdb_typed::submit::Submit {
            database_id: [1; 32], retry_key: vec![1; 16], guards: Vec::new(), ops: Vec::new(), alternative: None, within: None,
        })
    }

    /// SHARD-v2 R64: the admitted token is never dropped with the row restriction. A request admitted under one stays a restricted one, so
    /// it keeps the token through every owner retry; one admitted under none, with nothing restricted, is an ordinary transaction.
    /// Written unrun; the `Submit` fields are guesses.
    #[test]
    fn an_admitted_reader_scope_token_keeps_the_request_restricted() {
        let token = Some(ReaderScopeToken([3; 32]));
        let cleared = ShardRequest::admitted(write(), DecisionVisibility::unrestricted().with_reader_scope_token(token));
        assert!(matches!(&cleared, ShardRequest::Restricted { visibility, .. } if visibility.reader_scope_token() == token));
        assert!(matches!(ShardRequest::admitted(write(), DecisionVisibility::unrestricted()), ShardRequest::Plain(_)));
    }
}
