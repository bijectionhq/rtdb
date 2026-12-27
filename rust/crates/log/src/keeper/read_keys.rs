//! A reader can lease one segment key and ask whether it was retired.
//! It has no inventory, retirement queue, probe, or key mutation port.

use std::{sync::Arc, time::Duration};

use {logkeeper_proto::{
    BoxFuture, DeadKey, ListedSegmentKey, ListedSegmentKeyPage, SegmentKey, SegmentKeyError, SegmentKeyObservationError,
    SegmentKeyRetirement, SegmentKeys,
}, logkeeper_contract::{HeadVersion, LogId, LogRef, ScopeId, SegmentId}, logkeeper_primitives::Key32, bijection_object_store::ObjectOperation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_keys_step;
use read_keys_step::{Act, Withheld};

// Only these two operations cross the boundary to the provider.
trait KeyReads: Send + Sync {
    fn lease<'a>(&'a self, log: &'a LogRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>>;
    fn retirement<'a>(&'a self, scope: &'a ScopeId, log: LogId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>;
}

impl KeyReads for Arc<dyn SegmentKeys> {
    fn lease<'a>(&'a self, log: &'a LogRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>> {
        self.get(log, id)
    }

    fn retirement<'a>(&'a self, scope: &'a ScopeId, log: LogId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>
    {
        self.observe_retirement(scope, log, id)
    }
}

/// Adapt the two reader operations to Logkeeper's unified key port.
pub(super) fn for_reader(keys: Arc<dyn SegmentKeys>) -> Arc<dyn SegmentKeys> {
    Arc::new(ReadKeys(Box::new(keys)))
}

struct ReadKeys(Box<dyn KeyReads>);

fn operation(asked: Withheld) -> ObjectOperation {
    match read_keys_step::act_of(asked) {
        Act::Get => ObjectOperation::Get,
        Act::Put => ObjectOperation::Put,
        Act::Delete => ObjectOperation::Delete,
        Act::List => ObjectOperation::List,
    }
}

fn denied<'a, T: Send + 'a>(asked: Withheld) -> BoxFuture<'a, Result<T, SegmentKeyError>> {
    let operation = operation(asked);
    Box::pin(async move { Err(SegmentKeyError::Denied { access: logkeeper_proto::StorageAccess::of(operation.changes()), object: "segment keys".into() }) })
}

fn no_repair<'a, T: Send + 'a>(asked: Withheld) -> BoxFuture<'a, Result<T, SegmentKeyObservationError>> {
    let operation = operation(asked);
    Box::pin(async move { Err(SegmentKeyObservationError::Denied { access: logkeeper_proto::StorageAccess::of(operation.changes()), object: "segment retirement".into() }) })
}

impl SegmentKeys for ReadKeys {
    fn get<'a>(&'a self, log: &'a LogRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>> {
        self.0.lease(log, id)
    }

    fn observe_retirement<'a>(&'a self, scope: &'a ScopeId, log: LogId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>
    {
        self.0.retirement(scope, log, id)
    }

    fn create<'a>(&'a self, _: &'a LogRef, _: SegmentId, _: HeadVersion, _: &'a Key32)
        -> BoxFuture<'a, Result<(), SegmentKeyError>>
    {
        denied(Withheld::Create)
    }

    fn delete<'a>(&'a self, _: &'a DeadKey) -> BoxFuture<'a, Result<(), SegmentKeyError>> {
        denied(Withheld::Delete)
    }

    fn retirement_log<'a>(&'a self, _: &'a ScopeId, _: Option<LogId>)
        -> BoxFuture<'a, Result<Option<LogId>, SegmentKeyObservationError>>
    {
        no_repair(Withheld::OwingDatabase)
    }

    fn retirement_candidates<'a>(&'a self, _: &'a ScopeId, _: LogId, _: Option<SegmentId>, _: usize)
        -> BoxFuture<'a, Result<(Vec<SegmentId>, Option<SegmentId>), SegmentKeyObservationError>>
    {
        no_repair(Withheld::OwingSegments)
    }

    fn follow_retirement<'a>(&'a self, _: &'a ScopeId, _: LogId, _: SegmentId)
        -> BoxFuture<'a, Result<bool, SegmentKeyObservationError>>
    {
        no_repair(Withheld::Follow)
    }

    fn list<'a>(&'a self, _: LogId) -> BoxFuture<'a, Result<Vec<ListedSegmentKey>, SegmentKeyError>> {
        denied(Withheld::Inventory)
    }

    fn list_page<'a>(&'a self, _: LogId, _: Option<SegmentId>, _: usize, _: Duration)
        -> BoxFuture<'a, Result<ListedSegmentKeyPage, SegmentKeyError>>
    {
        denied(Withheld::Inventory)
    }

    fn inspect_live<'a>(&'a self, _: LogId, _: SegmentId)
        -> BoxFuture<'a, Result<Option<ListedSegmentKey>, SegmentKeyError>>
    {
        denied(Withheld::Inspect)
    }
}
