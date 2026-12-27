//! A reader can lease one segment key and ask whether it was retired.
//! It has no inventory, retirement queue, probe, or key mutation port.

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{
    BoxFuture, DbId, DbRef, DeadKey, DomainId, HeadVersion, Key32, ListedSegmentKey, ListedSegmentKeyPage,
    ObjectOperation, SegmentId, SegmentKey, SegmentKeyError, SegmentKeyObservationError, SegmentKeyRetirement, SegmentKeys,
};

// Only these two operations cross the boundary to the provider.
trait KeyReads: Send + Sync {
    fn lease<'a>(&'a self, db: &'a DbRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>>;
    fn retirement<'a>(&'a self, domain: &'a DomainId, db: DbId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>;
}

impl KeyReads for Arc<dyn SegmentKeys> {
    fn lease<'a>(&'a self, db: &'a DbRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>> {
        self.get(db, id)
    }

    fn retirement<'a>(&'a self, domain: &'a DomainId, db: DbId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>
    {
        self.observe_retirement(domain, db, id)
    }
}

/// Adapt the two reader operations to Logkeeper's unified key port.
pub(super) fn for_reader(keys: Arc<dyn SegmentKeys>) -> Arc<dyn SegmentKeys> {
    Arc::new(ReadKeys(Box::new(keys)))
}

struct ReadKeys(Box<dyn KeyReads>);

fn denied<'a, T: Send + 'a>(operation: ObjectOperation) -> BoxFuture<'a, Result<T, SegmentKeyError>> {
    Box::pin(async move { Err(SegmentKeyError::Denied { operation, object: "segment keys".into() }) })
}

fn no_repair<'a, T: Send + 'a>(operation: ObjectOperation) -> BoxFuture<'a, Result<T, SegmentKeyObservationError>> {
    Box::pin(async move { Err(SegmentKeyObservationError::Denied { operation, object: "segment retirement".into() }) })
}

impl SegmentKeys for ReadKeys {
    fn get<'a>(&'a self, db: &'a DbRef, id: SegmentId) -> BoxFuture<'a, Result<SegmentKey, SegmentKeyError>> {
        self.0.lease(db, id)
    }

    fn observe_retirement<'a>(&'a self, domain: &'a DomainId, db: DbId, id: SegmentId)
        -> BoxFuture<'a, Result<SegmentKeyRetirement, SegmentKeyObservationError>>
    {
        self.0.retirement(domain, db, id)
    }

    fn create<'a>(&'a self, _: &'a DbRef, _: SegmentId, _: HeadVersion, _: &'a Key32)
        -> BoxFuture<'a, Result<(), SegmentKeyError>>
    {
        denied(ObjectOperation::Put)
    }

    fn delete<'a>(&'a self, _: &'a DeadKey) -> BoxFuture<'a, Result<(), SegmentKeyError>> {
        denied(ObjectOperation::Delete)
    }

    fn retirement_database<'a>(&'a self, _: &'a DomainId, _: Option<DbId>)
        -> BoxFuture<'a, Result<Option<DbId>, SegmentKeyObservationError>>
    {
        no_repair(ObjectOperation::List)
    }

    fn retirement_candidates<'a>(&'a self, _: &'a DomainId, _: DbId, _: Option<SegmentId>, _: usize)
        -> BoxFuture<'a, Result<(Vec<SegmentId>, Option<SegmentId>), SegmentKeyObservationError>>
    {
        no_repair(ObjectOperation::List)
    }

    fn follow_retirement<'a>(&'a self, _: &'a DomainId, _: DbId, _: SegmentId)
        -> BoxFuture<'a, Result<bool, SegmentKeyObservationError>>
    {
        no_repair(ObjectOperation::Put)
    }

    fn list<'a>(&'a self, _: DbId) -> BoxFuture<'a, Result<Vec<ListedSegmentKey>, SegmentKeyError>> {
        denied(ObjectOperation::List)
    }

    fn list_page<'a>(&'a self, _: DbId, _: Option<SegmentId>, _: usize, _: Duration)
        -> BoxFuture<'a, Result<ListedSegmentKeyPage, SegmentKeyError>>
    {
        denied(ObjectOperation::List)
    }

    fn inspect_live<'a>(&'a self, _: DbId, _: SegmentId)
        -> BoxFuture<'a, Result<Option<ListedSegmentKey>, SegmentKeyError>>
    {
        denied(ObjectOperation::Get)
    }
}
