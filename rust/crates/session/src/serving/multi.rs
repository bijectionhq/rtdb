use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_database::{
    feeds::{ChangePage, Changes, MultiFollowerProgress},
    held_read::HeldRead, read_capture::{CapturedHead, DatabaseRead},
    read_selector::ReadSelector,
    serving::{HostedFollower, HostedDatabase}, sharded_read,
    transaction::{OrderedReceipt, OrderedTransaction},
};
use rtdb_value::{
    error::{Anomaly, BusyKind, Kind, Result},
    labels::ReaderScope, timestamp::Timestamp,
};
use tokio_util::sync::CancellationToken;

use crate::{AdmittedQuery, ServingScope, connection::Writer, cut};

/// A placed database with the SQL admission and write-resolution ports.
pub struct Attachment {
    placed: Arc<HostedDatabase>,
}

impl Attachment {
    pub fn new(placed: HostedDatabase) -> Self {
        Self { placed: Arc::new(placed) }
    }

    pub fn placed(&self) -> &Arc<HostedDatabase> { &self.placed }

    pub fn query(&self) -> QueryPort<'_> { QueryPort(self) }

    pub fn write(&self) -> WritePort<'_> { WritePort(self) }

    pub fn feed(&self) -> FeedPort<'_> { FeedPort(self) }

    pub fn follower(&self) -> Result<FollowerQuery> {
        Ok(FollowerQuery(self.placed.follower()?))
    }
}

/// SQL admission for a followed database.
pub struct FollowerQuery(HostedFollower);

impl FollowerQuery {
    pub fn matches_attachment(&self, attachment: &Attachment) -> bool {
        self.0.matches_attachment(attachment.placed.as_ref())
    }

    pub async fn query(
        &self, at: ReadSelector, _now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(HeldRead, Option<MultiFollowerProgress>)> {
        let read = self.0.admit(at, cancellation, |_, every| Ok(every)).await?;
        let progress = self.0.progress(read.cut(), observe_progress, cancellation).await?;
        Ok((read, progress))
    }

    pub async fn query_sql(
        &self, at: ReadSelector, database: &str, sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<HeldRead> {
        self.0.admit(at, cancellation, |head, every| {
            cut::statement_shards(head, database, sql, &every, self.0.placed().memory())
        }).await
    }

    pub fn placed(&self) -> &HostedFollower { &self.0 }
}

impl Attachment {
    /// The read `at` admits for its statements (Pass J §3.1 stage 1): a cut of one head, or across shards (SHARD-v1 §4)
    /// the version `v_r` of the shards `statements` route to, every shard for a read held for any statement.
    async fn admit_query(
        &self, at: ReadSelector, statements: Option<(&str, &str)>, cancellation: &CancellationToken,
    ) -> Result<HeldRead> {
        self.placed.serve(async {
            cancellation.run_until_cancelled(async {
                if let Some(read) = self.admit_sharded(at, statements).await? {
                    return Ok(read);
                }
                Ok(HeldRead::from(self.placed.handle().admit_read(self.placed.files(), at).await?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read of a database this node writes across shards (SHARD-v1 §4), `None` at one shard, whose reads take
    /// today's path. Routed against home's head, the shards it touches answer at one version `v_r`, each part at its
    /// own last batch at or below it, and their rows are unioned: one shard where `PLACE BY` predicates bound every
    /// scan to its places, every shard where none does or the statements are not yet known.
    async fn admit_sharded(&self, at: ReadSelector, statements: Option<(&str, &str)>) -> Result<Option<HeldRead>> {
        let Some(reads) = self.placed.handle().shard_reads().await? else { return Ok(None) };
        let every = reads.every_shard();
        let shards = match statements {
            Some((database, sql)) => {
                let home = self.sharded_home(at).await?;
                cut::statement_shards(&home, database, sql, &every, self.placed.memory())?
            }
            None => every,
        };
        let cuts = sharded_read::select(&reads, &shards, self.placed.files(), at).await?;
        let admission = self.placed.handle().admit_replica_read(Some(cuts.cut.basis.position())).await?;
        let mut cuts = cuts;
        for part in &mut cuts.parts {
            part.head = admission.admit_owner(&part.head);
        }
        cuts.admitted().map(|read| Some(HeldRead::from(read)))
    }

    /// Home's head a read across shards routes and answers its catalog against: the writer's own for a linearizable
    /// read, the coalesced one otherwise.
    async fn sharded_home(&self, at: ReadSelector) -> Result<Arc<CapturedHead>> {
        if at.is_linearizable() {
            Ok(Arc::new(self.placed.linearizable_head().await?))
        } else {
            self.placed.handle().coalesced_head().await
        }
    }

    /// The read a session write resolves against (SHARD-v1 §3, §4): a linearizable read with every table resident under
    /// the residency budget of a read that names none, across shards every part at one version.
    async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.placed.serve(async {
            cancellation.run_until_cancelled(async {
                let at = ReadSelector::linearizable();
                if let Some(reads) = self.placed.handle().shard_reads().await? {
                    let tables = self.sharded_home(at).await?.all_tables()?;
                    let cuts = sharded_read::select(&reads, &reads.every_shard(), self.placed.files(), at).await?;
                    return cuts.read(&tables).await;
                }
                let admitted = self.placed.handle().admit_read(self.placed.files(), at).await?;
                let head = CapturedHead::from(admitted.head().clone());
                head.read(admitted.cut(), &head.all_tables()?).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[derive(Clone, Copy)]
pub struct QueryPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct WritePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct FeedPort<'a>(&'a Attachment);

impl QueryPort<'_> {
    pub async fn current_head(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.current_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read held for any statement (Pass J §3.1 stage 1), across shards every shard's cut at one version.
    pub async fn admit(&self, at: ReadSelector, _now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.0.admit_query(at, None, cancellation).await
    }

    /// A read for the statements of `sql` against `database`: across shards (SHARD-v1 §4) the shards their bound scans'
    /// places route to, at one version.
    pub async fn admit_sql(
        &self, at: ReadSelector, database: &str, sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedQuery> {
        let read = self.0.admit_query(at, Some((database, sql)), cancellation).await?;
        Ok(AdmittedQuery::unscoped(read, None))
    }

    /// The read a session write resolves against ([`Attachment::write_read`]).
    pub async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.0.write_read(cancellation).await
    }

}

impl FeedPort<'_> {
    pub async fn changes(&self, request: Changes, cancellation: &CancellationToken) -> Result<ChangePage> {
        self.0.placed.changes(request, cancellation).await
    }

    pub async fn changes_with_delivery(
        &self, request: Changes, context: crate::StatementRead, scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, crate::StatementRead)> {
        let storage = self.0.placed.files().with_read_context_source(&context.0.read_context_source());
        let page = context.0.reading(self.0.placed.changes_with_storage(request, &storage, scope, cancellation)).await?;
        Ok((page, context))
    }
}

impl WritePort<'_> {
    pub async fn transact(
        &self,
        request: OrderedTransaction,
        cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.placed.serve(async {
            self.0.placed.transact(request).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn transact_at_epoch(
        &self, request: OrderedTransaction, epoch: u64, expiry: Timestamp, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(self.0.placed.handle().transact_at_epoch(request, epoch, expiry))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.handle().tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at `anchor`, read at the shard owning that place (SHARD-v1 §7).
    pub async fn tx_status_at(
        &self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.tx_status_at(key, None, anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at the place a client's `anchor` names (SHARD-v1 §7, native
    /// `TxStatus`): the place is keyed by the database's lineage, then read as [`Self::tx_status_at`].
    pub(crate) async fn native_tx_status(
        &self, key: &[u8], namespace: [u8; 32], anchor: Option<&rtdb_tx::transaction_api::request::Anchor>, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                match anchor {
                    Some(anchor) => self.0.placed.tx_status_anchored(key, Some(namespace), anchor).await,
                    None => self.0.placed.tx_status_at(key, Some(namespace), rtdb_value::id::Place::Home).await,
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub fn features(&self) -> &'static [&'static str] { self.0.placed.handle().write_features() }
}

#[async_trait]
impl Writer for WritePort<'_> {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.transact(request, cancellation).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status(key, cancellation).await
    }

    async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status_at(key, anchor, cancellation).await
    }
}

impl FeedPort<'_> {
    pub async fn watch_applied(&self) -> rtdb_database::read_progress::AppliedProgress {
        self.0.placed.watch_applied().await
    }
}

impl QueryPort<'_> {
    pub async fn query_scoped(&self, at: ReadSelector, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<AdmittedQuery> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                let deadline = self.0.placed.runtime_now() + Duration::from_secs(30);
                let mut applied = self.0.placed.handle().watch_applied().await;
                loop {
                    applied.mark_seen();
                    let head = self.0.placed.current_head().await?;
                    let admission = self.0.placed.handle().admit_replica_read(None).await?;
                    let head = admission.mask(&head);
                    match scope.query(&head, self.0.placed.files(), self.0.placed.memory(), at, now).await {
                        Ok((mut query, raw)) => {
                            admission.require_cut(raw.position())?;
                            if track {
                                query.claim = Some(self.0.placed.read_tokens().seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            return Ok(query);
                        }
                        Err(error) if error.is(&Kind::Busy(BusyKind::BasisAhead)) && self.0.placed.runtime_now() < deadline => {
                            drop(head);
                            applied.changed(deadline).await?;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl WritePort<'_> {
    pub async fn transact_scoped(&self, request: OrderedTransaction, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.placed.serve(async {
            self.0.placed.handle().transact_scoped(request, scope.labels, scope.receipt_namespace).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.handle().tx_status_scoped(key, &scope.labels, scope.receipt_namespace).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl FeedPort<'_> {
    pub async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.0.placed.serve(async {
            let request = &request;
            request.poll_attachment(self.0.placed.watch_applied(), || self.0.placed.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.placed.admitted_feed_head().await?;
                let page = scope.changes(self.0.placed.change_source(&head), request).await?;
                let basis = rtdb_database::read_progress::InflightBasis::of(&head);
                self.0.placed.handle().require_current_family(&basis).await?;
                Ok(page)
            }).await
        }).await
    }
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}
