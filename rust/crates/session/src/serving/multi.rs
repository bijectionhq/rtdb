use std::sync::Arc;

use async_trait::async_trait;
use rtdb_database::{
    feeds::{ChangePage, Changes, MultiFollowerProgress},
    held_read::HeldRead, read_capture::{CapturedHead, DatabaseRead, UnopenedHead},
    read_progress::InflightBasis,
    read_selector::ReadSelector,
    serving::{HostedFollower, HostedDatabase},
    transaction::OrderedTransaction,
};
use rtdb_tx::transact::Receipt;
use rtdb_value::{
    error::{Anomaly, Result},
    labels::ReaderScope, timestamp::Timestamp,
};
use tokio_util::sync::CancellationToken;

use crate::{AdmittedQuery, ServingScope, connection::Writer, statement_read::MaterializedDelivery};

/// The read a session write resolves against: either quorum-confirmed linearizable, or taken from
/// the local seated writer's committed head without a pre-write quorum round.
pub enum WriteRead {
    Linearizable(DatabaseRead),
    Local(DatabaseRead),
}

impl WriteRead {
    pub fn into_read(self) -> (DatabaseRead, bool) {
        match self {
            Self::Linearizable(read) => (read, true),
            Self::Local(read) => (read, false),
        }
    }
}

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
        let read = self.0.admit(at, cancellation).await?;
        let progress = self.0.progress(read.cut().basis, observe_progress, cancellation).await?;
        Ok((read, progress))
    }

    pub fn placed(&self) -> &HostedFollower { &self.0 }
}

impl Attachment {
    /// Admits a statement cut and retains its captured head through execution.
    async fn admit_query(&self, at: ReadSelector, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.placed.serve(async {
            cancellation.run_until_cancelled(async {
                let start = self.placed.runtime_now();
                let read = self.placed.handle().admit_read(self.placed.files(), at).await?;
                tracing::debug!(target: "rtdb::session::commit",
                    query_cut_us = self.placed.runtime_now().saturating_duration_since(start).as_micros() as u64);
                Ok(HeldRead::from(read))
            }).await.ok_or_else(interrupted)?
        }).await
    }



    /// The read a session write resolves against (SHARD-v1 §3, §4): a linearizable read with every table resident under
    /// the residency budget of a read that names none, across shards every part at one version.
    async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.placed.serve(async {
            cancellation.run_until_cancelled(async {
                let at = ReadSelector::linearizable();
                let start = self.placed.runtime_now();
                let admitted = self.placed.handle().admit_read(self.placed.files(), at).await?;
                let cut = self.placed.runtime_now();
                let head = CapturedHead::from(&admitted);
                let tables = head.all_tables()?;
                let read = admitted.open_read(&tables).await?;
                tracing::debug!(target: "rtdb::session::commit", resident_tables = tables.len(),
                    write_cut_us = cut.saturating_duration_since(start).as_micros() as u64,
                    residency_us = self.placed.runtime_now().saturating_duration_since(cut).as_micros() as u64);
                Ok(DatabaseRead::from(read))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Optimistic write read over the local seated writer's committed head without a pre-write
    /// quorum round, falling back to [`Self::write_read`] whenever no live local head is available.
    async fn write_read_optimistic(&self, cancellation: &CancellationToken) -> Result<WriteRead> {
        let local = self.placed.serve(async {
            cancellation.run_until_cancelled(async {
                let start = self.placed.runtime_now();
                let Some(admitted) = self.placed.handle().admit_local_write_cut(self.placed.files()).await? else {
                    return Ok(None);
                };
                let cut = self.placed.runtime_now();
                let resident = CapturedHead::from(&admitted).all_tables()?;
                let read = admitted.open_read(&resident).await?;
                tracing::debug!(target: "rtdb::session::commit", resident_tables = resident.len(), local_write_cut = true,
                    write_cut_us = cut.saturating_duration_since(start).as_micros() as u64,
                    residency_us = self.placed.runtime_now().saturating_duration_since(cut).as_micros() as u64);
                Ok(Some(DatabaseRead::from(read)))
            }).await.ok_or_else(interrupted)?
        }).await?;
        match local {
            Some(read) => Ok(WriteRead::Local(read)),
            None => self.write_read(cancellation).await.map(WriteRead::Linearizable),
        }
    }

    /// Admits a catalog-only cut for SQL statement preparation: uses the local seated writer's
    /// committed head when it covers `at` without a quorum round, otherwise [`Self::admit_query`].
    async fn prepare_read(&self, at: ReadSelector, cancellation: &CancellationToken) -> Result<HeldRead> {
        if at.is_linearizable() && at.cap.is_none() {
            let local = self.placed.serve(async {
                cancellation.run_until_cancelled(async {
                    let start = self.placed.runtime_now();
                    let Some(admitted) = self.placed.handle().admit_local_write_cut(self.placed.files()).await? else {
                        return Ok(None);
                    };
                    if let Some(floor) = at.floor {
                        let cut = admitted.cut().basis;
                        if floor.order(cut).is_none_or(std::cmp::Ordering::is_gt) {
                            return Ok(None);
                        }
                    }
                    tracing::debug!(target: "rtdb::session::commit", local_prepare_cut = true,
                        query_cut_us = self.placed.runtime_now().saturating_duration_since(start).as_micros() as u64);
                    Ok(Some(HeldRead::from(admitted)))
                }).await.ok_or_else(interrupted)?
            }).await?;
            if let Some(read) = local {
                return Ok(read);
            }
        }
        self.admit_query(at, cancellation).await
    }
}

#[derive(Clone, Copy)]
pub struct QueryPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct WritePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct FeedPort<'a>(&'a Attachment);

impl QueryPort<'_> {
    pub async fn applied_head(&self, cancellation: &CancellationToken) -> Result<UnopenedHead> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.applied_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Admits a cut for a statement.
    pub async fn admit(&self, at: ReadSelector, _now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.0.admit_query(at, cancellation).await
    }

    /// Admits SQL statements at the selected cut.
    pub async fn admit_sql(
        &self, at: ReadSelector, _database: &str, _sql: &str, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<AdmittedQuery> {
        let read = self.0.admit_query(at, cancellation).await?;
        Ok(AdmittedQuery::unscoped(read, None))
    }

    /// The read a session write resolves against ([`Attachment::write_read`]).
    pub async fn write_read(&self, cancellation: &CancellationToken) -> Result<DatabaseRead> {
        self.0.write_read(cancellation).await
    }

    /// Optimistic write read over the local seated writer's committed head ([`Attachment::write_read_optimistic`]).
    pub async fn write_read_optimistic(&self, cancellation: &CancellationToken) -> Result<WriteRead> {
        self.0.write_read_optimistic(cancellation).await
    }

    /// Admits a catalog-only cut for SQL statement preparation ([`Attachment::prepare_read`]).
    pub async fn prepare_read(&self, at: ReadSelector, _now: Timestamp, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.0.prepare_read(at, cancellation).await
    }

}

impl FeedPort<'_> {
    pub async fn changes(&self, request: Changes, cancellation: &CancellationToken) -> Result<ChangePage> {
        self.0.placed.changes(request, cancellation).await
    }

    pub async fn changes_with_delivery(
        &self, request: Changes, context: crate::StatementRead, scope: &ReaderScope, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, MaterializedDelivery)> {
        let storage = self.0.placed.files().with_read_context_source(&context.0.read_context_source());
        let (page, delivery) = context.materialize(async move {
            self.0.placed.changes_with_storage(request, &storage, scope, cancellation).await
        }).await?;
        delivery.grant().await?;
        Ok((page, delivery))
    }
}

impl WritePort<'_> {
    pub async fn transact(
        &self,
        request: OrderedTransaction,
        cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        cancellation.run_until_cancelled(self.0.placed.serve(async {
            self.0.placed.transact(request).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn transact_at_epoch(
        &self, request: OrderedTransaction, epoch: u64, expiry: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.0.placed.require_writable()?;
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(self.0.placed.handle().transact_at_epoch(request, epoch, expiry))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn tx_status(&self, key: &rtdb_value::retry_identity::RetryIdentity, cancellation: &CancellationToken) -> Result<Receipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.handle().tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` in receipt `namespace` its request anchored at `anchor`, read at the shard owning that
    /// place (SHARD-v1 §7).
    pub async fn tx_status_at(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_value::id::Place, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.tx_status_at(key, Some(namespace), anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at the place a client's `anchor` names (SHARD-v1 §7, native
    /// `TxStatus`): the place is keyed by the database's lineage, then read as [`Self::tx_status_at`].
    pub(crate) async fn native_tx_status(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: Option<&rtdb_tx::transaction_api::request::Anchor>, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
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
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<Receipt> {
        self.transact(request, cancellation).await
    }

    async fn tx_status_at(&self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: [u8; 32], anchor: rtdb_value::id::Place, cancellation: &CancellationToken) -> Result<Receipt> {
        self.tx_status_at(key, namespace, anchor, cancellation).await
    }
}

impl FeedPort<'_> {
    pub async fn watch_applied(&self) -> rtdb_database::read_progress::AppliedProgress {
        self.0.placed.watch_applied().await
    }
}

impl QueryPort<'_> {
    /// `track` is the current valid time of a tracked statement, which its claim carries.
    pub async fn query_scoped(&self, at: ReadSelector, track: Option<Timestamp>, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<AdmittedQuery> {
        let placed = &self.0.placed;
        placed.admit_statement_cut(cancellation, || async {
            let head = if at.is_linearizable() {
                placed.linearizable_head().await?.into_head()
            } else {
                placed.applied_head().await?
            };
            let admission = placed.handle().admit_replica_read(None).await?;
            let head = admission.mask(&head);
            let (mut query, raw) = scope.query(&head, placed.files(), placed.memory(), at, now).await?;
            admission.require_cut(raw.position())?;
            if let Some(valid_at) = track {
                query.claim = Some(placed.read_tokens().seal_scoped_claim(raw, valid_at, &scope.labels).await?);
            }
            Ok(query)
        }).await
    }
}

impl WritePort<'_> {
    pub async fn transact_scoped(&self, request: OrderedTransaction, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt> {
        self.0.placed.require_writable()?;
        cancellation.run_until_cancelled(self.0.placed.serve(async {
            self.0.placed.handle().transact_scoped(request, scope.labels, scope.receipt_namespace).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn tx_status_scoped(&self, key: &rtdb_value::retry_identity::RetryIdentity, scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt> {
        self.0.placed.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.placed.handle().tx_status_scoped(key, &scope.labels, scope.receipt_namespace).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

/// A label scoped change page, with the basis its delivery is judged against until its last frame.
pub struct ScopedChangePage {
    pub page: ChangePage,
    pub inflight: InflightBasis,
}

impl AsRef<ChangePage> for ScopedChangePage {
    fn as_ref(&self) -> &ChangePage { &self.page }
}

impl FeedPort<'_> {
    pub async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ScopedChangePage> {
        self.0.placed.serve(async {
            let request = &request;
            request.poll_attachment(self.0.placed.watch_applied(), || self.0.placed.runtime_now(), cancellation, interrupted, || async move {
                let (head, floor) = self.0.placed.admitted_change_head().await?;
                let page = scope.changes(self.0.placed.change_source(&head, floor), request).await?;
                let inflight = InflightBasis::of(&head);
                self.0.placed.handle().require_current_family(&inflight).await?;
                Ok(ScopedChangePage { page, inflight })
            }).await
        }).await
    }
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}
