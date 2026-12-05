use std::{net::{IpAddr, Ipv4Addr, SocketAddr}, sync::Arc, time::Duration};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_session::node_runtime::Database;
use std::collections::BTreeSet;

use rtdb_cell::database_handle::{read_progress::InflightBasis, read_tokens::ReadTokens};
use rtdb_session::{QueryView, cut::QuerySource, serving::Attachment};
use {rtdb_value::timestamp::Timestamp, rtdb_fold_persisted::custody_release::CustodyGroupId};
use tokio_util::sync::CancellationToken;
use rtdb_cell::database_handle::timed_store::clock::CertifiedDecisionClock;
use rtdb_session::QueryFiles;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub const FORWARDED_PEER_HEADER: &str = "x-rtdb-flight-peer";
pub const EXACT_FAILOVER_PRINCIPAL_HEADER: &str = "x-rtdb-flight-exact-principal";
pub trait FlightPeerVerifier: std::fmt::Debug + Send + Sync {
    /// Checks the forwarded peer and reports whether the route is restricted to fresh reads.
    fn verify(&self, proof: &str, attachment: &Database) -> Result<(IpAddr, bool)>;

    /// Checks a forwarded peer proof bound to an exact-read warm replica.
    fn verify_exact_replica(&self, _proof: &str) -> Result<Option<(IpAddr, Uuid, Uuid)>> {
        Ok(None)
    }

    /// Checks a forwarded peer proof bound to an exact-read writer session.
    fn verify_exact_writer(&self, _proof: &str, _attachment: &Database) -> Result<Option<IpAddr>> {
        Ok(None)
    }

    /// Checks a gateway-signed failover resume proof bound to an exact-read warm replica.
    fn verify_exact_replica_resume(&self, _proof: &str) -> Result<Option<(IpAddr, Uuid, Uuid, Option<String>)>> {
        Ok(None)
    }

    /// Checks a gateway-signed failover resume proof bound to an exact-read writer session.
    fn verify_exact_writer_resume(&self, _proof: &str, _attachment: &Database) -> Result<Option<(IpAddr, Option<String>)>> {
        Ok(None)
    }
}

#[async_trait::async_trait]
pub trait ExactReplicaRead: Send + Sync {
    fn database_id(&self) -> [u8; 16];
    fn read_tokens(&self) -> ReadTokens;

    async fn open(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView>;

    async fn check_read_delivery(
        &self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<()>;

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()>;
}

#[async_trait::async_trait]
impl ExactReplicaRead for Attachment {
    fn database_id(&self) -> [u8; 16] { Attachment::database_id(self) }

    fn read_tokens(&self) -> ReadTokens { Attachment::read_tokens(self) }

    async fn open(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView> {
        self.query().open(source, false, now, cancellation).await
    }

    async fn check_read_delivery(
        &self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<()> {
        self.query().check_read_delivery(generation, groups, cancellation).await
    }

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        self.query().check_erased_since(basis, cancellation).await
    }
}

/// Passive handle to an enrolled warm replica serving exact-basis reads outside the writer catalog.
#[derive(Clone)]
pub struct ExactReplicaAttachment {
    pub database: String,
    pub installation: Uuid,
    pub instance: Uuid,
    pub read: Arc<dyn ExactReplicaRead>,
    pub files: QueryFiles,
    pub memory: Arc<MemoryBudget>,
    pub cpu: Option<rtdb_session::ReadCpuAllowance>,
}

pub trait ExactReplicaResolver: std::fmt::Debug + Send + Sync {
    fn resolve(&self, database: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment>;
}

#[derive(Clone, Debug)]
pub struct TimedStoreWriter {
    pub principal: String,
    pub clocks: Arc<dyn TimedStoreClocks>,
}

#[async_trait::async_trait]
pub trait TimedStoreClocks: std::fmt::Debug + Send + Sync {
    async fn clock_for(&self, placement: rtdb_cell::PlacementAt, database_id: [u8; 16])
        -> Result<Option<Arc<CertifiedDecisionClock>>>;
}

/// Admits timed Store appends for whichever database id the attachment serves, on the keeper-witnessed interval
/// that database id's writer decides them on.
#[derive(Clone, Copy, Debug)]
pub struct WitnessedClocks;

#[async_trait::async_trait]
impl TimedStoreClocks for WitnessedClocks {
    async fn clock_for(&self, _: rtdb_cell::PlacementAt, database_id: [u8; 16])
        -> Result<Option<Arc<CertifiedDecisionClock>>> {
        Ok(Some(Arc::new(CertifiedDecisionClock::new(database_id))))
    }
}

#[async_trait::async_trait]
impl TimedStoreClocks for Arc<CertifiedDecisionClock> {
    async fn clock_for(&self, _: rtdb_cell::PlacementAt, database_id: [u8; 16])
        -> Result<Option<Arc<CertifiedDecisionClock>>> {
        Ok(self.supports_timed_store(database_id).then(|| self.clone()))
    }
}

#[cfg(all(test, feature = "multi"))]
#[derive(Debug, Default)]
pub struct StoreReplyPollGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    armed: std::sync::atomic::AtomicBool,
    waiting: std::sync::atomic::AtomicBool,
}

#[cfg(all(test, feature = "multi"))]
impl StoreReplyPollGate {
    /// Pause the next retained Store response stream once, before its final guard poll.
    pub fn arm_once(&self) {
        self.waiting.store(false, std::sync::atomic::Ordering::Release);
        self.armed.store(true, std::sync::atomic::Ordering::Release);
    }

    pub async fn wait_paused(&self) {
        loop {
            let notified = self.entered.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.waiting.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    pub fn release(&self) {
        self.waiting.store(false, std::sync::atomic::Ordering::Release);
        self.release.notify_waiters();
    }

    pub(crate) async fn pause_if_armed(&self) {
        if !self.armed.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        let released = self.release.notified();
        tokio::pin!(released);
        released.as_mut().enable();
        self.waiting.store(true, std::sync::atomic::Ordering::Release);
        self.entered.notify_waiters();
        released.await;
    }
}

#[derive(Clone, Debug)]
pub struct FlightConfig {
    pub address: SocketAddr,
    pub transaction_idle_timeout: Duration,
    pub prepared_statement_idle_timeout: Duration,
    pub session_idle_timeout: Duration,
    pub session_unclaimed_timeout: Duration,
    pub page_token_ttl: Duration,
    pub sweep_interval: Duration,
    pub maximum_message_bytes: usize,
    /// Serve only `rtdb.store.v1` and `rtdb.admin.v1` of the v1 surface: the
    /// standalone installation's one contract with Bijection.
    pub store_only: bool,
    /// Commissioned principal and clock for Kernel-authorized timed Store appends.
    #[cfg(feature = "multi")]
    pub timed_store_writer: Option<TimedStoreWriter>,
    pub custody_providers: std::collections::BTreeMap<String, Arc<crate::CustodyProviderRoute>>,
    pub maximum_concurrent_calls: usize,
    pub playground: bool,
    pub forwarded_peer: Option<Arc<dyn FlightPeerVerifier>>,
    pub exact_replicas: Option<Arc<dyn ExactReplicaResolver>>,
    /// Installed by the trusted deployment host for checkpoint administration.
    #[cfg(feature = "multi")]
    pub deployment_admin: Option<Arc<dyn rtdb_native_api::deployment::DeploymentAdminAuthority<rtdb_auth::Principal>>>,
    #[cfg(feature = "multi")]
    pub adapter: Option<Arc<dyn rtdb_native_api::flight::exchange::FlightExchange<Database, rtdb_auth::Principal, DeliveryGrant, DeliveryCutoff>>>,
    pub workload_scope: Option<Arc<dyn rtdb_auth::WorkloadScopeLookup>>,
    #[cfg(feature = "multi")]
    pub deployment_lifecycle: Option<Arc<dyn rtdb_native_api::deployment::DeploymentLifecycle>>,
    #[cfg(all(test, feature = "multi"))]
    pub store_reply_poll_gate: Option<Arc<StoreReplyPollGate>>,
}
impl Default for FlightConfig {
    fn default() -> Self {
        Self { address: SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 9839), transaction_idle_timeout: Duration::from_secs(1800), prepared_statement_idle_timeout: Duration::from_secs(1800), session_idle_timeout: Duration::from_secs(1800), session_unclaimed_timeout: Duration::from_secs(60), page_token_ttl: Duration::from_secs(900), sweep_interval: Duration::from_secs(10), maximum_message_bytes: 64 * 1024 * 1024, store_only: false, custody_providers: Default::default(), maximum_concurrent_calls: 256, playground: false, forwarded_peer: None, exact_replicas: None,
            #[cfg(feature = "multi")]
            timed_store_writer: None,
            #[cfg(feature = "multi")]
            deployment_admin: None,
            #[cfg(feature = "multi")]
            adapter: None,
            workload_scope: None,
            #[cfg(feature = "multi")]
            deployment_lifecycle: None,
            #[cfg(all(test, feature = "multi"))]
            store_reply_poll_gate: None,
        }
    }
}
impl FlightConfig {
    pub(crate) fn validate(&self, standalone_custody_owner: Option<&str>) -> Result<()> {
        if standalone_custody_owner.is_none() && self.custody_providers.values().any(|route| route.owner().is_none()) {
            return Err(Anomaly::incorrect("rtdb.flight-sql/custody-provider", "Custody providers require the installed owner on the original Flight listener"));
        }
        if [self.transaction_idle_timeout, self.prepared_statement_idle_timeout, self.session_idle_timeout, self.session_unclaimed_timeout, self.page_token_ttl, self.sweep_interval].iter().any(Duration::is_zero) || self.maximum_message_bytes == 0 || self.maximum_concurrent_calls == 0 {
            return Err(Anomaly::incorrect("rtdb.flight-sql/configuration", "Flight timeouts and transport limits must be positive"));
        }
        #[cfg(feature = "multi")]
        if let Some(writer) = &self.timed_store_writer
            && writer.principal.is_empty()
        {
            return Err(Anomaly::incorrect("rtdb.flight-sql/configuration", "Timed Store requires a commissioned principal"));
        }
        Ok(())
    }
}
