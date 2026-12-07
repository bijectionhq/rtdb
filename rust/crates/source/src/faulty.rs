//! Passive deterministic fault decorators for [`SourceKind`] and [`UpstreamReader`],
//! constructible only from [`Consultation`] (Pass O §3.2, N10(b)).

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_effects::deterministic::{CallSite, Consultation, ProcessIdentity};
use rtdb_outbound::OutboundConnector;
use rtdb_record_decode::Decoder;
use rtdb_source_state::{
    Cursor, Evidence, EvidenceDetail, FrontierFixed, KafkaSite, OwnedBinding, PgSite,
    SourceKindId, UpstreamLease,
};
use rtdb_tx::ingest::CommittedThrough;

use crate::{
    LeaseReleaseOutcome, ProbeOutcome, SourceFault, SourceKind, TypedCredential, UpstreamEvent,
    UpstreamOutage, UpstreamReader,
    fault::{KafkaOutage, PgOutage},
};

fn transient_fault(kind: SourceKindId) -> SourceFault {
    let ev = match kind {
        SourceKindId::Postgres => {
            Evidence::pg(PgSite::Session, EvidenceDetail::Transport)
        }
        SourceKindId::Kafka => {
            Evidence::kafka(KafkaSite::Fetch, EvidenceDetail::Transport)
        }
    };
    SourceFault::Transient(ev)
}

fn transport_outage(kind: SourceKindId) -> UpstreamOutage {
    match kind {
        SourceKindId::Postgres => UpstreamOutage::Postgres {
            site: PgSite::Session,
            cause: PgOutage::Transport,
        },
        SourceKindId::Kafka => UpstreamOutage::Kafka {
            site: KafkaSite::Fetch,
            cause: KafkaOutage::Transport,
        },
    }
}

/// Passive [`UpstreamReader`] decorator consulting [`Consultation`] on `next` and `acknowledge`.
pub struct FaultyReader {
    inner: Box<dyn UpstreamReader>,
    kind: SourceKindId,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl FaultyReader {
    pub fn new(
        inner: Box<dyn UpstreamReader>,
        kind: SourceKindId,
        consultation: Consultation,
        process: ProcessIdentity,
    ) -> Self {
        Self {
            inner,
            kind,
            consultation,
            process,
        }
    }
}

#[async_trait]
impl UpstreamReader for FaultyReader {
    fn frontier_fixed(&self) -> Option<FrontierFixed> {
        self.inner.frontier_fixed()
    }

    async fn next(&mut self) -> Result<UpstreamEvent, SourceFault> {
        let site = CallSite::new("source", "next", format!("{:?}", self.kind));
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|_| transient_fault(self.kind))?;
        let event = self.inner.next().await?;
        if lose_ack {
            return Err(transient_fault(self.kind));
        }
        Ok(event)
    }

    async fn acknowledge(&mut self, through: &CommittedThrough) -> Result<(), SourceFault> {
        let site = CallSite::new("source", "acknowledge", format!("{:?}", self.kind));
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|_| transient_fault(self.kind))?;
        self.inner.acknowledge(through).await?;
        if lose_ack {
            return Err(transient_fault(self.kind));
        }
        Ok(())
    }

    async fn close(self: Box<Self>) {
        self.inner.close().await;
    }
}

/// Passive [`SourceKind`] decorator consulting [`Consultation`] on `open`, `probe`, `release`,
/// and wrapping opened readers with [`FaultyReader`].
pub struct FaultyKind {
    inner: Arc<dyn SourceKind>,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl FaultyKind {
    pub fn new(
        inner: Arc<dyn SourceKind>,
        consultation: Consultation,
        process: ProcessIdentity,
    ) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }
}

#[async_trait]
impl SourceKind for FaultyKind {
    fn id(&self) -> SourceKindId {
        self.inner.id()
    }

    fn snapshot_resumable(&self) -> bool {
        self.inner.snapshot_resumable()
    }

    fn validate_settings(&self, settings: &[u8]) -> Result<(), SourceFault> {
        self.inner.validate_settings(settings)
    }

    fn build_decoder(&self, binding: &OwnedBinding) -> Result<Box<dyn Decoder>, SourceFault> {
        self.inner.build_decoder(binding)
    }

    async fn open(
        &self,
        database_id: [u8; 16],
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn rtdb_effects::Monotonic>,
    ) -> Result<Box<dyn UpstreamReader>, SourceFault> {
        let kind = self.inner.id();
        let site = CallSite::new("source", "open", format!("{kind:?}"));
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|_| transient_fault(kind))?;
        let reader = self
            .inner
            .open(database_id, binding, cursor, credential, connector, clock)
            .await?;
        if lose_ack {
            reader.close().await;
            return Err(transient_fault(kind));
        }
        Ok(Box::new(FaultyReader::new(
            reader,
            kind,
            self.consultation.clone(),
            self.process.clone(),
        )))
    }

    async fn probe(
        &self,
        binding: &OwnedBinding,
        cursor: Option<&Cursor>,
        credential: &TypedCredential,
        connector: &OutboundConnector,
        clock: &Arc<dyn rtdb_effects::Monotonic>,
    ) -> std::result::Result<ProbeOutcome, UpstreamOutage> {
        let kind = self.inner.id();
        let site = CallSite::new("source", "probe", format!("{kind:?}"));
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|_| transport_outage(kind))?;
        let outcome = self
            .inner
            .probe(binding, cursor, credential, connector, clock)
            .await?;
        if lose_ack {
            return Err(transport_outage(kind));
        }
        Ok(outcome)
    }

    async fn release(
        &self,
        lease: &UpstreamLease,
        credential: &TypedCredential,
        connector: &OutboundConnector,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        let kind = self.inner.id();
        let site = CallSite::new("source", "release", format!("{kind:?}"));
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|_| transport_outage(kind))?;
        let outcome = self.inner.release(lease, credential, connector).await?;
        if lose_ack {
            return Err(transport_outage(kind));
        }
        Ok(outcome)
    }
}
