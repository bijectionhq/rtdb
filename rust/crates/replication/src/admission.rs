use rtdb_types::{Result, kernel::Digest};

use crate::admission_step::{Admission, TermFence, Verdict};
use crate::{PartitionLogs, ReplicaRecord};

pub(crate) struct AdmittedReplica {
    record: ReplicaRecord,
    chain: Digest,
}

impl AdmittedReplica {
    pub(crate) fn admitted_chain(&self) -> Digest {
        self.chain
    }

    pub(crate) async fn resolve_payload(self, logs: &PartitionLogs) -> Result<Self> {
        Ok(Self {
            record: logs.resolve_oversized(self.record).await?,
            chain: self.chain,
        })
    }

    pub(crate) async fn resolve_payload_fresh(self, logs: &PartitionLogs) -> Result<Self> {
        Ok(Self {
            record: logs.resolve_oversized_fresh(self.record).await?,
            chain: self.chain,
        })
    }

    pub(crate) async fn resolve_payload_fresh_detached(self, logs: &PartitionLogs) -> Result<Self> {
        Ok(Self {
            record: logs.resolve_oversized_fresh_detached(self.record).await?,
            chain: self.chain,
        })
    }

    pub(crate) async fn resolve_payload_for_readback(
        self,
        logs: &PartitionLogs,
        expected: Option<crate::readback_identity::ReplicaFingerprint>,
    ) -> Result<Self> {
        Ok(Self {
            record: logs
                .resolve_oversized_for_readback(self.record, expected)
                .await?,
            chain: self.chain,
        })
    }
}

impl std::ops::Deref for AdmittedReplica {
    type Target = ReplicaRecord;

    fn deref(&self) -> &ReplicaRecord {
        &self.record
    }
}

impl TermFence {
    pub(crate) fn admit_record(
        &mut self,
        record: ReplicaRecord,
        previous: Digest,
    ) -> Result<(Admission, Option<AdmittedReplica>)> {
        let admission = self.admit(record.envelope.term, record.envelope.term_sequence)?;
        let admitted = (admission.verdict == Verdict::Apply).then(|| {
            let chain = record.link.map_or(previous, |(_, stored)| {
                rtdb_fold::digest::chain_link(previous, stored)
            });
            AdmittedReplica { record, chain }
        });
        Ok((admission, admitted))
    }
}
