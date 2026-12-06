use bytes::Bytes;
use logkeeper_contract::{Head, Lsn, Refusal, Versioned, WriteError, WriteResult};

use crate::{DatabaseLog, scoped_head::HeadObservation};

const TAG: &[u8] = b"rtdb/restorable-floor/v1\0";

/// The inclusive restore boundary in the head annex.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestorableFloor {
    pub position: u64,
    pub time_micros: Option<i64>,
}

impl RestorableFloor {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        Self::decode(&head.annex).ok_or(Refusal::Corrupted)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() { return Some(Self::default()); }
        let (position, time) = bytes.strip_prefix(TAG)?.split_first_chunk::<8>()?;
        let position = u64::from_be_bytes(*position);
        if position == 0 { return None; }
        let time_micros = match time {
            [] => None,
            bytes => Some(i64::from_be_bytes(bytes.try_into().ok()?)),
        };
        Some(Self { position, time_micros })
    }

    fn encode(self) -> Bytes {
        let mut bytes = TAG.to_vec();
        bytes.extend_from_slice(&self.position.to_be_bytes());
        if let Some(time) = self.time_micros { bytes.extend_from_slice(&time.to_be_bytes()); }
        bytes.into()
    }
}

impl DatabaseLog {
    /// Commits the inclusive boundary before a caller can retire its prefix.
    /// A competing seal preserves the annex. Reapply the raise against the
    /// winning version, or use a boundary already raised by another caller.
    pub async fn raise_restorable_floor(
        &self, mut observed: HeadObservation, floor: RestorableFloor,
    ) -> WriteResult<Versioned<Head>> {
        let epoch = observed.writer_epoch;
        let original = observed.head.clone();
        for _ in 0..8 {
            let head = observed.head;
            let current = RestorableFloor::from_head(&head)?;
            if current.position >= floor.position { return Ok(head); }
            if matches!(head.value, Head::End { .. }) {
                return Err(Refusal::Ended { current: Box::new(head) }.into());
            }
            // A new writer can admit pins. A proposal from the previous
            // writer's fold must be recomputed under that writer's authority.
            let same_authority = if self.scoped_heads.is_some() {
                observed.writer_epoch == epoch
            } else {
                head.version == original.version || head.differs_only_by_annex(&original)
            };
            let directly_parked = matches!(original.value, Head::Hot { .. })
                && matches!(head.value, Head::Cold(..))
                && original.version.0.checked_add(1) == Some(observed.last_seal.0);
            if !same_authority && !directly_parked {
                return Err(Refusal::HeadMoved { current: Box::new(head) }.into());
            }
            if matches!(head.value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) if through < Lsn(floor.position)) {
                return Err(Refusal::InvalidBasis.into());
            }
            match self.heads.set_annex(&self.db, head.version, floor.encode()).await {
                Ok(committed) if RestorableFloor::from_head(&committed)?.position >= floor.position => return Ok(committed),
                Ok(_) => return Err(Refusal::Corrupted.into()),
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) => observed = self.observe_head().await?,
                Err(error @ WriteError::Unknown(_)) => {
                    // A read-back of a committed raise is sufficient to retire its prefix.
                    observed = self.observe_head().await.map_err(|_| error)?;
                }
                Err(error) => return Err(error),
            }
        }
        Err(Refusal::Busy.into())
    }
}
