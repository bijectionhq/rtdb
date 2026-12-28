#[path = "delivery_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod delivery_step;

use std::{future::Future, sync::Arc};
use rtdb_adapter_feeds::{read::ReadAdmission, read_capture::{CapturedHead, UnopenedHead}};
use rtdb_domain::region_answer::RegionServed;
use rtdb_domain::relay::relay_witness::RelayWitness;
use rtdb_unit_store::{HeldView, ReadContext};
use rtdb_value::error::Result;
use super::{head_choice::same_masks, read_progress::InflightBasis};
use adapter::AdapterReadDelivery;
use rtdb_value::error::Anomaly;

pub mod adapter;
pub mod cleared;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod origin;
pub use origin::origin_witness;

/// The relay witness as one metadata value, `floor/ceiling/deadline` in signed decimal µs (the routed unary answer's
/// response header and the ingress forwarding header). Peer Changes frames use a private prefix.
pub fn relay_witness_header(witness: &RelayWitness) -> String {
    format!("{}/{}/{}", witness.floor_us, witness.ceiling_us, witness.deadline_us)
}

/// Parses [`relay_witness_header`]'s form; anything else is no witness, and a hop with no witness is refused.
pub fn parse_relay_witness_header(value: &str) -> Option<RelayWitness> {
    let mut parts = value.as_bytes().split(|&byte| delivery_step::separator(byte));
    let (floor_us, ceiling_us, deadline_us) = delivery_step::complete_header(
        relay_time(parts.next()?)?, relay_time(parts.next()?)?, relay_time(parts.next()?)?,
        parts.next().is_some(),
    )?;
    Some(RelayWitness { floor_us, ceiling_us, deadline_us })
}

// Accumulate signed digits so the magnitude of i64::MIN never has to fit in i64.
fn relay_time(field: &[u8]) -> Option<i64> {
    let (negative, start) = delivery_step::field_start(*field.first()?);
    if !delivery_step::has_digits(field.len(), start) { return None; }
    field[start..].iter().try_fold(0, |value, &byte| delivery_step::append_digit(value, byte, negative))
}

/// Rechecks the speculative answer's admitted generation, floor and committed mask.
pub(crate) struct SpeculativeReadRelease {
    pub(crate) database: Arc<crate::DatabaseHandle>,
    pub(crate) generation: rtdb_storage_encoding::coord::SpeculativeGeneration,
    pub(crate) position: u64,
    pub(crate) epoch: Option<u64>,
    pub(crate) pool: Option<String>,
    pub(crate) mask: [u8; 32],
}

impl SpeculativeReadRelease {
    pub(crate) async fn require_current(&self) -> Result<rtdb_domain::region_answer::RegionServed> {
        let (current, region) = self.database.admit_speculative_read(self.generation, self.position, self.epoch, self.pool.as_deref()).await?;
        if !same_masks(&current.family_closure().read_fingerprint(), &self.mask) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The speculative read missed a committed erasure; re-open it"));
        }
        Ok(region)
    }
}

pub(crate) fn interrupted() -> Anomaly {
    Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled")
}

enum ReadBasis {
    Committed {
        database: Arc<super::DatabaseHandle>,
        basis: InflightBasis,
    },
    Speculative(SpeculativeReadRelease),
}

#[async_trait::async_trait]
impl AdapterReadDelivery for ReadBasis {
    async fn grant(&self, cancellation: &tokio_util::sync::CancellationToken) -> Result<RegionServed> {
        cancellation.run_until_cancelled(async {
            match self {
                Self::Committed { database, basis } => {
                    database.require_current_family(basis).await?;
                    database.check_erased_since(basis).await
                }
                Self::Speculative(read) => read.require_current().await,
            }
        }).await.ok_or_else(interrupted)?
    }
}

impl super::DatabaseHandle {
    /// Hold the masked snapshot for the read and retain its exact basis for subsequent checks.
    pub(crate) async fn protected_answer<T, F>(
        self: &Arc<Self>, admission: &ReadAdmission, head: UnopenedHead,
        speculative: Option<SpeculativeReadRelease>,
        read: impl FnOnce(Arc<CapturedHead>, ReadContext) -> F,
    ) -> Result<(T, Arc<dyn AdapterReadDelivery>)>
    where
        F: Future<Output = Result<T>>,
    {
        let head = Arc::new(admission.mask(&head));
        let basis = match speculative {
            Some(read) => {
                read.require_current().await?;
                ReadBasis::Speculative(read)
            }
            None => ReadBasis::Committed {
                database: Arc::clone(self), basis: InflightBasis::of(&*head),
            },
        };
        let context = ReadContext::foreground().with_held_view(HeldView::new(head.clone()));
        let value = read(head, context).await.map_err(|error| rtdb_budget::memory::end_of_read(error, false))?;
        Ok((value, Arc::new(basis)))
    }
}

#[test]
fn origin_deadline_uses_the_floor_and_refuses_overflow() {
    let floor = i64::MAX - 30_000_000;
    let ceiling = floor + 1;
    assert_eq!(origin_witness(floor, ceiling), Some(RelayWitness {
        floor_us: floor, ceiling_us: ceiling, deadline_us: i64::MAX,
    }));
    assert_eq!(origin_witness(floor + 1, ceiling), None);
}

#[test]
fn relay_header_accepts_exactly_three_signed_decimal_fields() {
    let witness = parse_relay_witness_header("-9223372036854775808/+000/9223372036854775807").unwrap();
    assert_eq!((witness.floor_us, witness.ceiling_us, witness.deadline_us), (i64::MIN, 0, i64::MAX));
    assert_eq!(relay_witness_header(&witness), "-9223372036854775808/0/9223372036854775807");
    for invalid in [
        "-9223372036854775809/0/1", "1/0/9223372036854775808", "1/2", "1/2/3/",
        "/2/3", "1/+/3", "1/2/-", "1/ 2/3", "1/2/3\n", "1/2/٣",
    ] {
        assert!(parse_relay_witness_header(invalid).is_none());
    }
}
