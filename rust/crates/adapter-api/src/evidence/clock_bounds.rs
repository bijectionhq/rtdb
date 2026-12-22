//! The pool signer's seal over conservative X-7 keeper clock uncertainty bounds
//! (`policy_floor ∪ observed_clock_bounds`) accompanying cut-bearing replies.
//!
//! Ordinary committed-only clients without idle beacons read these bounds from
//! `ReadPage`, `PinFeedReply`, and `PlaceCensusReply` so read leases and named
//! hold renewal windows never fall back to a narrow default.
//!
//! On capability-chain routes, the pool signer signs a COSE_Sign1 envelope under
//! `"rtdb.data.v1/clock-bounds/v1"` binding the signer's activation, cell, pool,
//! database id, cut position, optional cut timestamp, and validated
//! [`ClockBounds`]. Configured-principal routes leave `seal` empty.

use bytes::Bytes;
use minicbor::{Decoder, Encoder, data::Type};
use rtdb_crypto::signed::{Signable, Signed, SigningDomain};
use rtdb_trust::capability::{PoolSigner, PoolSignerSlot};
use rtdb_value::{
    error::{Anomaly, Code, IncorrectKind, Kind, Result},
    lapse::ClockBounds,
};

use crate::data::v1 as proto;

const CLOCK_BOUNDS_SEAL: Code =
    Code::new("rtdb.adapter/clock-bounds-seal", Kind::Incorrect(IncorrectKind::Invalid));

/// What the pool signer signs for conservative clock bounds on one cut-bearing reply.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClockBoundsSeal {
    /// The pool signer's activation version.
    pub activation: u64,
    pub cell: String,
    pub pool: String,
    pub database_id: [u8; 16],
    pub cut_position: u64,
    pub cut_time_micros: Option<i64>,
    pub max_behind_us: u64,
    pub max_ahead_us: u64,
    pub max_rate_ppm: u32,
}

impl ClockBoundsSeal {
    pub fn clock_bounds(&self) -> Option<ClockBounds> {
        ClockBounds::new(self.max_behind_us, self.max_ahead_us, self.max_rate_ppm)
    }
}

impl Signable for ClockBoundsSeal {
    const DOMAIN: SigningDomain = SigningDomain::ClockBounds;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        let encoded = buffer.array(9).and_then(|b| {
            b.u64(self.activation)?
                .str(&self.cell)?
                .str(&self.pool)?
                .bytes(&self.database_id)?
                .u64(self.cut_position)?;
            match self.cut_time_micros {
                Some(micros) => b.i64(micros)?,
                None => b.null()?,
            };
            b.u64(self.max_behind_us)?
                .u64(self.max_ahead_us)?
                .u32(self.max_rate_ppm)
        });
        encoded.expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(9) {
            return None;
        }
        let activation = decoder.u64().ok()?;
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let database_id: [u8; 16] = decoder.bytes().ok()?.try_into().ok()?;
        let cut_position = decoder.u64().ok()?;
        let cut_time_micros = if decoder.datatype().ok()? == Type::Null {
            decoder.null().ok()?;
            None
        } else {
            Some(decoder.i64().ok()?)
        };
        let max_behind_us = decoder.u64().ok()?;
        let max_ahead_us = decoder.u64().ok()?;
        let max_rate_ppm = decoder.u32().ok()?;
        (decoder.position() == bytes.len()).then_some(Self {
            activation,
            cell,
            pool,
            database_id,
            cut_position,
            cut_time_micros,
            max_behind_us,
            max_ahead_us,
            max_rate_ppm,
        })
    }
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(CLOCK_BOUNDS_SEAL, message)
}

/// Validates and decodes the scalar X-7 [`ClockBounds`] fields of `evidence`, without checking `seal`.
pub fn decode_bounds(evidence: &proto::ClockBoundsEvidence) -> Result<ClockBounds> {
    ClockBounds::new(evidence.max_behind_us, evidence.max_ahead_us, evidence.max_rate_ppm)
        .ok_or_else(|| invalid("Clock bounds evidence carries invalid X-7 bounds"))
}

/// Encodes validated `bounds` without a pool-signer seal (configured-principal routes only).
pub fn encode_unsealed(bounds: ClockBounds) -> Result<proto::ClockBoundsEvidence> {
    if !bounds.is_valid() {
        return Err(invalid("Cannot encode invalid X-7 clock bounds"));
    }
    Ok(proto::ClockBoundsEvidence {
        max_behind_us: bounds.max_behind_us,
        max_ahead_us: bounds.max_ahead_us,
        max_rate_ppm: bounds.max_rate_ppm,
        seal: Bytes::new(),
    })
}

/// Seals validated `bounds` for `cut` with `signer`, the pool signer of `pool` in `cell`.
pub fn seal(
    bounds: ClockBounds,
    cut: &proto::Cut,
    cell: &str,
    pool: &str,
    signer: &PoolSigner,
) -> Result<proto::ClockBoundsEvidence> {
    if !bounds.is_valid() {
        return Err(invalid("Cannot seal invalid X-7 clock bounds"));
    }
    let database_id: [u8; 16] = cut
        .database_id
        .as_ref()
        .try_into()
        .map_err(|_| invalid("Clock bounds cut has malformed database id"))?;
    let statement = ClockBoundsSeal {
        activation: signer.version(),
        cell: cell.to_owned(),
        pool: pool.to_owned(),
        database_id,
        cut_position: cut.position,
        cut_time_micros: cut.time_micros,
        max_behind_us: bounds.max_behind_us,
        max_ahead_us: bounds.max_ahead_us,
        max_rate_ppm: bounds.max_rate_ppm,
    };
    let seal = Bytes::from(Signed::sign(&statement, signer)?.into_bytes());
    Ok(proto::ClockBoundsEvidence {
        max_behind_us: bounds.max_behind_us,
        max_ahead_us: bounds.max_ahead_us,
        max_rate_ppm: bounds.max_rate_ppm,
        seal,
    })
}

/// Verifies `evidence`'s pool-signer seal against `cut` and `slot`, returning the validated
/// [`ClockBounds`] and signed [`ClockBoundsSeal`]. The expected scope comes from the authenticated root set.
pub fn verify(
    evidence: &proto::ClockBoundsEvidence,
    cut: &proto::Cut,
    slot: &PoolSignerSlot,
    cell: &str,
    pool: &str,
) -> Result<(ClockBounds, ClockBoundsSeal)> {
    let bounds = decode_bounds(evidence)?;
    let database_id: [u8; 16] = cut
        .database_id
        .as_ref()
        .try_into()
        .map_err(|_| invalid("Clock bounds cut has malformed database id"))?;
    let statement = Signed::<ClockBoundsSeal>::from_bytes(&evidence.seal)?.verify(slot.key())?;
    if statement.cell != cell
        || statement.pool != pool
        || statement.activation != slot.version()
        || statement.database_id != database_id
        || statement.cut_position != cut.position
        || statement.cut_time_micros != cut.time_micros
        || statement.max_behind_us != bounds.max_behind_us
        || statement.max_ahead_us != bounds.max_ahead_us
        || statement.max_rate_ppm != bounds.max_rate_ppm
    {
        return Err(invalid("The clock bounds seal does not bind the reply cut and bounds"));
    }
    Ok((bounds, statement))
}

/// Verifies an unsealed `evidence` payload on a configured-principal route, rejecting any
/// unexpected seal bytes or invalid X-7 bounds.
pub fn verify_unsealed(evidence: &proto::ClockBoundsEvidence) -> Result<ClockBounds> {
    if !evidence.seal.is_empty() {
        return Err(invalid("Unexpected pool seal on unsealed clock bounds evidence"));
    }
    decode_bounds(evidence)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(position: u64, time_micros: Option<i64>) -> proto::Cut {
        proto::Cut {
            database_id: Bytes::from_static(&[7; 16]),
            position,
            time_micros,
        }
    }

    #[test]
    fn clock_bounds_seal_round_trips_for_positive_and_genesis_cuts() {
        let signer = PoolSigner::new(3, &[9; 32]);
        let wide = ClockBounds::new(500_000, 10_000_000, 3_000).unwrap();

        for sample_cut in [cut(0, None), cut(42, Some(1_700_000_000_000_000))] {
            let evidence = seal(wide, &sample_cut, "cell-a", "pool-a", &signer).unwrap();
            let (verified_bounds, statement) = verify(&evidence, &sample_cut, &signer.slot(), "cell-a", "pool-a").unwrap();
            assert_eq!(verified_bounds, wide);
            assert_eq!(statement.activation, 3);
            assert_eq!(statement.cell, "cell-a");
            assert_eq!(statement.pool, "pool-a");
            assert_eq!(statement.database_id, [7; 16]);
            assert_eq!(statement.cut_position, sample_cut.position);
            assert_eq!(statement.cut_time_micros, sample_cut.time_micros);
            assert_eq!(ClockBoundsSeal::decode_cbor(&statement.encode_cbor()), Some(statement));
        }

        assert_ne!(ClockBoundsSeal::DOMAIN, crate::evidence::purge::PurgeSeal::DOMAIN);
        assert_ne!(ClockBoundsSeal::DOMAIN, crate::evidence::floors::FloorsSeal::DOMAIN);
        assert_ne!(ClockBoundsSeal::DOMAIN, crate::evidence::floors::RaiseSeal::DOMAIN);
        assert_ne!(ClockBoundsSeal::DOMAIN, crate::evidence::floors::RetainedFloorSeal::DOMAIN);
    }

    #[test]
    fn clock_bounds_seal_rejects_every_tampered_field_or_wrong_cut_or_key() {
        let signer = PoolSigner::new(1, &[5; 32]);
        let sample_cut = cut(12, Some(500_000));
        let bounds = ClockBounds::new(250_000, 4_000_000, 1_500).unwrap();
        let sealed = seal(bounds, &sample_cut, "cell", "pool", &signer).unwrap();

        assert!(verify(&sealed, &sample_cut, &signer.slot(), "other", "pool").is_err());
        assert!(verify(&sealed, &sample_cut, &signer.slot(), "cell", "other").is_err());

        let mut tampered_behind = sealed.clone();
        tampered_behind.max_behind_us = 100_000;
        assert!(verify(&tampered_behind, &sample_cut, &signer.slot(), "cell", "pool").is_err());

        let mut tampered_ahead = sealed.clone();
        tampered_ahead.max_ahead_us = 1_500_000;
        assert!(verify(&tampered_ahead, &sample_cut, &signer.slot(), "cell", "pool").is_err());

        let mut tampered_rate = sealed.clone();
        tampered_rate.max_rate_ppm = 500;
        assert!(verify(&tampered_rate, &sample_cut, &signer.slot(), "cell", "pool").is_err());

        assert!(verify(&sealed, &cut(13, Some(500_000)), &signer.slot(), "cell", "pool").is_err(), "wrong position");
        assert!(verify(&sealed, &cut(12, Some(500_001)), &signer.slot(), "cell", "pool").is_err(), "wrong time");
        assert!(verify(&sealed, &cut(12, None), &signer.slot(), "cell", "pool").is_err(), "missing time");
        let other_db = proto::Cut {
            database_id: Bytes::from_static(&[8; 16]),
            ..sample_cut.clone()
        };
        assert!(verify(&sealed, &other_db, &signer.slot(), "cell", "pool").is_err(), "wrong database");
        assert!(verify(&sealed, &sample_cut, &PoolSigner::new(2, &[5; 32]).slot(), "cell", "pool").is_err(), "wrong activation");
        assert!(verify(&sealed, &sample_cut, &PoolSigner::new(1, &[6; 32]).slot(), "cell", "pool").is_err(), "wrong key");

        let unsealed = encode_unsealed(bounds).unwrap();
        assert!(verify(&unsealed, &sample_cut, &signer.slot(), "cell", "pool").is_err(), "unsealed on hosted verify");
        assert_eq!(verify_unsealed(&unsealed).unwrap(), bounds);
        assert!(verify_unsealed(&sealed).is_err(), "sealed rejected by verify_unsealed");
    }

    #[test]
    fn clock_bounds_rejects_invalid_x7_bounds_on_encode_seal_and_verify() {
        let signer = PoolSigner::new(1, &[5; 32]);
        let sample_cut = cut(1, Some(100));
        let behind_gt_ahead = ClockBounds {
            max_behind_us: 2_000_000,
            max_ahead_us: 1_000_000,
            max_rate_ppm: 500,
        };
        let huge_rate = ClockBounds {
            max_behind_us: 0,
            max_ahead_us: 1_500_000,
            max_rate_ppm: 500_000,
        };
        for invalid_bounds in [behind_gt_ahead, huge_rate] {
            assert!(encode_unsealed(invalid_bounds).is_err());
            assert!(seal(invalid_bounds, &sample_cut, "cell", "pool", &signer).is_err());
            let wire = proto::ClockBoundsEvidence {
                max_behind_us: invalid_bounds.max_behind_us,
                max_ahead_us: invalid_bounds.max_ahead_us,
                max_rate_ppm: invalid_bounds.max_rate_ppm,
                seal: Bytes::new(),
            };
            assert!(decode_bounds(&wire).is_err());
            assert!(verify_unsealed(&wire).is_err());
            assert!(verify(&wire, &sample_cut, &signer.slot(), "cell", "pool").is_err());
        }
    }
}
