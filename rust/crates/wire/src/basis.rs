use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use prost::Message;
use rtdb_storage_encoding::position::{TimeBasis, TxBasis, TxId};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::instant_text::Instant};

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.format.basis.rs"));
}

#[path = "basis_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_step;

const TX_BASIS: &str = "rtdb-tx-basis-v1:";
const TIME_BASIS: &str = "rtdb-time-basis-v1:";

fn encode(prefix: &str, body: impl Message) -> String {
    format!("{prefix}{}", URL_SAFE_NO_PAD.encode(body.encode_to_vec()))
}

fn decode<M: Message + Default>(prefix: &str, token: &str) -> Result<M> {
    let payload = token.strip_prefix(prefix).ok_or_else(|| invalid("Wrong token identity"))?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).map_err(invalid)?;
    let wire = M::decode(bytes.as_slice()).map_err(invalid)?;
    if !rtdb_value::canonical::is_encoding(&bytes, &wire.encode_to_vec()) { return Err(invalid("Noncanonical token payload")); }
    Ok(wire)
}

pub fn encode_tx_basis(basis: &TxBasis) -> String {
    let wire = proto::TxBasis {
        databases: basis.databases.iter().map(|(name, ids)| (
            name.clone(), proto::MessageIds { message_ids: ids.iter().map(|id| id.0).collect() }
        )).collect(),
    };
    encode(TX_BASIS, wire)
}

pub fn decode_tx_basis(token: &str) -> Result<TxBasis> {
    let wire: proto::TxBasis = decode(TX_BASIS, token)?;
    Ok(TxBasis { databases: wire.databases.into_iter()
        .map(|(name, ids)| (name, ids.message_ids.into_iter().map(TxId).collect())).collect() })
}

fn supported(seconds: i64) -> Result<i64> {
    if basis_step::is_supported(seconds) { Ok(seconds) } else { Err(invalid("Instant is outside the supported range")) }
}

fn write_time(time: Instant) -> Result<prost_types::Timestamp> {
    Ok(prost_types::Timestamp { seconds: supported(time.seconds())?, nanos: basis_step::written_nanos(time.nanos()) })
}

fn read_time(time: prost_types::Timestamp) -> Result<Instant> {
    let seconds = supported(time.seconds)?;
    let nanos = basis_step::read_nanos(time.nanos).ok_or_else(|| invalid("out of range integral type conversion attempted"))?;
    Instant::new(seconds, nanos).map_err(invalid)
}

/// Refuses an instant that [`decode_time_basis`] would refuse.
pub fn encode_time_basis(basis: &TimeBasis) -> Result<String> {
    let databases = basis.databases.iter().map(|(name, times)| {
        let system_times = times.iter().map(|time| Ok(proto::SystemTime {
            instant: time.map(write_time).transpose()?,
        })).collect::<Result<_>>()?;
        Ok((name.clone(), proto::SystemTimes { system_times }))
    }).collect::<Result<_>>()?;
    Ok(encode(TIME_BASIS, proto::TimeBasis { databases }))
}

pub fn decode_time_basis(token: &str) -> Result<TimeBasis> {
    let wire: proto::TimeBasis = decode(TIME_BASIS, token)?;
    let databases = wire.databases.into_iter().map(|(name, times)| {
        let times = times.system_times.into_iter().map(|time| time.instant.map(read_time).transpose()).collect::<Result<Vec<_>>>()?;
        Ok((name, times))
    }).collect::<Result<_>>()?;
    Ok(TimeBasis { databases })
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::INVALID_BASIS, format!("Invalid basis: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn await_tokens_keep_partition_order() {
        let tx = TxBasis { databases: BTreeMap::from([("xtdb".into(), vec![TxId(0), TxId(42)])]) };
        assert_eq!(decode_tx_basis(&encode_tx_basis(&tx)).unwrap(), tx);
        assert!(decode_tx_basis("invalid%%").is_err());
    }

    const SUPPORTED_SECONDS: std::ops::RangeInclusive<i64> = -31_557_014_167_219_200..=31_556_889_864_403_199;

    #[test]
    fn time_basis_distinguishes_unassigned_time_from_the_unix_epoch() {
        let basis = TimeBasis { databases: BTreeMap::from([
            ("a".to_owned(), vec![None, Some(Instant::new(0, 0).unwrap())]),
            ("b".to_owned(), vec![Some(Instant::new(-3, 5).unwrap())]),
        ]) };
        let token = encode_time_basis(&basis).unwrap();
        assert_eq!(decode_time_basis(&token).unwrap(), basis);
        for seconds in [i64::MIN, *SUPPORTED_SECONDS.start() - 1, *SUPPORTED_SECONDS.end() + 1] {
            let times = vec![Some(Instant::new(seconds, 0).unwrap())];
            assert!(encode_time_basis(&TimeBasis { databases: BTreeMap::from([("a".to_owned(), times)]) }).is_err());
        }
        assert!(decode_time_basis(&format!("{token}=")).is_err());
    }

    #[test]
    fn basis_tokens_require_their_own_rtdb_identity() {
        let time = encode_time_basis(&TimeBasis::default()).unwrap();
        let transactions = encode_tx_basis(&TxBasis { databases: BTreeMap::new() });
        assert!(decode_tx_basis(&time).is_err());
        assert!(decode_time_basis(&transactions).is_err());
        assert!(decode_time_basis("ChAKBHh0ZGISCAoGCIDCr/AF").is_err());
    }

    #[test]
    fn a_time_basis_refuses_noncanonical_nanos_and_out_of_range_times() {
        for (seconds, nanos) in [(0, -1), (0, 1_000_000_000), (i64::MAX, 0)] {
            let time = proto::SystemTime { instant: Some(prost_types::Timestamp { seconds, nanos }) };
            let wire = proto::TimeBasis {
                databases: BTreeMap::from([("db".to_owned(), proto::SystemTimes { system_times: vec![time] })]),
            };
            assert_eq!(decode_time_basis(&encode(TIME_BASIS, wire)).unwrap_err().code, rtdb_value::errors::INVALID_BASIS);
        }
    }
}
