use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use bytes::BufMut;
use prost::{Message, encoding::{WireType, btree_map, encode_key, encode_varint, encoded_len_varint, key_len, string}};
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

fn encode(prefix: &str, bytes: &[u8]) -> String {
    // Unpadded base64 adds one byte for each complete or partial group of three.
    let mut token = String::with_capacity(prefix.len() + bytes.len() + bytes.len().div_ceil(3));
    token.push_str(prefix);
    URL_SAFE_NO_PAD.encode_string(bytes, &mut token);
    token
}

fn decode<M: Message + Default>(prefix: &str, token: &str) -> Result<M> {
    let payload = token.strip_prefix(prefix).ok_or_else(|| invalid("Wrong token identity"))?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).map_err(invalid)?;
    let wire = M::decode(bytes.as_slice()).map_err(invalid)?;
    if !rtdb_value::canonical::is_encoding(&bytes, &wire.encode_to_vec()) { return Err(invalid("Noncanonical token payload")); }
    Ok(wire)
}

pub fn encode_tx_basis(basis: &TxBasis) -> String {
    let length = btree_map::encoded_len(string::encoded_len, |tag, ids| message_ids_len(tag, ids), 1, &basis.databases);
    let mut small = [0u8; 256];
    if let Some(bytes) = small.get_mut(..length) {
        write_tx_basis(basis, &mut &mut bytes[..]);
        return encode(TX_BASIS, bytes);
    }
    let mut bytes = Vec::with_capacity(length);
    write_tx_basis(basis, &mut bytes);
    encode(TX_BASIS, &bytes)
}

/// Let prost handle sorted map entries and omission of default keys and values.
/// The map value is a MessageIds submessage containing one packed int64 field.
fn write_tx_basis(basis: &TxBasis, output: &mut impl BufMut) {
    btree_map::encode(
        string::encode, string::encoded_len,
        |tag, ids, output| write_message_ids(tag, ids, output),
        |tag, ids| message_ids_len(tag, ids),
        1, &basis.databases, output,
    );
}

fn field_len(tag: u32, length: usize) -> usize {
    basis_step::framed_len(key_len(tag), encoded_len_varint(basis_step::length_word(length)), length)
}

fn packed_len(ids: &[TxId]) -> usize {
    ids.iter().map(|id| encoded_len_varint(basis_step::id_word(id.0))).fold(0, basis_step::append_width)
}

fn message_ids_len(tag: u32, ids: &[TxId]) -> usize {
    field_len(tag, field_len(1, packed_len(ids)))
}

fn write_message_ids(tag: u32, ids: &[TxId], output: &mut impl BufMut) {
    let packed = packed_len(ids);
    encode_key(tag, WireType::LengthDelimited, output);
    encode_varint(basis_step::length_word(field_len(1, packed)), output);
    encode_key(1, WireType::LengthDelimited, output);
    encode_varint(basis_step::length_word(packed), output);
    for id in ids {
        encode_varint(basis_step::id_word(id.0), output);
    }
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
    Ok(encode(TIME_BASIS, &proto::TimeBasis { databases }.encode_to_vec()))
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
    fn borrowed_partitions_match_prost_across_empty_entries_and_length_boundaries() {
        for count in [0, 1, 123, 127, 128, 245, 256, 16_384] {
            let tx = TxBasis { databases: BTreeMap::from([
                (String::new(), Vec::new()),
                ("empty".into(), Vec::new()),
                ("partitions".into(), vec![TxId(0); count]),
                ("é".into(), [i64::MIN, -1, 0, 127, 128, i64::MAX].map(TxId).to_vec()),
            ]) };
            let expected = proto::TxBasis {
                databases: tx.databases.iter().map(|(name, ids)| (
                    name.clone(), proto::MessageIds { message_ids: ids.iter().map(|id| id.0).collect() },
                )).collect(),
            };
            let token = encode_tx_basis(&tx);
            assert_eq!(token, format!("{TX_BASIS}{}", URL_SAFE_NO_PAD.encode(expected.encode_to_vec())));
            assert_eq!(token.capacity(), token.len());
            assert_eq!(decode_tx_basis(&token).unwrap(), tx);
        }
    }

    #[test]
    fn prefixed_tokens_fill_their_output_for_every_base64_remainder() {
        for size in [0, 1, 2, 3, 4, 1024, 1025, 1026] {
            let bytes = vec![0xfb; size];
            let token = encode(TIME_BASIS, &bytes);
            assert_eq!(token, format!("{TIME_BASIS}{}", URL_SAFE_NO_PAD.encode(bytes)));
            assert_eq!(token.len(), token.capacity());
        }
    }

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
            assert_eq!(decode_time_basis(&encode(TIME_BASIS, &wire.encode_to_vec())).unwrap_err().code, rtdb_value::errors::INVALID_BASIS);
        }
    }
}
