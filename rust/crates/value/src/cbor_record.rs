//! The one reader of a record that serde writes as CBOR.
//!
//! A record is one value and nothing behind it. `ciborium::from_reader` alone takes a value off the front and is silent
//! about the rest, so a record with bytes added would mean the same as the one that was written. A value that other bytes
//! follow by design, as the checkpoint in a root, is not a record: its owner reads it off the front itself.

#[path = "cbor_record_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cbor_record_w43_step;

/// The value that `bytes` hold, if they hold one value of this type and end with it. The owner of the record says in its
/// own error that the record is damaged, and takes the text for the reason.
pub fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    let mut rest = bytes;
    let value = ciborium::from_reader(&mut rest).map_err(|error| error.to_string())?;
    cbor_record_w43_step::record_end(rest.len())
        .map_err(|remaining| format!("{remaining} bytes follow the value of a record"))?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::decode;

    #[test]
    fn a_record_is_one_value_and_nothing_behind_it() {
        let mut bytes = Vec::new();
        ciborium::into_writer(&(7u64, "text"), &mut bytes).unwrap();
        assert_eq!(decode::<(u64, String)>(&bytes), Ok((7, "text".to_owned())));
        for tail in [[0].as_slice(), [0xf6].as_slice(), bytes.as_slice()] {
            let longer = [bytes.as_slice(), tail].concat();
            assert!(decode::<(u64, String)>(&longer).is_err(), "{tail:?} follows");
        }
        for end in 0..bytes.len() {
            assert!(decode::<(u64, String)>(&bytes[..end]).is_err(), "cut at {end}");
        }
    }
}
