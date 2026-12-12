//! Wire transport of a custody cover and admission against the installation's verifier.

use rtdb_history::edep::{CoverFloorVerifier, EdepCoverStamp, EdepEntry, SurvivorPrefix};
use rtdb_value::error::{Anomaly, Result};

use crate::data::v1::{EdepStamp, edep_stamp};

pub fn admit(stamp: Option<&EdepStamp>, verifier: Option<&CoverFloorVerifier>) -> Result<Option<EdepCoverStamp>> {
    let Some(stamp) = stamp else { return Ok(None) };
    let floor = if stamp.c > 0 {
        let (Some(verifier), Some(envelope)) = (verifier, stamp.floor_witness.as_deref()) else {
            return Err(rtdb_crypto::cover_floor::floor_unwitnessed());
        };
        Some(verifier.admit(envelope)?)
    } else {
        None
    };
    if stamp.entries.len() > rtdb_history::edep::MAX_EDEP_ENTRIES {
        return Err(Anomaly::from_code(rtdb_history::errors::INVALID_ENTRY,
            "An erasure dependency exceeds the four-entry cap"));
    }
    let entries = stamp.entries.iter().map(|entry| {
        let depth = u8::try_from(entry.depth).map_err(|_| {
            Anomaly::from_code(rtdb_history::errors::INVALID_ENTRY, "Invalid survivor prefix depth")
        })?;
        Ok(EdepEntry { prefix: SurvivorPrefix::new(entry.bits, depth)?, version: entry.version })
    }).collect::<Result<Vec<_>>>()?;
    EdepCoverStamp::from_client(stamp.c, &entries, floor.as_ref()).map(Some)
}

pub fn encode(stamp: &EdepCoverStamp) -> EdepStamp {
    EdepStamp {
        c: stamp.c(),
        entries: stamp.entries().iter().map(|entry| edep_stamp::Entry {
            bits: entry.prefix.bits(), depth: u32::from(entry.prefix.depth()), version: entry.version,
        }).collect(),
        floor_witness: stamp.witness().map(|floor| floor.recorded().signed_floor.clone().into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edep_wire_refuses_a_positive_floor_without_an_admitted_witness() {
        let input = EdepStamp { c: 1, floor_witness: Some(vec![1].into()), ..Default::default() };
        assert_eq!(admit(Some(&input), None).unwrap_err().code, rtdb_crypto::cover_floor::floor_unwitnessed().code);
        let empty = admit(Some(&EdepStamp::default()), None).unwrap().unwrap();
        assert_eq!(encode(&empty), EdepStamp::default());
        assert_eq!(admit(None, None).unwrap(), None);
    }
}
