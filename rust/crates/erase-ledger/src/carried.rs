//! What a certified recovery image tells of the source's open erases, and where the replacement's Cell keeps it.
//!
//! The ledger of a lost region is gone, so nobody there can say what was erased. The image of a database therefore carries
//! each of its erases that has no receipt yet ([`open_erases`]): its position, its times, its operations, and what it took
//! from the holds with each hold as a digest. No unit in clear, no name and no asker is in it. The base object holds the
//! list, so the certificate covers it.
//!
//! The import records each of them that the replacement was born masked under ([`CarriedErases`]). The receipt then rests on
//! the statement that the lost region is destroyed. Without that statement the erase stays pending.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::{register::{RegisterStore, unsettled}, value_envelope::{decode_value, encode_value}};
use rtdb_typed::held_losses::HeldLosses;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Code, FaultKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::erase_ledger::{ActiveErases, Entry, MaskingMarks, active_erases, unmarked_domain, written_entry};

const CARRIED_ERASE: Code = Code::new("rtdb.erasure/carried-erase", Kind::Fault(FaultKind::CorruptObject));
const FORMAT: u32 = 1;

fn malformed(message: &'static str) -> Anomaly { Anomaly::from_code(CARRIED_ERASE, message) }

/// An erase that its issuer committed and that had no receipt when the image was made.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CarriedErase {
    pub position: u64,
    pub t_e: Timestamp,
    pub requested_at: Option<Timestamp>,
    pub erase_by: Timestamp,
    /// Never empty.
    pub erase_ordinals: BTreeSet<u32>,
    /// Each hold is a digest ([`HeldLosses::digested`]).
    pub held_losses: BTreeMap<u32, HeldLosses>,
    /// [`units_digest`] of the units that the erase closed.
    pub units: [u8; 32],
}

/// One digest over a set of unit digests, so that the record names no unit that a reader could look for.
pub fn units_digest(units: &BTreeSet<[u8; 32]>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.carried-erase.units.v1\0");
    for unit in units { hash.update(unit); }
    hash.finalize().into()
}

impl CarriedErase {
    fn of(issuer: Uuid, position: u64, entry: Entry) -> Self {
        Self {
            position, t_e: entry.t_e, requested_at: entry.requested_at, erase_by: entry.erase_by, erase_ordinals: entry.erase_ordinals,
            held_losses: entry.held_losses.into_iter().map(|(ordinal, losses)| (ordinal, losses.digested(issuer.into_bytes()))).collect(),
            units: units_digest(&entry.units.into_iter().collect()),
        }
    }

    /// Whether `closures`, under which a replacement was born, hold this erase of `issuer` with every unit it closed. Without
    /// that the replacement's own files can hold its rows, and no statement about the lost region says anything of them.
    pub fn is_masked_by(&self, issuer: Uuid, closures: &[AppliedClosure]) -> bool {
        closures.iter().any(|closure| {
            closure.issuer == issuer && closure.position == self.position && closure.erase.t_e == self.t_e
                && closure.erase.erase_by == self.erase_by && units_digest(&closure.erase.units) == self.units
        })
    }

    fn check(&self) -> Result<()> {
        if self.erase_ordinals.is_empty() || !self.held_losses.values().all(HeldLosses::holds_digested) {
            return Err(malformed("A carried erase names no operation or a hold in clear"));
        }
        Ok(())
    }
}

/// Reads the list of an image, ascending by position.
pub fn decode(bytes: &[u8]) -> Result<Vec<CarriedErase>> {
    let erases: Vec<CarriedErase> = decode_value(FORMAT, bytes)?;
    if !erases.is_sorted_by(|a, b| a.position < b.position) { return Err(malformed("The erases of an image are not in order")); }
    for erase in &erases { erase.check()?; }
    Ok(erases)
}

fn encode(erases: &[CarriedErase]) -> Result<Vec<u8>> { encode_value(FORMAT, &erases) }

/// The erases that `issuer` committed at or below `through` and that have no receipt, encoded for its image. An image that
/// cannot name them all is not made: a ledger that lost an entry is an error, and so is a list of more than `room` bytes.
/// An erase above the mark was not acknowledged yet, and the next image carries it.
pub async fn open_erases(
    store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, issuer: Uuid, through: Version, room: u64,
) -> Result<Vec<u8>> {
    // Read before the listing, so the listing holds each entry that the mark counts.
    let acknowledged = match marks {
        Some(marks) => marks.read(issuer).await?.erase,
        None => None,
    };
    let ActiveErases { listed, short, .. } = active_erases(store, domain, marks, issuer).await?;
    if let Some(short) = short { return Err(short); }
    let mut open = Vec::new();
    for position in listed.to_vec().into_iter().filter(|position| *position <= through.0 && Some(*position) <= acknowledged) {
        let archive = marks.ok_or_else(|| unmarked_domain(issuer))?.purge_archive(store);
        if archive.read(issuer, position).await?.is_some() { continue; }
        let entry = match written_entry(store, domain, issuer, position).await {
            Ok(Some(entry)) => entry,
            Ok(None) => return Err(Anomaly::from_code(crate::errors::ERASE_LEDGER, "An open erase lost its ledger entry while an image was made")),
            // Only an erase with a receipt is retired.
            Err(error) if error.code == crate::errors::ERASE_RETIRED => continue,
            Err(error) => return Err(error),
        };
        // An entry for another member's erase has no receipt of its own.
        if entry.erase_ordinals.is_empty() || !entry.resolves.is_empty() || entry.part_of.is_some() { continue; }
        open.push(CarriedErase::of(issuer, position, entry));
    }
    let encoded = encode(&open)?;
    if encoded.len() as u64 > room {
        return Err(Anomaly::from_code(crate::errors::ERASE_LEDGER_BUDGET, "The open erases of a database do not fit into its recovery image"));
    }
    Ok(encoded)
}

/// Passive access to what the images brought here, by the issuer that was lost. Each record is written once, and it outlives
/// the replacement as a receipt does.
pub struct CarriedErases<'a> {
    registers: &'a RegisterStore,
    domain: &'a str,
}

impl<'a> CarriedErases<'a> {
    pub(crate) fn new(registers: &'a RegisterStore, domain: &'a str) -> Self { Self { registers, domain } }

    fn key(&self, issuer: Uuid, position: u64) -> Result<String> {
        component("domain", self.domain)?;
        Ok(format!("erase-carried/{}/{}/{position:016x}", self.domain, issuer.simple()))
    }

    pub async fn read(&self, issuer: Uuid, position: u64) -> Result<Option<CarriedErase>> {
        let Some(record) = read::<CarriedErase>(self.registers, &self.key(issuer, position)?).await? else { return Ok(None) };
        if record.value.position != position { return Err(malformed("The record of a carried erase names another position")); }
        record.value.check()?;
        Ok(Some(record.value))
    }

    /// Stores `erase` where nothing stands. The record of the same erase that stands already stays, and another one is refused.
    pub async fn record(&self, issuer: Uuid, erase: &CarriedErase) -> Result<()> {
        erase.check()?;
        let key = self.key(issuer, erase.position)?;
        if cas(self.registers, &key, None, erase).await?.applied().is_some() { return Ok(()); }
        match self.read(issuer, erase.position).await? {
            Some(standing) if standing == *erase => Ok(()),
            Some(_) => Err(malformed("Two images tell different things of one erase")),
            None => Err(unsettled(&key)),
        }
    }
}

#[cfg(test)]
mod tests {
    use rtdb_keys::family_head::recovery::family_state::FamilyEraseEffect;
    use rtdb_log::terminal_register::Registers;

    use super::*;

    const ISSUER: Uuid = Uuid::from_u128(7);

    fn carried(position: u64) -> CarriedErase {
        let mut entry = crate::purge_archive::tests::entry(ISSUER);
        entry.units = vec![[1; 32], [2; 32]];
        CarriedErase::of(ISSUER, position, entry)
    }

    /// Unrun.
    #[test]
    fn the_list_of_an_image_reads_back_and_is_refused_out_of_order_or_without_an_operation() {
        let list = vec![carried(3), carried(8)];
        assert_eq!(decode(&encode(&list).unwrap()).unwrap(), list);
        assert_eq!(decode(&encode(&[]).unwrap()).unwrap(), Vec::new());
        assert!(decode(&encode(&[carried(8), carried(3)]).unwrap()).is_err());
        assert!(decode(&encode(&[carried(3), carried(3)]).unwrap()).is_err());
        assert!(decode(&encode(&[CarriedErase { erase_ordinals: BTreeSet::new(), ..carried(3) }]).unwrap()).is_err());
        assert!(decode(b"").is_err());
    }

    /// Unrun.
    #[test]
    fn a_replacement_answers_only_for_the_exact_erase_that_it_was_born_masked_under() {
        let erase = carried(3);
        let closure = AppliedClosure {
            issuer: ISSUER, position: 3,
            erase: FamilyEraseEffect { t_e: erase.t_e, erase_by: erase.erase_by, inflight_micros: 1, units: [[1; 32], [2; 32]].into() },
        };
        assert!(erase.is_masked_by(ISSUER, std::slice::from_ref(&closure)));
        assert!(!erase.is_masked_by(ISSUER, &[]));
        assert!(!erase.is_masked_by(Uuid::from_u128(8), std::slice::from_ref(&closure)));
        assert!(!carried(4).is_masked_by(ISSUER, std::slice::from_ref(&closure)));
        let short = AppliedClosure { erase: FamilyEraseEffect { units: [[1; 32]].into(), ..closure.erase.clone() }, ..closure };
        assert!(!erase.is_masked_by(ISSUER, &[short]), "a unit that the replacement does not mask");
    }

    /// Unrun.
    #[tokio::test]
    async fn the_first_record_of_an_erase_stays() {
        let registers = Registers::in_memory();
        let erases = CarriedErases::new(registers.objects(), "domain");
        assert_eq!(erases.read(ISSUER, 3).await.unwrap(), None);
        erases.record(ISSUER, &carried(3)).await.unwrap();
        erases.record(ISSUER, &carried(3)).await.unwrap();
        let other = CarriedErase { t_e: Timestamp(11), ..carried(3) };
        assert!(erases.record(ISSUER, &other).await.is_err());
        assert_eq!(erases.read(ISSUER, 3).await.unwrap(), Some(carried(3)));
        assert_eq!(erases.read(Uuid::from_u128(8), 3).await.unwrap(), None);
    }
}
