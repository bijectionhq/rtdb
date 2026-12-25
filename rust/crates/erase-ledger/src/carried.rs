//! What a certified recovery image tells of the source's open erases, and where the replacement's Cell keeps it.
//!
//! The ledger of a lost region is gone, so nobody there can say what was erased. The image of a database therefore carries
//! each of its erases that has no receipt yet ([`open_erases`]): its position, its times, its operations, and what it took
//! from the holds with each hold as a digest. No unit in clear, no name and no asker is in it. The base object holds the
//! list, so the certificate covers it.
//!
//! It also names each open erase that an entry of the source resolved or continued, and each open erase of a native transaction,
//! which has no operation ([`naming::names`]). The entry that names the rows is lost with the region too, and files of the source
//! can still hold them. The replacement keeps no record of these. It only has to mask them, and it masks no erase of whole rows.
//!
//! A replacement is born only where it masks every one of them ([`ImageErases::answered`]), and the import then records its own
//! ([`CarriedErases`]). The receipt rests on the statement that the lost region is destroyed. Without that statement the
//! erase stays pending. The record outlives the image, so it holds no digest of a unit.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod naming;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::{register::{Expected, RegisterStore, unsettled}, value_envelope::{decode_value, encode_value}};
use rtdb_typed::held_losses::HeldLosses;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{coord::Version, error::{Anomaly, Code, FaultKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::erase_ledger::{ActiveErases, Entry, MaskingMarks, active_erases, unmarked_domain, written_entry};

const CARRIED_ERASE: Code = Code::new("rtdb.erasure/carried-erase", Kind::Fault(FaultKind::CorruptObject));
/// Format 1 named no erase of another database.
const FORMAT: u32 = 2;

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
}

/// An open erase as the image names it, with what tells whether a replacement masks it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImagedErase {
    pub erase: CarriedErase,
    /// By when its files are due to be rewritten, as its family effect states it. A late request leaves this after `erase_by`.
    pub removal_due: Timestamp,
    /// [`units_digest`] of the units that the erase closed. Whoever guesses the units can confirm them by it, so it ends with
    /// the image.
    pub units: [u8; 32],
}

/// One digest over a set of unit digests.
pub fn units_digest(units: &BTreeSet<[u8; 32]>) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb.carried-erase.units.v1\0");
    for unit in units { hash.update(unit); }
    hash.finalize().into()
}

impl CarriedErase {
    fn check(&self) -> Result<()> {
        if !naming::carried_erase_valid(!self.erase_ordinals.is_empty(), self.held_losses.values().all(HeldLosses::holds_digested)) {
            return Err(malformed("A carried erase names no operation or a hold in clear"));
        }
        Ok(())
    }
}

impl ImagedErase {
    fn of(issuer: Uuid, position: u64, entry: Entry) -> Self {
        let removal_due = entry.removal_due();
        Self {
            erase: CarriedErase {
                position, t_e: entry.t_e, requested_at: entry.requested_at, erase_by: entry.erase_by, erase_ordinals: entry.erase_ordinals,
                held_losses: entry.held_losses.into_iter().map(|(ordinal, losses)| (ordinal, losses.digested(issuer.into_bytes()))).collect(),
            },
            removal_due, units: units_digest(&entry.units.into_iter().collect()),
        }
    }

    fn named(&self, issuer: Uuid) -> answer::Named {
        answer::Named {
            at: answer::At { issuer: issuer.as_u128(), position: self.erase.position },
            t_e: self.erase.t_e.0, due: self.removal_due.0, units: self.units,
        }
    }
}

/// Every open erase that an image names.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ImageErases {
    /// The source's own that answer an operation, ascending by position.
    pub own: Vec<ImagedErase>,
    /// The others that the replacement has to mask, by issuer and position: those that an entry of the source resolved or
    /// continued, and the source's own without an operation.
    pub resolved: BTreeSet<([u8; 16], u64)>,
}

/// An erase that the image names and that its replacement would not mask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unmasked { pub issuer: Uuid, pub position: u64 }

impl ImageErases {
    pub fn encode(&self) -> Result<Vec<u8>> { encode_value(FORMAT, self) }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let erases: Self = decode_value(FORMAT, bytes)?;
        if !erases.own.is_sorted_by(|a, b| naming::positions_ascending(a.erase.position, b.erase.position)) {
            return Err(malformed("The erases of an image are not in order"));
        }
        for open in &erases.own { open.erase.check()?; }
        Ok(erases)
    }

    /// The erases of `source` that a replacement born under `closures` answers for. The first erase that it would not mask is
    /// the error, also one of another database, for which that database answers. The rule is [`answer::first_unmasked`].
    pub fn answered(self, source: Uuid, closures: &[AppliedClosure]) -> std::result::Result<Vec<CarriedErase>, Unmasked> {
        let resolved: Vec<_> = self.resolved.iter().map(|&(issuer, position)| answer::At { issuer: u128::from_be_bytes(issuer), position }).collect();
        let own: Vec<_> = self.own.iter().map(|open| open.named(source)).collect();
        let closures: Vec<_> = closures.iter().map(|closure| answer::Closure {
            at: answer::At { issuer: closure.issuer.as_u128(), position: closure.position },
            t_e: closure.erase.t_e.0, due: closure.erase.erase_by.0,
            units: (!closure.erase.units.is_empty()).then(|| units_digest(&closure.erase.units)),
        }).collect();
        match answer::first_unmasked(&resolved, &own, &closures) {
            Some(at) => Err(Unmasked { issuer: Uuid::from_u128(at.issuer), position: at.position }),
            None => Ok(self.own.into_iter().map(|open| open.erase).collect()),
        }
    }
}

/// The list of an image, with what its source has to be told about it.
pub struct OpenErases {
    pub encoded: Vec<u8>,
    /// The erases of whole rows, in the order of their positions. No family head holds one, so no import accepts the image.
    pub whole_rows: Vec<WholeRows>,
}

/// An open erase of whole rows: its position, and the time by which it has to end. A hold can keep it open past that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WholeRows {
    pub position: u64,
    pub erase_by: Timestamp,
}

async fn acknowledged_mark(marks: Option<&MaskingMarks>, issuer: Uuid) -> Result<Option<u64>> {
    match marks {
        Some(marks) => Ok(marks.read(issuer).await?.erase),
        None => Ok(None),
    }
}

async fn read_open_entry(
    store: &UnitStore, domain: &str, archive: &crate::purge_archive::PurgeArchive<'_>, issuer: Uuid, position: u64,
) -> Result<Option<Entry>> {
    if archive.read(issuer, position).await?.is_some() { return Ok(None); }
    match written_entry(store, domain, issuer, position).await {
        Ok(Some(entry)) => Ok(Some(entry)),
        Ok(None) => Err(Anomaly::from_code(crate::errors::ERASE_LEDGER, "An open erase lost its ledger entry while an image was made")),
        // Only an erase with a receipt is retired.
        Err(error) if error.code == crate::errors::ERASE_RETIRED => Ok(None),
        Err(error) => Err(error),
    }
}

fn eligible_positions(listed: Vec<u64>, through: u64, acknowledged: Option<u64>) -> Vec<u64> {
    listed.into_iter().filter(|&position| naming::should_include_position(position, through, acknowledged)).collect()
}

async fn record_unsettled_masked(
    archive: &crate::purge_archive::PurgeArchive<'_>, erase: answer::At, resolved: &mut BTreeSet<([u8; 16], u64)>,
) -> Result<()> {
    let database = Uuid::from_u128(erase.issuer);
    if archive.read(database, erase.position).await?.is_none() { resolved.insert((database.into_bytes(), erase.position)); }
    Ok(())
}

/// The erases that `issuer` committed, resolved or continued at or below `through` and that have no receipt, encoded for its image. An image that
/// cannot name them all is not made: a ledger that lost an entry is an error, and so is a list of more than `room` bytes.
/// An erase above the mark was not acknowledged yet, and the next image carries it. If the region is lost before that image,
/// nothing names it.
pub async fn open_erases(
    store: &UnitStore, domain: &str, marks: Option<&MaskingMarks>, issuer: Uuid, through: Version, room: u64,
) -> Result<OpenErases> {
    // Read before the listing, so the listing holds each entry that the mark counts.
    let acknowledged = acknowledged_mark(marks, issuer).await?;
    let ActiveErases { listed, short, .. } = active_erases(store, domain, marks, issuer).await?;
    if let Some(short) = short { return Err(short); }
    let (mut open, mut whole_rows) = (ImageErases::default(), Vec::new());
    for position in eligible_positions(listed.to_vec(), through.0, acknowledged) {
        let archive = marks.ok_or_else(|| unmarked_domain(issuer))?.purge_archive(store);
        let Some(entry) = read_open_entry(store, domain, &archive, issuer, position).await? else { continue };
        let place = |(database, position): ([u8; 16], u64)| answer::At { issuer: u128::from_be_bytes(database), position };
        let resolves: Vec<_> = entry.resolves.iter().copied().map(place).collect();
        let names = naming::names(naming::Says {
            own: place((issuer.into_bytes(), position)), has_operation: !entry.erase_ordinals.is_empty(), closes: !entry.units.is_empty(),
            resolves: &resolves, part_of: entry.part_of.map(place),
        });
        for erase in names.masked { record_unsettled_masked(&archive, erase, &mut open.resolved).await?; }
        if names.whole_rows { whole_rows.push(WholeRows { position, erase_by: entry.erase_by }); }
        if names.own { open.own.push(ImagedErase::of(issuer, position, entry)); }
    }
    let encoded = check_image_room(issuer, open.encode()?, room)?;
    Ok(OpenErases { encoded, whole_rows })
}

fn check_image_room(issuer: Uuid, encoded: Vec<u8>, room: u64) -> Result<Vec<u8>> {
    if encoded.len() as u64 > room {
        return Err(Anomaly::from_code(crate::errors::ERASE_LEDGER_BUDGET, format!(
            "The open erases of {issuer} take {} bytes in its recovery image and {room} are allowed. Raise domainStorage.eraseLedgerBytes", encoded.len(),
        )));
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
        if cas(self.registers, Expected::at(&key, None)?, erase).await?.applied().is_some() { return Ok(()); }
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

    const DAY: i64 = 86_400_000_000;

    fn imaged(position: u64) -> ImagedErase {
        let mut entry = crate::purge_archive::tests::entry(ISSUER);
        entry.units = vec![[1; 32], [2; 32]];
        ImagedErase::of(ISSUER, position, entry)
    }

    fn carried(position: u64) -> CarriedErase { imaged(position).erase }

    /// Unrun.
    #[test]
    fn the_list_of_an_image_reads_back_and_is_refused_out_of_order_or_without_an_operation() {
        let read = |own| {
            let list = ImageErases { own, resolved: [([9; 16], 4)].into() };
            ImageErases::decode(&list.encode().unwrap()).map(|read| assert_eq!(read, list))
        };
        read(vec![imaged(3), imaged(8)]).unwrap();
        read(vec![]).unwrap();
        assert!(read(vec![imaged(8), imaged(3)]).is_err());
        assert!(read(vec![imaged(3), imaged(3)]).is_err());
        let nothing = CarriedErase { erase_ordinals: BTreeSet::new(), ..carried(3) };
        assert!(read(vec![ImagedErase { erase: nothing, ..imaged(3) }]).is_err());
        assert!(ImageErases::decode(b"").is_err());
    }

    /// Unrun. The source resolved the erase of an ancestor, whose files it can still hold.
    #[test]
    fn an_erase_of_an_ancestor_that_the_source_resolved_is_refused_unless_the_replacement_masks_it() {
        let ancestor = Uuid::from_u128(9);
        let named = || ImageErases { own: Vec::new(), resolved: [(ancestor.into_bytes(), 4)].into() };
        let closure = |issuer, position, units: BTreeSet<[u8; 32]>| AppliedClosure { issuer, position, erase: FamilyEraseEffect {
            t_e: Timestamp(1), erase_by: Timestamp(2), inflight_micros: 1, units,
        } };
        let unmasked = Err(Unmasked { issuer: ancestor, position: 4 });
        assert_eq!(named().answered(ISSUER, &[]), unmasked);
        assert_eq!(named().answered(ISSUER, &[closure(ISSUER, 4, [[1; 32]].into()), closure(ancestor, 5, [[1; 32]].into())]), unmasked);
        assert_eq!(named().answered(ISSUER, &[closure(ancestor, 4, BTreeSet::new())]), unmasked);
        assert_eq!(named().answered(ISSUER, &[closure(ancestor, 4, [[1; 32]].into())]), Ok(Vec::new()), "its issuer answers for it");
    }

    /// Unrun. The second erase was asked for 30 days before its commit, so its files are due a day after its legal deadline.
    #[test]
    fn a_replacement_answers_only_for_the_exact_erase_that_it_was_born_masked_under() {
        let answered = |open: ImagedErase, source, closures: &[AppliedClosure]| ImageErases { own: vec![open], resolved: BTreeSet::new() }.answered(source, closures);
        let refused = |issuer, position| Err(Unmasked { issuer, position });
        for (requested_at, erase_by, late) in [(None, 60 * DAY, false), (Some(Timestamp(DAY)), 31 * DAY, true)] {
            let mut entry = crate::purge_archive::tests::entry(ISSUER);
            (entry.t_e, entry.requested_at, entry.erase_by) = (Timestamp(31 * DAY), requested_at, Timestamp(erase_by));
            entry.units = vec![[1; 32], [2; 32]];
            let effect = entry.family_erase(Version(3)).unwrap().expect("an erase by unit has a family effect").effect;
            assert_eq!(effect.erase_by != entry.erase_by, late);
            let erase = |position| ImagedErase::of(ISSUER, position, entry.clone());
            let closure = AppliedClosure { issuer: ISSUER, position: 3, erase: effect };
            assert_eq!(answered(erase(3), ISSUER, std::slice::from_ref(&closure)), Ok(vec![erase(3).erase]));
            assert_eq!(answered(erase(3), ISSUER, &[]), refused(ISSUER, 3));
            assert_eq!(answered(erase(3), Uuid::from_u128(8), std::slice::from_ref(&closure)), refused(Uuid::from_u128(8), 3));
            assert_eq!(answered(erase(4), ISSUER, std::slice::from_ref(&closure)), refused(ISSUER, 4));
            let short = AppliedClosure { erase: FamilyEraseEffect { units: [[1; 32]].into(), ..closure.erase.clone() }, ..closure };
            assert_eq!(answered(erase(3), ISSUER, &[short]), refused(ISSUER, 3), "a unit that the replacement does not mask");
        }
        let rows = ImagedErase::of(ISSUER, 3, crate::purge_archive::tests::entry(ISSUER));
        let empty = AppliedClosure { issuer: ISSUER, position: 3, erase: FamilyEraseEffect {
            t_e: rows.erase.t_e, erase_by: rows.removal_due, inflight_micros: 1, units: BTreeSet::new(),
        } };
        assert_eq!(answered(rows, ISSUER, &[empty]), refused(ISSUER, 3), "an erase of whole rows");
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
