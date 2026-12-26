//! The regions a fork family was taken from by regional imports, and the record that ends the wait for one of them.
//!
//! Each region lost under the family keeps its own files, staged parts, log and keys. No pass of the replacement reads
//! them, so an erase of the family waits for every one of them. The certified image carries the source's list, and the
//! import adds the source itself: a second loss forgets neither the first region nor the second.
//!
//! The wait ends by a person's statement. A lost Cell's writer is retired for good, so it can accept no erase and send no
//! receipt; what it can still do, in that region or through its account, is to be destroyed. The operator who saw to it
//! says so for one declared loss, and Control signs the statement under the trust history of its Cell. No storage node acts
//! on a statement before it checked that signature ([`CheckedDestruction`]). The certified image of a replacement carries the
//! statements of its Cell, and the Control that imports the image signs each again for its own Cell.

use std::num::NonZeroU64;

use async_trait::async_trait;
use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::{PublicKey, Signer, signed::{Signable, Signed, SigningDomain}};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{cose::{array, fixed, list, uuid}, fault};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced_step;
use replaced_step::{self as step, DecisionForm};

/// A lost Cell a fork family was imported from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacedRegion {
    cell: String,
    loss: Uuid,
    region: String,
    since: Timestamp,
    images_end: Timestamp,
}

impl ReplacedRegion {
    /// `cell` is the lost Cell in `region` and `loss` the operation of its declared loss. `since` is the time of the
    /// certified cut the family was imported at: the last time the region is known to have answered. `images_end` is when
    /// the last recovery image of the family in that cut ends, after which nobody imports another database of it.
    pub fn new(cell: &str, loss: Uuid, region: &str, since: Timestamp, images_end: Timestamp) -> Result<Self> {
        if !step::names_loss(cell.len(), loss.is_nil(), region.len()) {
            return Err(fault("A replaced region requires its name, its Cell and its declared loss"));
        }
        Ok(Self { cell: cell.to_owned(), loss, region: region.to_owned(), since, images_end })
    }

    pub fn cell(&self) -> &str { &self.cell }
    pub fn loss(&self) -> Uuid { self.loss }
    pub fn region(&self) -> &str { &self.region }
    pub fn since(&self) -> Timestamp { self.since }
}

/// Every lost Cell of a fork family, oldest first. Empty for a family founded in the storage domain that holds it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReplacedRegions(Vec<ReplacedRegion>);

impl ReplacedRegions {
    /// The list after `lost` too was replaced. A Cell is lost once, by one operation.
    pub fn followed_by(&self, lost: ReplacedRegion) -> Result<Self> {
        let regions = Self(self.0.iter().cloned().chain([lost]).collect());
        if regions.distinct() { Ok(regions) } else { Err(fault("A lost Cell is named by two declared losses of one family")) }
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }
    pub fn iter(&self) -> std::slice::Iter<'_, ReplacedRegion> { self.0.iter() }

    /// When the last recovery image of the family ends, over every loss. `None` for a family founded here.
    pub fn images_end(&self) -> Option<Timestamp> {
        self.0.iter().fold(None, |held, lost| Some(step::later_end(held, lost.images_end.0))).map(Timestamp)
    }

    /// The place of the one loss `destroyed` speaks of.
    fn place_of(&self, destroyed: &DestroyedRegion) -> Option<usize> {
        self.0.iter().position(|lost| step::speaks_of(lost.loss == destroyed.loss, lost.cell == destroyed.source_cell))
    }

    /// Whether each statement is complete, speaks of a region of this list, and follows the list's order.
    pub(super) fn admits(&self, destroyed: &[DestroyedRegion]) -> bool {
        let places: Option<Vec<_>> = destroyed.iter().map(|stated| {
            stated.check().ok()?;
            self.place_of(stated)
        }).collect();
        places.is_some_and(|places| step::places_ascend(&places))
    }

    /// Whether both lists name the same losses. The certified cuts of two databases of one family differ, so `since` does
    /// not take part.
    pub fn same_losses(&self, other: &Self) -> bool {
        self.0.iter().map(|lost| (lost.loss, &lost.cell)).eq(other.0.iter().map(|lost| (lost.loss, &lost.cell)))
    }

    fn distinct(&self) -> bool {
        self.0.iter().enumerate().all(|(at, lost)| self.0.iter().take(at).all(|held| step::are_apart(held.loss == lost.loss, held.cell == lost.cell)))
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Writer::new();
        self.write(&mut out);
        out.finish()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        Self::read(&mut input).filter(|_| input.finished())
    }

    pub(super) fn write(&self, out: &mut Writer) {
        out.array(self.0.len() as u64);
        for ReplacedRegion { cell, loss, region, since, images_end } in &self.0 {
            out.array(5).str(cell).bytes(loss.as_bytes()).str(region).i64(since.0).i64(images_end.0);
        }
    }

    pub(super) fn read(input: &mut Reader<'_>) -> Option<Self> {
        let regions = Self(list(input, |input| {
            array(input, 5)?;
            let cell = input.str()?.to_owned();
            let loss = uuid(input)?;
            let region = input.str()?.to_owned();
            let since = Timestamp(input.i64()?);
            ReplacedRegion::new(&cell, loss, &region, since, Timestamp(input.i64()?)).ok()
        })?);
        regions.distinct().then_some(regions)
    }
}

/// What the custodian of the legal holds decided about the commits that a lost Cell acknowledged above its certified cut. Only
/// those are at stake: the replacement has everything below. RTDB does not know the holds and cannot read these commits.
///
/// "A hold stands" and "nobody could check" are no decision. Without one no statement is formed, and the region stays
/// outstanding. A Cell holds many databases, so a decision speaks of every one that the Cell held.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RegionHoldDecision {
    /// No hold stands, and nobody was ever told of one that the custodian's own record lacks. That is its statement alone.
    /// `readings` is the digest of its list of the databases with the version at which it read each, and `read_at` the time
    /// of the earliest reading.
    NoneStands { readings: [u8; 32], read_at: Timestamp },
    /// The owners released what is left although a hold stands. `statement` is the digest of what they signed.
    Released { statement: [u8; 32] },
}

impl RegionHoldDecision {
    fn check(&self) -> Result<()> {
        use rtdb_history::disposal::Evidence;
        let evidence = match self {
            Self::NoneStands { .. } => Evidence::Read,
            Self::Released { .. } => Evidence::Release,
        };
        if !evidence.covers_region() {
            return Err(invalid("A lost region requires a reading or release covering every affected family"));
        }
        let named = match self {
            Self::NoneStands { readings, .. } => step::names_digest(readings),
            Self::Released { statement } => step::names_digest(statement),
        };
        if named { Ok(()) } else { Err(invalid("The decision about legal holds names what it rests on by a digest")) }
    }

    /// Refuses a reading that is no younger than the certified cut of `lost`: it can have missed a hold that came back with
    /// the replacement. The custodian answers for the databases of other families, whose cuts are not known here.
    pub fn read_after(&self, lost: &ReplacedRegion) -> Result<()> {
        self.check()?;
        match self {
            Self::NoneStands { read_at, .. } if step::read_too_early(read_at.0, lost.since.0) =>
                Err(invalid("The holds were read before the certified cut of the lost Cell")),
            Self::NoneStands { .. } | Self::Released { .. } => Ok(()),
        }
    }

    fn form(&self) -> DecisionForm {
        match self {
            Self::NoneStands { .. } => DecisionForm::NoneStands,
            Self::Released { .. } => DecisionForm::Released,
        }
    }

    fn write(&self, out: &mut Writer) {
        let form = self.form();
        out.array(step::decision_fields(form)).u8(step::decision_tag(form));
        match self {
            Self::NoneStands { readings, read_at } => { out.bytes(readings).i64(read_at.0); }
            Self::Released { statement } => { out.bytes(statement); }
        }
    }

    fn read(input: &mut Reader<'_>) -> Option<Self> {
        let fields = input.array()?;
        Some(match step::decision_form(input.u8()?, fields)? {
            DecisionForm::NoneStands => Self::NoneStands { readings: fixed(input)?, read_at: Timestamp(input.i64()?) },
            DecisionForm::Released => Self::Released { statement: fixed(input)? },
        })
    }
}

fn invalid(message: &str) -> Anomaly { Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message.to_owned()) }

/// The longest statement an operator can record.
pub const MAX_DESTROYED_REGION_STATEMENT: usize = 1024;

/// An operator's statement that everything the lost Cell stored is destroyed: its objects, its recovery images in every
/// region, its log on the keepers and the keys of each. It covers the one declared loss it names.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DestroyedRegion {
    pub source_cell: String,
    pub loss: Uuid,
    /// The replacement Cell whose Control took the statement.
    pub replacement_cell: String,
    /// How the operator knows, for the audit.
    pub statement: String,
    /// Why what the Cell held above its certified cut was allowed to go.
    pub holds: RegionHoldDecision,
    /// The Cell whose certified image carried the statement here, where the operator told it to an earlier replacement.
    pub carried_from: Option<String>,
}

impl DestroyedRegion {
    /// The statement as the Control of `cell` takes it over from the image of the Cell that held it.
    pub fn carried_to(self, cell: &str) -> Self {
        let held_by = self.replacement_cell;
        Self { replacement_cell: cell.to_owned(), carried_from: Some(held_by), ..self }
    }

    pub fn check(&self) -> Result<()> {
        if !step::states_destruction(self.parts(), self.statement.len(), MAX_DESTROYED_REGION_STATEMENT)
            || self.carried_from.as_ref().is_some_and(|cell| !step::carried_from_another(cell.is_empty(), *cell == self.replacement_cell))
        {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), format!(
                "The record of a destroyed region names the lost Cell and its declared loss, and says in at most \
                 {MAX_DESTROYED_REGION_STATEMENT} bytes how its storage is known to be destroyed")));
        }
        self.holds.check()
    }

    fn parts(&self) -> step::StatementParts {
        step::StatementParts {
            unnamed_source: self.source_cell.is_empty(),
            unnamed_loss: self.loss.is_nil(),
            unnamed_replacement: self.replacement_cell.is_empty(),
            replaces_itself: self.source_cell == self.replacement_cell,
            blank: self.statement.trim().is_empty(),
        }
    }

    /// `control` names `signer` by the trust history of the replacement Cell.
    pub fn sign(self, signer: &dyn Signer, control: CertifiedControl) -> Result<SignedDestroyedRegion> {
        self.check()?;
        let signature = Signed::sign(&self, signer)?.into_detached()?;
        Ok(SignedDestroyedRegion { destroyed: self, signature, control })
    }

    pub(super) fn write(&self, out: &mut Writer) {
        out.array(6).str(&self.source_cell).bytes(self.loss.as_bytes()).str(&self.replacement_cell).str(&self.statement);
        self.holds.write(out);
        match &self.carried_from {
            Some(cell) => out.str(cell),
            None => out.null(),
        };
    }

    pub(super) fn read(input: &mut Reader<'_>) -> Option<Self> {
        array(input, 6)?;
        Some(Self {
            source_cell: input.str()?.to_owned(),
            loss: uuid(input)?,
            replacement_cell: input.str()?.to_owned(),
            statement: input.str()?.to_owned(),
            holds: RegionHoldDecision::read(input)?,
            carried_from: if input.absent()? { None } else { Some(input.str()?.to_owned()) },
        })
    }
}

/// Which Control signed: its key and certificates, and the revision of the Cell's trust history that certified it. A
/// later rotation of the roots leaves the revision readable, so a statement outlives the key that signed it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CertifiedControl {
    pub trust_revision: NonZeroU64,
    pub certificate_chain: Vec<Vec<u8>>,
    pub spki: Vec<u8>,
}

/// What a storage node knows of its Cell's Control.
#[async_trait]
pub trait ControlStatements: Send + Sync {
    fn cell(&self) -> &str;
    /// Checks the signature under a key that the Cell's trust history certified as a Control of this Cell.
    async fn verify(&self, statement: &SignedDestroyedRegion) -> Result<()>;
}

/// A statement that this Cell's Control signed. Only [`SignedDestroyedRegion::checked`] forms one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckedDestruction(SignedDestroyedRegion);

impl CheckedDestruction {
    pub fn signed(&self) -> &SignedDestroyedRegion { &self.0 }
    pub fn destroyed(&self) -> &DestroyedRegion { &self.0.destroyed }
}

/// The statement under the signature of the replacement Cell's Control. The stored record keeps both and names the
/// signer, so that every storage node of the Cell can check who took it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedDestroyedRegion {
    pub destroyed: DestroyedRegion,
    /// Canonical detached COSE_Sign1 over the statement.
    pub signature: Vec<u8>,
    pub control: CertifiedControl,
}

impl SignedDestroyedRegion {
    /// Admits a statement that the Control of this node's own Cell took and signed.
    pub async fn checked(self, statements: &dyn ControlStatements) -> Result<CheckedDestruction> {
        if self.destroyed.replacement_cell != statements.cell() {
            return Err(fault("A destroyed region is stated by the Control of the Cell that replaced it"));
        }
        self.destroyed.check()?;
        statements.verify(&self).await?;
        Ok(CheckedDestruction(self))
    }

    pub fn verify(&self, key: &PublicKey) -> Result<()> {
        self.destroyed.check()?;
        Signed::<DestroyedRegion>::attach(&self.destroyed, &self.signature)
            .and_then(|signed| signed.verify(key))
            .map_err(|_| fault("The signature of a destroyed region does not check"))?;
        Ok(())
    }
}

impl Signable for DestroyedRegion {
    const DOMAIN: SigningDomain = SigningDomain::DestroyedRegion;
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;
    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Writer::new();
        self.write(&mut out);
        out.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Reader::new(bytes);
        let destroyed = Self::read(&mut input)?;
        input.finished().then_some(destroyed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lost(cell: &str, loss: u128) -> ReplacedRegion {
        ReplacedRegion::new(cell, Uuid::from_u128(loss), "east", Timestamp(17), Timestamp(20)).unwrap()
    }

    #[test]
    fn a_second_loss_keeps_the_first_region_and_a_cell_is_lost_once() {
        let first = ReplacedRegions::default().followed_by(lost("a", 1)).unwrap();
        let second = first.followed_by(lost("b", 2)).unwrap();
        assert_eq!(second.iter().map(ReplacedRegion::cell).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(ReplacedRegions::decode(&second.encode()).unwrap(), second);
        assert!(!second.same_losses(&first) && !first.same_losses(&second));
        assert_eq!((second.images_end(), ReplacedRegions::default().images_end()), (Some(Timestamp(20)), None));
        assert!(second.followed_by(lost("a", 3)).is_err());
        assert!(second.followed_by(lost("c", 2)).is_err());
        assert!(ReplacedRegion::new("", Uuid::from_u128(1), "east", Timestamp(17), Timestamp(20)).is_err());
        assert!(ReplacedRegion::new("a", Uuid::nil(), "east", Timestamp(17), Timestamp(20)).is_err());
        assert!(ReplacedRegion::new("a", Uuid::from_u128(1), "", Timestamp(17), Timestamp(20)).is_err());
        let mut trailing = second.encode();
        trailing.push(0);
        assert!(ReplacedRegions::decode(&trailing).is_none());
    }

    struct OneControl(PublicKey);

    #[async_trait]
    impl ControlStatements for OneControl {
        fn cell(&self) -> &str { "b" }
        async fn verify(&self, statement: &SignedDestroyedRegion) -> Result<()> { statement.verify(&self.0) }
    }

    struct ControlKey(aws_lc_rs::signature::Ed25519KeyPair, PublicKey);

    impl ControlKey {
        fn of(seed: u8) -> Self {
            use aws_lc_rs::signature::KeyPair as _;
            let key = aws_lc_rs::signature::Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap();
            let public = PublicKey::from_raw(rtdb_crypto::SignatureAlgorithm::Ed25519, key.public_key().as_ref()).unwrap();
            Self(key, public)
        }
    }

    impl Signer for ControlKey {
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>> { Ok(self.0.sign(message).as_ref().to_vec()) }
        fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> { Ok(self.0.sign(message).as_ref().try_into().unwrap()) }
        fn public_key(&self) -> &PublicKey { &self.1 }
    }

    /// Control: the same statement passes under the key that signed it.
    #[tokio::test]
    async fn a_statement_counts_only_under_the_signature_of_this_cells_control() {
        let (signer, other) = (ControlKey::of(1), ControlKey::of(2));
        let sign = |cell: &str| DestroyedRegion {
            source_cell: "a".into(), loss: Uuid::from_u128(1), replacement_cell: cell.into(), statement: "Closed.".into(),
            holds: RegionHoldDecision::Released { statement: [9; 32] }, carried_from: None,
        }.sign(&signer, CertifiedControl { trust_revision: NonZeroU64::MIN, certificate_chain: Vec::new(), spki: Vec::new() }).unwrap();
        let ours = OneControl(signer.public_key().clone());
        assert_eq!(sign("b").checked(&ours).await.unwrap().signed(), &sign("b"));
        assert!(sign("c").checked(&ours).await.is_err(), "the Control of another Cell took it");
        assert!(sign("b").checked(&OneControl(other.public_key().clone())).await.is_err());
        let mut altered = sign("b");
        altered.destroyed.statement = "Open.".into();
        assert!(altered.checked(&ours).await.is_err());
    }

    #[test]
    fn a_statement_names_its_loss_and_how_it_is_known() {
        let destroyed = DestroyedRegion {
            source_cell: "a".into(), loss: Uuid::from_u128(1), replacement_cell: "b".into(), statement: "The account was closed.".into(),
            holds: RegionHoldDecision::NoneStands { readings: [7; 32], read_at: Timestamp(18) }, carried_from: None,
        };
        destroyed.check().unwrap();
        assert_eq!(DestroyedRegion::decode_cbor(&destroyed.encode_cbor()).unwrap(), destroyed);
        let carried = destroyed.clone().carried_to("c");
        assert_eq!((carried.replacement_cell.as_str(), carried.carried_from.as_deref()), ("c", Some("b")));
        assert_eq!(DestroyedRegion::decode_cbor(&carried.encode_cbor()).unwrap(), carried);
        let regions = ReplacedRegions::default().followed_by(lost("a", 1)).unwrap().followed_by(lost("d", 2)).unwrap();
        let later = DestroyedRegion { source_cell: "d".into(), loss: Uuid::from_u128(2), ..destroyed.clone() };
        assert!(regions.admits(&[]) && regions.admits(&[destroyed.clone(), later.clone()]));
        assert!(!regions.admits(&[later, destroyed.clone()]) && !regions.admits(&[destroyed.clone(), destroyed.clone()]));
        assert!(!regions.admits(&[DestroyedRegion { loss: Uuid::from_u128(2), ..destroyed.clone() }]), "a statement names its own loss");
        for refused in [
            DestroyedRegion { carried_from: Some("b".into()), ..destroyed.clone() },
            DestroyedRegion { holds: RegionHoldDecision::NoneStands { readings: [0; 32], read_at: Timestamp(18) }, ..destroyed.clone() },
            DestroyedRegion { holds: RegionHoldDecision::Released { statement: [0; 32] }, ..destroyed.clone() },
            DestroyedRegion { statement: " ".into(), ..destroyed.clone() },
            DestroyedRegion { statement: "x".repeat(MAX_DESTROYED_REGION_STATEMENT + 1), ..destroyed.clone() },
            DestroyedRegion { loss: Uuid::nil(), ..destroyed.clone() },
            DestroyedRegion { source_cell: "b".into(), ..destroyed },
        ] {
            assert!(refused.check().is_err());
        }
    }

    #[test]
    fn a_decision_about_holds_keeps_its_form_and_a_reading_lies_above_the_cut() {
        let none = |read_at| RegionHoldDecision::NoneStands { readings: [7; 32], read_at: Timestamp(read_at) };
        assert!(step::decision_form(2, 1).is_none(), "a target exemption has no regional form");
        for holds in [none(18), RegionHoldDecision::Released { statement: [8; 32] }] {
            let mut out = Writer::new();
            holds.write(&mut out);
            let bytes = out.finish();
            let mut input = Reader::new(&bytes);
            assert_eq!(RegionHoldDecision::read(&mut input), Some(holds));
            assert!(input.finished());
            holds.read_after(&lost("a", 1)).unwrap();
        }
        assert!(none(17).read_after(&lost("a", 1)).is_err(), "the cut stands at 17");
    }
}
