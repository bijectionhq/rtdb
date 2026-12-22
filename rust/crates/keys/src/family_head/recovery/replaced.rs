//! The regions a fork family was taken from by regional imports, and the record that ends the wait for one of them.
//!
//! Each region lost under the family keeps its own files, staged parts, log and keys. No pass of the replacement reads
//! them, so an erase of the family waits for every one of them. The certified image carries the source's list, and the
//! import adds the source itself: a second loss forgets neither the first region nor the second.
//!
//! The wait ends by a person's statement. A lost Cell's writer is retired for good, so it can accept no erase and send no
//! receipt; what it can still do, in that region or through its account, is to be destroyed. The operator who saw to it
//! says so for one declared loss, and Control signs the statement with the key that signs its replacement births.

use std::convert::Infallible;

use minicbor::{Decoder, Encoder, encode::Error};
use rtdb_crypto::{PublicKey, Signer, signed::{Signable, Signed}};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{cose::{array, list, uuid}, fault};

/// A lost Cell a fork family was imported from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacedRegion {
    cell: String,
    loss: Uuid,
    region: String,
    since: Timestamp,
}

impl ReplacedRegion {
    /// `cell` is the lost Cell in `region` and `loss` the operation of its declared loss. `since` is the time of the
    /// certified cut the family was imported at: the last time the region is known to have answered.
    pub fn new(cell: &str, loss: Uuid, region: &str, since: Timestamp) -> Result<Self> {
        if cell.is_empty() || loss.is_nil() || region.is_empty() {
            return Err(fault("A replaced region requires its name, its Cell and its declared loss"));
        }
        Ok(Self { cell: cell.to_owned(), loss, region: region.to_owned(), since })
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

    /// Whether both lists name the same losses. The certified cuts of two databases of one family differ, so `since` does
    /// not take part.
    pub fn same_losses(&self, other: &Self) -> bool {
        self.0.iter().map(|lost| (lost.loss, &lost.cell)).eq(other.0.iter().map(|lost| (lost.loss, &lost.cell)))
    }

    fn distinct(&self) -> bool {
        self.0.iter().enumerate().all(|(at, lost)| self.0[..at].iter().all(|held| held.loss != lost.loss && held.cell != lost.cell))
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Encoder::new(Vec::new());
        self.write(&mut out).expect("Vec write");
        out.into_writer()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = Decoder::new(bytes);
        Self::read(&mut input).filter(|_| input.position() == bytes.len())
    }

    pub(super) fn write(&self, out: &mut Encoder<Vec<u8>>) -> std::result::Result<(), Error<Infallible>> {
        out.array(self.0.len() as u64)?;
        for ReplacedRegion { cell, loss, region, since } in &self.0 {
            out.array(4)?.str(cell)?.bytes(loss.as_bytes())?.str(region)?.i64(since.0)?;
        }
        Ok(())
    }

    pub(super) fn read(input: &mut Decoder<'_>) -> Option<Self> {
        let regions = Self(list(input, |input| {
            array(input, 4)?;
            let cell = input.str().ok()?.to_owned();
            let loss = uuid(input)?;
            let region = input.str().ok()?.to_owned();
            ReplacedRegion::new(&cell, loss, &region, Timestamp(input.i64().ok()?)).ok()
        })?);
        regions.distinct().then_some(regions)
    }
}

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
}

impl DestroyedRegion {
    pub fn check(&self) -> Result<()> {
        if self.source_cell.is_empty() || self.loss.is_nil() || self.replacement_cell.is_empty()
            || self.source_cell == self.replacement_cell || self.statement.trim().is_empty()
            || self.statement.len() > MAX_DESTROYED_REGION_STATEMENT
        {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), format!(
                "The record of a destroyed region names the lost Cell and its declared loss, and says in at most \
                 {MAX_DESTROYED_REGION_STATEMENT} bytes how its storage is known to be destroyed")));
        }
        Ok(())
    }

    pub fn sign(self, signer: &dyn Signer) -> Result<SignedDestroyedRegion> {
        self.check()?;
        let signature = Signed::sign(&self, signer)?.into_detached()?;
        Ok(SignedDestroyedRegion { destroyed: self, signature })
    }
}

/// The statement under the signature of the replacement Cell's Control. The stored record keeps both, so that whoever
/// holds that key can check later who took it.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SignedDestroyedRegion {
    pub destroyed: DestroyedRegion,
    /// Canonical detached COSE_Sign1 over the statement.
    pub signature: Vec<u8>,
}

impl SignedDestroyedRegion {
    pub fn verify(&self, key: &PublicKey) -> Result<()> {
        self.destroyed.check()?;
        Signed::<DestroyedRegion>::attach(&self.destroyed, &self.signature)
            .and_then(|signed| signed.verify(key))
            .map_err(|_| fault("The signature of a destroyed region does not check"))?;
        Ok(())
    }
}

impl Signable for DestroyedRegion {
    const DOMAIN: &'static str = "rtdb/recovery/destroyed-region/v1";
    const MAX_PAYLOAD_BYTES: usize = 4 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut out = Encoder::new(Vec::new());
        out.array(4)
            .and_then(|out| out.str(&self.source_cell)?.bytes(self.loss.as_bytes())?.str(&self.replacement_cell)?.str(&self.statement))
            .expect("Vec write");
        out.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut input = Decoder::new(bytes);
        array(&mut input, 4)?;
        let destroyed = Self {
            source_cell: input.str().ok()?.to_owned(),
            loss: uuid(&mut input)?,
            replacement_cell: input.str().ok()?.to_owned(),
            statement: input.str().ok()?.to_owned(),
        };
        (input.position() == bytes.len()).then_some(destroyed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lost(cell: &str, loss: u128) -> ReplacedRegion {
        ReplacedRegion::new(cell, Uuid::from_u128(loss), "east", Timestamp(17)).unwrap()
    }

    #[test]
    fn a_second_loss_keeps_the_first_region_and_a_cell_is_lost_once() {
        let first = ReplacedRegions::default().followed_by(lost("a", 1)).unwrap();
        let second = first.followed_by(lost("b", 2)).unwrap();
        assert_eq!(second.iter().map(ReplacedRegion::cell).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(ReplacedRegions::decode(&second.encode()).unwrap(), second);
        assert!(!second.same_losses(&first) && !first.same_losses(&second));
        assert!(second.followed_by(lost("a", 3)).is_err());
        assert!(second.followed_by(lost("c", 2)).is_err());
        assert!(ReplacedRegion::new("", Uuid::from_u128(1), "east", Timestamp(17)).is_err());
        assert!(ReplacedRegion::new("a", Uuid::nil(), "east", Timestamp(17)).is_err());
        assert!(ReplacedRegion::new("a", Uuid::from_u128(1), "", Timestamp(17)).is_err());
        let mut trailing = second.encode();
        trailing.push(0);
        assert!(ReplacedRegions::decode(&trailing).is_none());
    }

    #[test]
    fn a_statement_names_its_loss_and_how_it_is_known() {
        let destroyed = DestroyedRegion {
            source_cell: "a".into(), loss: Uuid::from_u128(1), replacement_cell: "b".into(), statement: "The account was closed.".into(),
        };
        destroyed.check().unwrap();
        assert_eq!(DestroyedRegion::decode_cbor(&destroyed.encode_cbor()).unwrap(), destroyed);
        for refused in [
            DestroyedRegion { statement: " ".into(), ..destroyed.clone() },
            DestroyedRegion { statement: "x".repeat(MAX_DESTROYED_REGION_STATEMENT + 1), ..destroyed.clone() },
            DestroyedRegion { loss: Uuid::nil(), ..destroyed.clone() },
            DestroyedRegion { source_cell: "b".into(), ..destroyed },
        ] {
            assert!(refused.check().is_err());
        }
    }
}
