//! A client's signed consent to one fresh-audience copy publication.
//!
//! An Attach that publishes a copy to a fresh audience reaches Control through the host that served it, carrying the
//! client's capability chain. The chain proves the client's rights, not its request, so the client also signs this
//! statement, with the key its chain names, over the exact cell, child, fork retry key, parent cut, child feed key, route name, fresh
//! audience and ceiling extensions. A relaying host can then neither retarget the chain at another reservation nor
//! change what the copy publishes, and replaying the consent can only repeat the same one-use publication.

use std::collections::BTreeSet;

use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::{KeyDigest, PublicKey, signed::{Signable, Signed, SigningDomain}};
use rtdb_domain::{
    names::CellName,
    tenant::{AccountIncarnation, ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors},
};
use rtdb_value::error::{Anomaly, Result};

use crate::capability::link_step::{self, SelectorKind};


/// The exact publication a client consents to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CopyPublication {
    pub cell: CellName,
    pub child: [u8; 16],
    pub fork_retry_key: [u8; 32],
    pub parent: [u8; 16],
    pub position: u64,
    pub time_micros: i64,
    pub feed_key: Vec<u8>,
    pub name: Option<String>,
    pub audience: TenantSelectors,
    pub ceilings: ExplicitCeilings,
}

impl CopyPublication {
    /// Opens a relayed consent: `subject_public_key` is the DER SubjectPublicKeyInfo of the key that signed `signed`,
    /// and the signed statement must be exactly this publication. Returns the key's digest, the subject key the
    /// relayed chain must then name.
    pub fn open(&self, subject_public_key: &[u8], signed: &[u8]) -> Result<KeyDigest> {
        let key = PublicKey::from_spki(subject_public_key).map_err(|_| refused())?;
        let consented = Signed::<Self>::from_bytes(signed).and_then(|signed| signed.verify(&key)).map_err(|_| refused())?;
        if consented != *self {
            return Err(refused());
        }
        Ok(key.digest())
    }
}

impl Signable for CopyPublication {
    const DOMAIN: SigningDomain = SigningDomain::CopyPublication;
    const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

    fn encode_cbor(&self) -> Vec<u8> {
        let mut encoder = Writer::new();
        encode(&mut encoder, self);
        encoder.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        let publication = decode(&mut decoder)?;
        decoder.finished().then_some(publication)
    }
}

fn encode<'a>(encoder: &'a mut Writer, publication: &CopyPublication) -> &'a mut Writer {
    encoder.array(10).str(publication.cell.as_str()).bytes(&publication.child).bytes(&publication.fork_retry_key)
        .bytes(&publication.parent).u64(publication.position).i64(publication.time_micros).bytes(&publication.feed_key);
    match &publication.name {
        Some(name) => encoder.str(name),
        None => encoder.null(),
    };
    encoder.array(publication.audience.selectors().len() as u64);
    for selector in publication.audience.selectors() {
        encode_selector(encoder, selector);
    }
    let ceilings = publication.ceilings.entries();
    encoder.array(ceilings.len() as u64);
    for ceiling in ceilings {
        encoder.array(3);
        encode_selector(encoder, &ceiling.identity).bool(ceiling.rights.erase).bool(ceiling.rights.export);
    }
    encoder
}

fn encode_selector<'a>(encoder: &'a mut Writer, selector: &TenantSelector) -> &'a mut Writer {
    match selector {
        TenantSelector::Local { realm, subject, incarnation } =>
            encoder.array(4).u8(0).str(realm.as_str()).str(subject).bytes(incarnation.as_bytes()),
        TenantSelector::Oidc { issuer, subject } => encoder.array(3).u8(1).str(issuer).str(subject),
        TenantSelector::CapabilityKey { cell, key_digest } => encoder.array(3).u8(2).str(cell.as_str()).bytes(key_digest),
    }
}

fn decode(decoder: &mut Reader<'_>) -> Option<CopyPublication> {
    if decoder.array()? != 10 {
        return None;
    }
    let cell = cell_name(decoder)?;
    let child = fixed_bytes::<16>(decoder)?;
    let fork_retry_key = fixed_bytes::<32>(decoder)?;
    let parent = fixed_bytes::<16>(decoder)?;
    let position = decoder.u64()?;
    let time_micros = decoder.i64()?;
    let feed_key = decoder.bytes()?.to_vec();
    let name = decode_name(decoder)?;
    let audience = decode_audience(decoder)?;
    let ceilings = decode_ceilings(decoder, &audience)?;
    Some(CopyPublication { cell, child, fork_retry_key, parent, position, time_micros, feed_key, name, audience, ceilings })
}

fn decode_name(decoder: &mut Reader<'_>) -> Option<Option<String>> {
    if decoder.absent()? { Some(None) } else { Some(Some(decoder.str()?.to_owned())) }
}

fn decode_audience(decoder: &mut Reader<'_>) -> Option<TenantSelectors> {
    let selectors = decoder.array()?;
    let mut audience = BTreeSet::new();
    for _ in 0..selectors {
        if !audience.insert(decode_selector(decoder)?) {
            return None;
        }
    }
    TenantSelectors::try_from(audience).ok()
}

fn decode_ceilings(decoder: &mut Reader<'_>, audience: &TenantSelectors) -> Option<ExplicitCeilings> {
    let entries = decoder.array()?;
    let mut ceilings = Vec::new();
    for _ in 0..entries {
        if decoder.array()? != 3 {
            return None;
        }
        let identity = decode_selector(decoder)?;
        let rights = ExtendedRights { erase: decoder.bool()?, export: decoder.bool()? };
        ceilings.push(ExplicitCeiling { identity, rights });
    }
    ExplicitCeilings::declared(ceilings, audience).ok()
}

fn decode_selector(decoder: &mut Reader<'_>) -> Option<TenantSelector> {
    let fields = decoder.array()?;
    match link_step::selector_kind(decoder.u8()?, fields)? {
        SelectorKind::Local => Some(TenantSelector::Local {
            realm: cell_name(decoder)?, subject: decoder.str()?.to_owned(),
            incarnation: AccountIncarnation::from_bytes(fixed_bytes::<16>(decoder)?),
        }),
        SelectorKind::Oidc => Some(TenantSelector::Oidc { issuer: decoder.str()?.to_owned(), subject: decoder.str()?.to_owned() }),
        SelectorKind::CapabilityKey => Some(TenantSelector::CapabilityKey { cell: cell_name(decoder)?, key_digest: fixed_bytes::<32>(decoder)? }),
    }
}

fn fixed_bytes<const N: usize>(decoder: &mut Reader<'_>) -> Option<[u8; N]> {
    decoder.bytes()?.try_into().ok()
}

fn cell_name(decoder: &mut Reader<'_>) -> Option<CellName> {
    CellName::try_from(decoder.str()?.to_owned()).ok()
}

fn refused() -> Anomaly {
    Anomaly::from_code(crate::errors::COPY_PUBLICATION, "The copy publication carries no matching consent from the chain's subject key")
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
    use rtdb_crypto::{SignatureAlgorithm, Signer};

    use super::*;

    struct Client {
        key: Ed25519KeyPair,
        public: PublicKey,
    }

    impl Client {
        fn from_seed(seed: [u8; 32]) -> Self {
            let key = Ed25519KeyPair::from_seed_unchecked(&seed).unwrap();
            let public = PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref()).unwrap();
            Self { key, public }
        }
    }

    impl Signer for Client {
        fn sign(&self, message: &[u8]) -> Result<Vec<u8>> {
            Ok(self.key.sign(message).as_ref().to_vec())
        }

        fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
            Ok(self.key.sign(message).as_ref().try_into().expect("an Ed25519 signature is 64 bytes"))
        }

        fn public_key(&self) -> &PublicKey { &self.public }
    }

    fn publication() -> CopyPublication {
        let cell = CellName::try_from("cell".to_owned()).unwrap();
        let member = TenantSelector::CapabilityKey { cell: cell.clone(), key_digest: [7; 32] };
        let audience = TenantSelectors::for_local(cell.clone(), "recipient", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), Some(TenantSelectors::try_from(
            BTreeSet::from([member.clone(), TenantSelector::Oidc { issuer: "https://issuer.example".into(), subject: "s".into() }]),
        ).unwrap())).unwrap();
        let ceilings = ExplicitCeilings::declared(vec![ExplicitCeiling {
            identity: member, rights: ExtendedRights { erase: false, export: true },
        }], &audience).unwrap();
        CopyPublication { cell, child: [1; 16], fork_retry_key: [2; 32], parent: [5; 16], position: 7, time_micros: 42,
            feed_key: vec![6; 32], name: Some("copy".into()), audience, ceilings }
    }

    #[test]
    fn a_consent_opens_only_for_its_exact_publication_and_signing_key() {
        let signer = Client::from_seed([9; 32]);
        let consented = publication();
        let signed = Signed::sign(&consented, &signer).unwrap().into_bytes();
        let spki = signer.public_key().spki().to_vec();
        assert_eq!(consented.open(&spki, &signed).unwrap(), signer.public_key().digest());

        let unnamed = CopyPublication { name: None, ..publication() };
        let retargeted = CopyPublication { fork_retry_key: [3; 32], ..publication() };
        let other_child = CopyPublication { child: [4; 16], ..publication() };
        let narrowed = CopyPublication { ceilings: ExplicitCeilings::NONE, ..publication() };
        let other_parent = CopyPublication { parent: [4; 16], ..publication() };
        let other_position = CopyPublication { position: 8, ..publication() };
        let other_time = CopyPublication { time_micros: 43, ..publication() };
        let other_feed = CopyPublication { feed_key: vec![7; 32], ..publication() };
        for other in [unnamed, retargeted, other_child, narrowed, other_parent, other_position, other_time, other_feed] {
            assert_eq!(other.open(&spki, &signed).unwrap_err().code, crate::errors::COPY_PUBLICATION);
        }
        let stranger = Client::from_seed([8; 32]);
        assert!(consented.open(stranger.public_key().spki(), &signed).is_err());
    }

    #[test]
    fn the_statement_round_trips_unnamed_and_refuses_trailing_bytes() {
        let unnamed = CopyPublication { name: None, ..publication() };
        let bytes = unnamed.encode_cbor();
        assert_eq!(CopyPublication::decode_cbor(&bytes), Some(unnamed));
        assert_eq!(CopyPublication::decode_cbor(&[bytes, vec![0]].concat()), None);
    }
}
