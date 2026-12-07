use super::*;
use openssl::{bn::BigNum, ec::{EcGroup, EcKey}, pkey::PKey, rsa::Rsa, x509::{X509, X509NameBuilder, extension::KeyUsage}};
use openssl::{asn1::Asn1Time, hash::MessageDigest};

pub(super) fn certificate(bits: u32, digest: MessageDigest, issued: i64, usage: Option<KeyUsage>) -> X509 {
    let key = PKey::from_rsa(Rsa::generate(bits).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap(); name.append_entry_by_text("CN", "policy fixture").unwrap(); let name = name.build();
    let mut certificate = X509::builder().unwrap(); certificate.set_version(2).unwrap();
    certificate.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap()).unwrap();
    certificate.set_subject_name(&name).unwrap(); certificate.set_issuer_name(&name).unwrap(); certificate.set_pubkey(&key).unwrap();
    certificate.set_not_before(&Asn1Time::from_unix(issued).unwrap()).unwrap();
    certificate.set_not_after(&Asn1Time::from_unix(2_000_000_000).unwrap()).unwrap();
    if let Some(usage) = usage { certificate.append_extension(usage.build().unwrap()).unwrap(); }
    certificate.sign(&key, digest).unwrap(); certificate.build()
}

#[test]
fn client_selection_refuses_weak_certificate_keys_and_md5_digests() {
    let weak_key = certificate(512, MessageDigest::sha256(), 1_700_000_000, None);
    let weak_digest = certificate(2048, MessageDigest::md5(), 1_700_000_000, None);
    let eligible = certificate(2048, MessageDigest::sha256(), 1_700_000_000, None);
    assert!(verify_client_chain(&[&weak_key]).is_err());
    assert!(verify_client_chain(&[&weak_digest]).is_err());
    assert!(verify_client_chain(&[&eligible]).is_ok());
}

#[test]
fn exact_key_size_rules_keep_rsa_pss_and_unknown_dsa_parameters_distinct() {
    for algorithm in [Id::RSA, Id::DSA, Id::DH, Id::DHX] {
        assert!(Key { algorithm, bits: Some(1023) }.check().is_err());
        assert!(Key { algorithm, bits: Some(1024) }.check().is_ok());
    }
    assert!(Key { algorithm: Id::RSA_PSS, bits: Some(768) }.check().is_ok());
    assert!(Key { algorithm: Id::EC, bits: Some(223) }.check().is_err());
    assert!(Key { algorithm: Id::EC, bits: Some(224) }.check().is_ok());
    let missing = Key { algorithm: Id::DSA, bits: None };
    assert!(missing.check().is_ok());
    assert!(missing.inherit(Some(Key { algorithm: Id::RSA, bits: Some(1024) })).is_err());
    assert!(missing.inherit(Some(missing)).is_err());
    assert_eq!(missing.inherit(Some(Key { algorithm: Id::DSA, bits: Some(2048) })).unwrap().bits, Some(2048));
    assert!(missing.inherit(None).unwrap().bits.is_none());
    for (curve, valid) in [(Nid::X9_62_PRIME192V1, false), (Nid::SECP224R1, true)] {
        let group = EcGroup::from_curve_name(curve).unwrap();
        let private = PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap();
        let public = PKey::public_key_from_der(&private.public_key_to_der().unwrap()).unwrap();
        assert_eq!(Key::of(&public).check().is_ok(), valid);
    }
}

#[test]
fn key_usage_needs_a_cryptographic_primitive_for_chain_or_key_selection() {
    let mut only_encipher = KeyUsage::new(); only_encipher.encipher_only();
    let invalid = certificate(1024, MessageDigest::sha256(), 1_700_000_000, Some(only_encipher));
    assert!(verify_client_chain(&[&invalid]).is_err());
    let mut signature = KeyUsage::new(); signature.digital_signature();
    let mut agreement = KeyUsage::new(); agreement.key_agreement().encipher_only();
    for usage in [signature, agreement] {
        let valid = certificate(1024, MessageDigest::sha256(), 1_700_000_000, Some(usage));
        assert!(verify_client_chain(&[&valid]).is_ok());
    }
}
