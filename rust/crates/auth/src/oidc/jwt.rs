use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode, decode_header};
use rtdb_value::error::Result;
use serde_json::Value;

use super::{proof_refused, proof_step, string};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod jwt_step;
use jwt_step::{Extensions, KeyUse};

pub(super) fn read_header(access_token: &str) -> Result<Option<Header>> {
    // Opaque tokens can include dots. A recognizable JOSE header commits the token to signed verification.
    let Ok(header) = decode_header(access_token) else {
        return if jwt_step::unreadable_refused(starts_with_object(access_token)) { Err(proof_refused()) } else { Ok(None) };
    };
    if admits_header(&header) { Ok(Some(header)) } else { Err(proof_refused()) }
}

/// Whether the first part of a token is a JSON object, or `None` where it is no JSON.
fn starts_with_object(access_token: &str) -> Option<bool> {
    let first = access_token.split('.').next()?;
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, first).ok()?;
    serde_json::from_slice::<Value>(&bytes).ok().map(|header| header.is_object())
}

fn admits_header(header: &Header) -> bool {
    jwt_step::header_admitted(
        header.alg == Algorithm::RS256,
        header.typ.as_deref() == Some("at+jwt"),
        header.typ.as_deref() == Some("application/at+jwt"),
        header.kid.as_ref().map(String::len),
        Extensions {
            critical: header.crit.is_some(),
            key_url: header.jku.is_some(),
            certificate_url: header.x5u.is_some(),
            own_key: header.jwk.is_some(),
            encrypted: header.enc.is_some(),
            compressed: header.zip.is_some(),
        },
    )
}

/// The one key with the name `id` that the issuer published for RS256 signatures.
fn signing_key<'a>(jwks: &'a Value, id: &str) -> Result<&'a Value> {
    let mut keys = jwks.get("keys").and_then(Value::as_array).ok_or_else(proof_refused)?
        .iter().filter(|key| proof_step::is_text(stated(key, "kid"), id.as_bytes()));
    let material = keys.next().ok_or_else(proof_refused)?;
    let rsa = proof_step::is_text(stated(material, "kty"), b"RSA");
    if !jwt_step::key_admitted(keys.next().is_some(), rsa, key_use(material)) {
        return Err(proof_refused());
    }
    Ok(material)
}

/// What a key says in a field, or `None` where that is no text.
fn stated<'a>(key: &'a Value, field: &str) -> Option<&'a [u8]> {
    string(key, field).ok().map(str::as_bytes)
}

fn key_use(material: &Value) -> KeyUse {
    let text = |name: &str, expected: &str| {
        jwt_step::declared_use(material.get(name).map(|field| field.as_str().map(|value| value == expected)))
    };
    KeyUse {
        algorithm: text("alg", "RS256"),
        purpose: text("use", "sig"),
        operations: jwt_step::declared_use(material.get("key_ops").map(|operations| {
            operations.as_array().map(|items| items.iter().any(|item| item.as_str() == Some("verify")))
        })),
    }
}

pub(super) fn verified_claims(access_token: &str, header: &Header, jwks: &Value) -> Result<Value> {
    let id = header.kid.as_deref().ok_or_else(proof_refused)?;
    let material = signing_key(jwks, id)?;
    let key = DecodingKey::from_rsa_components(string(material, "n")?, string(material, "e")?)
        .map_err(|_| proof_refused())?;
    let mut validation = Validation::new(Algorithm::RS256);
    // The provider checks time using the injected wall clock, and compares issuer, audience and subject with online status.
    validation.validate_exp = false;
    validation.validate_aud = false;
    decode::<Value>(access_token, &key, &validation).map(|token| token.claims).map_err(|_| proof_refused())
}

#[test]
fn omitted_key_restrictions_are_distinct_from_malformed_ones() {
    use serde_json::json;

    let key = json!({"kid":"issuer", "kty":"RSA"});
    let single = json!({"keys":[key.clone()]});
    assert_eq!(signing_key(&single, "issuer").unwrap(), &key);
    assert!(signing_key(&single, "Issuer").is_err());
    assert!(signing_key(&json!({"keys":[key.clone(), key.clone()]}), "issuer").is_err());
    for (name, value) in [
        ("alg", json!(null)), ("use", json!(false)), ("key_ops", json!("verify")),
        ("alg", json!("RS384")), ("use", json!("enc")), ("key_ops", json!(["sign"])),
    ] {
        let mut restricted = key.clone();
        restricted[name] = value;
        assert!(signing_key(&json!({"keys":[restricted]}), "issuer").is_err());
    }
    let allowed = json!({"keys":[{"kid":"issuer", "kty":"RSA", "alg":"RS256", "use":"sig", "key_ops":["sign","verify"]}]});
    assert!(signing_key(&allowed, "issuer").is_ok());
}

#[test]
fn access_headers_require_rs256_and_an_access_media_type() {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("issuer".into());
    for (typ, admitted) in [
        (None, false),
        (Some("JWT"), false),
        (Some("at+jwt"), true),
        (Some("application/at+jwt"), true),
    ] {
        header.typ = typ.map(str::to_owned);
        assert_eq!(admits_header(&header), admitted);
    }
    header.alg = Algorithm::RS384;
    assert!(!admits_header(&header));
}
