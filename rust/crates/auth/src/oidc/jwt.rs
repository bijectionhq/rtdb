use jsonwebtoken::{Algorithm, DecodingKey, Header, Validation, decode, decode_header};
use rtdb_value::error::Result;
use serde_json::Value;

use super::{proof_refused, string};

pub(super) fn read_header(access_token: &str) -> Result<Option<Header>> {
    // Opaque tokens can include dots. A recognizable JOSE header commits the token to signed verification.
    let header = match decode_header(access_token) {
        Ok(header) => header,
        Err(_) => {
            let first = access_token.split('.').next().unwrap_or_default();
            if base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, first)
                .ok().and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok()).is_some_and(|header| header.is_object())
            {
                return Err(proof_refused());
            }
            return Ok(None);
        }
    };
    if header.alg != Algorithm::RS256
        || !matches!(header.typ.as_deref(), Some("at+jwt" | "application/at+jwt"))
        || header.kid.as_ref().is_none_or(String::is_empty)
        || header.crit.is_some() || header.jku.is_some() || header.x5u.is_some()
        || header.jwk.is_some() || header.enc.is_some() || header.zip.is_some()
    {
        return Err(proof_refused());
    }
    Ok(Some(header))
}

pub(super) fn verified_claims(access_token: &str, header: &Header, jwks: &Value) -> Result<Value> {
    let id = header.kid.as_deref().ok_or_else(proof_refused)?;
    let mut keys = jwks.get("keys").and_then(Value::as_array).ok_or_else(proof_refused)?
        .iter().filter(|key| string(key, "kid").ok() == Some(id));
    let material = keys.next().ok_or_else(proof_refused)?;
    if keys.next().is_some() || string(material, "kty").ok() != Some("RSA")
        || material.get("alg").is_some_and(|alg| alg.as_str() != Some("RS256"))
        || material.get("use").is_some_and(|purpose| purpose.as_str() != Some("sig"))
        || material.get("key_ops").is_some_and(|operations| {
            !operations.as_array().is_some_and(|items| items.iter().any(|item| item.as_str() == Some("verify")))
        })
    {
        return Err(proof_refused());
    }
    let key = DecodingKey::from_rsa_components(string(material, "n")?, string(material, "e")?)
        .map_err(|_| proof_refused())?;
    let mut validation = Validation::new(Algorithm::RS256);
    // The provider checks time using the injected wall clock, and compares issuer, audience and subject with online status.
    validation.validate_exp = false;
    validation.validate_aud = false;
    decode::<Value>(access_token, &key, &validation).map(|token| token.claims).map_err(|_| proof_refused())
}
