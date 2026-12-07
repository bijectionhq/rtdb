//! Pure-Rust Kafka SASL authentication: SCRAM-SHA-256, SCRAM-SHA-512 (RFC 5802 / RFC 7677), and
//! OAUTHBEARER (RFC 7628 via `rtdb-outbound::TokenSource` Monitor; Pass F M18, I10-13).

use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256, Sha512};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScramAlg {
    Sha256,
    Sha512,
}

impl ScramAlg {
    pub const fn mechanism_name(self) -> &'static str {
        match self {
            Self::Sha256 => "SCRAM-SHA-256",
            Self::Sha512 => "SCRAM-SHA-512",
        }
    }
}

/// Stateful pure-Rust SCRAM client state machine (RFC 5802).
pub struct ScramClient {
    alg: ScramAlg,
    username: String,
    password: String,
    client_nonce: String,
    client_first_bare: String,
    expected_server_signature: Option<Vec<u8>>,
}

impl ScramClient {
    pub fn new(alg: ScramAlg, username: String, password: String, client_nonce: String) -> Self {
        let escaped_user = username.replace('=', "=3D").replace(',', "=2C");
        let client_first_bare = format!("n={escaped_user},r={client_nonce}");
        Self {
            alg,
            username,
            password,
            client_nonce,
            client_first_bare,
            expected_server_signature: None,
        }
    }

    pub fn client_first_message(&self) -> Vec<u8> {
        format!("n,,{}", self.client_first_bare).into_bytes()
    }

    pub fn handle_server_first(&mut self, server_first_bytes: &[u8]) -> Result<Vec<u8>, String> {
        let server_first = std::str::from_utf8(server_first_bytes)
            .map_err(|_| "SCRAM server-first message is not UTF-8")?;
        let mut nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;
        for part in server_first.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                nonce = Some(v);
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = Some(v);
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations = v.parse::<u32>().ok();
            }
        }
        let server_nonce = nonce.ok_or("SCRAM server-first missing nonce")?;
        if !server_nonce.starts_with(&self.client_nonce) {
            return Err("SCRAM server nonce does not extend client nonce".into());
        }
        let salt = base64::engine::general_purpose::STANDARD
            .decode(salt_b64.ok_or("SCRAM server-first missing salt")?)
            .map_err(|_| "SCRAM server-first has invalid base64 salt")?;
        let iters = iterations
            .filter(|&i| i >= 4096)
            .ok_or("SCRAM iteration count missing or below 4096")?;

        let client_final_without_proof = format!("c=biws,r={server_nonce}");
        let auth_message = format!(
            "{},{server_first},{client_final_without_proof}",
            self.client_first_bare
        );

        let salted = pbkdf2_hmac(self.alg, self.password.as_bytes(), &salt, iters);
        let client_key = hmac_sign(self.alg, &salted, b"Client Key");
        let stored_key = hash_digest(self.alg, &client_key);
        let client_sig = hmac_sign(self.alg, &stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&client_sig)
            .map(|(a, b)| a ^ b)
            .collect();

        let server_key = hmac_sign(self.alg, &salted, b"Server Key");
        let server_sig = hmac_sign(self.alg, &server_key, auth_message.as_bytes());
        self.expected_server_signature = Some(server_sig);

        let proof_b64 = base64::engine::general_purpose::STANDARD.encode(&proof);
        Ok(format!("{client_final_without_proof},p={proof_b64}").into_bytes())
    }

    pub fn verify_server_final(&self, server_final_bytes: &[u8]) -> Result<(), String> {
        let server_final = std::str::from_utf8(server_final_bytes)
            .map_err(|_| "SCRAM server-final message is not UTF-8")?;
        let verifier_b64 = server_final
            .strip_prefix("v=")
            .ok_or("SCRAM server-final missing v= verifier")?;
        let received = base64::engine::general_purpose::STANDARD
            .decode(verifier_b64)
            .map_err(|_| "SCRAM server-final has invalid base64 verifier")?;
        let expected = self
            .expected_server_signature
            .as_ref()
            .ok_or("SCRAM state machine out of order")?;
        if received.len() != expected.len()
            || received
                .iter()
                .zip(expected)
                .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                != 0
        {
            return Err(format!("SCRAM server signature mismatch for {}", self.username));
        }
        Ok(())
    }
}

/// Encodes an RFC 7628 SASL OAUTHBEARER initial client response for a bearer token.
pub fn oauthbearer_initial_response(access_token: &str, host: &str, port: u16) -> Vec<u8> {
    format!("n,,\x01host={host}\x01port={port}\x01auth=Bearer {access_token}\x01\x01").into_bytes()
}

fn hmac_sign(alg: ScramAlg, key: &[u8], data: &[u8]) -> Vec<u8> {
    match alg {
        ScramAlg::Sha256 => {
            let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC key");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
        ScramAlg::Sha512 => {
            let mut mac = <Hmac<Sha512> as Mac>::new_from_slice(key).expect("HMAC key");
            mac.update(data);
            mac.finalize().into_bytes().to_vec()
        }
    }
}

fn hash_digest(alg: ScramAlg, data: &[u8]) -> Vec<u8> {
    match alg {
        ScramAlg::Sha256 => Sha256::digest(data).to_vec(),
        ScramAlg::Sha512 => Sha512::digest(data).to_vec(),
    }
}

fn pbkdf2_hmac(alg: ScramAlg, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut salt_block = Vec::with_capacity(salt.len() + 4);
    salt_block.extend_from_slice(salt);
    salt_block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sign(alg, password, &salt_block);
    let mut out = u.clone();
    for _ in 1..iterations {
        u = hmac_sign(alg, password, &u);
        for (o, b) in out.iter_mut().zip(&u) {
            *o ^= *b;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scram_sha256_client_produces_rfc7677_first_message_and_oauthbearer_frame() {
        let client = ScramClient::new(ScramAlg::Sha256, "alice".into(), "pencil".into(), "rOprNGfwEbeRWgbNEkqO".into());
        assert_eq!(
            std::str::from_utf8(&client.client_first_message()).unwrap(),
            "n,,n=alice,r=rOprNGfwEbeRWgbNEkqO"
        );
        let oauth = oauthbearer_initial_response("tok123", "broker.internal", 9092);
        assert_eq!(
            std::str::from_utf8(&oauth).unwrap(),
            "n,,\x01host=broker.internal\x01port=9092\x01auth=Bearer tok123\x01\x01"
        );
    }
}
