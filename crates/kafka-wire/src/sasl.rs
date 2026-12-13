use base64::Engine;
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use sha2::{Digest, Sha256, Sha512};

use crate::{Result, WireError};

type HmacSha256 = Hmac<Sha256>;
type HmacSha512 = Hmac<Sha512>;

pub fn build_plain_auth_bytes(username: &str, password: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(username.len() + password.len() + 2);
    out.push(0);
    out.extend_from_slice(username.as_bytes());
    out.push(0);
    out.extend_from_slice(password.as_bytes());
    out
}

pub fn build_oauthbearer_auth_bytes(token: &str) -> Vec<u8> {
    format!("n,,\x01auth=Bearer {token}\x01\x01").into_bytes()
}

#[derive(Debug, Clone, Copy)]
pub enum ScramVariant {
    Sha256,
    Sha512,
}

pub struct ScramClientState {
    variant: ScramVariant,
    password: String,
    client_nonce: String,
    client_first_bare: String,
}

impl ScramClientState {
    pub fn start(variant: ScramVariant, username: &str, password: &str) -> (Self, Vec<u8>) {
        let mut nonce_raw = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut nonce_raw);
        let client_nonce = base64::engine::general_purpose::STANDARD.encode(nonce_raw);
        let escaped_user = username.replace('=', "=3D").replace(',', "=2C");
        let client_first_bare = format!("n={escaped_user},r={client_nonce}");
        let msg = format!("n,,{client_first_bare}");
        (
            Self {
                variant,
                password: password.to_string(),
                client_nonce,
                client_first_bare,
            },
            msg.into_bytes(),
        )
    }

    pub fn handle_server_first(&self, server_first: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        let sf_str = std::str::from_utf8(server_first)
            .map_err(|e| WireError::Sasl(format!("Invalid UTF-8 in SCRAM server-first: {e}")))?;

        let mut server_nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;

        for part in sf_str.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                server_nonce = Some(v);
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = Some(v);
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations = v.parse::<u32>().ok();
            }
        }

        let server_nonce = server_nonce
            .ok_or_else(|| WireError::Sasl("Missing nonce in SCRAM server-first".to_string()))?;
        if !server_nonce.starts_with(&self.client_nonce) {
            return Err(WireError::Sasl("SCRAM server nonce mismatch".to_string()));
        }
        let salt = base64::engine::general_purpose::STANDARD
            .decode(salt_b64.ok_or_else(|| WireError::Sasl("Missing salt in SCRAM".to_string()))?)
            .map_err(|e| WireError::Sasl(e.to_string()))?;
        let iter =
            iterations.ok_or_else(|| WireError::Sasl("Missing iterations in SCRAM".to_string()))?;

        let client_final_without_proof = format!("c=biws,r={server_nonce}");
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, sf_str, client_final_without_proof
        );

        let (proof, expected_server_sig) = match self.variant {
            ScramVariant::Sha256 => {
                let mut salted = [0u8; 32];
                pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iter, &mut salted);
                let client_key = hmac_sha256(&salted, b"Client Key");
                let stored_key = Sha256::digest(&client_key);
                let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let server_key = hmac_sha256(&salted, b"Server Key");
                let server_sig = hmac_sha256(&server_key, auth_message.as_bytes());
                (proof, server_sig)
            }
            ScramVariant::Sha512 => {
                let mut salted = [0u8; 64];
                pbkdf2_hmac::<Sha512>(self.password.as_bytes(), &salt, iter, &mut salted);
                let client_key = hmac_sha512(&salted, b"Client Key");
                let stored_key = Sha512::digest(&client_key);
                let client_sig = hmac_sha512(&stored_key, auth_message.as_bytes());
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let server_key = hmac_sha512(&salted, b"Server Key");
                let server_sig = hmac_sha512(&server_key, auth_message.as_bytes());
                (proof, server_sig)
            }
        };

        let proof_b64 = base64::engine::general_purpose::STANDARD.encode(proof);
        let client_final = format!("{client_final_without_proof},p={proof_b64}");
        Ok((client_final.into_bytes(), expected_server_sig))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_sha512(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha512::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_and_oauth_bytes_format() {
        assert_eq!(build_plain_auth_bytes("u", "p"), b"\0u\0p");
        let oauth = String::from_utf8(build_oauthbearer_auth_bytes("tok123")).unwrap();
        assert!(oauth.contains("auth=Bearer tok123"));
    }
}
