use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::{Digest, Sha256};

use super::error::{ReplError, ReplResult};

type HmacSha256 = Hmac<Sha256>;

pub struct ScramClient {
    pub client_nonce_b64: String,
    pub client_first_bare: String,
    pub client_first: String,
}

impl ScramClient {
    pub fn new(username: &str) -> Self {
        let mut nonce = [0u8; 18];
        rand::rng().fill_bytes(&mut nonce);
        let nonce_b64 = B64.encode(nonce);
        let user = sasl_escape(username);
        let client_first_bare = format!("n={user},r={nonce_b64}");
        let client_first = format!("n,,{client_first_bare}");
        Self {
            client_nonce_b64: nonce_b64,
            client_first_bare,
            client_first,
        }
    }

    pub fn client_final(
        &self,
        password: &str,
        server_first: &str,
    ) -> ReplResult<(String, String, Vec<u8>)> {
        let (rnonce, salt_b64, iters) = parse_server_first(server_first)?;

        if !rnonce.starts_with(&self.client_nonce_b64) {
            return Err(ReplError::Auth("SCRAM nonce mismatch".into()));
        }
        let salt = B64
            .decode(salt_b64.as_bytes())
            .map_err(|e| ReplError::Auth(format!("SCRAM invalid salt base64: {e}")))?;

        let channel_binding = "biws"; // base64("n,,")
        let client_final_wo_proof = format!("c={channel_binding},r={rnonce}");
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_wo_proof
        );

        let salted_password = hi_sha256(password.as_bytes(), &salt, iters);
        let client_key = hmac_sha256(&salted_password, b"Client Key");
        let stored_key = Sha256::digest(&client_key);
        let client_sig = hmac_sha256(stored_key.as_slice(), auth_message.as_bytes());
        let proof = xor_bytes(&client_key, &client_sig);
        let proof_b64 = B64.encode(proof);

        let client_final = format!("{client_final_wo_proof},p={proof_b64}");
        Ok((client_final, auth_message, salted_password))
    }

    pub fn verify_server_final(
        server_final: &str,
        salted_password: &[u8],
        auth_message: &str,
    ) -> ReplResult<()> {
        if let Some(err) = server_final.split(',').find_map(|p| p.strip_prefix("e=")) {
            return Err(ReplError::Auth(format!("SCRAM server error: {err}")));
        }
        let v = server_final
            .split(',')
            .find_map(|p| p.strip_prefix("v="))
            .ok_or_else(|| ReplError::Auth("SCRAM missing server signature".into()))?;

        let server_sig = B64
            .decode(v.trim().as_bytes())
            .map_err(|e| ReplError::Auth(format!("SCRAM invalid signature base64: {e}")))?;

        let server_key = hmac_sha256(salted_password, b"Server Key");
        let expected = hmac_sha256(&server_key, auth_message.as_bytes());

        let ok = server_sig.len() == expected.len()
            && server_sig
                .iter()
                .zip(&expected)
                .fold(0u8, |a, (x, y)| a | (x ^ y))
                == 0;

        if !ok {
            return Err(ReplError::Auth("SCRAM signature mismatch".into()));
        }
        Ok(())
    }
}

/// Upper bound on the server-chosen PBKDF2 iteration count. PostgreSQL
/// defaults to 4096; the count comes from the wire, so without a cap a
/// hostile or broken server can make the client burn minutes of CPU in
/// `hi_sha256` before any deadline fires. 1e6 iterations is ~1s of
/// HMAC-SHA256 and far above any sane server configuration.
const MAX_SCRAM_ITERATIONS: u32 = 1_000_000;

fn parse_server_first(s: &str) -> ReplResult<(String, String, u32)> {
    let mut r = None;
    let mut salt = None;
    let mut iters = None;
    for part in s.split(',') {
        if let Some(v) = part.strip_prefix("r=") {
            r = Some(v.to_string());
        } else if let Some(v) = part.strip_prefix("s=") {
            salt = Some(v.to_string());
        } else if let Some(v) = part.strip_prefix("i=") {
            iters = v.parse::<u32>().ok();
        }
    }
    let iters = iters.ok_or_else(|| ReplError::Auth("SCRAM: missing iterations (i=)".into()))?;
    if iters == 0 || iters > MAX_SCRAM_ITERATIONS {
        return Err(ReplError::Auth(format!(
            "SCRAM: unreasonable iteration count {iters} (max {MAX_SCRAM_ITERATIONS})"
        )));
    }
    Ok((
        r.ok_or_else(|| ReplError::Auth("SCRAM: missing nonce (r=)".into()))?,
        salt.ok_or_else(|| ReplError::Auth("SCRAM: missing salt (s=)".into()))?,
        iters,
    ))
}

fn sasl_escape(u: &str) -> String {
    u.replace('=', "=3D").replace(',', "=2C")
}

fn hi_sha256(password: &[u8], salt: &[u8], iters: u32) -> Vec<u8> {
    let mut s1 = Vec::with_capacity(salt.len() + 4);
    s1.extend_from_slice(salt);
    s1.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256(password, &s1);
    let mut out = u.clone();
    for _ in 1..iters {
        u = hmac_sha256(password, &u);
        for (o, ui) in out.iter_mut().zip(u.iter()) {
            *o ^= *ui;
        }
    }
    out
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

fn xor_bytes(a: &[u8], b: &[u8]) -> Vec<u8> {
    a.iter().zip(b.iter()).map(|(x, y)| x ^ y).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_first(iters: &str) -> String {
        format!("r=clientnonceSERVERNONCE,s=c2FsdA==,i={iters}")
    }

    #[test]
    fn unreasonable_iteration_counts_are_rejected_before_hashing() {
        // The count is server-chosen; u32::MAX would pin a CPU in
        // hi_sha256. Rejection must happen at parse time.
        for bad in ["0", "1000001", "4294967295"] {
            let err = parse_server_first(&server_first(bad)).unwrap_err();
            assert!(err.to_string().contains("iteration"), "{bad}: {err}");
        }
        assert_eq!(parse_server_first(&server_first("4096")).unwrap().2, 4096);
        assert_eq!(
            parse_server_first(&server_first("1000000")).unwrap().2,
            1_000_000
        );
    }

    #[test]
    fn malformed_server_messages_never_panic() {
        let client = ScramClient {
            client_nonce_b64: "clientnonce".into(),
            client_first_bare: "n=u,r=clientnonce".into(),
            client_first: "n,,n=u,r=clientnonce".into(),
        };
        // Deterministic sweep: truncations and seeded mutations of a
        // valid server-first / server-final must return Ok/Err, and a
        // mutated iteration count must never start a long hash loop
        // (mutations that keep i= small are fine; the cap rejects the
        // rest before hashing).
        let valid_first = server_first("1");
        let valid_final = "v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        let mut state: u64 = 0x9e3779b97f4a7c15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..2_000 {
            let mut bytes = valid_first.as_bytes().to_vec();
            let pos = (next() as usize) % bytes.len();
            bytes[pos] = (next() % 128) as u8;
            if let Ok(s) = std::str::from_utf8(&bytes) {
                let _ = client.client_final("pw", s);
            }
            let mut bytes = valid_final.as_bytes().to_vec();
            let pos = (next() as usize) % bytes.len();
            bytes[pos] = (next() % 128) as u8;
            if let Ok(s) = std::str::from_utf8(&bytes) {
                let _ = ScramClient::verify_server_final(s, &[0u8; 32], "auth");
            }
        }
        for cut in 0..valid_first.len() {
            let _ = client.client_final("pw", &valid_first[..cut]);
        }
    }
}
