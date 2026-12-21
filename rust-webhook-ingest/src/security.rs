use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

/// Computes the `sha256=<hex>` signature for a raw webhook body.
pub fn sign_payload(secret: &[u8], body: &[u8]) -> Result<String, &'static str> {
    let mut mac = HmacSha256::new_from_slice(secret).map_err(|_| "invalid HMAC key")?;
    mac.update(body);
    let bytes = mac.finalize().into_bytes();
    Ok(format!("sha256={}", hex::encode(bytes)))
}

/// Performs constant-time verification of an `X-Signature-256` header (`sha256=<hex>`).
pub fn verify_signature(secret: &[u8], body: &[u8], header_value: &str) -> bool {
    let hex_sig = header_value
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or(header_value.trim());

    let Ok(expected_bytes) = hex::decode(hex_sig) else {
        return false;
    };

    let Ok(mut mac) = HmacSha256::new_from_slice(secret) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&expected_bytes).is_ok()
}
