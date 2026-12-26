use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use rand::rngs::OsRng;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::domain::Item;
use crate::dto::PushEventDto;
use crate::error::KestrelCoreError;
use crate::sneakernet::constant_time_hex_eq;

const DOMAIN_SEP_SNEAKERNET: &[u8] = b"kestrel:v2:sneakernet:";
const DOMAIN_SEP_PUSH: &[u8] = b"kestrel:v2:push:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignatureStatus {
    Verified { public_key: String },
    Unsigned,
}

/// Generates a new Ed25519 keypair, returning `(secret_key_hex, public_key_hex)`.
pub fn generate_ed25519_keypair() -> (String, String) {
    let signing_key = SigningKey::generate(&mut OsRng);
    let verifying_key = signing_key.verifying_key();
    (
        hex::encode(signing_key.to_bytes()),
        hex::encode(verifying_key.to_bytes()),
    )
}

/// Validates and normalizes a 32-byte (64 hex chars) Ed25519 public key.
pub fn validate_ed25519_public_key(public_key_hex: &str) -> Result<String, KestrelCoreError> {
    let clean = public_key_hex.trim().to_ascii_lowercase();
    let bytes = hex::decode(&clean)
        .map_err(|_| KestrelCoreError::InvalidPublicKey(public_key_hex.to_string()))?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| KestrelCoreError::InvalidPublicKey(public_key_hex.to_string()))?;
    VerifyingKey::from_bytes(&arr)
        .map_err(|_| KestrelCoreError::InvalidPublicKey(public_key_hex.to_string()))?;
    Ok(clean)
}

/// Derives the Ed25519 public key hex from a secret key hex.
pub fn public_key_from_secret_hex(secret_key_hex: &str) -> Result<String, KestrelCoreError> {
    let signing_key = parse_signing_key(secret_key_hex)?;
    Ok(hex::encode(signing_key.verifying_key().to_bytes()))
}

/// Signs a Sneakernet payload SHA-256 hex digest with an Ed25519 private key.
pub fn sign_sneakernet_digest(
    secret_key_hex: &str,
    payload_sha256: &str,
) -> Result<(String, String), KestrelCoreError> {
    let signing_key = parse_signing_key(secret_key_hex)?;
    let msg = domain_message(DOMAIN_SEP_SNEAKERNET, payload_sha256);
    let sig = signing_key.sign(&msg);
    Ok((
        hex::encode(signing_key.verifying_key().to_bytes()),
        hex::encode(sig.to_bytes()),
    ))
}

/// Verifies a Sneakernet Ed25519 signature against `payload_sha256` and an optional pinned key.
pub fn verify_sneakernet_signature(
    payload_sha256: &str,
    public_key_hex: Option<&str>,
    signature_hex: Option<&str>,
    pinned_public_key_hex: Option<&str>,
) -> Result<SignatureStatus, KestrelCoreError> {
    verify_domain_signature(
        DOMAIN_SEP_SNEAKERNET,
        payload_sha256,
        public_key_hex,
        signature_hex,
        pinned_public_key_hex,
    )
}

#[derive(Serialize)]
struct CanonicalPushBody<'a> {
    node_id: &'a str,
    items: &'a [Item],
    events: &'a [PushEventDto],
}

/// Computes canonical SHA-256 digest of a PushRequest body for Ed25519 signing/verification.
pub fn compute_push_digest(node_id: &str, items: &[Item], events: &[PushEventDto]) -> String {
    let body = CanonicalPushBody {
        node_id,
        items,
        events,
    };
    let bytes = serde_json::to_vec(&body).expect("serializing canonical push body never fails");
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

/// Signs a PushRequest body, returning `(public_key_hex, signature_hex)`.
pub fn sign_push_body(
    secret_key_hex: &str,
    node_id: &str,
    items: &[Item],
    events: &[PushEventDto],
) -> Result<(String, String), KestrelCoreError> {
    let digest = compute_push_digest(node_id, items, events);
    let signing_key = parse_signing_key(secret_key_hex)?;
    let msg = domain_message(DOMAIN_SEP_PUSH, &digest);
    let sig = signing_key.sign(&msg);
    Ok((
        hex::encode(signing_key.verifying_key().to_bytes()),
        hex::encode(sig.to_bytes()),
    ))
}

/// Verifies a PushRequest Ed25519 signature against an optional pinned node public key.
pub fn verify_push_signature(
    node_id: &str,
    items: &[Item],
    events: &[PushEventDto],
    public_key_hex: Option<&str>,
    signature_hex: Option<&str>,
    pinned_public_key_hex: Option<&str>,
) -> Result<SignatureStatus, KestrelCoreError> {
    let digest = compute_push_digest(node_id, items, events);
    verify_domain_signature(
        DOMAIN_SEP_PUSH,
        &digest,
        public_key_hex,
        signature_hex,
        pinned_public_key_hex,
    )
}

fn verify_domain_signature(
    domain_sep: &[u8],
    digest_hex: &str,
    public_key_hex: Option<&str>,
    signature_hex: Option<&str>,
    pinned_public_key_hex: Option<&str>,
) -> Result<SignatureStatus, KestrelCoreError> {
    match (public_key_hex, signature_hex) {
        (None, None) => {
            if pinned_public_key_hex.is_some() {
                return Err(KestrelCoreError::MissingSignature);
            }
            Ok(SignatureStatus::Unsigned)
        }
        (Some(_), None) | (None, Some(_)) => Err(KestrelCoreError::InvalidSignature),
        (Some(pk_raw), Some(sig_raw)) => {
            let pk_norm = validate_ed25519_public_key(pk_raw)?;

            if let Some(pinned_raw) = pinned_public_key_hex {
                let pinned_norm = validate_ed25519_public_key(pinned_raw)?;
                if !constant_time_hex_eq(&pk_norm, &pinned_norm) {
                    return Err(KestrelCoreError::PublicKeyMismatch);
                }
            }

            let pk_bytes: [u8; 32] = hex::decode(&pk_norm)
                .map_err(|_| KestrelCoreError::InvalidPublicKey(pk_norm.clone()))?
                .try_into()
                .map_err(|_| KestrelCoreError::InvalidPublicKey(pk_norm.clone()))?;
            let verifying_key = VerifyingKey::from_bytes(&pk_bytes)
                .map_err(|_| KestrelCoreError::InvalidPublicKey(pk_norm.clone()))?;

            let sig_bytes: [u8; 64] = hex::decode(sig_raw.trim())
                .map_err(|_| KestrelCoreError::InvalidSignature)?
                .try_into()
                .map_err(|_| KestrelCoreError::InvalidSignature)?;
            let signature = Signature::from_bytes(&sig_bytes);

            let msg = domain_message(domain_sep, digest_hex);
            verifying_key
                .verify(&msg, &signature)
                .map_err(|_| KestrelCoreError::InvalidSignature)?;

            Ok(SignatureStatus::Verified {
                public_key: pk_norm,
            })
        }
    }
}

fn parse_signing_key(secret_key_hex: &str) -> Result<SigningKey, KestrelCoreError> {
    let bytes: [u8; 32] = hex::decode(secret_key_hex.trim())
        .map_err(|_| KestrelCoreError::InvalidSecretKey)?
        .try_into()
        .map_err(|_| KestrelCoreError::InvalidSecretKey)?;
    Ok(SigningKey::from_bytes(&bytes))
}

fn domain_message(prefix: &[u8], digest_hex: &str) -> Vec<u8> {
    let mut msg = Vec::with_capacity(prefix.len() + digest_hex.len());
    msg.extend_from_slice(prefix);
    msg.extend_from_slice(digest_hex.as_bytes());
    msg
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::StockReason;
    use crate::sneakernet::ExportEnvelope;
    use crate::validation::new_uuid_v7;
    use chrono::Utc;
    use rust_decimal::Decimal;

    #[test]
    fn ed25519_sneakernet_signing_verification_and_tamper_detection() {
        let (sk, pk) = generate_ed25519_keypair();
        let (_, other_pk) = generate_ed25519_keypair();
        assert_eq!(public_key_from_secret_hex(&sk).unwrap(), pk);

        let item_id = new_uuid_v7();
        let now = Utc::now();
        let mut env = ExportEnvelope::new(
            "edge-kharkiv-01".to_string(),
            vec![Item {
                id: item_id,
                sku: "MED-TQ-01".to_string(),
                name: "Турнікет CAT Gen 7".to_string(),
                unit: "unit".to_string(),
                created_at: now,
            }],
            vec![PushEventDto {
                event_id: new_uuid_v7(),
                item_id,
                sku: Some("MED-TQ-01".to_string()),
                delta_qty: Decimal::from(10),
                reason: StockReason::Resupply,
                note: None,
                created_at: now,
            }],
        );

        // Unsigned passes when no key pinned, fails when key is pinned
        assert_eq!(
            env.verify_signature(None).unwrap(),
            SignatureStatus::Unsigned
        );
        assert_eq!(
            env.verify_signature(Some(&pk)),
            Err(KestrelCoreError::MissingSignature)
        );

        // Sign and verify against pinned key
        env.sign(&sk).unwrap();
        assert_eq!(
            env.verify_signature(Some(&pk)).unwrap(),
            SignatureStatus::Verified {
                public_key: pk.clone()
            }
        );

        // Wrong pinned key fails
        assert_eq!(
            env.verify_signature(Some(&other_pk)),
            Err(KestrelCoreError::PublicKeyMismatch)
        );

        // Tampering with signature fails
        let mut bad_sig = env.clone();
        bad_sig.signature = Some("00".repeat(64));
        assert_eq!(
            bad_sig.verify_signature(Some(&pk)),
            Err(KestrelCoreError::InvalidSignature)
        );
    }

    #[test]
    fn ed25519_push_body_signing_and_tamper_rejection() {
        let (sk, pk) = generate_ed25519_keypair();
        let item_id = new_uuid_v7();
        let events = vec![PushEventDto {
            event_id: new_uuid_v7(),
            item_id,
            sku: Some("MED-TQ-01".to_string()),
            delta_qty: Decimal::from(-3),
            reason: StockReason::Consumed,
            note: Some("Бригада А".to_string()),
            created_at: Utc::now(),
        }];

        let (pub_hex, sig_hex) = sign_push_body(&sk, "edge-alpha", &[], &events).unwrap();
        assert_eq!(pub_hex, pk);
        assert!(verify_push_signature(
            "edge-alpha",
            &[],
            &events,
            Some(&pub_hex),
            Some(&sig_hex),
            Some(&pk)
        )
        .is_ok());

        // Tampering with payload fails signature check
        let mut tampered_events = events.clone();
        tampered_events[0].delta_qty = Decimal::from(-300);
        assert_eq!(
            verify_push_signature(
                "edge-alpha",
                &[],
                &tampered_events,
                Some(&pub_hex),
                Some(&sig_hex),
                Some(&pk)
            ),
            Err(KestrelCoreError::InvalidSignature)
        );
    }
}
