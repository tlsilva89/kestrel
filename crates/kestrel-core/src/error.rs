use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum KestrelCoreError {
    #[error("invalid SKU '{0}': must be 1..=64 ASCII characters in [A-Z0-9._-/]")]
    InvalidSku(String),

    #[error("invalid node_id '{0}': must be 2..=64 ASCII characters in [a-zA-Z0-9._-]")]
    InvalidNodeId(String),

    #[error("invalid field '{field}': must be non-empty and at most {max_len} characters")]
    InvalidText { field: &'static str, max_len: usize },

    #[error("invalid stock reason '{0}': expected RESUPPLY, CONSUMED, DAMAGED, or ADJUST")]
    InvalidReason(String),

    #[error("invalid node role '{0}': expected edge or relay")]
    InvalidNodeRole(String),

    #[error("invalid quantity '{0}': must be a finite decimal number")]
    InvalidQuantity(String),

    #[error("delta_qty cannot be zero")]
    ZeroQuantity,

    #[error("delta_qty '{0}' exceeds maximum supported precision of 4 decimal places")]
    PrecisionExceeded(String),

    #[error("invalid sign for reason {reason}: {requirement}")]
    InvalidReasonSign {
        reason: &'static str,
        requirement: &'static str,
    },

    #[error("unsupported sneakernet schema version {0} (expected {1})")]
    UnsupportedSchemaVersion(u32, u32),

    #[error("sneakernet integrity check failed: SHA-256 checksum mismatch")]
    ChecksumMismatch,

    #[error("invalid Ed25519 public key '{0}': expected 64-char hex encoded 32-byte key")]
    InvalidPublicKey(String),

    #[error("invalid Ed25519 secret key: expected 64-char hex encoded 32-byte key")]
    InvalidSecretKey,

    #[error("missing Ed25519 signature required by pinned Hub node key")]
    MissingSignature,

    #[error("Ed25519 public key does not match the node's pinned key on the Hub")]
    PublicKeyMismatch,

    #[error("Ed25519 cryptographic signature verification failed")]
    InvalidSignature,

    #[error("arithmetic overflow while calculating stock balance")]
    ArithmeticOverflow,
}
