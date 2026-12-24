//! Verification of the application's signed order to revoke one subject's
//! grants.
//!
//! A subject revocation says "every grant this subject was given until now is
//! withdrawn". It retires no generation, so nobody else's plan ends and no
//! artifact is rebuilt. Only the application's backend may say it, so the
//! order is signed with the backend's grant key under a domain separator of
//! its own. Framing, size bounds and verification order are the grant's.

use std::collections::BTreeMap;

use authz::Principal;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{GrantVerifier, MAX_PAYLOAD_BYTES, MAX_TOKEN_BYTES};

/// Domain separator prepended to a subject-revocation payload before signing.
pub const SUBJECT_REVOCATION_SIGNING_DOMAIN: &[u8] = b"calque.subject-revocation.v1\0";

/// The only subject-revocation payload version this verifier accepts.
pub const SUBJECT_REVOCATION_VERSION: u32 = 1;

/// How long one order may be presented for. This bounds how long a captured
/// order stays presentable; what it revoked stays revoked.
pub const MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS: u64 = 5 * 60;

/// The signed payload of a subject revocation. An order that names anything
/// beyond its fields is refused rather than half-read.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SubjectRevocationClaims {
    pub version: u32,
    pub key_id: String,
    pub audience: String,
    /// The subject exactly as its grants spell it.
    pub subject: String,
    pub issued_at_unix_seconds: u64,
    pub expires_at_unix_seconds: u64,
}

/// An authenticated order: every grant of `subject` issued until now is
/// withdrawn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedSubjectRevocation {
    pub subject: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SubjectRevocationError {
    #[error("subject revocation exceeds its size bound")]
    TokenTooLarge,
    #[error("subject revocation is not exactly one payload and one signature")]
    InvalidFraming,
    #[error("subject revocation is not valid unpadded base64url")]
    InvalidEncoding,
    #[error("subject revocation payload is not a well-formed order")]
    MalformedPayload,
    #[error("subject revocation version {0} is not supported")]
    UnsupportedVersion(u32),
    #[error("subject revocation names no key this deployment trusts")]
    UnknownKeyId,
    #[error("subject revocation signature verification failed")]
    InvalidSignature,
    #[error("subject revocation was issued for a different audience")]
    AudienceMismatch,
    #[error("subject revocation names a subject no grant can carry")]
    MalformedSubject,
    #[error(
        "subject revocation expiry does not follow its issue time, or exceeds the maximum window"
    )]
    InvalidValidityWindow,
    #[error("subject revocation is not yet valid")]
    NotYetValid,
    #[error("subject revocation has expired")]
    Expired,
}

/// Builds the exact byte string a subject-revocation signature covers.
pub fn subject_revocation_signing_input(payload: &[u8]) -> Vec<u8> {
    let mut signed = Vec::with_capacity(SUBJECT_REVOCATION_SIGNING_DOMAIN.len() + payload.len());
    signed.extend_from_slice(SUBJECT_REVOCATION_SIGNING_DOMAIN);
    signed.extend_from_slice(payload);
    signed
}

impl GrantVerifier {
    /// Verifies one presented subject revocation against this deployment's grant keys
    /// and audience.
    pub fn verify_subject_revocation(
        &self,
        token: &str,
        now_unix_seconds: u64,
    ) -> Result<VerifiedSubjectRevocation, SubjectRevocationError> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(SubjectRevocationError::TokenTooLarge);
        }
        let (encoded_payload, encoded_signature) = token
            .split_once('.')
            .ok_or(SubjectRevocationError::InvalidFraming)?;
        if encoded_signature.contains('.') {
            return Err(SubjectRevocationError::InvalidFraming);
        }
        let payload = URL_SAFE_NO_PAD
            .decode(encoded_payload)
            .map_err(|_| SubjectRevocationError::InvalidEncoding)?;
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(SubjectRevocationError::TokenTooLarge);
        }
        let signature = URL_SAFE_NO_PAD
            .decode(encoded_signature)
            .map_err(|_| SubjectRevocationError::InvalidEncoding)?;
        let claims: SubjectRevocationClaims = serde_json::from_slice(&payload)
            .map_err(|_| SubjectRevocationError::MalformedPayload)?;
        if claims.version != SUBJECT_REVOCATION_VERSION {
            return Err(SubjectRevocationError::UnsupportedVersion(claims.version));
        }
        let key = self
            .keys
            .get(&claims.key_id)
            .ok_or(SubjectRevocationError::UnknownKeyId)?;
        key.verify(&subject_revocation_signing_input(&payload), &signature)
            .map_err(|_| SubjectRevocationError::InvalidSignature)?;

        // Everything below here is authenticated.
        if claims.audience != self.audience {
            return Err(SubjectRevocationError::AudienceMismatch);
        }
        if claims.expires_at_unix_seconds <= claims.issued_at_unix_seconds
            || claims.expires_at_unix_seconds - claims.issued_at_unix_seconds
                > MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS
        {
            return Err(SubjectRevocationError::InvalidValidityWindow);
        }
        if now_unix_seconds < claims.issued_at_unix_seconds {
            return Err(SubjectRevocationError::NotYetValid);
        }
        if now_unix_seconds >= claims.expires_at_unix_seconds {
            return Err(SubjectRevocationError::Expired);
        }
        // A subject no grant can name is refused rather than revoked for nothing.
        let principal = Principal::new(claims.subject, BTreeMap::new())
            .map_err(|_| SubjectRevocationError::MalformedSubject)?;
        Ok(VerifiedSubjectRevocation {
            subject: principal.subject().to_owned(),
        })
    }
}
