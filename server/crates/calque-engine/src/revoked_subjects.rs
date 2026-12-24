//! The subjects whose grants the application revoked without retiring the
//! authorization generation they share with everyone else.
//!
//! A revocation covers every grant its subject was issued through one second.
//! A plan token and an artifact capability carry who they were granted to and
//! when that grant was issued, so both end with the grant they came from.

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use dataset_grant::MAX_GRANT_LIFETIME_SECONDS;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// How long a revocation is kept: past it, every grant it covers has expired,
/// and so has every plan and artifact capability drawn from one. The minute
/// over the longest grant is for a clock that steps back.
pub(crate) const REVOCATION_KEPT_SECONDS: u64 = MAX_GRANT_LIFETIME_SECONDS + 60;

/// A subject as tokens and the store name it: 16 bytes of its SHA-256, so a
/// token stays one size and carries no identifier of the application's.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct SubjectDigest(String);

impl SubjectDigest {
    pub(crate) fn of(subject: &str) -> Self {
        Self(URL_SAFE_NO_PAD.encode(&Sha256::digest(subject)[..16]))
    }

    pub(crate) fn from_stored(digest: String) -> Self {
        Self(digest)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

/// Whom a plan was granted to, and when the grant behind it was issued.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Grantee {
    subject: SubjectDigest,
    issued_at_unix_seconds: u64,
}

impl Grantee {
    pub(crate) fn new(subject: &str, issued_at_unix_seconds: u64) -> Self {
        Self {
            subject: SubjectDigest::of(subject),
            issued_at_unix_seconds,
        }
    }
}

/// The revocations in force, shared by everything that checks a grant or what
/// was drawn from one.
#[derive(Debug, Clone, Default)]
pub struct RevokedSubjects(Arc<RwLock<HashMap<SubjectDigest, u64>>>);

impl RevokedSubjects {
    pub(crate) fn from_stored(revoked: impl IntoIterator<Item = (SubjectDigest, u64)>) -> Self {
        Self(Arc::new(RwLock::new(revoked.into_iter().collect())))
    }

    /// Covers every grant of `subject` issued through `through_unix_seconds`,
    /// and forgets the revocations that no unexpired grant can fall under.
    pub(crate) fn revoke(
        &self,
        subject: SubjectDigest,
        through_unix_seconds: u64,
        now_unix_seconds: u64,
    ) {
        let mut revoked = self.0.write().unwrap_or_else(PoisonError::into_inner);
        revoked.retain(|_, through| {
            through.saturating_add(REVOCATION_KEPT_SECONDS) > now_unix_seconds
        });
        let through = revoked.entry(subject).or_default();
        *through = (*through).max(through_unix_seconds);
    }

    pub(crate) fn covers(&self, grantee: &Grantee) -> bool {
        self.0
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&grantee.subject)
            .is_some_and(|through| grantee.issued_at_unix_seconds <= *through)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_800_000_000;

    #[test]
    fn a_revocation_covers_its_subjects_grants_through_its_second_and_nobody_elses() {
        let revoked = RevokedSubjects::default();
        assert!(!revoked.covers(&Grantee::new("ana", NOW)));
        revoked.revoke(SubjectDigest::of("ana"), NOW, NOW);
        assert!(revoked.covers(&Grantee::new("ana", NOW - 1)));
        assert!(revoked.covers(&Grantee::new("ana", NOW)));
        assert!(!revoked.covers(&Grantee::new("ana", NOW + 1)));
        assert!(!revoked.covers(&Grantee::new("bob", NOW)));
    }

    #[test]
    fn a_revocation_never_moves_back() {
        let revoked = RevokedSubjects::default();
        revoked.revoke(SubjectDigest::of("ana"), NOW, NOW);
        revoked.revoke(SubjectDigest::of("ana"), NOW - 5, NOW);
        assert!(revoked.covers(&Grantee::new("ana", NOW)));
    }

    #[test]
    fn a_revocation_is_kept_until_every_grant_it_covers_has_expired() {
        let revoked = RevokedSubjects::default();
        revoked.revoke(SubjectDigest::of("ana"), NOW, NOW);
        revoked.revoke(
            SubjectDigest::of("bob"),
            NOW + MAX_GRANT_LIFETIME_SECONDS,
            NOW + MAX_GRANT_LIFETIME_SECONDS,
        );
        assert!(revoked.covers(&Grantee::new("ana", NOW)));
        let later = NOW + REVOCATION_KEPT_SECONDS;
        revoked.revoke(SubjectDigest::of("cleo"), later, later);
        assert!(!revoked.covers(&Grantee::new("ana", NOW)));
    }
}
