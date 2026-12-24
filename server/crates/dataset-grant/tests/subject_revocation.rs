//! The application's signed order to revoke one subject's grants: what
//! verifies, and every way an order that must revoke nobody fails closed.
//!
//! Every negative vector is validly signed by a trusted key unless the case is
//! about the signature or the key, so each fails on the claim check it names.

use dataset_grant::{
    encode_grant_token, fence_order_signing_input, grant_signing_input,
    subject_revocation_signing_input, tenant_order_signing_input, GrantVerifier,
    SubjectRevocationClaims, SubjectRevocationError, VerifiedSubjectRevocation,
    MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS, SUBJECT_REVOCATION_VERSION,
};
use dataset_grant_issuer::{GrantIssuer, IssuerError};
use ring::signature::Ed25519KeyPair;

const AUDIENCE: &str = "calque.example.test";
const ISSUED_AT: u64 = 1_800_000_000;
const LIFETIME: u64 = 60;

fn issuer(key_id: &str) -> (GrantIssuer, Ed25519KeyPair) {
    let (issuer, pkcs8) = GrantIssuer::generate(key_id, AUDIENCE).unwrap();
    (issuer, Ed25519KeyPair::from_pkcs8(&pkcs8).unwrap())
}

fn verifier_for(issuer: &GrantIssuer) -> GrantVerifier {
    GrantVerifier::new(AUDIENCE, [issuer.verification_key().unwrap()]).unwrap()
}

fn claims(issuer: &GrantIssuer) -> SubjectRevocationClaims {
    SubjectRevocationClaims {
        version: SUBJECT_REVOCATION_VERSION,
        key_id: issuer.key_id().to_owned(),
        audience: AUDIENCE.to_owned(),
        subject: "user-7".to_owned(),
        issued_at_unix_seconds: ISSUED_AT,
        expires_at_unix_seconds: ISSUED_AT + LIFETIME,
    }
}

#[test]
fn a_signed_order_verifies_to_the_subject_it_names() {
    let (issuer, _) = issuer("app-key-1");
    let token = issuer
        .issue_subject_revocation("user-7", ISSUED_AT, LIFETIME)
        .unwrap();
    assert_eq!(
        verifier_for(&issuer).verify_subject_revocation(&token, ISSUED_AT),
        Ok(VerifiedSubjectRevocation {
            subject: "user-7".to_owned(),
        })
    );
}

/// The orders and the grant share one key, so the domain separator is the
/// only thing keeping one's signature from verifying as another's.
#[test]
fn no_other_signature_of_the_key_verifies_as_a_revocation() {
    let (issuer, key_pair) = issuer("app-key-1");
    let payload = serde_json::to_vec(&claims(&issuer)).unwrap();
    for input in [
        grant_signing_input,
        fence_order_signing_input,
        tenant_order_signing_input,
    ] {
        let signature = key_pair.sign(&input(&payload));
        let token = encode_grant_token(&payload, signature.as_ref());
        assert_eq!(
            verifier_for(&issuer).verify_subject_revocation(&token, ISSUED_AT),
            Err(SubjectRevocationError::InvalidSignature)
        );
    }
}

#[test]
fn an_order_signed_by_an_untrusted_key_or_naming_one_is_refused() {
    let (trusted, _) = issuer("app-key-1");
    for (key_id, refusal) in [
        ("app-key-1", SubjectRevocationError::InvalidSignature),
        ("app-key-2", SubjectRevocationError::UnknownKeyId),
    ] {
        let token = issuer(key_id)
            .0
            .issue_subject_revocation("user-7", ISSUED_AT, LIFETIME)
            .unwrap();
        assert_eq!(
            verifier_for(&trusted).verify_subject_revocation(&token, ISSUED_AT),
            Err(refusal)
        );
    }
}

#[test]
fn every_authenticated_claim_is_checked() {
    let (issuer, _) = issuer("app-key-1");
    let verifier = verifier_for(&issuer);
    let refused = |edit: fn(&mut SubjectRevocationClaims), now: u64| {
        let mut order = claims(&issuer);
        edit(&mut order);
        let token = issuer.issue_subject_revocation_claims(&order).unwrap();
        verifier.verify_subject_revocation(&token, now).unwrap_err()
    };
    assert_eq!(
        refused(|order| order.audience = "other.test".to_owned(), ISSUED_AT),
        SubjectRevocationError::AudienceMismatch
    );
    assert_eq!(
        refused(|order| order.subject = String::new(), ISSUED_AT),
        SubjectRevocationError::MalformedSubject
    );
    assert_eq!(
        refused(|order| order.subject = "user\n7".to_owned(), ISSUED_AT),
        SubjectRevocationError::MalformedSubject
    );
    assert_eq!(
        refused(
            |order| order.expires_at_unix_seconds =
                ISSUED_AT + MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS + 1,
            ISSUED_AT
        ),
        SubjectRevocationError::InvalidValidityWindow
    );
    assert_eq!(
        refused(|order| order.expires_at_unix_seconds = ISSUED_AT, ISSUED_AT),
        SubjectRevocationError::InvalidValidityWindow
    );
    assert_eq!(
        refused(|_| {}, ISSUED_AT - 1),
        SubjectRevocationError::NotYetValid
    );
    assert_eq!(
        refused(|_| {}, ISSUED_AT + LIFETIME),
        SubjectRevocationError::Expired
    );
    assert_eq!(
        refused(|order| order.version = 2, ISSUED_AT),
        SubjectRevocationError::UnsupportedVersion(2)
    );
}

#[test]
fn an_order_carrying_an_unknown_field_is_refused() {
    let (issuer, key_pair) = issuer("app-key-1");
    let mut value = serde_json::to_value(claims(&issuer)).unwrap();
    value["tenant"] = serde_json::json!("apollo");
    let payload = serde_json::to_vec(&value).unwrap();
    let signature = key_pair.sign(&subject_revocation_signing_input(&payload));
    let token = encode_grant_token(&payload, signature.as_ref());
    assert_eq!(
        verifier_for(&issuer).verify_subject_revocation(&token, ISSUED_AT),
        Err(SubjectRevocationError::MalformedPayload)
    );
}

#[test]
fn the_issuer_refuses_a_window_every_verifier_would_refuse() {
    let (issuer, _) = issuer("app-key-1");
    for lifetime in [0, MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS + 1] {
        assert_eq!(
            issuer.issue_subject_revocation("user-7", ISSUED_AT, lifetime),
            Err(IssuerError::LifetimeOutOfRange)
        );
    }
}
