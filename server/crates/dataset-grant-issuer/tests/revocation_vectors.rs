//! The frozen v1 revocation vectors (`spec/fixtures/authorization-fence-v1`
//! and `spec/fixtures/subject-revocation-v1`): the fence order, the barrier
//! signature and the subject revocation an application backend makes.
//!
//! Ed25519 is deterministic, so the test-only key signs each to fixed bytes:
//! the Rust issuer must write them and Calque's verifiers accept them.
//! `client/packages/grant` holds the Node issuer to the same files.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use dataset_grant::{
    GrantVerifier, VerifiedFenceOrder, VerifiedSubjectRevocation, MAX_FENCE_ORDER_LIFETIME_SECONDS,
    MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS,
};
use dataset_grant_issuer::GrantIssuer;
use serde::Deserialize;
use sync_protocol::{
    change::{Cursor, RevocationBarrier},
    verify_revocation_barrier, RevocationBarrierVerificationKey,
};

const VECTORS: &str = "../../../spec/fixtures/authorization-fence-v1";
const SUBJECT_VECTORS: &str = "../../../spec/fixtures/subject-revocation-v1";
const KEY: &str = "../../../spec/fixtures/dataset-grant-v1/test-only-grant-key";
const KEY_ID: &str = "grant-vectors-key";
const AUDIENCE: &str = "calque.vectors.test";
const ISSUED_AT: u64 = 1_800_000_000;

fn read(path: &str) -> Vec<u8> {
    std::fs::read(path).unwrap_or_else(|error| panic!("{path}: {error}"))
}

fn vector(name: &str) -> Vec<u8> {
    read(&format!("{VECTORS}/{name}"))
}

fn issuer() -> GrantIssuer {
    GrantIssuer::from_pkcs8(KEY_ID, AUDIENCE, &read(&format!("{KEY}.pk8"))).unwrap()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Draft {
    barrier_id: String,
    barrier_cursor: String,
    revoked_authorization_generation: u64,
    effective_authorization_generation: u64,
    revoked_authorization_scope_hash: String,
    issued_at_unix_micros: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Signed {
    barrier_id: String,
    signing_key_id: String,
    signature: String,
}

#[test]
fn the_frozen_order_is_what_the_issuer_signs_and_the_verifier_accepts() {
    let token = String::from_utf8(vector("fence-order.token")).unwrap();
    assert_eq!(
        issuer()
            .issue_fence_order(9, 10, ISSUED_AT, MAX_FENCE_ORDER_LIFETIME_SECONDS)
            .unwrap(),
        token
    );
    let payload = token.split_once('.').unwrap().0;
    assert_eq!(
        URL_SAFE_NO_PAD.decode(payload).unwrap(),
        vector("fence-order.payload.json")
    );
    let verifier = GrantVerifier::new(AUDIENCE, [issuer().verification_key().unwrap()]).unwrap();
    assert_eq!(
        verifier.verify_fence_order(&token, ISSUED_AT + 1),
        Ok(VerifiedFenceOrder {
            revoked_generation: 9,
            effective_generation: 10,
        })
    );
}

#[test]
fn the_frozen_subject_revocation_is_what_the_issuer_signs_and_the_verifier_accepts() {
    let token = String::from_utf8(read(&format!("{SUBJECT_VECTORS}/order.token"))).unwrap();
    assert_eq!(
        issuer()
            .issue_subject_revocation("Zoë/7", ISSUED_AT, MAX_SUBJECT_REVOCATION_LIFETIME_SECONDS)
            .unwrap(),
        token
    );
    assert_eq!(
        URL_SAFE_NO_PAD
            .decode(token.split_once('.').unwrap().0)
            .unwrap(),
        read(&format!("{SUBJECT_VECTORS}/order.payload.json"))
    );
    let verifier = GrantVerifier::new(AUDIENCE, [issuer().verification_key().unwrap()]).unwrap();
    assert_eq!(
        verifier.verify_subject_revocation(&token, ISSUED_AT + 1),
        Ok(VerifiedSubjectRevocation {
            subject: "Zoë/7".to_owned(),
        })
    );
}

#[test]
fn the_frozen_barrier_is_what_the_issuer_signs_and_the_verifier_accepts() {
    let draft: Draft = serde_json::from_slice(&vector("barrier.draft.json")).unwrap();
    let signed: Signed = serde_json::from_slice(&vector("barrier.signed.json")).unwrap();
    assert_eq!(signed.barrier_id, draft.barrier_id);
    assert_eq!(signed.signing_key_id, KEY_ID);
    let mut barrier = RevocationBarrier {
        barrier_cursor: Some(Cursor {
            token: draft.barrier_cursor.into_bytes(),
        }),
        revoked_authorization_generation: draft.revoked_authorization_generation,
        effective_authorization_generation: draft.effective_authorization_generation,
        revoked_authorization_scope_hash: (0..draft.revoked_authorization_scope_hash.len())
            .step_by(2)
            .map(|at| {
                u8::from_str_radix(&draft.revoked_authorization_scope_hash[at..at + 2], 16).unwrap()
            })
            .collect(),
        barrier_id: draft.barrier_id,
        issued_at_unix_micros: draft.issued_at_unix_micros,
        signing_key_id: String::new(),
        signature: Vec::new(),
    };
    issuer().sign_revocation_barrier(&mut barrier).unwrap();
    assert_eq!(URL_SAFE_NO_PAD.encode(&barrier.signature), signed.signature);
    let public: [u8; 32] = read(&format!("{KEY}.public.raw")).try_into().unwrap();
    verify_revocation_barrier(
        &barrier,
        &RevocationBarrierVerificationKey::new(KEY_ID, public),
    )
    .unwrap();
}
