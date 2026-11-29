//! A dataset grant, a tenant order, a fence order and a revocation barrier that
//! `@calque/grant` signed with a key it generated, verified by Calque's own
//! verifiers from the verification-key value `calque-grant keygen` printed.
//!
//! `scripts/grant-package-cross-language.test.ts` writes the fixture and runs
//! `cargo run -p dataset-grant --example verify_node_grant -- <directory>`,
//! which panics on any mismatch and prints `verified` once all check out.

use std::{fs, path::PathBuf};

use authz::PrincipalValue;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use dataset_grant::{
    GrantCommandOperation, GrantPresentation, GrantVerificationKey, GrantVerifier, TenantAction,
    VerifiedFenceOrder,
};
use serde::Deserialize;
use sync_protocol::{
    change::{Cursor, RevocationBarrier},
    verify_revocation_barrier, RevocationBarrierVerificationKey,
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Fixture {
    audience: String,
    generation: u64,
    now_unix_seconds: u64,
    verification_key: VerificationKey,
    grant: String,
    grant_expires_at_unix_seconds: u64,
    tenant_order: String,
    fence_order: String,
    barrier_draft: BarrierDraft,
    signed_barrier: SignedBarrier,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct BarrierDraft {
    barrier_id: String,
    barrier_cursor: String,
    revoked_authorization_generation: u64,
    effective_authorization_generation: u64,
    revoked_authorization_scope_hash: String,
    issued_at_unix_micros: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SignedBarrier {
    barrier_id: String,
    signing_key_id: String,
    signature: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct VerificationKey {
    key_id: String,
    public_key: String,
}

fn main() {
    let directory = std::env::args()
        .nth(1)
        .expect("the first argument names the directory the Node test wrote");
    let fixture: Fixture = serde_json::from_slice(
        &fs::read(PathBuf::from(directory).join("fixture.json")).expect("the fixture is there"),
    )
    .expect("the fixture is JSON of the expected shape");

    let public: [u8; 32] = URL_SAFE_NO_PAD
        .decode(&fixture.verification_key.public_key)
        .expect("publicKey is unpadded base64url")
        .try_into()
        .expect("publicKey is 32 bytes");
    let verifier = GrantVerifier::new(
        fixture.audience.clone(),
        [GrantVerificationKey::new(fixture.verification_key.key_id.clone(), public).unwrap()],
    )
    .unwrap();

    let verified = verifier
        .verify(&GrantPresentation {
            token: &fixture.grant,
            now_unix_seconds: fixture.now_unix_seconds,
            authorization_generation: fixture.generation,
        })
        .unwrap();
    assert_eq!(verified.principal().subject(), "cross-language-subject");
    assert_eq!(
        verified.principal().attribute("tenant"),
        Some(&PrincipalValue::Int8(9_007_199_254_740_993))
    );
    assert_eq!(
        verified.expires_at_unix_seconds(),
        fixture.grant_expires_at_unix_seconds
    );
    assert!(verified
        .commands()
        .permits("tasks", GrantCommandOperation::Update));
    assert!(verified
        .commands()
        .permits("tasks", GrantCommandOperation::Delete));
    assert!(!verified
        .commands()
        .permits("tasks", GrantCommandOperation::Insert));

    let order = verifier
        .verify_tenant_order(&fixture.tenant_order, fixture.now_unix_seconds)
        .unwrap();
    assert_eq!(order.action, TenantAction::Pin);
    assert_eq!(order.tenant, PrincipalValue::Int8(9_007_199_254_740_993));

    assert_eq!(
        verifier.verify_fence_order(&fixture.fence_order, fixture.now_unix_seconds),
        Ok(VerifiedFenceOrder {
            revoked_generation: 3,
            effective_generation: 4,
        })
    );
    let draft = fixture.barrier_draft;
    let signed = fixture.signed_barrier;
    assert_eq!(signed.barrier_id, draft.barrier_id);
    let barrier = RevocationBarrier {
        barrier_cursor: Some(Cursor {
            token: draft.barrier_cursor.into_bytes(),
        }),
        revoked_authorization_generation: draft.revoked_authorization_generation,
        effective_authorization_generation: draft.effective_authorization_generation,
        revoked_authorization_scope_hash: hex::decode(draft.revoked_authorization_scope_hash)
            .expect("the scope hash is hex"),
        barrier_id: draft.barrier_id,
        issued_at_unix_micros: draft.issued_at_unix_micros,
        signing_key_id: signed.signing_key_id,
        signature: URL_SAFE_NO_PAD
            .decode(signed.signature)
            .expect("the signature is unpadded base64url"),
    };
    verify_revocation_barrier(
        &barrier,
        &RevocationBarrierVerificationKey::new(fixture.verification_key.key_id, public),
    )
    .unwrap();
    println!("verified");
}
