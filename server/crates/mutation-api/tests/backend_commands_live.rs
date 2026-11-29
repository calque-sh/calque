//! `calque_commands.accept`, called by the role a backend connects as.
//!
//! Run through `scripts/live-postgres-suite.sh`, which sets
//! `CALQUE_TEST_DATABASE_URL`.

use std::{
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use mutation_api::{
    install_backend_commands, MutationBatchError, MAX_BACKEND_COMMAND_REQUEST_BYTES,
    MUTATION_MISMATCH_SQLSTATE, SECOND_MUTATION_SQLSTATE, SOURCE_MOVED_SQLSTATE,
};
use postgres::{Client, GenericClient, NoTls};
use serde_json::{json, Value};
use sync_types::{SourceEpoch, SourceId};
use uuid::Uuid;

const INVALID_REQUEST_SQLSTATE: &str = "22023";
const PRINCIPAL: &str = "user-1";

/// Runs statements that change what the install changes too, under its lock.
fn under_install_lock(owner: &mut Client, statements: &str) -> Result<(), postgres::Error> {
    owner.batch_execute(&format!(
        "BEGIN; SELECT pg_advisory_xact_lock(7249927482239849733); {statements}; COMMIT"
    ))
}

fn database_url() -> String {
    std::env::var("CALQUE_TEST_DATABASE_URL").expect("CALQUE_TEST_DATABASE_URL must be set")
}

/// One source, with the role its backend connects as and a table that role
/// writes.
struct Backend {
    owner: Client,
    source: SourceId,
    epoch: SourceEpoch,
    role: String,
    table: String,
}

impl Backend {
    fn new() -> Self {
        let tag = Uuid::new_v4().simple().to_string();
        let role = format!("calque_commands_{tag}");
        let table = format!("calque_commands_work_{tag}");
        let mut owner = Client::connect(&database_url(), NoTls).unwrap();
        owner
            .batch_execute(&format!(
                "CREATE ROLE {role} LOGIN PASSWORD '{role}';
                 GRANT {role} TO CURRENT_USER;
                 CREATE TABLE public.{table} (mutation_id text NOT NULL);
                 GRANT SELECT, INSERT ON public.{table} TO {role};"
            ))
            .unwrap();
        let source = SourceId::new(format!("source-{tag}")).unwrap();
        let epoch = SourceEpoch::new(format!("epoch-{tag}")).unwrap();
        install_backend_commands(&mut owner, &source, &epoch, &role).unwrap();
        Self {
            owner,
            source,
            epoch,
            role,
            table,
        }
    }

    fn connect(&self) -> Client {
        self.connect_as(&self.role)
    }

    fn connect_as(&self, role: &str) -> Client {
        let mut config: postgres::Config = database_url().parse().unwrap();
        config.user(role).password(role).connect(NoTls).unwrap()
    }

    fn request(&self) -> Value {
        json!({
            "protocol": 1,
            "mutationId": Uuid::new_v4().to_string(),
            "command": "close-issue",
            "input": { "id": 7, "reason": "done" },
            "sourceEpoch": self.epoch.as_str(),
            "authorizationGeneration": 3,
            "policyHash": format!("sha256:{}", "1".repeat(64)),
            "scopeHash": format!("sha256:{}", "a".repeat(64)),
            "deviceId": "device-1",
            "clientInstanceId": "instance-1",
        })
    }

    fn work(&self, client: &mut impl GenericClient, request: &Value) {
        client
            .execute(
                &format!("INSERT INTO public.{} VALUES ($1)", self.table),
                &[&request["mutationId"].as_str().unwrap()],
            )
            .unwrap();
    }

    fn worked(&mut self, request: &Value) -> i64 {
        self.owner
            .query_one(
                &format!(
                    "SELECT count(*) FROM public.{} WHERE mutation_id = $1",
                    self.table
                ),
                &[&request["mutationId"].as_str().unwrap()],
            )
            .unwrap()
            .get(0)
    }

    fn receipts(&mut self, request: &Value) -> i64 {
        self.owner
            .query_one(
                "SELECT count(*) FROM calque_internal.mutation_receipts WHERE mutation_id = $1",
                &[&request["mutationId"].as_str().unwrap()],
            )
            .unwrap()
            .get(0)
    }
}

impl Drop for Backend {
    fn drop(&mut self) {
        let dropped = under_install_lock(
            &mut self.owner,
            &format!(
                "DROP TABLE public.{0};
                 DROP OWNED BY {1};
                 DROP ROLE {1};
                 DELETE FROM calque_commands.sources WHERE source_id = '{2}';
                 DELETE FROM calque_internal.mutation_receipts WHERE source_id = '{2}'",
                self.table,
                self.role,
                self.source.as_str()
            ),
        );
        if !thread::panicking() {
            dropped.unwrap();
        }
    }
}

fn accept(client: &mut impl GenericClient, request: &Value) -> Result<bool, String> {
    accept_as(client, request, Some(PRINCIPAL))
}

/// What `accept` answers, or the SQLSTATE it raises.
fn accept_as(
    client: &mut impl GenericClient,
    request: &Value,
    principal: Option<&str>,
) -> Result<bool, String> {
    client
        .query_one(
            "SELECT calque_commands.accept($1::text::jsonb, $2)",
            &[&request.to_string(), &principal],
        )
        .map(|row| row.get(0))
        .map_err(|error| error.code().expect("PostgreSQL answered").code().to_owned())
}

fn with(request: &Value, member: &str, value: Value) -> Value {
    let mut changed = request.clone();
    changed[member] = value;
    changed
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn a_command_is_accepted_once_and_its_resend_repeats_nothing() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let request = backend.request();

    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &request), Ok(true));
    backend.work(&mut transaction, &request);
    transaction.commit().unwrap();

    let row = backend
        .owner
        .query_one(
            "SELECT source_id, source_epoch, authorization_generation,
                    encode(authorization_policy_hash, 'hex'),
                    encode(authorization_scope_hash, 'hex'),
                    command_name, command_version, device_id, client_instance_id,
                    observed_canonical_cursor IS NULL
               FROM calque_internal.mutation_receipts WHERE mutation_id = $1",
            &[&request["mutationId"].as_str().unwrap()],
        )
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), backend.source.as_str());
    assert_eq!(row.get::<_, &str>(1), backend.epoch.as_str());
    assert_eq!(row.get::<_, i64>(2), 3);
    assert_eq!(row.get::<_, String>(3), "1".repeat(64));
    assert_eq!(row.get::<_, String>(4), "a".repeat(64));
    assert_eq!(row.get::<_, &str>(5), "close-issue");
    assert_eq!(row.get::<_, i64>(6), 1);
    assert_eq!(row.get::<_, &str>(7), "device-1");
    assert_eq!(row.get::<_, &str>(8), "instance-1");
    assert!(row.get::<_, bool>(9));

    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &request), Ok(false));
    // The same request with its members in another order.
    let reordered: Value = serde_json::from_str(&request.to_string()).unwrap();
    assert_eq!(accept(&mut transaction, &reordered), Ok(false));
    transaction.commit().unwrap();
    assert_eq!(backend.worked(&request), 1);
    assert_eq!(backend.receipts(&request), 1);
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn an_aborted_command_leaves_nothing_and_its_resend_runs() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let request = backend.request();

    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &request), Ok(true));
    backend.work(&mut transaction, &request);
    transaction.rollback().unwrap();
    assert_eq!(backend.receipts(&request), 0);

    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &request), Ok(true));
    backend.work(&mut transaction, &request);
    transaction.commit().unwrap();
    assert_eq!(backend.worked(&request), 1);
}

/// A resend while the first send's transaction is open waits for its end, and
/// repeats the work only if it left no receipt.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn a_concurrent_resend_waits_for_the_first_send() {
    let backend = Backend::new();
    for (commits, expected) in [(true, Ok(false)), (false, Ok(true))] {
        let request = backend.request();
        let mut first_client = backend.connect();
        let mut first = first_client.transaction().unwrap();
        assert_eq!(accept(&mut first, &request), Ok(true));

        let mut second = backend.connect();
        let (answer, answered) = mpsc::channel();
        let resent = request.clone();
        let resend = thread::spawn(move || {
            answer.send(accept(&mut second, &resent)).unwrap();
        });
        assert_eq!(
            answered.recv_timeout(Duration::from_millis(400)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
        if commits {
            first.commit().unwrap();
        } else {
            first.rollback().unwrap();
        }
        assert_eq!(
            answered.recv_timeout(Duration::from_secs(10)).unwrap(),
            expected
        );
        resend.join().unwrap();
    }
}

/// Under REPEATABLE READ a receipt committed after the snapshot is neither
/// repeated nor taken for a mismatch: the transaction has to be retried.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn a_resend_whose_snapshot_predates_the_receipt_is_a_serialization_failure() {
    let backend = Backend::new();
    let request = backend.request();
    let mut resend_client = backend.connect();
    let mut resend = resend_client
        .build_transaction()
        .isolation_level(postgres::IsolationLevel::RepeatableRead)
        .start()
        .unwrap();
    resend.query_one("SELECT 1", &[]).unwrap();
    assert_eq!(accept(&mut backend.connect(), &request), Ok(true));
    assert_eq!(accept(&mut resend, &request), Err("40001".to_owned()));
    resend.rollback().unwrap();
    assert_eq!(accept(&mut resend_client, &request), Ok(false));
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn an_id_of_another_request_is_a_mismatch() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let request = backend.request();
    assert_eq!(accept(&mut client, &request), Ok(true));

    let mismatch = || Err(MUTATION_MISMATCH_SQLSTATE.to_owned());
    for (member, value) in [
        ("command", json!("reopen-issue")),
        ("input", json!({ "id": 8, "reason": "done" })),
        ("input", json!(null)),
        ("authorizationGeneration", json!(4)),
        ("policyHash", json!(format!("sha256:{}", "2".repeat(64)))),
        ("scopeHash", json!(format!("sha256:{}", "b".repeat(64)))),
        ("deviceId", json!("device-2")),
    ] {
        let changed = with(&request, member, value);
        assert_eq!(accept(&mut client, &changed), mismatch(), "{member}");
    }
    assert_eq!(
        accept_as(&mut client, &request, Some("user-2")),
        mismatch(),
        "principal"
    );
    // An input that continues the principal.
    let digits = with(&backend.request(), "input", json!(23));
    assert_eq!(accept_as(&mut client, &digits, Some("user-1")), Ok(true));
    assert_eq!(
        accept_as(
            &mut client,
            &with(&digits, "input", json!(3)),
            Some("user-12")
        ),
        mismatch(),
        "principal and input"
    );
    // The same request to another source of this database.
    let other = Backend::new();
    assert_eq!(
        accept(
            &mut other.connect(),
            &with(&request, "sourceEpoch", json!(other.epoch.as_str()))
        ),
        mismatch(),
        "sourceEpoch"
    );
    // A page's reload has another instance and the same device.
    let reloaded = with(&request, "clientInstanceId", json!("instance-2"));
    assert_eq!(accept(&mut client, &reloaded), Ok(false));

    // A CRUD command's id.
    let crud = backend.request();
    backend
        .owner
        .execute(
            "INSERT INTO calque_internal.mutation_receipts
             SELECT $1, source_id, source_epoch, authorization_generation,
                    authorization_policy_hash, authorization_scope_hash, 'crud:issues',
                    command_version, canonical_input_sha256, server_transaction_id, device_id
               FROM calque_internal.mutation_receipts WHERE mutation_id = $2",
            &[
                &crud["mutationId"].as_str().unwrap(),
                &request["mutationId"].as_str().unwrap(),
            ],
        )
        .unwrap();
    assert_eq!(accept(&mut client, &crud), mismatch());
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn one_transaction_accepts_one_mutation() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let (first, second) = (backend.request(), backend.request());

    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &first), Ok(true));
    assert_eq!(accept(&mut transaction, &first), Ok(false));
    assert_eq!(
        accept(&mut transaction, &second),
        Err(SECOND_MUTATION_SQLSTATE.to_owned())
    );
    transaction.rollback().unwrap();

    // A savepoint's rollback takes its mutation with it.
    let mut transaction = client.transaction().unwrap();
    let mut savepoint = transaction.transaction().unwrap();
    assert_eq!(accept(&mut savepoint, &first), Ok(true));
    savepoint.rollback().unwrap();
    assert_eq!(accept(&mut transaction, &second), Ok(true));
    transaction.commit().unwrap();
    assert_eq!(
        (backend.receipts(&first), backend.receipts(&second)),
        (0, 1)
    );

    // A resend's duplicate accepts nothing.
    let third = backend.request();
    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &second), Ok(false));
    assert_eq!(accept(&mut transaction, &third), Ok(true));
    transaction.commit().unwrap();

    // What an earlier transaction left in the session, or the session set.
    client
        .batch_execute("SET calque_commands.accepted = 'anything at all'")
        .unwrap();
    assert_eq!(accept(&mut client, &backend.request()), Ok(true));
    assert_eq!(accept(&mut client, &backend.request()), Ok(true));
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn a_malformed_request_is_refused() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let request = backend.request();
    let invalid = || Err(INVALID_REQUEST_SQLSTATE.to_owned());
    for member in request.as_object().unwrap().keys() {
        let mut without = request.clone();
        without.as_object_mut().unwrap().remove(member);
        assert_eq!(accept(&mut client, &without), invalid(), "no {member}");
        if member != "input" {
            let null = with(&request, member, Value::Null);
            assert_eq!(accept(&mut client, &null), invalid(), "{member} null");
            let empty = with(&request, member, json!(""));
            assert_eq!(accept(&mut client, &empty), invalid(), "{member} empty");
        }
    }
    let long = |length: usize| json!("x".repeat(length));
    // The longest input whose request `jsonb` prints in the limit.
    let printed: i32 = client
        .query_one(
            "SELECT octet_length($1::text::jsonb::text)",
            &[&with(&request, "input", long(0)).to_string()],
        )
        .unwrap()
        .get(0);
    let longest = MAX_BACKEND_COMMAND_REQUEST_BYTES - usize::try_from(printed).unwrap();
    for (member, value) in [
        ("protocol", json!(2)),
        ("protocol", json!("1")),
        ("mutationId", json!("not-a-uuid")),
        (
            "mutationId",
            json!(Uuid::new_v4().to_string().to_uppercase()),
        ),
        ("mutationId", json!(format!("{}\n", Uuid::new_v4()))),
        ("mutationId", json!(Uuid::new_v4().simple().to_string())),
        ("mutationId", json!(format!("0{}", Uuid::new_v4()))),
        ("command", json!("crud:issues")),
        ("command", json!("Close")),
        ("command", json!("close-issue\n")),
        ("command", long(129)),
        ("authorizationGeneration", json!(-1)),
        ("authorizationGeneration", json!(1.5)),
        ("authorizationGeneration", json!(u64::MAX)),
        ("authorizationGeneration", json!(10_u64.pow(16))),
        ("policyHash", json!("1".repeat(64))),
        ("policyHash", json!(format!("sha256:{}", "1".repeat(63)))),
        ("scopeHash", json!(format!("sha256:{}", "1".repeat(65)))),
        ("scopeHash", json!(format!("sha256:{}", "g".repeat(64)))),
        ("deviceId", long(1025)),
        ("clientInstanceId", long(1025)),
        ("input", long(longest + 1)),
    ] {
        let malformed = with(&request, member, value);
        assert_eq!(
            accept(&mut client, &malformed),
            invalid(),
            "{member} = {:.80}",
            malformed[member].to_string()
        );
    }
    for request in [json!(null), json!([]), json!("request"), json!(["input"])] {
        assert_eq!(accept(&mut client, &request), invalid(), "{request}");
    }
    for principal in [None, Some("")] {
        assert_eq!(accept_as(&mut client, &request, principal), invalid());
    }
    assert_eq!(backend.receipts(&request), 0);

    for (member, value) in [
        ("command", long(128)),
        ("deviceId", long(1024)),
        ("clientInstanceId", long(1024)),
        ("authorizationGeneration", json!(9_007_199_254_740_991_u64)),
        ("input", long(longest)),
        ("input", json!(null)),
    ] {
        let largest = with(
            &with(&request, "mutationId", json!(Uuid::new_v4().to_string())),
            member,
            value,
        );
        assert_eq!(accept(&mut client, &largest), Ok(true), "{member}");
    }
}

/// `destroy` deletes receipts and a new enrolment names a new epoch, so a
/// resend from a page of the old one must not run again.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn a_request_of_an_epoch_that_is_not_served_is_refused() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let request = backend.request();
    let moved = || Err(SOURCE_MOVED_SQLSTATE.to_owned());
    assert_eq!(accept(&mut client, &request), Ok(true));
    let unknown = with(&backend.request(), "sourceEpoch", json!("epoch-unknown"));
    assert_eq!(accept(&mut client, &unknown), moved());

    // As `destroy` leaves it, then as the next enrolment's serve does.
    for statement in [
        "DELETE FROM calque_commands.sources WHERE source_id = $1",
        "DELETE FROM calque_internal.mutation_receipts WHERE source_id = $1",
    ] {
        backend
            .owner
            .execute(statement, &[&backend.source.as_str()])
            .unwrap();
    }
    assert_eq!(accept(&mut client, &request), moved());
    let next = SourceEpoch::new(format!("{}-next", backend.epoch.as_str())).unwrap();
    let role = backend.role.clone();
    install_backend_commands(&mut backend.owner, &backend.source, &next, &role).unwrap();
    assert_eq!(accept(&mut client, &request), moved());
    assert_eq!(backend.receipts(&request), 0);

    let of_the_next = with(&backend.request(), "sourceEpoch", json!(next.as_str()));
    assert_eq!(accept(&mut client, &of_the_next), Ok(true));
}

/// The epoch cannot move under a transaction that accepted a command of it,
/// neither by `destroy` nor by a new enrolment.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn an_open_command_holds_its_epoch() {
    let mut backend = Backend::new();
    let mut client = backend.connect();
    let mut transaction = client.transaction().unwrap();
    assert_eq!(accept(&mut transaction, &backend.request()), Ok(true));

    backend
        .owner
        .batch_execute("SET lock_timeout = '300ms'")
        .unwrap();
    let refused = backend
        .owner
        .execute(
            "DELETE FROM calque_commands.sources WHERE source_id = $1",
            &[&backend.source.as_str()],
        )
        .unwrap_err();
    assert_eq!(refused.code().unwrap().code(), "55P03");
    let next = SourceEpoch::new(format!("{}-next", backend.epoch.as_str())).unwrap();
    let role = backend.role.clone();
    let source = backend.source.clone();
    assert!(install_backend_commands(&mut backend.owner, &source, &next, &role).is_err());
    // A restart of the same epoch does not wait for the open command, and
    // neither does another command. Either would wait until the commit below,
    // so the bound only has to outlast another test's install, which holds the
    // lock every install takes.
    backend
        .owner
        .batch_execute("SET lock_timeout = '10s'")
        .unwrap();
    let epoch = backend.epoch.clone();
    install_backend_commands(&mut backend.owner, &source, &epoch, &role).unwrap();
    let mut other = backend.connect();
    other.batch_execute("SET lock_timeout = '10s'").unwrap();
    assert_eq!(accept(&mut other, &backend.request()), Ok(true));

    transaction.commit().unwrap();
    install_backend_commands(&mut backend.owner, &source, &next, &role).unwrap();
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn only_the_named_role_accepts_and_it_reaches_nothing_else() {
    let mut backend = Backend::new();
    let stranger = format!("{}_stranger", backend.role);
    backend
        .owner
        .batch_execute(&format!(
            "CREATE ROLE {stranger} LOGIN PASSWORD '{stranger}'; GRANT {stranger} TO CURRENT_USER"
        ))
        .unwrap();
    let request = backend.request();
    let denied = "42501".to_owned();
    assert_eq!(
        accept(&mut backend.connect_as(&stranger), &request),
        Err(denied.clone())
    );
    // USAGE on the schema alone does not reach the function.
    under_install_lock(
        &mut backend.owner,
        &format!("GRANT USAGE ON SCHEMA calque_commands TO {stranger}"),
    )
    .unwrap();
    assert_eq!(
        accept(&mut backend.connect_as(&stranger), &request),
        Err(denied.clone())
    );
    under_install_lock(
        &mut backend.owner,
        &format!("DROP OWNED BY {stranger}; DROP ROLE {stranger}"),
    )
    .unwrap();

    let mut client = backend.connect();
    for statement in [
        "SELECT * FROM calque_commands.sources",
        "UPDATE calque_commands.sources SET source_epoch = 'mine'",
        "SELECT * FROM calque_internal.mutation_receipts",
        "DELETE FROM calque_internal.mutation_receipts",
        "CREATE TABLE calque_commands.mine (id int)",
    ] {
        let error = client.batch_execute(statement).unwrap_err();
        assert_eq!(error.code().unwrap().code(), denied, "{statement}");
    }
    assert_eq!(accept(&mut client, &request), Ok(true));

    let source = backend.source.clone();
    let epoch = backend.epoch.clone();
    let quoted = format!("Calque \"{}\"", backend.role);
    let identifier = format!("\"{}\"", quoted.replace('"', "\"\""));
    backend
        .owner
        .batch_execute(&format!(
            "CREATE ROLE {identifier}; GRANT {identifier} TO CURRENT_USER"
        ))
        .unwrap();
    install_backend_commands(&mut backend.owner, &source, &epoch, &quoted).unwrap();
    let reaches: bool = backend
        .owner
        .query_one(
            "SELECT has_schema_privilege($1::text, 'calque_commands', 'USAGE')
                AND has_function_privilege($1::text, 'calque_commands.accept(jsonb, text)', 'EXECUTE')",
            &[&quoted],
        )
        .unwrap()
        .get(0);
    assert!(reaches);
    under_install_lock(
        &mut backend.owner,
        &format!("DROP OWNED BY {identifier}; DROP ROLE {identifier}"),
    )
    .unwrap();

    let missing = format!("{}_missing", backend.role);
    assert!(matches!(
        install_backend_commands(&mut backend.owner, &source, &epoch, &missing),
        Err(MutationBatchError::CommandRoleMissing(role)) if role == missing
    ));
}

/// The function runs as Calque's role, so the caller's `search_path` must not
/// choose what it calls.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn the_callers_search_path_chooses_nothing() {
    let mut backend = Backend::new();
    let schema = format!("{}_evil", backend.role);
    backend
        .owner
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
             CREATE FUNCTION {schema}.sha256(bytea) RETURNS bytea LANGUAGE plpgsql
               AS $$ BEGIN RAISE EXCEPTION 'called'; END $$;
             GRANT USAGE ON SCHEMA {schema} TO {};",
            backend.role
        ))
        .unwrap();
    let mut client = backend.connect();
    client
        .batch_execute(&format!(
            "CREATE DOMAIN pg_temp.bytea AS pg_catalog.bytea CHECK (false);
             SET search_path = {schema}, pg_temp, pg_catalog"
        ))
        .unwrap();
    for called in ["SELECT sha256('')", "SELECT ''::bytea"] {
        assert!(client.batch_execute(called).is_err(), "{called}");
    }
    assert_eq!(accept(&mut client, &backend.request()), Ok(true));
    backend
        .owner
        .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
        .unwrap();
}

/// An accepted command's commit survives a crash, and a stronger setting than
/// Calque's stays.
#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn acceptance_raises_synchronous_commit_for_its_transaction() {
    let backend = Backend::new();
    let mut client = backend.connect();
    let setting = |client: &mut postgres::Transaction<'_>| -> String {
        client
            .query_one("SHOW synchronous_commit", &[])
            .unwrap()
            .get(0)
    };
    for (session, accepted) in [
        ("off", "on"),
        ("local", "on"),
        ("remote_write", "on"),
        ("on", "on"),
        ("remote_apply", "remote_apply"),
    ] {
        client
            .batch_execute(&format!("SET synchronous_commit = {session}"))
            .unwrap();
        let mut transaction = client.transaction().unwrap();
        assert_eq!(accept(&mut transaction, &backend.request()), Ok(true));
        assert_eq!(setting(&mut transaction), accepted);
        transaction.commit().unwrap();
        let mut transaction = client.transaction().unwrap();
        assert_eq!(setting(&mut transaction), session);
    }
}

#[test]
#[ignore = "requires CALQUE_TEST_DATABASE_URL with wal_level=logical"]
fn concurrent_installs_agree() {
    let backend = Backend::new();
    let deadline = Instant::now() + Duration::from_secs(2);
    thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut client = Client::connect(&database_url(), NoTls).unwrap();
                while Instant::now() < deadline {
                    install_backend_commands(
                        &mut client,
                        &backend.source,
                        &backend.epoch,
                        &backend.role,
                    )
                    .unwrap();
                }
            });
        }
        let mut client = backend.connect();
        while Instant::now() < deadline {
            assert_eq!(accept(&mut client, &backend.request()), Ok(true));
        }
    });
}
