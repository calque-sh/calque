//! Per-tenant working sets on a running `calque serve`, against a live
//! PostgreSQL.
//!
//! The test plays the application backend: it mints each user's grant with
//! the tenant attribute and signs the tenant orders. Every tenant repeats the
//! same key values but the tenant column, so a leak is a row with the right id
//! under the wrong tenant. Each tenant's rows carry a marker of their own, and
//! an artifact is checked for the markers of every other tenant in its raw
//! bytes, the way a client would receive them.
//!
//! These tests are `#[ignore]`d and run through
//! `scripts/live-postgres-suite.sh`; without `TEST_DATABASE_URL` they fail
//! rather than silently pass.

use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Cursor as IoCursor, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use dataset_grant::{
    GrantAttributeValue, GrantAttributeValues, GrantCommandCapability, GrantCommandOperation,
    TenantAction,
};
use dataset_grant_issuer::GrantIssuer;
use postgres::{Client, NoTls};
use prost::Message as _;
use serde_json::Value;
use sync_protocol::{
    change::{
        self, cell_value::Kind, change_stream_frame, operation::Payload, CellValue,
        ChangeStreamFrame, ColumnValue, Operation, OperationKind, PrimaryKey, RowPatch,
        StreamErrorCode,
    },
    encode_primary_key,
    mutation::{
        AffectedRow, MutationBatchRequest, MutationBatchResponse, MutationEnvelope,
        MutationFootprint, MutationOutcomeCode,
    },
    FrameDecoder,
};

const GRANT_KEY_ENV: &str = "CALQUE_LIVE_TENANTS_GRANT_KEY";
const GRANT_AUDIENCE: &str = "tenants.test";
const DATABASE_ENV: &str = "CALQUE_LIVE_TENANTS_DATABASE_URL";
const READY_TIMEOUT: Duration = Duration::from_secs(300);
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a tenant may keep answering ARTIFACT_PREPARING.
const PREPARATION_TIMEOUT: Duration = Duration::from_secs(120);
const ARTIFACT_PROFILE: &str = "chromium-native-artifact-v1";
const MUTATION_CONTENT_TYPE: &str = "application/vnd.calque.mutation.v1+protobuf";
const CHANGE_CONTENT_TYPE: &str = "application/vnd.calque.change.v1+protobuf";
/// The most decoded bytes one tenant may hold in these tests: the small
/// tenants fit, the large one does not.
const TENANT_BOUND_BYTES: u64 = 256 * 1024;
const MEMBER: &str = "tenant-member";
const SMALL_TENANT: i64 = 1;
const OTHER_TENANT: i64 = 2;
const EMPTY_TENANT: i64 = 3;
const WARMED_TENANT: i64 = 4;
const LARGE_TENANT: i64 = 9;
/// Holds a third of `tasks` in the key-order test, its rows interleaved with
/// another tenant's in an order its key does not follow.
const CROWDED_TENANT: i64 = 5;

/// One `calque serve` at a time from this binary.
static ONE_SERVER_AT_A_TIME: Mutex<()> = Mutex::new(());

fn exclusive() -> std::sync::MutexGuard<'static, ()> {
    ONE_SERVER_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn reserved_port() -> u16 {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    port
}

fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL is required; run through scripts/live-postgres-suite.sh")
}

fn unix_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn unix_micros() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap()
}

fn marker(tenant: i64) -> String {
    format!("tenant-{tenant}-only")
}

/// How the fixture's tables are keyed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keys {
    /// By primary keys that lead with `tenant_id`.
    Primary,
    /// By replica identity indexes on `(tenant_id, id)`: `projects` beside a
    /// primary key `id` of text, whose long values are stored out of line,
    /// `tasks` beside a primary key `(id, tenant_id)`, and the shared
    /// `priorities` on `(id)` with no primary key.
    IdentityIndex,
}

/// A shared `priorities` table and two tables partitioned by `tenant_id`.
struct Fixture {
    suffix: String,
    keys: Keys,
    /// Whether the manifest names the shared `priorities` table.
    shared: bool,
    directory: tempfile::TempDir,
    issuer: GrantIssuer,
}

impl Fixture {
    fn new(name: &str) -> Self {
        Self::keyed(name, Keys::Primary)
    }

    fn keyed(name: &str, keys: Keys) -> Self {
        Self {
            suffix: format!("{name}_{}", uuid::Uuid::new_v4().simple()),
            keys,
            shared: true,
            directory: tempfile::tempdir().unwrap(),
            issuer: GrantIssuer::generate("live-tenants-key", GRANT_AUDIENCE)
                .unwrap()
                .0,
        }
    }

    fn table(&self, name: &str) -> String {
        format!("{name}_{}", self.suffix)
    }

    fn relation(&self, name: &str) -> String {
        format!("public.{}", self.table(name))
    }

    fn relations(&self) -> Vec<String> {
        ["priorities", "projects", "tasks"]
            .into_iter()
            .filter(|name| self.shared || *name != "priorities")
            .map(|name| self.relation(name))
            .collect()
    }

    fn publication(&self) -> String {
        format!("calque_pub_{}", self.suffix)
    }

    fn slot(&self) -> String {
        format!("calque_slot_{}", self.suffix)
    }

    fn source_id(&self) -> String {
        format!("primary-{}", self.suffix)
    }

    fn state_dir(&self) -> PathBuf {
        self.directory.path().join("state")
    }

    /// A grant of `generation` for `tenant` that may update tasks.
    fn grant(&self, tenant: Option<GrantAttributeValue>, generation: u64) -> String {
        let attributes = tenant
            .map(|tenant| BTreeMap::from([("tenant_id".to_owned(), tenant)]))
            .unwrap_or_default();
        self.grant_of(MEMBER, attributes, generation)
    }

    fn grant_of(
        &self,
        subject: &str,
        attributes: BTreeMap<String, GrantAttributeValue>,
        generation: u64,
    ) -> String {
        self.issuer
            .issue_with_commands(
                subject.to_owned(),
                attributes,
                vec![GrantCommandCapability {
                    collection: self.table("tasks"),
                    operations: vec![GrantCommandOperation::Update],
                }],
                generation,
                unix_seconds(),
                600,
            )
            .unwrap()
    }

    fn tenant_grant(&self, tenant: i64, generation: u64) -> String {
        self.grant(Some(int8(tenant)), generation)
    }

    fn order(&self, action: TenantAction, tenant: i64) -> String {
        self.issuer
            .issue_tenant_order(action, int8(tenant), unix_seconds(), 60)
            .unwrap()
    }

    fn client(&self) -> Client {
        Client::connect(&database_url(), NoTls).unwrap()
    }

    fn execute(&self, sql: &str) {
        self.client().batch_execute(sql).unwrap();
    }

    /// Tenants 1 and 2 hold tasks with the same ids; tenant 3 holds none;
    /// tenant 4 holds one; tenant 9 holds more than one tenant may.
    fn seed(&self) {
        let priorities = self.table("priorities");
        let projects = self.table("projects");
        let tasks = self.table("tasks");
        let tables = match self.keys {
            Keys::Primary => format!(
                "CREATE TABLE {priorities} (id int8 NOT NULL PRIMARY KEY, label text NOT NULL);
                 CREATE TABLE {projects} (tenant_id int8 NOT NULL, id int8 NOT NULL,
                     name text NOT NULL, PRIMARY KEY (tenant_id, id));
                 CREATE TABLE {tasks} (tenant_id int8 NOT NULL, id int8 NOT NULL,
                     project_id int8 NOT NULL, title text NOT NULL, done bool NOT NULL,
                     PRIMARY KEY (tenant_id, id));
                 ALTER TABLE {priorities} REPLICA IDENTITY FULL;
                 ALTER TABLE {projects} REPLICA IDENTITY FULL;
                 ALTER TABLE {tasks} REPLICA IDENTITY FULL;
                 INSERT INTO {projects} SELECT 1, n, 'tenant-1-only project ' || n FROM generate_series(1, 3) n;
                 INSERT INTO {projects} SELECT 2, n, 'tenant-2-only project ' || n FROM generate_series(1, 2) n;"
            ),
            Keys::IdentityIndex => format!(
                "CREATE TABLE {priorities} (id int8 NOT NULL, label text NOT NULL);
                 CREATE TABLE {projects} (tenant_id int8 NOT NULL, id text NOT NULL PRIMARY KEY,
                     name text NOT NULL);
                 ALTER TABLE {projects} ALTER COLUMN id SET STORAGE EXTERNAL;
                 CREATE TABLE {tasks} (tenant_id int8 NOT NULL, id int8 NOT NULL,
                     project_id int8 NOT NULL, title text NOT NULL, done bool NOT NULL,
                     PRIMARY KEY (id, tenant_id));
                 CREATE UNIQUE INDEX {priorities}_key ON {priorities} (id);
                 CREATE UNIQUE INDEX {projects}_key ON {projects} (tenant_id, id);
                 CREATE UNIQUE INDEX {tasks}_key ON {tasks} (tenant_id, id);
                 ALTER TABLE {priorities} REPLICA IDENTITY USING INDEX {priorities}_key;
                 ALTER TABLE {projects} REPLICA IDENTITY USING INDEX {projects}_key;
                 ALTER TABLE {tasks} REPLICA IDENTITY USING INDEX {tasks}_key;
                 INSERT INTO {projects} SELECT 1, 'p1-' || n, 'tenant-1-only project ' || n FROM generate_series(1, 3) n;
                 INSERT INTO {projects} SELECT 2, 'p2-' || n, 'tenant-2-only project ' || n FROM generate_series(1, 2) n;"
            ),
        };
        self.execute(&format!(
            "{tables}
             INSERT INTO {priorities} SELECT n, 'priority-' || n FROM generate_series(1, 3) n;
             INSERT INTO {tasks} SELECT 1, n, 1, 'tenant-1-only task ' || n, false FROM generate_series(1, 5) n;
             INSERT INTO {tasks} SELECT 2, n, 1, 'tenant-2-only task ' || n, false FROM generate_series(1, 4) n;
             INSERT INTO {tasks} VALUES (4, 1, 1, 'tenant-4-only task 1', false);
             INSERT INTO {tasks} SELECT 9, n, 1, 'tenant-9-only task ' || n || ' ' || repeat('x', 200), false
                 FROM generate_series(1, 4000) n;
             CREATE PUBLICATION {publication} FOR TABLE {priorities}, {projects}, {tasks};",
            publication = self.publication(),
        ));
    }

    fn title_of(&self, tenant: i64, id: i64) -> Option<String> {
        self.client()
            .query_opt(
                &format!(
                    "SELECT title FROM {} WHERE tenant_id = $1 AND id = $2",
                    self.table("tasks")
                ),
                &[&tenant, &id],
            )
            .unwrap()
            .map(|row| row.get(0))
    }

    /// Retitles task `(tenant, id)` in its own transaction `times` times.
    fn retitle(&self, tenant: i64, id: i64, title: &str, times: usize) {
        let mut client = self.client();
        let tasks = self.table("tasks");
        for _ in 0..times {
            client
                .execute(
                    &format!("UPDATE {tasks} SET title = $1 WHERE tenant_id = $2 AND id = $3"),
                    &[&title, &tenant, &id],
                )
                .unwrap();
        }
    }

    /// The canonical log's head sequence and the lowest sequence it keeps.
    fn log_bounds(&self) -> (i64, i64) {
        let row = self
            .client()
            .query_one(
                "SELECT h.head_sequence, r.minimum_retained_sequence
                   FROM calque_control.canonical_log_head h
                   JOIN calque_control.canonical_log_retention r USING (source_id)
                  WHERE source_id = $1",
                &[&self.source_id()],
            )
            .unwrap();
        (row.get(0), row.get(1))
    }

    fn drop_source(&self) {
        let Ok(mut client) = Client::connect(&database_url(), NoTls) else {
            return;
        };
        // The stopped server's WAL sender can hold the slot for a moment.
        let slot = self.slot();
        let deadline = Instant::now() + Duration::from_secs(10);
        while client
            .query_opt(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = $1",
                &[&slot],
            )
            .is_err()
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(100));
        }
        let _ = client.batch_execute(&format!(
            "DELETE FROM calque_control.source_fence_lease WHERE source_id = '{source}';
             DELETE FROM calque_control.source_slot_enrollment WHERE source_id = '{source}';
             DELETE FROM calque_control.authorization_fence WHERE source_id = '{source}';
             DELETE FROM calque_control.revocation_barrier WHERE source_id = '{source}';
             DELETE FROM calque_control.authorization_retirement WHERE source_id = '{source}';
             DELETE FROM calque_control.authorization_scope_issued WHERE source_id = '{source}';
             DROP PUBLICATION IF EXISTS {publication};
             DROP TABLE IF EXISTS {priorities}, {projects}, {tasks};",
            source = self.source_id(),
            publication = self.publication(),
            priorities = self.table("priorities"),
            projects = self.table("projects"),
            tasks = self.table("tasks"),
        ));
    }

    fn config(&self) -> PathBuf {
        let column = |name: &str, kind: &str| serde_json::json!({ "name": name, "postgresType": kind, "nullable": false });
        let collection = |name: &str, columns: Vec<Value>, key: Vec<&str>, partitioned: bool| {
            let mut document = serde_json::json!({
                "id": self.table(name),
                "source": self.source_id(),
                "kind": "table",
                "relation": { "schema": "public", "table": self.table(name) },
                "columns": columns,
                "primaryKey": key,
                "scope": "tenant",
                "adapter": "direct-columnar",
                "encoding": "calque-columnar",
            });
            if partitioned {
                document["partitionColumn"] = Value::from("tenant_id");
            } else {
                document["shared"] = Value::from(true);
            }
            document
        };
        let mut document = serde_json::json!({
            "application": { "id": "tenants-live", "version": "1.0.0" },
            "protocol": { "manifest": 1, "artifact": 1, "changeStream": 1, "mutation": 1 },
            "sources": [{
                "id": self.source_id(),
                "databaseUrlEnv": DATABASE_ENV,
                "publication": self.publication(),
                "slot": self.slot(),
            }],
            "scopes": [{
                "id": "tenant",
                "source": self.source_id(),
                "kind": "partitioned",
                "attribute": "tenant_id",
                "dataVersion": 1,
            }],
            "collections": [
                collection(
                    "priorities",
                    vec![column("id", "int8"), column("label", "text")],
                    vec!["id"],
                    false,
                ),
                collection(
                    "projects",
                    vec![
                        column("tenant_id", "int8"),
                        column(
                            "id",
                            match self.keys {
                                Keys::Primary => "int8",
                                Keys::IdentityIndex => "text",
                            },
                        ),
                        column("name", "text"),
                    ],
                    vec!["tenant_id", "id"],
                    true,
                ),
                collection(
                    "tasks",
                    vec![
                        column("tenant_id", "int8"),
                        column("id", "int8"),
                        column("project_id", "int8"),
                        column("title", "text"),
                        column("done", "bool"),
                    ],
                    vec!["tenant_id", "id"],
                    true,
                ),
            ],
            "commands": [
                {
                    "id": "edit-priority",
                    "kind": "crud",
                    "collection": self.table("priorities"),
                    "operations": ["update"],
                    "writableColumns": ["label"],
                },
                {
                    "id": "edit-project",
                    "kind": "crud",
                    "collection": self.table("projects"),
                    "operations": ["update"],
                    "writableColumns": ["name"],
                },
                {
                    "id": "edit-task",
                    "kind": "crud",
                    "collection": self.table("tasks"),
                    "operations": ["update"],
                    "writableColumns": ["project_id", "title", "done"],
                },
            ],
        });
        if !self.shared {
            let priorities = Value::from(self.table("priorities"));
            for (list, name) in [("collections", "id"), ("commands", "collection")] {
                document[list]
                    .as_array_mut()
                    .unwrap()
                    .retain(|entry| entry[name] != priorities);
            }
        }
        let path = self.directory.path().join("calque.config.json");
        std::fs::write(&path, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
        path
    }

    /// Moves every open and warm order of `tenant` back by `days`, as a
    /// process stopped that long ago would have left them.
    fn age_directory(&self, tenant: i64, days: i64) {
        let directory =
            rusqlite::Connection::open(self.state_dir().join("tenants.sqlite3")).unwrap();
        let shift = days * 24 * 60 * 60 * 1000;
        let changed = directory
            .execute(
                "UPDATE tenants SET last_opened_ms = last_opened_ms - ?1,
                        warmed_ms = warmed_ms - ?1
                  WHERE tenant = ?2",
                rusqlite::params![shift, tenant.to_string()],
            )
            .unwrap();
        assert_eq!(changed, 1, "tenant {tenant} has a directory row");
    }

    /// The catalog's state of `artifact`, such as `PUBLISHED`.
    fn artifact_state(&self, artifact: &str) -> String {
        rusqlite::Connection::open(self.state_dir().join("catalog.sqlite3"))
            .unwrap()
            .query_row(
                "SELECT state FROM artifacts WHERE artifact_id = ?1",
                [artifact],
                |row| row.get(0),
            )
            .unwrap()
    }

    /// Every tenant the directory keeps a record of.
    fn recorded_tenants(&self) -> Vec<i64> {
        let directory =
            rusqlite::Connection::open(self.state_dir().join("tenants.sqlite3")).unwrap();
        let mut statement = directory
            .prepare("SELECT tenant FROM tenants ORDER BY tenant")
            .unwrap();
        statement
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|tenant| tenant.unwrap().parse().unwrap())
            .collect()
    }

    /// Every open the directory recorded for `tenant`: `(size, warm)`.
    fn opens(&self, tenant: i64) -> Vec<(Option<i64>, bool)> {
        let directory =
            rusqlite::Connection::open(self.state_dir().join("tenants.sqlite3")).unwrap();
        let mut statement = directory
            .prepare("SELECT size_bytes, warm FROM opens WHERE tenant = ?1 ORDER BY at_ms")
            .unwrap();
        statement
            .query_map([tenant.to_string()], |row| {
                Ok((row.get(0)?, row.get::<_, i64>(1)? != 0))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }
}

fn int8(value: i64) -> GrantAttributeValue {
    GrantAttributeValue::Int8(value.to_string())
}

/// A `calque serve` child, killed when the guard drops.
struct Serving {
    child: Child,
    lines: Vec<String>,
    port: u16,
    stopped: bool,
    stderr: Arc<Mutex<Vec<String>>>,
}

impl Serving {
    /// Stops the process with SIGTERM and asserts that it exited cleanly.
    fn shutdown(mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status();
        let status = self.child.wait().unwrap();
        self.stopped = true;
        std::thread::sleep(Duration::from_millis(200));
        let stderr = self.stderr.lock().unwrap();
        let from = stderr
            .iter()
            .position(|line| line.contains("panicked at"))
            .unwrap_or(stderr.len().saturating_sub(40));
        let tail = stderr[from..]
            .iter()
            .filter(|line| {
                line.contains("calque") || line.contains("panicked") || line.contains("drop")
            })
            .take(60)
            .collect::<Vec<_>>();
        assert!(
            status.success(),
            "serve must exit cleanly on SIGTERM, exited {status}: {tail:#?}"
        );
    }

    fn line(&self, key: &str) -> Option<&str> {
        self.lines
            .iter()
            .find_map(|line| line.strip_prefix(key)?.strip_prefix('='))
    }

    /// The tenant subsystem's log lines so far.
    fn tenant_lines(&self) -> Vec<String> {
        self.stderr
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains("tenant") && !line.contains("its cut is retired"))
            .cloned()
            .collect()
    }

    /// How many log lines so far contain every one of `parts`. Each line is
    /// read with a space after it, so a part such as `tenant=4 ` also matches
    /// the field that ends a line.
    fn logged(&self, parts: &[&str]) -> usize {
        self.stderr
            .lock()
            .unwrap()
            .iter()
            .filter(|line| {
                let line = format!("{line} ");
                parts.iter().all(|part| line.contains(part))
            })
            .count()
    }
}

/// A test that fails still drops its slot, so the next run's sources find
/// one free.
impl Drop for Fixture {
    fn drop(&mut self) {
        self.drop_source();
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn serve_command(fixture: &Fixture, port: u16, extra: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_calque"));
    command
        .args([
            "serve",
            "--config",
            fixture.config().to_str().unwrap(),
            "--state-dir",
            fixture.state_dir().to_str().unwrap(),
            "--grant-audience",
            GRANT_AUDIENCE,
            "--grant-verification-key-env",
            GRANT_KEY_ENV,
            "--allow-origin",
            "http://127.0.0.1:5173",
            "--port",
            &port.to_string(),
            "--max-tenant-bytes",
            &TENANT_BOUND_BYTES.to_string(),
        ])
        .args(extra)
        .env(DATABASE_ENV, database_url())
        .env(
            GRANT_KEY_ENV,
            fixture.issuer.verification_key_environment().unwrap(),
        );
    command
}

fn serve(fixture: &Fixture) -> Serving {
    serve_with(fixture, &[])
}

fn serve_with(fixture: &Fixture, extra: &[&str]) -> Serving {
    start(fixture, extra).ready()
}

/// A `calque serve` that may not be ready yet.
struct Starting {
    child: Child,
    port: u16,
    started: Instant,
    stderr: Arc<Mutex<Vec<String>>>,
}

fn start(fixture: &Fixture, extra: &[&str]) -> Starting {
    let port = reserved_port();
    let started = Instant::now();
    let mut child = serve_command(fixture, port, extra)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&stderr);
    let handle = BufReader::new(child.stderr.take().unwrap());
    std::thread::spawn(move || {
        for line in handle.lines().map_while(Result::ok) {
            sink.lock().unwrap().push(line);
        }
    });
    Starting {
        child,
        port,
        started,
        stderr,
    }
}

impl Starting {
    /// Waits until the server logs `text`.
    fn logs(&self, text: &str) {
        while !self
            .stderr
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains(text))
        {
            assert!(
                self.started.elapsed() < READY_TIMEOUT,
                "serve did not log {text:?}: {:#?}",
                self.stderr.lock().unwrap()
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn ready(self) -> Serving {
        let Self {
            mut child,
            port,
            started,
            stderr,
        } = self;
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let mut lines = Vec::new();
        let mut ready = false;
        for line in stdout.lines() {
            let line = line.unwrap();
            ready = line.starts_with("Calque serve is ready");
            lines.push(line);
            if ready {
                break;
            }
            assert!(
                started.elapsed() < READY_TIMEOUT,
                "serve did not report readiness within {READY_TIMEOUT:?}: {lines:#?}"
            );
        }
        if !ready {
            let _ = child.wait();
            std::thread::sleep(Duration::from_millis(200));
            panic!(
                "serve exited before readiness.\nstdout: {lines:#?}\nstderr: {:#?}",
                stderr.lock().unwrap()
            );
        }
        Serving {
            child,
            lines,
            port,
            stopped: false,
            stderr,
        }
    }
}

struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "response body is not JSON ({error}): {}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

fn http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Option<&[u8]>,
) -> HttpResponse {
    try_http(port, method, path, headers, body).unwrap()
}

/// [`http`], with the connection's failure returned: a schema generation's
/// move resets a connection its listener had not accepted.
fn try_http(
    port: u16,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
    body: Option<&[u8]>,
) -> std::io::Result<HttpResponse> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    let timeout = Duration::from_secs(120);
    stream.set_read_timeout(Some(timeout)).unwrap();
    stream.set_write_timeout(Some(timeout)).unwrap();
    let mut request =
        format!("{method} {path} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n");
    if let Some(body) = body {
        request.push_str(&format!("content-length: {}\r\n", body.len()));
    }
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes())?;
    if let Some(body) = body {
        stream.write_all(body)?;
    }
    stream.flush()?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("response has no header terminator");
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .expect("response has no status code");
    let mut body = raw[split + 4..].to_vec();
    if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        body = dechunk(&body);
    }
    Ok(HttpResponse { status, body })
}

fn dechunk(mut body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let line_end = body
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("a chunk size line");
        let size =
            usize::from_str_radix(std::str::from_utf8(&body[..line_end]).unwrap().trim(), 16)
                .unwrap();
        body = &body[line_end + 2..];
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&body[..size]);
        body = &body[size + 2..];
    }
}

fn tenant_order(port: u16, order: &str) -> HttpResponse {
    http(
        port,
        "POST",
        "/v1/tenants",
        &[("content-type", "application/json".to_owned())],
        Some(
            serde_json::to_vec(&serde_json::json!({ "order": order }))
                .unwrap()
                .as_slice(),
        ),
    )
}

fn tenant_state(fixture: &Fixture, port: u16, tenant: i64) -> Value {
    let response = tenant_order(port, &fixture.order(TenantAction::State, tenant));
    assert_eq!(response.status, 200, "{}", response.text());
    response.json()
}

/// One table of a plan.
#[derive(Debug, Clone)]
struct PlanTable {
    table_id: String,
    rows: u64,
    columns: BTreeMap<String, u32>,
}

/// What one bootstrap plan gives this test.
#[derive(Debug, Clone)]
struct Plan {
    plan_id: String,
    artifact_id: String,
    scope_hash: String,
    scope_token: Vec<u8>,
    activation_cursor: String,
    /// Where its catch-up starts: the cut of the artifact it reads.
    catch_up_from: String,
    /// By `schema.table`.
    tables: BTreeMap<String, PlanTable>,
    download: String,
}

impl Plan {
    fn parse(value: &Value) -> Self {
        let artifact = &value["artifacts"][0];
        let tables = artifact["runtime"]["tables"]
            .as_array()
            .unwrap()
            .iter()
            .map(|table| {
                let columns = table["columns"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|column| {
                        (
                            column["name"].as_str().unwrap().to_owned(),
                            u32::try_from(column["columnId"].as_u64().unwrap()).unwrap(),
                        )
                    })
                    .collect();
                (
                    format!(
                        "{}.{}",
                        table["sourceSchema"].as_str().unwrap(),
                        table["sourceTable"].as_str().unwrap()
                    ),
                    PlanTable {
                        table_id: table["tableId"].as_str().unwrap().to_owned(),
                        rows: table["rowCount"].as_u64().unwrap(),
                        columns,
                    },
                )
            })
            .collect();
        let download = artifact["selectedRepresentation"]["downloadUrl"]
            .as_str()
            .expect("plan names its bytes");
        let download = download
            .split_once("://")
            .and_then(|(_, rest)| rest.split_once('/'))
            .map_or(download.to_owned(), |(_, path)| format!("/{path}"));
        Self {
            plan_id: value["planId"].as_str().unwrap().to_owned(),
            artifact_id: artifact["artifactId"].as_str().unwrap().to_owned(),
            scope_hash: value["authorization"]["scopeHash"]
                .as_str()
                .unwrap()
                .to_owned(),
            scope_token: value["authorization"]["scopeToken"]
                .as_str()
                .unwrap()
                .as_bytes()
                .to_vec(),
            activation_cursor: value["activationCursor"].as_str().unwrap().to_owned(),
            catch_up_from: value["changeStream"]["fromCursorExclusive"]
                .as_str()
                .unwrap()
                .to_owned(),
            tables,
            download,
        }
    }

    fn table(&self, relation: &str) -> &PlanTable {
        self.tables
            .get(relation)
            .unwrap_or_else(|| panic!("the plan holds {relation}: {:?}", self.tables))
    }

    fn rows(&self, relation: &str) -> u64 {
        self.table(relation).rows
    }

    fn column(&self, relation: &str, name: &str) -> u32 {
        self.table(relation).columns[name]
    }

    fn table_ids(&self) -> Vec<String> {
        self.tables
            .values()
            .map(|table| table.table_id.clone())
            .collect()
    }
}

fn bootstrap_response(fixture: &Fixture, port: u16, grant: &str) -> HttpResponse {
    try_bootstrap(fixture, port, grant).unwrap()
}

fn try_bootstrap(fixture: &Fixture, port: u16, grant: &str) -> std::io::Result<HttpResponse> {
    try_bootstrap_of(&fixture.relations(), port, grant)
}

fn try_bootstrap_of(relations: &[String], port: u16, grant: &str) -> std::io::Result<HttpResponse> {
    let document = serde_json::json!({
        "protocolVersion": 1,
        "requiredTables": relations,
        "cachedArtifactHints": [],
        "acceptedEncodings": ["zstd", "identity"],
        "memoryBudgetBytes": 1_073_741_824_u64,
        "clientHeapReserveBytes": 67_108_864_u64,
        "clientInstanceId": "tenants-live",
        "deviceId": "tenants-live-device",
    });
    try_http(
        port,
        "POST",
        "/v1/bootstrap",
        &[
            ("authorization", format!("Bearer {grant}")),
            ("content-type", "application/json".to_owned()),
            ("accept", "application/json".to_owned()),
            ("accept-encoding", "identity".to_owned()),
            ("x-calque-artifact-profile", ARTIFACT_PROFILE.to_owned()),
        ],
        Some(serde_json::to_vec(&document).unwrap().as_slice()),
    )
}

/// Bootstraps `grant`, retrying while its tenant answers ARTIFACT_PREPARING,
/// and says how many times it did.
fn bootstrap(fixture: &Fixture, port: u16, grant: &str) -> (Plan, usize) {
    bootstrap_of(&fixture.relations(), port, grant)
}

/// [`bootstrap`] for a page that names only `relations`.
fn bootstrap_of(relations: &[String], port: u16, grant: &str) -> (Plan, usize) {
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    let mut preparing = 0;
    loop {
        let response = try_bootstrap_of(relations, port, grant).unwrap();
        match response.status {
            200 => return (Plan::parse(&response.json()), preparing),
            503 if response.text().contains("ARTIFACT_PREPARING") => preparing += 1,
            status => panic!("bootstrap answered {status}: {}", response.text()),
        }
        assert!(
            Instant::now() < deadline,
            "the tenant was not prepared within {PREPARATION_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// The artifact's bytes exactly as the plan serves them.
fn artifact_bytes(port: u16, plan: &Plan) -> Vec<u8> {
    let response = http(
        port,
        "GET",
        &plan.download,
        &[("accept-encoding", "identity".to_owned())],
        None,
    );
    assert_eq!(response.status, 200, "{}", response.text());
    assert_eq!(&response.body[..8], b"CALQART1");
    response.body
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// Asserts the artifact holds `tenant`'s marker and no other tenant's.
fn assert_only_tenant(port: u16, plan: &Plan, tenant: Option<i64>) {
    let bytes = artifact_bytes(port, plan);
    for other in [SMALL_TENANT, OTHER_TENANT, WARMED_TENANT, LARGE_TENANT] {
        assert_eq!(
            holds(&bytes, &marker(other)),
            Some(other) == tenant,
            "tenant {tenant:?}'s artifact and tenant {other}'s marker"
        );
    }
    assert!(
        holds(&bytes, "priority-1"),
        "every tenant holds shared rows"
    );
}

fn change_request(plan: &Plan, from: &str) -> change::ChangeRequest {
    change::ChangeRequest {
        protocol_version: 1,
        from_cursor_exclusive: Some(change::Cursor {
            token: from.as_bytes().to_vec(),
        }),
        through_cursor_inclusive: None,
        tables: plan
            .table_ids()
            .into_iter()
            .map(|table_id| change::TableSubscription {
                table_id,
                shard_snapshot_cursor: None,
            })
            .collect(),
        authorization_scope_token: plan.scope_token.clone(),
        max_batch_bytes: 4 * 1024 * 1024,
        max_transactions: 512,
        long_poll_timeout_ms: 0,
        client_instance_id: "tenants-live".to_owned(),
        device_id: "tenants-live-device".to_owned(),
        pending_mutation_ids: Vec::new(),
        accept_transaction_fragmentation: true,
        accept_revocation_barrier: true,
        plan_id: plan.plan_id.clone(),
        stream: false,
        accept_compacted_batches: false,
    }
}

/// One change response as this test reads it.
#[derive(Debug, Default)]
struct Batch {
    /// Every response body, as the page received it.
    bytes: Vec<u8>,
    /// Every text an inserted or updated row carried, in delivery order.
    texts: Vec<String>,
    /// Every operation's table and kind, in delivery order.
    operations: Vec<(String, i32)>,
    through: String,
    up_to_date: bool,
    /// The error the response carried instead of a batch.
    error: Option<i32>,
}

fn poll(port: u16, plan: &Plan, from: &str) -> (u16, Batch) {
    send(port, &change_request(plan, from))
}

fn send(port: u16, request: &change::ChangeRequest) -> (u16, Batch) {
    let response = http(
        port,
        "POST",
        "/v1/changes",
        &[("content-type", CHANGE_CONTENT_TYPE.to_owned())],
        Some(request.encode_to_vec().as_slice()),
    );
    let mut decoder =
        FrameDecoder::with_max_payload_bytes(IoCursor::new(&response.body), 4 * 1024 * 1024);
    let mut batch = Batch::default();
    while let Some(frame) = decoder.read_message::<ChangeStreamFrame>().unwrap() {
        match frame.body {
            Some(change_stream_frame::Body::TransactionFragment(fragment)) => {
                for operation in fragment.operations {
                    batch
                        .operations
                        .push((operation.table_id.clone(), operation.kind));
                    let columns = match operation.payload {
                        Some(Payload::Insert(full)) => full.columns,
                        Some(Payload::Update(patch)) => patch.changed_columns,
                        _ => Vec::new(),
                    };
                    for column in columns {
                        if let Some(Kind::TextValue(text)) = column.value.and_then(|v| v.kind) {
                            batch.texts.push(text);
                        }
                    }
                }
            }
            Some(change_stream_frame::Body::BatchEnd(end)) => {
                batch.through =
                    String::from_utf8(end.through_cursor_inclusive.unwrap().token).unwrap();
                batch.up_to_date = end.currently_up_to_date;
            }
            Some(change_stream_frame::Body::Error(error)) => batch.error = Some(error.code),
            _ => {}
        }
    }
    batch.bytes = response.body;
    (response.status, batch)
}

/// Whether `batch` deletes a row.
fn deletes(batch: &Batch) -> bool {
    batch
        .operations
        .iter()
        .any(|(_, kind)| *kind == OperationKind::DeleteByKey as i32)
}

/// Polls `plan` from `from` until it is at the durable head, and returns every
/// text delivered on the way and the cursor it ended at.
fn drain(port: u16, plan: &Plan, from: &str) -> (Vec<String>, String) {
    let batch = follow(port, plan, from, None)
        .unwrap_or_else(|refusal| panic!("a poll was refused: {refusal:?}"));
    (batch.texts, batch.through)
}

/// Polls `plan` from `from` until it is at the durable head, or until a batch
/// carries `text` if there is one, and returns everything delivered on the way
/// and the cursor it ended at, or the status and error code of a refusal.
fn follow(port: u16, plan: &Plan, from: &str, text: Option<&str>) -> Result<Batch, (u16, i32)> {
    follow_until(port, plan, from, |followed| match text {
        None => followed.up_to_date,
        Some(text) => followed.texts.iter().any(|delivered| delivered == text),
    })
}

/// [`follow`] until `done` says so of everything delivered so far.
fn follow_until(
    port: u16,
    plan: &Plan,
    from: &str,
    done: impl Fn(&Batch) -> bool,
) -> Result<Batch, (u16, i32)> {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    let mut followed = Batch {
        through: from.to_owned(),
        ..Batch::default()
    };
    loop {
        let (status, batch) = poll(port, plan, &followed.through);
        if let Some(code) = batch.error {
            return Err((status, code));
        }
        assert_eq!(status, 200, "a poll was refused: {batch:?}");
        followed.texts.extend(batch.texts);
        followed.operations.extend(batch.operations);
        followed.bytes.extend(batch.bytes);
        followed.through = batch.through;
        followed.up_to_date = batch.up_to_date;
        if done(&followed) {
            return Ok(followed);
        }
        assert!(
            Instant::now() < deadline,
            "the plan never got there: {:?} {:?}",
            followed.texts,
            followed.operations
        );
        if batch.up_to_date {
            std::thread::sleep(Duration::from_millis(50));
        }
    }
}

/// Polls `plan` from `from` until a batch carries `text`, and returns the
/// cursor it ended at.
fn wait_for(port: u16, plan: &Plan, from: &str, text: &str) -> String {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    let mut cursor = from.to_owned();
    loop {
        let (status, batch) = poll(port, plan, &cursor);
        assert_eq!(status, 200, "a poll was refused: {batch:?}");
        cursor = batch.through;
        if batch.texts.iter().any(|delivered| delivered == text) {
            return cursor;
        }
        assert!(
            Instant::now() < deadline,
            "{text} was not delivered within {DELIVERY_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Renames task `(key_tenant, id)` through `plan`, as `grant`.
fn rename(
    fixture: &Fixture,
    port: u16,
    plan: &Plan,
    grant: &str,
    key_tenant: i64,
    id: i64,
    title: &str,
) -> HttpResponse {
    let relation = fixture.relation("tasks");
    let tasks = plan.table(&relation).table_id.clone();
    let key = encode_primary_key(&PrimaryKey {
        codec_version: 1,
        parts: vec![
            ColumnValue {
                column_id: plan.column(&relation, "tenant_id"),
                value: Some(CellValue {
                    kind: Some(Kind::Int64Value(key_tenant)),
                }),
            },
            ColumnValue {
                column_id: plan.column(&relation, "id"),
                value: Some(CellValue {
                    kind: Some(Kind::Int64Value(id)),
                }),
            },
        ],
    })
    .unwrap();
    let operation = Operation {
        table_id: tasks.clone(),
        kind: OperationKind::UpdatePatch as i32,
        primary_key: key.clone(),
        payload: Some(Payload::Update(RowPatch {
            changed_columns: vec![ColumnValue {
                column_id: plan.column(&relation, "title"),
                value: Some(CellValue {
                    kind: Some(Kind::TextValue(title.to_owned())),
                }),
            }],
        })),
    };
    let request = MutationBatchRequest {
        protocol_version: 1,
        client_instance_id: "tenants-live".to_owned(),
        device_id: "tenants-live-device".to_owned(),
        authorization_scope_token: plan.scope_token.clone(),
        mutations: vec![MutationEnvelope {
            mutation_id: format!("mutation-{}", uuid::Uuid::new_v4()),
            command_name: format!("crud:{tasks}"),
            command_version: 1,
            canonical_input: operation.encode_to_vec(),
            base_cursor: Some(sync_protocol::mutation::Cursor {
                token: plan.activation_cursor.as_bytes().to_vec(),
            }),
            created_at_unix_micros: unix_micros(),
            expected_versions: Vec::new(),
            declared_footprint: Some(MutationFootprint {
                rows: vec![AffectedRow {
                    table_id: tasks.clone(),
                    primary_key: key,
                }],
                table_ids: vec![tasks],
            }),
        }],
    };
    http(
        port,
        "POST",
        "/v1/mutations",
        &[
            ("authorization", format!("Bearer {grant}")),
            ("content-type", MUTATION_CONTENT_TYPE.to_owned()),
        ],
        Some(request.encode_to_vec().as_slice()),
    )
}

fn accepted(response: &HttpResponse) -> bool {
    response.status == 200
        && MutationBatchResponse::decode(response.body.as_slice())
            .expect("a protobuf response")
            .outcomes
            .first()
            .is_some_and(|outcome| {
                outcome.code == MutationOutcomeCode::AcceptedAwaitingCanonicalEcho as i32
            })
}

/// Cold builds, isolation, live delivery, writes and moves on one deployment.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn each_tenant_is_built_on_its_first_request_and_holds_and_receives_only_its_rows() {
    isolation(Keys::Primary);
}

/// A page that names fewer tables than its tenant serves downloads the
/// tenant's whole artifact once. The tenant's background stage then copies the
/// artifact of exactly those tables at the tenant's cut, and the tenant's next
/// such page is planned the copy at the same cut. Another tenant's page is
/// not, until its own copy is made, and the tenant's refresh copies the set
/// again at its new cut and retires the old cut's copy.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_page_of_fewer_tables_is_planned_an_artifact_of_only_those_from_its_second_plan() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("narrowtenant");
    fixture.seed();
    // Any write past a tenant's cut is due its refresh.
    let serving = serve_with(
        &fixture,
        &["--recut-tail-ratio", "0.001", "--recut-min-interval", "0"],
    );
    let port = serving.port;
    let tasks = fixture.relation("tasks");
    let page = [tasks.clone()];
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let copied = |count: usize| {
        let deadline = Instant::now() + PREPARATION_TIMEOUT;
        while serving.logged(&["subset artifact published", "tables=1 ", "parent_tables=3 "])
            < count
        {
            assert!(
                Instant::now() < deadline,
                "{count} subset artifacts were not published: {:#?}",
                serving.tenant_lines()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    };

    let (whole, _) = bootstrap_of(&page, port, &grant);
    assert_eq!(whole.tables.len(), 3);
    copied(1);
    let (narrow, _) = bootstrap_of(&page, port, &grant);
    assert_eq!(narrow.tables.keys().collect::<Vec<_>>(), [&tasks]);
    assert_ne!(narrow.artifact_id, whole.artifact_id);
    assert_eq!(narrow.catch_up_from, whole.catch_up_from);
    assert_eq!(narrow.rows(&tasks), 5);
    let bytes = artifact_bytes(port, &narrow);
    assert!(holds(&bytes, "tenant-1-only task 5"));
    assert!(!holds(&bytes, "tenant-1-only project"));
    assert!(!holds(&bytes, "tenant-2-only"));

    let other_grant = fixture.tenant_grant(OTHER_TENANT, 1);
    let (other, _) = bootstrap_of(&page, port, &other_grant);
    assert_eq!(other.tables.len(), 3);
    copied(2);
    let (other_narrow, _) = bootstrap_of(&page, port, &other_grant);
    assert_eq!(other_narrow.tables.keys().collect::<Vec<_>>(), [&tasks]);
    assert_eq!(other_narrow.rows(&tasks), 4);

    fixture.execute(&format!(
        "UPDATE {} SET done = true WHERE tenant_id = {SMALL_TENANT} AND id = 1",
        fixture.table("tasks")
    ));
    copied(3);
    let (refreshed, _) = bootstrap_of(&page, port, &grant);
    assert_eq!(refreshed.tables.keys().collect::<Vec<_>>(), [&tasks]);
    assert_ne!(refreshed.catch_up_from, narrow.catch_up_from);
    // The old cut's copy is retired with it, and only that tenant's.
    assert_ne!(fixture.artifact_state(&narrow.artifact_id), "PUBLISHED");
    assert_eq!(
        fixture.artifact_state(&other_narrow.artifact_id),
        "PUBLISHED"
    );
    serving.shutdown();
}

/// The same deployment over tables keyed by a replica identity index.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn each_tenant_of_tables_keyed_by_an_identity_index_holds_and_receives_only_its_rows() {
    isolation(Keys::IdentityIndex);
}

fn isolation(keys: Keys) {
    let _exclusive = exclusive();
    let fixture = Fixture::keyed("isolation", keys);
    fixture.seed();
    // Any write past a tenant's cut is due its refresh.
    let serving = serve_with(
        &fixture,
        &["--recut-tail-ratio", "0.001", "--recut-min-interval", "0"],
    );
    let port = serving.port;
    assert_eq!(serving.line("scope_mode"), Some("partitioned"));
    assert_eq!(serving.line("partition_attribute"), Some("tenant_id"));
    assert_eq!(serving.line("artifact"), Some("per-tenant"));
    let priorities = fixture.relation("priorities");
    let projects = fixture.relation("projects");
    let tasks = fixture.relation("tasks");

    // A grant without the tenant attribute, or with one of another type, has
    // no scope.
    let unscoped = bootstrap_response(&fixture, port, &fixture.grant(None, 1));
    assert_eq!(unscoped.status, 403, "{}", unscoped.text());
    let mistyped = bootstrap_response(
        &fixture,
        port,
        &fixture.grant(Some(GrantAttributeValue::Int4(1)), 1),
    );
    assert_eq!(mistyped.status, 403, "{}", mistyped.text());

    // Two first requests for one cold tenant wait on one build.
    let small_grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let first = std::thread::scope(|scope| {
        let requests = (0..2)
            .map(|_| scope.spawn(|| bootstrap(&fixture, port, &small_grant)))
            .collect::<Vec<_>>();
        requests
            .into_iter()
            .map(|request| request.join().unwrap())
            .collect::<Vec<_>>()
    });
    let (small, small_waits) = first[0].clone();
    assert_eq!(first[1].0.artifact_id, small.artifact_id);
    assert_eq!(first[1].0.scope_hash, small.scope_hash);
    println!("the cold tenant answered ARTIFACT_PREPARING {small_waits} times first");
    assert_eq!(
        serving.logged(&["tenant build started", &format!("tenant={SMALL_TENANT} ")]),
        1,
        "one build served both requests"
    );
    assert_eq!(
        serving.logged(&[
            "tenant build started",
            &format!("tenant={SMALL_TENANT} "),
            "class=Normal"
        ]),
        1,
        "a build a page waits on runs at normal priority"
    );
    assert_eq!(small.rows(&priorities), 3);
    assert_eq!(small.rows(&projects), 3);
    assert_eq!(small.rows(&tasks), 5);
    assert_only_tenant(port, &small, Some(SMALL_TENANT));
    let (again, waits) = bootstrap(&fixture, port, &small_grant);
    assert_eq!(waits, 0, "a prepared tenant answers at once");
    assert_eq!(again.artifact_id, small.artifact_id);

    // The same ids under another tenant are another artifact and scope.
    let other_grant = fixture.tenant_grant(OTHER_TENANT, 1);
    let (other, _) = bootstrap(&fixture, port, &other_grant);
    assert_ne!(other.scope_hash, small.scope_hash);
    assert_ne!(other.artifact_id, small.artifact_id);
    assert_eq!(other.rows(&projects), 2);
    assert_eq!(other.rows(&tasks), 4);
    assert_only_tenant(port, &other, Some(OTHER_TENANT));

    // A tenant with no rows publishes an empty working set of its own.
    let (empty, _) = bootstrap(&fixture, port, &fixture.tenant_grant(EMPTY_TENANT, 1));
    assert_eq!(empty.rows(&priorities), 3);
    assert_eq!(empty.rows(&projects), 0);
    assert_eq!(empty.rows(&tasks), 0);
    assert_only_tenant(port, &empty, None);

    // A tenant past the bound on one artifact is refused whole, at once on
    // the next request.
    let large_grant = fixture.tenant_grant(LARGE_TENANT, 1);
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    let refused = loop {
        let response = bootstrap_response(&fixture, port, &large_grant);
        if response.status != 503 {
            break response;
        }
        assert!(Instant::now() < deadline, "the large tenant never ended");
    };
    assert_eq!(refused.status, 422, "{}", refused.text());
    assert!(refused.text().contains("CAPACITY_EXCEEDED"));
    let started = Instant::now();
    assert_eq!(bootstrap_response(&fixture, port, &large_grant).status, 422);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(
        tenant_state(&fixture, port, LARGE_TENANT)["refused"],
        Value::Bool(true)
    );

    // Live: a row of one tenant reaches that tenant alone; a shared row
    // reaches both.
    let (_, small_head) = drain(port, &small, &small.activation_cursor);
    let (_, other_head) = drain(port, &other, &other.activation_cursor);
    fixture.execute(&format!(
        "INSERT INTO {} VALUES (2, 100, 1, 'tenant-2-only live', false);
         INSERT INTO {} VALUES (100, 'priority-live');",
        fixture.table("tasks"),
        fixture.table("priorities"),
    ));
    let other_head = wait_for(port, &other, &other_head, "priority-live");
    let (seen, small_head) = drain(port, &small, &small_head);
    assert!(seen.iter().any(|text| text == "priority-live"), "{seen:?}");
    assert!(
        !seen.iter().any(|text| text.contains(&marker(OTHER_TENANT))),
        "tenant 1 received tenant 2's row: {seen:?}"
    );

    // A write is admitted only for a row of the grant's own tenant, even
    // through a plan of that tenant.
    let foreign = rename(
        &fixture,
        port,
        &small,
        &small_grant,
        OTHER_TENANT,
        1,
        "foreign",
    );
    assert!(
        !accepted(&foreign),
        "a write to another tenant's row was accepted"
    );
    let own = rename(
        &fixture,
        port,
        &small,
        &small_grant,
        SMALL_TENANT,
        1,
        "tenant-1-only renamed",
    );
    assert!(accepted(&own), "{}", own.text());
    // Tenant 2's grant cannot write through tenant 1's plan.
    let crossed = rename(
        &fixture,
        port,
        &small,
        &other_grant,
        SMALL_TENANT,
        2,
        "crossed",
    );
    assert!(
        !accepted(&crossed),
        "a write through another tenant's plan was accepted"
    );
    // Nor its own row: a plan takes writes from its own tenant's grants alone.
    let borrowed = rename(
        &fixture,
        port,
        &small,
        &other_grant,
        OTHER_TENANT,
        1,
        "borrowed",
    );
    assert_eq!(borrowed.status, 401, "{}", borrowed.text());
    assert_eq!(borrowed.text(), "PLAN_ENDED");
    let small_head = wait_for(port, &small, &small_head, "tenant-1-only renamed");
    assert_eq!(
        fixture.title_of(OTHER_TENANT, 1).as_deref(),
        Some("tenant-2-only task 1")
    );
    assert_eq!(
        fixture.title_of(SMALL_TENANT, 2).as_deref(),
        Some("tenant-1-only task 2")
    );

    // Once the bytes routed to it outgrow the ratio of its artifact, a warm
    // tenant is cut again.
    let refreshed_from = other.artifact_id.clone();
    fixture.execute(&format!(
        "UPDATE {} SET done = NOT done WHERE tenant_id = 2;
         UPDATE {} SET done = NOT done WHERE tenant_id = 2;",
        fixture.table("tasks"),
        fixture.table("tasks"),
    ));
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    let refreshed = loop {
        let (plan, _) = bootstrap(&fixture, port, &other_grant);
        if plan.artifact_id != refreshed_from {
            break plan;
        }
        assert!(Instant::now() < deadline, "the tenant was never cut again");
        std::thread::sleep(Duration::from_millis(500));
    };
    assert_eq!(refreshed.rows(&tasks), 5);
    assert_only_tenant(port, &refreshed, Some(OTHER_TENANT));
    let _ = other_head;

    // A row that moves between tenants reaches both open pages, as a delete
    // and an insert.
    let (_, other_head) = drain(port, &refreshed, &refreshed.activation_cursor);
    fixture.execute(&format!(
        "UPDATE {} SET tenant_id = 2, title = 'tenant-2-only moved' WHERE tenant_id = 1 AND id = 5",
        fixture.table("tasks"),
    ));
    wait_for(port, &refreshed, &other_head, "tenant-2-only moved");
    let left = follow_until(port, &small, &small_head, deletes).unwrap();
    assert!(!holds(&left.bytes, "tenant-2-only"));
    // The ratio may refresh either tenant here; the move retires neither.
    assert_eq!(serving.logged(&["a row moved into the tenant"]), 0);
    let (small_after, _) = bootstrap(&fixture, port, &small_grant);
    assert_only_tenant(port, &small_after, Some(SMALL_TENANT));
    let (other_after, _) = bootstrap(&fixture, port, &other_grant);
    assert_only_tenant(port, &other_after, Some(OTHER_TENANT));

    // Every open is recorded, cold or warm, with the size served.
    let opens = fixture.opens(SMALL_TENANT);
    assert!(opens.len() >= 3, "{opens:?}");
    assert!(opens
        .iter()
        .any(|(size, warm)| *warm && size.is_some_and(|size| size > 0)));
    assert!(opens.iter().any(|(_, warm)| !warm));

    serving.shutdown();
}

/// A grant naming two tenants reads both at one cursor, and nothing of a
/// third.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_scope_whose_every_table_holds_tenants_rows_is_served() {
    let _exclusive = exclusive();
    let mut fixture = Fixture::new("unshared");
    fixture.shared = false;
    fixture.seed();
    fixture.execute(&format!(
        "ALTER PUBLICATION {} DROP TABLE {}",
        fixture.publication(),
        fixture.table("priorities")
    ));
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let artifact = {
        let serving = serve(&fixture);
        let (plan, _) = bootstrap(&fixture, serving.port, &grant);
        let bytes = artifact_bytes(serving.port, &plan);
        assert!(holds(&bytes, &marker(SMALL_TENANT)));
        assert!(!holds(&bytes, &marker(OTHER_TENANT)));
        commit(
            &fixture,
            &format!(
                "UPDATE {} SET title = 'renamed' WHERE tenant_id = {SMALL_TENANT} AND id = 1",
                fixture.table("tasks")
            ),
        );
        wait_for(serving.port, &plan, &plan.catch_up_from, "renamed");
        plan.artifact_id
    };
    let serving = serve(&fixture);
    let (plan, _) = bootstrap(&fixture, serving.port, &grant);
    assert_eq!(
        plan.artifact_id, artifact,
        "a restart finds the tenant's copy"
    );
}

#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_grant_naming_two_tenants_holds_and_receives_the_rows_of_both() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("several");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let projects = fixture.relation("projects");
    let tasks = fixture.relation("tasks");
    let several = |tenants: &[i64]| {
        fixture.grant(
            Some(GrantAttributeValue::Several(GrantAttributeValues::Int8(
                tenants.iter().map(i64::to_string).collect(),
            ))),
            1,
        )
    };

    let grant = several(&[OTHER_TENANT, SMALL_TENANT]);
    let (both, _) = bootstrap(&fixture, port, &grant);
    assert_eq!(both.rows(&projects), 5);
    assert_eq!(both.rows(&tasks), 9);
    let bytes = artifact_bytes(port, &both);
    for (tenant, held) in [
        (SMALL_TENANT, true),
        (OTHER_TENANT, true),
        (WARMED_TENANT, false),
        (LARGE_TENANT, false),
    ] {
        assert_eq!(holds(&bytes, &marker(tenant)), held, "tenant {tenant}");
    }
    // The same two in another order are the same copy; one of them alone is
    // another.
    let (again, waits) = bootstrap(&fixture, port, &several(&[SMALL_TENANT, OTHER_TENANT]));
    assert_eq!(waits, 0);
    assert_eq!(again.artifact_id, both.artifact_id);
    let small_grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let (small, _) = bootstrap(&fixture, port, &small_grant);
    assert_ne!(small.scope_hash, both.scope_hash);
    assert_only_tenant(port, &small, Some(SMALL_TENANT));

    // Rows of either tenant arrive in one stream, and a third tenant's do not.
    let (_, small_head) = drain(port, &small, &small.activation_cursor);
    let (_, head) = drain(port, &both, &both.activation_cursor);
    fixture.execute(&format!(
        "INSERT INTO {tasks} VALUES (4, 200, 1, 'tenant-4-only live', false);
         INSERT INTO {tasks} VALUES (1, 200, 1, 'tenant-1-only live', false);
         INSERT INTO {tasks} VALUES (2, 200, 1, 'tenant-2-only live', false);",
        tasks = fixture.table("tasks"),
    ));
    let live = follow(port, &both, &head, Some("tenant-2-only live")).unwrap();
    assert_eq!(live.texts, ["tenant-1-only live", "tenant-2-only live"]);

    // A write reaches either tenant's rows and no other's.
    for (tenant, title) in [
        (SMALL_TENANT, "tenant-1-only by both"),
        (OTHER_TENANT, "tenant-2-only by both"),
    ] {
        let own = rename(&fixture, port, &both, &grant, tenant, 1, title);
        assert!(accepted(&own), "{}", own.text());
    }
    let foreign = rename(&fixture, port, &both, &grant, WARMED_TENANT, 1, "foreign");
    assert!(!accepted(&foreign), "a third tenant's row was written");
    // A grant of one of the two cannot write through the plan of both.
    let borrowed = rename(&fixture, port, &both, &small_grant, SMALL_TENANT, 1, "x");
    assert_eq!(borrowed.status, 401, "{}", borrowed.text());
    assert_eq!(borrowed.text(), "PLAN_ENDED");

    // A row that moves between the two stays in the page that holds both, and
    // leaves the page that holds the first alone.
    let head = wait_for(port, &both, &live.through, "tenant-2-only by both");
    fixture.execute(&format!(
        "UPDATE {} SET tenant_id = 2, id = 300, title = 'tenant-2-only moved'
             WHERE tenant_id = 1 AND id = 5",
        fixture.table("tasks"),
    ));
    let head = wait_for(port, &both, &head, "tenant-2-only moved");
    let left = follow_until(port, &small, &small_head, deletes).unwrap();
    assert!(!holds(&left.bytes, "tenant-2-only"));
    let (kept, _) = bootstrap(&fixture, port, &grant);
    assert_eq!(kept.artifact_id, both.artifact_id);

    // One that leaves for a third tenant leaves the page of both.
    fixture.execute(&format!(
        "UPDATE {} SET tenant_id = 4, id = 301, title = 'tenant-4-only moved'
             WHERE tenant_id = 2 AND id = 300",
        fixture.table("tasks"),
    ));
    let left = follow_until(port, &both, &head, deletes).unwrap();
    assert!(!holds(&left.bytes, &marker(WARMED_TENANT)));
    let (kept, _) = bootstrap(&fixture, port, &grant);
    assert_eq!(kept.artifact_id, both.artifact_id);

    // Evicting one tenant drops every copy that holds its rows.
    let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, OTHER_TENANT));
    assert_eq!(evicted.status, 200, "{}", evicted.text());
    let (after, _) = bootstrap(&fixture, port, &grant);
    assert_ne!(
        after.artifact_id, both.artifact_id,
        "the copy of both outlived the eviction of one"
    );
    assert_eq!(after.rows(&tasks), 10);

    // The copy of a set survives a restart as one tenant's does.
    serving.shutdown();
    let serving = serve(&fixture);
    let (restarted, waits) = bootstrap(&fixture, serving.port, &grant);
    assert_eq!(waits, 0, "the set was rebuilt after a restart");
    assert_eq!(restarted.artifact_id, after.artifact_id);
    serving.shutdown();
}

/// Revoking one member ends what they hold, at once and across a restart, and
/// nothing of a colleague who reads the same rows from the same copy.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn revoking_one_member_ends_their_plans_and_no_one_elses() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("revoked");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let colleague_grant = fixture.grant_of(
        "colleague",
        BTreeMap::from([("tenant_id".to_owned(), int8(SMALL_TENANT))]),
        1,
    );
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let (plan, _) = bootstrap(&fixture, port, &grant);
    let (colleague, _) = bootstrap(&fixture, port, &colleague_grant);
    assert_eq!(plan.artifact_id, colleague.artifact_id);
    let (_, head) = drain(port, &plan, &plan.activation_cursor);
    let held_open = std::thread::spawn({
        let mut request = change_request(&plan, &head);
        request.stream = true;
        request.long_poll_timeout_ms = 20_000;
        move || {
            let started = Instant::now();
            let (status, _) = send(port, &request);
            (status, started.elapsed())
        }
    });
    std::thread::sleep(Duration::from_secs(1));

    let order = fixture
        .issuer
        .issue_subject_revocation(MEMBER, unix_seconds(), 300)
        .unwrap();
    let revoke = |port: u16| {
        let response = http(
            port,
            "POST",
            "/v1/authorization/revocations",
            &[("content-type", "application/json".to_owned())],
            Some(
                serde_json::to_vec(&serde_json::json!({ "order": order }))
                    .unwrap()
                    .as_slice(),
            ),
        );
        assert_eq!(response.status, 200, "{}", response.text());
        response.json()["revokedThroughUnixSeconds"]
            .as_u64()
            .unwrap()
    };
    let through = revoke(port);
    // An open stream ends, and what the page asks next is refused.
    let (status, after) = held_open.join().unwrap();
    assert_eq!(status, 200);
    assert!(
        after < Duration::from_secs(10),
        "the open stream ended after {after:?}"
    );

    let ended = |port: u16| {
        let (status, batch) = poll(port, &plan, &head);
        assert_eq!(status, 401);
        assert_eq!(
            batch.error,
            Some(StreamErrorCode::AuthorizationChanged as i32)
        );
        let artifact = http(port, "GET", &plan.download, &[], None);
        assert_eq!(artifact.status, 404);
        let write = rename(&fixture, port, &plan, &grant, SMALL_TENANT, 1, "revoked");
        assert_eq!(write.status, 401, "{}", write.text());
        assert_eq!(write.text(), "PLAN_ENDED");
        let again = bootstrap_response(&fixture, port, &grant);
        assert_eq!(again.status, 401);
        assert!(again.text().contains("GRANT_REVOKED"), "{}", again.text());
        // The colleague's plan of the same rows goes on.
        assert_eq!(poll(port, &colleague, &head).0, 200);
        artifact_bytes(port, &colleague);
    };
    ended(port);
    let title = "tenant-1-only by a colleague";
    let write = rename(
        &fixture,
        port,
        &colleague,
        &colleague_grant,
        SMALL_TENANT,
        1,
        title,
    );
    assert!(accepted(&write), "{}", write.text());
    wait_for(port, &colleague, &head, title);

    // The same order again, as after a lost answer, revokes nothing more: the
    // grant signed since is good.
    while unix_seconds() <= through {
        std::thread::sleep(Duration::from_millis(50));
    }
    let fresh_grant = fixture.tenant_grant(SMALL_TENANT, 1);
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(revoke(port), through);
    let (fresh, _) = bootstrap(&fixture, port, &fresh_grant);
    assert_eq!(poll(port, &fresh, &fresh.activation_cursor).0, 200);
    // The grant revoked cannot write through the plan of the one that is not.
    let borrowed = rename(&fixture, port, &fresh, &grant, SMALL_TENANT, 1, "revoked");
    assert_eq!(borrowed.status, 401, "{}", borrowed.text());
    let write = rename(&fixture, port, &fresh, &fresh_grant, SMALL_TENANT, 1, title);
    assert!(accepted(&write), "{}", write.text());

    serving.shutdown();
    let serving = serve(&fixture);
    ended(serving.port);
    assert_eq!(revoke(serving.port), through);
    bootstrap(&fixture, serving.port, &fresh_grant);
    serving.shutdown();
}

/// A server that waits for the one it replaces acts on a revocation the old one
/// answered in the meantime.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_revocation_answered_while_the_next_server_waits_for_the_lease_holds_there() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("handover");
    fixture.seed();
    let serving = serve(&fixture);
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let (plan, _) = bootstrap(&fixture, serving.port, &grant);
    let next = start(&fixture, &[]);
    next.logs("another process holds the source lease");
    let order = fixture
        .issuer
        .issue_subject_revocation(MEMBER, unix_seconds(), 300)
        .unwrap();
    let revoked = http(
        serving.port,
        "POST",
        "/v1/authorization/revocations",
        &[("content-type", "application/json".to_owned())],
        Some(
            serde_json::to_vec(&serde_json::json!({ "order": order }))
                .unwrap()
                .as_slice(),
        ),
    );
    assert_eq!(revoked.status, 200, "{}", revoked.text());
    serving.shutdown();
    let next = next.ready();
    let again = bootstrap_response(&fixture, next.port, &grant);
    assert_eq!(again.status, 401, "{}", again.text());
    assert_eq!(poll(next.port, &plan, &plan.activation_cursor).0, 401);
    next.shutdown();
}

/// The application endpoint, recency, pins, eviction, a restart and a fence.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn the_backend_warms_and_pins_tenants_that_survive_a_restart_and_the_rest_are_evicted() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("warmth");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;

    // Only an order signed with the application's key, under the order's own
    // domain and still fresh, is acted on.
    let as_grant = tenant_order(port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(as_grant.status, 401, "{}", as_grant.text());
    let as_fence = tenant_order(
        port,
        &fixture
            .issuer
            .issue_fence_order(1, 2, unix_seconds(), 60)
            .unwrap(),
    );
    assert_eq!(as_fence.status, 401, "{}", as_fence.text());
    let impostor = GrantIssuer::generate(fixture.issuer.key_id(), GRANT_AUDIENCE)
        .unwrap()
        .0;
    let forged = tenant_order(
        port,
        &impostor
            .issue_tenant_order(TenantAction::Warm, int8(WARMED_TENANT), unix_seconds(), 60)
            .unwrap(),
    );
    assert_eq!(forged.status, 401, "{}", forged.text());
    let expired = tenant_order(
        port,
        &fixture
            .issuer
            .issue_tenant_order(
                TenantAction::Warm,
                int8(WARMED_TENANT),
                unix_seconds() - 600,
                60,
            )
            .unwrap(),
    );
    assert_eq!(expired.status, 401, "{}", expired.text());
    let mistyped = tenant_order(
        port,
        &fixture
            .issuer
            .issue_tenant_order(
                TenantAction::Warm,
                GrantAttributeValue::Int4(4),
                unix_seconds(),
                60,
            )
            .unwrap(),
    );
    assert_eq!(mistyped.status, 400, "{}", mistyped.text());
    assert_eq!(tenant_state(&fixture, port, WARMED_TENANT)["state"], "cold");
    assert_eq!(
        serving.logged(&["tenant build started", &format!("tenant={WARMED_TENANT} ")]),
        0,
        "no refused order started a build"
    );

    // A warm order prepares the tenant before any user asks for it, and is
    // acted on once.
    let warm_order = fixture.order(TenantAction::Warm, WARMED_TENANT);
    let warmed = tenant_order(port, &warm_order);
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let replayed = tenant_order(port, &warm_order);
    assert_eq!(replayed.status, 409, "{}", replayed.text());
    assert!(replayed.text().contains("REPLAYED"), "{}", replayed.text());
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    let report = loop {
        let report = tenant_state(&fixture, port, WARMED_TENANT);
        if report["state"] == "warm" {
            break report;
        }
        assert!(
            Instant::now() < deadline,
            "the warm order never finished: {report}"
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    assert!(report["sizeBytes"].as_u64().unwrap() > 0, "{report}");
    assert!(report["cutAgeSeconds"].as_u64().is_some(), "{report}");
    assert_eq!(report["lastOpenedUnixSeconds"], Value::Null);
    let pin_order = fixture
        .issuer
        .issue_tenant_order(TenantAction::Pin, int8(WARMED_TENANT), unix_seconds(), 300)
        .unwrap();
    let pinned = tenant_order(port, &pin_order);
    assert_eq!(pinned.status, 200);
    assert_eq!(pinned.json()["pinned"], Value::Bool(true));
    let (warmed_plan, waits) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(waits, 0, "a warmed tenant answers at once");
    assert_only_tenant(port, &warmed_plan, Some(WARMED_TENANT));

    // Two tenants opened by users, one of which will not be opened again.
    let (small, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    let (other, _) = bootstrap(&fixture, port, &fixture.tenant_grant(OTHER_TENANT, 1));
    serving.shutdown();

    // Thirty days later the pinned tenant and the one opened recently are
    // warm and served from the cut they had; the other is evicted, and once
    // nothing waits on it, forgotten.
    fixture.age_directory(WARMED_TENANT, 30);
    fixture.age_directory(OTHER_TENANT, 30);
    let serving = serve(&fixture);
    let port = serving.port;
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    while fixture.recorded_tenants() != [SMALL_TENANT, WARMED_TENANT] {
        assert!(
            Instant::now() < deadline,
            "the directory still records {:?}",
            fixture.recorded_tenants()
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    // An order acted on before the restart is not acted on again.
    let replayed = tenant_order(port, &pin_order);
    assert_eq!(replayed.status, 409, "{}", replayed.text());
    // A tenant named only by a state order is not recorded.
    assert_eq!(tenant_state(&fixture, port, 77)["state"], "cold");
    assert_eq!(fixture.recorded_tenants(), [SMALL_TENANT, WARMED_TENANT]);
    for (tenant, plan) in [(SMALL_TENANT, &small), (WARMED_TENANT, &warmed_plan)] {
        let report = tenant_state(&fixture, port, tenant);
        assert_eq!(report["state"], "warm", "tenant {tenant}: {report}");
        let (restored, waits) = bootstrap(&fixture, port, &fixture.tenant_grant(tenant, 1));
        assert_eq!(waits, 0);
        assert_eq!(restored.artifact_id, plan.artifact_id, "tenant {tenant}");
    }
    assert_eq!(
        tenant_state(&fixture, port, WARMED_TENANT)["pinned"],
        Value::Bool(true)
    );
    let evicted = tenant_state(&fixture, port, OTHER_TENANT);
    assert_eq!(evicted["state"], "cold", "{evicted}");
    let (reopened, _) = bootstrap(&fixture, port, &fixture.tenant_grant(OTHER_TENANT, 1));
    assert_ne!(reopened.artifact_id, other.artifact_id);
    assert_only_tenant(port, &reopened, Some(OTHER_TENANT));

    // A fence retires every tenant's artifact; the warm ones are cut again
    // under the new generation and the old generation's grant is refused.
    let fenced = http(
        port,
        "POST",
        "/v1/authorization/fence",
        &[("content-type", "application/json".to_owned())],
        Some(
            serde_json::to_vec(&serde_json::json!({
                "order": fixture.issuer.issue_fence_order(1, 2, unix_seconds(), 60).unwrap(),
            }))
            .unwrap()
            .as_slice(),
        ),
    );
    assert_eq!(fenced.status, 200, "{}", fenced.text());
    assert_eq!(
        bootstrap_response(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1)).status,
        401
    );
    let (fenced_plan, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 2));
    assert_ne!(fenced_plan.artifact_id, small.artifact_id);
    assert_ne!(fenced_plan.scope_hash, small.scope_hash);
    assert_only_tenant(port, &fenced_plan, Some(SMALL_TENANT));
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    loop {
        if tenant_state(&fixture, port, WARMED_TENANT)["state"] == "warm" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the pinned tenant was not cut again"
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    // An evict order drops the pinned tenant's artifact at once, and its
    // next open is cold.
    let (pinned_plan, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 2));
    let cold_opens = || {
        serving.logged(&[
            "tenant opened",
            &format!("tenant={WARMED_TENANT} "),
            "warm=false",
        ])
    };
    let cold_before = cold_opens();
    let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, WARMED_TENANT));
    assert_eq!(evicted.status, 200, "{}", evicted.text());
    assert_eq!(evicted.json()["state"], "cold", "{}", evicted.text());
    assert_eq!(evicted.json()["pinned"], Value::Bool(false));
    let (rebuilt, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 2));
    assert_ne!(rebuilt.artifact_id, pinned_plan.artifact_id);
    assert_eq!(cold_opens(), cold_before + 1);
    assert_only_tenant(port, &rebuilt, Some(WARMED_TENANT));

    serving.shutdown();
}

/// Waits until the canonical log's head passes `sequence`.
fn head_past(fixture: &Fixture, sequence: i64) {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let (head, _) = fixture.log_bounds();
        if head > sequence {
            return;
        }
        assert!(Instant::now() < deadline, "the log's head stayed at {head}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Commits `sql` and waits until the canonical log holds it.
fn commit(fixture: &Fixture, sql: &str) {
    let (head, _) = fixture.log_bounds();
    fixture.execute(sql);
    head_past(fixture, head);
}

/// Waits until the tenant directory records the follower at the log's head.
fn followed_to_head(fixture: &Fixture) {
    let (head, _) = fixture.log_bounds();
    let directory =
        rusqlite::Connection::open(fixture.state_dir().join("tenants.sqlite3")).unwrap();
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    loop {
        let followed: i64 = directory
            .query_row("SELECT sequence FROM follower WHERE id = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        if followed >= head {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the follower stayed at {followed} of {head}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Sets a directory value to what a directory an earlier build wrote holds.
fn forget(fixture: &Fixture, sql: &str) {
    let directory =
        rusqlite::Connection::open(fixture.state_dir().join("tenants.sqlite3")).unwrap();
    assert_eq!(directory.execute(sql, []).unwrap(), 1, "{sql}");
}

/// A plan activates at its tenant's cut, with nothing to catch up, only
/// while nothing the tenant reads has committed since the cut, across a
/// restart too.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_nothing_changed_for_since_its_cut_is_planned_with_nothing_to_catch_up() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("unchanged");
    fixture.seed();
    let tasks = fixture.table("tasks");
    let retitle = |tenant: i64, id: i64, title: &str| {
        commit(
            &fixture,
            &format!(
                "UPDATE {tasks} SET title = '{title}' WHERE tenant_id = {tenant} AND id = {id}"
            ),
        );
    };
    let at_cut = |plan: &Plan| plan.activation_cursor == plan.catch_up_from;
    let serving = serve(&fixture);
    let port = serving.port;

    // Tenant 4 is built after tenant 1, and tenant 2's rows change: the log
    // moves past tenant 1's cut with nothing tenant 1 reads.
    let (first, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    let (fourth, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    retitle(OTHER_TENANT, 1, "tenant-2-only retitled");
    let (unchanged, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    assert_eq!(unchanged.artifact_id, first.artifact_id);
    assert!(
        at_cut(&unchanged),
        "tenant 1 is planned from its cut to the head"
    );
    let (texts, live) = drain(port, &unchanged, &unchanged.catch_up_from);
    assert!(texts.is_empty(), "{texts:?}");

    // Its own change is caught up to, and reaches the plan that went live
    // at the cut.
    retitle(SMALL_TENANT, 2, "tenant-1-only retitled");
    let (changed, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    assert_eq!(changed.artifact_id, first.artifact_id);
    assert!(!at_cut(&changed));
    assert!(replay(port, &changed)
        .texts
        .contains(&"tenant-1-only retitled".to_owned()));
    wait_for(port, &unchanged, &live, "tenant-1-only retitled");

    // So is a shared table's change, by every tenant.
    let (fourth_unchanged, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert!(at_cut(&fourth_unchanged));
    commit(
        &fixture,
        &format!(
            "UPDATE {} SET label = 'shared relabelled' WHERE id = 1",
            fixture.table("priorities")
        ),
    );
    let (shared, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(shared.artifact_id, fourth.artifact_id);
    assert!(!at_cut(&shared));
    assert!(replay(port, &shared)
        .texts
        .contains(&"shared relabelled".to_owned()));
    serving.shutdown();

    // A restart keeps what the follower knew.
    let serving = serve(&fixture);
    let port = serving.port;
    let (first_restored, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    assert_eq!(first_restored.artifact_id, first.artifact_id);
    assert!(
        !at_cut(&first_restored),
        "tenant 1 changed before the restart"
    );
    let (fourth_restored, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(fourth_restored.artifact_id, fourth.artifact_id);
    assert!(
        !at_cut(&fourth_restored),
        "the shared table changed before the restart"
    );

    // Cut again after every change, and unchanged since but for another
    // tenant's rows, it is planned from its cut after a restart.
    let rebuild = |port: u16| {
        let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, WARMED_TENANT));
        assert_eq!(evicted.status, 200, "{}", evicted.text());
        let (rebuilt, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
        retitle(
            OTHER_TENANT,
            1,
            &format!("tenant-2-only after {}", rebuilt.artifact_id),
        );
        rebuilt
    };
    let rebuilt = rebuild(port);
    assert_ne!(rebuilt.artifact_id, fourth.artifact_id);
    serving.shutdown();
    let serving = serve(&fixture);
    let port = serving.port;
    let (restored, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(restored.artifact_id, rebuilt.artifact_id);
    assert!(at_cut(&restored), "tenant 4 is unchanged since its cut");

    // A change the follower read before a restart is not read again after
    // it, and is still caught up to.
    retitle(WARMED_TENANT, 1, "tenant-4-only retitled");
    followed_to_head(&fixture);
    serving.shutdown();
    let serving = serve(&fixture);
    let port = serving.port;
    let (changed_restored, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(changed_restored.artifact_id, rebuilt.artifact_id);
    assert!(
        !at_cut(&changed_restored),
        "tenant 4 changed before the restart"
    );
    assert!(replay(port, &changed_restored)
        .texts
        .contains(&"tenant-4-only retitled".to_owned()));
    let rebuilt = rebuild(port);
    serving.shutdown();

    // A directory that does not say when the shared tables or a tenant last
    // changed reads as their having changed up to the follower's position.
    forget(&fixture, "UPDATE follower SET shared_touched_at = NULL");
    let serving = serve(&fixture);
    let port = serving.port;
    let (shared_unknown, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(shared_unknown.artifact_id, rebuilt.artifact_id);
    assert!(!at_cut(&shared_unknown));
    let rebuilt = rebuild(port);
    serving.shutdown();
    forget(
        &fixture,
        &format!("UPDATE tenants SET touched_at = NULL WHERE tenant = '{WARMED_TENANT}'"),
    );
    let serving = serve(&fixture);
    let port = serving.port;
    let (tenant_unknown, _) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(tenant_unknown.artifact_id, rebuilt.artifact_id);
    assert!(!at_cut(&tenant_unknown));

    serving.shutdown();
}

/// Catches `plan` up from its artifact's cut to its activation, as a page
/// does, refusing any answer but a batch, and returns every text delivered.
fn replay(port: u16, plan: &Plan) -> Batch {
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    let cursor_of = |token: &str| change::Cursor {
        token: token.as_bytes().to_vec(),
    };
    let mut cursor = plan.catch_up_from.clone();
    let mut replayed = Batch::default();
    while cursor != plan.activation_cursor {
        let mut request = change_request(plan, &cursor);
        request.through_cursor_inclusive = Some(cursor_of(&plan.activation_cursor));
        for table in &mut request.tables {
            table.shard_snapshot_cursor = Some(cursor_of(&plan.catch_up_from));
        }
        let (status, batch) = send(port, &request);
        assert!(
            status == 200 && batch.error.is_none(),
            "the catch-up was refused with {status}: {batch:?}"
        );
        replayed.texts.extend(batch.texts);
        replayed.operations.extend(batch.operations);
        cursor = batch.through;
        assert!(
            Instant::now() < deadline,
            "the plan never reached its activation"
        );
    }
    replayed.through = cursor;
    replayed
}

/// The log is trimmed behind every tenant: a tenant's cut keeps what a plan
/// from it replays, and so does a plan still held once its tenant is evicted.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn the_log_is_trimmed_behind_each_tenant_s_cut_and_each_plan_held_from_one() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("trim");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let settled = || std::thread::sleep(Duration::from_secs(4));

    // With no tenant prepared, nothing but the follower holds the log.
    fixture.retitle(OTHER_TENANT, 1, "churn", 40);
    settled();
    let (head, floor) = fixture.log_bounds();
    assert!(head >= 40 && floor > head - 5, "head {head}, floor {floor}");

    let warmed = tenant_order(port, &fixture.order(TenantAction::Warm, WARMED_TENANT));
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    while tenant_state(&fixture, port, WARMED_TENANT)["state"] != "warm" {
        assert!(Instant::now() < deadline, "the warm order never finished");
        std::thread::sleep(Duration::from_millis(200));
    }
    let (cut_bound, _) = fixture.log_bounds();
    fixture.retitle(WARMED_TENANT, 1, "tenant-4-only after its cut", 1);
    fixture.retitle(OTHER_TENANT, 1, "churn", 40);
    settled();
    let (head, floor) = fixture.log_bounds();
    assert!(
        head > cut_bound + 40,
        "head {head}, cut at or before {cut_bound}"
    );
    assert!(
        floor <= cut_bound + 1,
        "the log was trimmed to {floor}, past the warm tenant's cut at or before {cut_bound}"
    );

    let (plan, waits) = bootstrap(&fixture, port, &fixture.tenant_grant(WARMED_TENANT, 1));
    assert_eq!(waits, 0, "the warm tenant answers from its cut");
    assert_eq!(
        serving.logged(&["tenant build started", &format!("tenant={WARMED_TENANT} ")]),
        1
    );
    let after_cut = "tenant-4-only after its cut".to_owned();
    assert!(replay(port, &plan).texts.contains(&after_cut));

    // Evicted, the tenant no longer holds the log; the plan from its cut does.
    let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, WARMED_TENANT));
    assert_eq!(evicted.json()["state"], "cold", "{}", evicted.text());
    fixture.retitle(OTHER_TENANT, 1, "churn", 40);
    settled();
    let (_, floor) = fixture.log_bounds();
    assert!(
        floor <= cut_bound + 1,
        "the log was trimmed to {floor}, past a held plan's start at or before {cut_bound}"
    );
    assert!(replay(port, &plan).texts.contains(&after_cut));

    serving.shutdown();
}

/// Each tenant build holds a replication slot and a WAL sender, so a cap the
/// server cannot hold is refused before anything is served.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn serve_refuses_a_build_cap_postgres_has_no_replication_capacity_for() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("capacity");
    fixture.seed();
    let mut child = serve_command(&fixture, reserved_port(), &["--max-tenant-builds", "64"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + READY_TIMEOUT;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("serve did not refuse the build cap");
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let mut stdout = String::new();
    let mut stderr = String::new();
    child
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(!status.success(), "stdout: {stdout}\nstderr: {stderr}");
    assert!(
        stderr.contains("replication slots") && stderr.contains("--max-tenant-builds"),
        "stderr: {stderr}"
    );
    assert!(!stdout.contains("Calque serve is ready"), "{stdout}");
}

/// Holds a transaction with an id open, which a replication slot's creation
/// waits on, so a tenant build stays in progress until it is released.
fn hold_builds(fixture: &Fixture) -> Client {
    let mut client = fixture.client();
    client.batch_execute("BEGIN").unwrap();
    client.query_one("SELECT txid_current()", &[]).unwrap();
    client
}

/// An evict that arrives while the tenant is built drops the build, and a
/// request waiting on it is asked to come again.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn an_evict_during_a_build_drops_the_build_and_its_result() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("evictbuild");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let started = || serving.logged(&["tenant build started", &format!("tenant={WARMED_TENANT} ")]);

    let mut held = hold_builds(&fixture);
    let warmed = tenant_order(port, &fixture.order(TenantAction::Warm, WARMED_TENANT));
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    while started() == 0 {
        assert!(Instant::now() < deadline, "the warm order started no build");
        std::thread::sleep(Duration::from_millis(20));
    }
    let grant = fixture.tenant_grant(WARMED_TENANT, 1);
    let answered = std::thread::scope(|scope| {
        let waiting = scope.spawn(|| bootstrap_response(&fixture, port, &grant));
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(
            tenant_state(&fixture, port, WARMED_TENANT)["state"],
            "preparing"
        );
        let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, WARMED_TENANT));
        assert_eq!(evicted.status, 200, "{}", evicted.text());
        assert_eq!(evicted.json()["state"], "cold", "{}", evicted.text());
        waiting.join().unwrap()
    });
    assert_eq!(answered.status, 503, "{}", answered.text());
    assert!(
        answered.text().contains("ARTIFACT_PREPARING"),
        "{}",
        answered.text()
    );
    held.batch_execute("COMMIT").unwrap();

    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    let tenant = format!("tenant={WARMED_TENANT}");
    while serving.logged(&["tenant build cancelled", &tenant])
        + serving.logged(&["a build the tenant no longer runs was discarded", &tenant])
        == 0
    {
        assert!(
            Instant::now() < deadline,
            "the dropped build never ended: {:#?}",
            serving.tenant_lines()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    std::thread::sleep(Duration::from_secs(1));
    let report = tenant_state(&fixture, port, WARMED_TENANT);
    assert_eq!(report["state"], "cold", "{report}");
    assert_eq!(report["sizeBytes"], Value::Null, "{report}");

    // Its next open builds it afresh.
    let (plan, _) = bootstrap(&fixture, port, &grant);
    assert_only_tenant(port, &plan, Some(WARMED_TENANT));
    assert_eq!(started(), 2);

    serving.shutdown();
}

/// A warm order's build runs in the background class until a page waits on
/// it, and from its next stage at normal priority, where the host lets a
/// lowered thread rise.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_page_that_waits_on_a_warm_order_s_build_moves_it_up_to_normal_priority() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("raisebuild");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let tenant = format!("tenant={WARMED_TENANT} ");
    let rises = std::thread::spawn(|| {
        background_thread::lower_current_thread().unwrap();
        background_thread::set_current_thread_class(background_thread::Class::Normal).is_ok()
    })
    .join()
    .unwrap();
    let raised = if rises {
        "class=Normal"
    } else {
        "class=Background"
    };

    let mut held = hold_builds(&fixture);
    let warmed = tenant_order(port, &fixture.order(TenantAction::Warm, WARMED_TENANT));
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    while serving.logged(&["tenant build started", &tenant]) == 0 {
        assert!(Instant::now() < deadline, "the warm order started no build");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        serving.logged(&["tenant build started", &tenant, "class=Background"]),
        1,
        "{:#?}",
        serving.tenant_lines()
    );
    let waits = "a page waits on the tenant's build";
    let grant = fixture.tenant_grant(WARMED_TENANT, 1);
    let plan = std::thread::scope(|scope| {
        let waiting = scope.spawn(|| bootstrap(&fixture, port, &grant));
        let deadline = Instant::now() + DELIVERY_TIMEOUT;
        while serving.logged(&[waits, &tenant]) == 0 {
            assert!(Instant::now() < deadline, "{:#?}", serving.tenant_lines());
            std::thread::sleep(Duration::from_millis(20));
        }
        // The held build cannot finish before the page waits on it.
        held.batch_execute("COMMIT").unwrap();
        waiting.join().unwrap().0
    });
    assert_only_tenant(port, &plan, Some(WARMED_TENANT));
    assert_eq!(serving.logged(&["tenant build started", &tenant]), 1);

    // Each stage the build entered before the page waited ran in the
    // background class, and each one after it in the class it was raised to.
    let lines = serving.tenant_lines();
    let waited = lines.iter().position(|line| line.contains(waits)).unwrap();
    let stage =
        |line: &&String| line.contains("tenant build stage entered") && line.contains(&tenant);
    assert!(
        lines[..waited]
            .iter()
            .filter(stage)
            .all(|line| line.contains("class=Background")),
        "{lines:#?}"
    );
    let after = lines[waited..].iter().filter(stage).collect::<Vec<_>>();
    assert!(!after.is_empty(), "{lines:#?}");
    assert!(after.iter().all(|line| line.contains(raised)), "{lines:#?}");

    serving.shutdown();
}

/// The plan cap bounds a cache of verified plans, not the plans served: a
/// plan the cache dropped is rebuilt from its token, for its own tenant.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_plan_the_cache_dropped_is_rebuilt_from_its_token_for_its_tenant() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("plancap");
    fixture.seed();
    let serving = serve_with(&fixture, &["--max-active-plans", "1"]);
    let port = serving.port;

    let (small, _) = bootstrap(&fixture, port, &fixture.tenant_grant(SMALL_TENANT, 1));
    let (_, small_head) = drain(port, &small, &small.activation_cursor);
    let (other, _) = bootstrap(&fixture, port, &fixture.tenant_grant(OTHER_TENANT, 1));
    assert_only_tenant(port, &other, Some(OTHER_TENANT));
    let (_, other_head) = drain(port, &other, &other.activation_cursor);

    fixture.execute(&format!(
        "INSERT INTO {tasks} VALUES (1, 100, 1, 'tenant-1-only rebuilt', false);
         INSERT INTO {tasks} VALUES (2, 100, 1, 'tenant-2-only rebuilt', false);",
        tasks = fixture.table("tasks"),
    ));
    wait_for(port, &small, &small_head, "tenant-1-only rebuilt");
    wait_for(port, &other, &other_head, "tenant-2-only rebuilt");
    let (seen, _) = drain(port, &small, &small_head);
    assert!(
        seen.contains(&"tenant-1-only rebuilt".to_owned()),
        "{seen:?}"
    );
    assert!(
        !seen.iter().any(|text| text.contains(&marker(OTHER_TENANT))),
        "tenant 1's rebuilt plan received tenant 2's row: {seen:?}"
    );

    serving.shutdown();
}

/// The sequential scans PostgreSQL counts for `table`, and the rows plain
/// index scans fetched through `index`.
fn scans(fixture: &Fixture, table: &str, index: &str) -> (i64, i64) {
    let row = fixture
        .client()
        .query_one(
            "SELECT t.seq_scan, i.idx_tup_fetch
               FROM pg_stat_user_tables t
               JOIN pg_stat_user_indexes i USING (relid)
              WHERE t.relname = $1 AND i.indexrelname = $2",
            &[&table, &index],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// A tenant whose rows are spread through a table in an order its key does
/// not follow is one PostgreSQL would read with a scan and a sort; its build
/// walks the key's index instead.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_s_build_walks_its_key_range_where_postgres_would_scan_and_sort() {
    key_range(Keys::Primary);
}

/// The same walk through a replica identity index.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_s_build_walks_the_identity_index_where_postgres_would_scan_and_sort() {
    key_range(Keys::IdentityIndex);
}

fn key_range(keys: Keys) {
    const ROWS: i64 = 3000;
    let _exclusive = exclusive();
    let fixture = Fixture::keyed("keyindex", keys);
    fixture.seed();
    let tasks = fixture.table("tasks");
    fixture.execute(&format!(
        "INSERT INTO {tasks}
             SELECT tenant, n, 1, 'tenant-' || tenant || '-only task ' || n, false
               FROM generate_series(1, {ROWS}) n,
                    (VALUES ({CROWDED_TENANT}), ({CROWDED_TENANT} + 1)) tenants (tenant)
              ORDER BY random();
         ANALYZE {tasks};"
    ));
    let planned = fixture
        .client()
        .query(
            &format!(
                "EXPLAIN SELECT * FROM {tasks} WHERE tenant_id = {CROWDED_TENANT}
                  ORDER BY tenant_id, id"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        planned.contains("Sort"),
        "PostgreSQL would walk the index anyway:\n{planned}"
    );
    let index = match keys {
        Keys::Primary => format!("{tasks}_pkey"),
        Keys::IdentityIndex => format!("{tasks}_key"),
    };
    let serving = serve(&fixture);
    let port = serving.port;

    let (scanned, fetched) = scans(&fixture, &tasks, &index);
    let (plan, _) = bootstrap(&fixture, port, &fixture.tenant_grant(CROWDED_TENANT, 1));
    assert_only_tenant(port, &plan, Some(CROWDED_TENANT));
    assert!(holds(&artifact_bytes(port, &plan), &marker(CROWDED_TENANT)));
    // A backend reports its counts once it has been idle for a while.
    let deadline = Instant::now() + Duration::from_secs(30);
    let counts = loop {
        let counts = scans(&fixture, &tasks, &index);
        if counts.1 >= fetched + ROWS || Instant::now() > deadline {
            break counts;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    assert!(
        (fetched + ROWS..fetched + 2 * ROWS).contains(&counts.1),
        "the build fetched {} rows through {index}, not its tenant's {ROWS}",
        counts.1 - fetched
    );
    assert_eq!(counts.0, scanned, "the build scanned the table");

    serving.shutdown();
}

/// Warm orders for many tenants, queued long enough to age, hold back a
/// request a user waits on by one start at most.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn aged_warm_orders_hold_back_a_waiting_request_by_one_start_at_most() {
    const HEAVY_TENANT: i64 = 99;
    const FLEET: std::ops::Range<i64> = 100..130;
    let _exclusive = exclusive();
    let fixture = Fixture::new("aging");
    fixture.seed();
    // The heavy tenant's build holds the only slot while the fleet's orders
    // and the request queue behind it.
    fixture.execute(&format!(
        "INSERT INTO {} SELECT {HEAVY_TENANT}, n, 1, md5(n::text) || repeat('x', 200), false
             FROM generate_series(1, 200000) n",
        fixture.table("tasks")
    ));
    let serving = serve_with(
        &fixture,
        &["--max-tenant-builds", "1", "--recut-min-interval", "0"],
    );
    let port = serving.port;
    for tenant in std::iter::once(HEAVY_TENANT).chain(FLEET) {
        let warmed = tenant_order(port, &fixture.order(TenantAction::Warm, tenant));
        assert_eq!(warmed.status, 200, "{}", warmed.text());
    }
    let (plan, _) = bootstrap(&fixture, port, &fixture.tenant_grant(1, 1));
    assert_only_tenant(port, &plan, Some(1));
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    while FLEET
        .clone()
        .any(|tenant| serving.logged(&["tenant build started", &format!("tenant={tenant} ")]) == 0)
    {
        assert!(
            Instant::now() < deadline,
            "the fleet's builds never all started: {:#?}",
            serving.tenant_lines()
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    let lines = serving.tenant_lines();
    let position = |what: &str| {
        lines
            .iter()
            .position(|line| line.contains(what) && line.contains("tenant=1 "))
            .unwrap_or_else(|| panic!("no {what} line for tenant 1: {lines:#?}"))
    };
    let (opened, started) = (position("tenant opened"), position("tenant build started"));
    let starts = |lines: &[String]| {
        lines
            .iter()
            .filter(|line| line.contains("tenant build started"))
            .count()
    };
    assert!(
        starts(&lines[opened..started]) + starts(&lines[started + 1..]) >= 5,
        "the warm orders were no longer queued when the request arrived: {lines:#?}"
    );
    assert!(
        starts(&lines[opened..started]) <= 1,
        "{} builds started ahead of the waiting request",
        starts(&lines[opened..started])
    );

    serving.shutdown();
}

/// A row that moves into a tenant while it is built, without its value stored
/// out of line, ends that build, and the tenant is built again, five times at
/// most; past that it is built only when it is asked for again.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_whose_rows_move_during_its_builds_is_built_again_up_to_a_bound() {
    moving_builds(Keys::Primary);
}

/// The same bound over tables keyed by a replica identity index.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_tenant_keyed_by_an_identity_index_whose_rows_move_during_its_builds_is_built_again() {
    moving_builds(Keys::IdentityIndex);
}

fn moving_builds(keys: Keys) {
    const MOVING_TENANT: i64 = 7;
    let _exclusive = exclusive();
    let fixture = Fixture::keyed("movebuild", keys);
    fixture.seed();
    let tasks = fixture.table("tasks");
    fixture.execute(&format!(
        "ALTER TABLE {tasks} ALTER COLUMN title SET STORAGE EXTERNAL;
         INSERT INTO {tasks} VALUES ({MOVING_TENANT}, 1, 1, repeat('t', 3000), false)"
    ));
    let serving = serve(&fixture);
    let port = serving.port;

    let stop = std::sync::atomic::AtomicBool::new(false);
    let gave_up = || {
        serving.logged(&[
            "rows kept moving into the tenant during its builds without all their values",
            &format!("tenant={MOVING_TENANT} "),
        ])
    };
    let plan = std::thread::scope(|scope| {
        struct Stop<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let stopping = Stop(&stop);
        let mover = scope.spawn(|| {
            let mut client = fixture.client();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                client
                    .batch_execute(&format!(
                        "UPDATE {tasks} SET tenant_id = 15 - tenant_id
                          WHERE id = 1 AND tenant_id IN (7, 8)"
                    ))
                    .unwrap();
            }
        });
        let request =
            scope.spawn(|| bootstrap(&fixture, port, &fixture.tenant_grant(MOVING_TENANT, 1)).0);
        let deadline = Instant::now() + PREPARATION_TIMEOUT;
        while gave_up() == 0 {
            assert!(
                Instant::now() < deadline && !request.is_finished(),
                "no build met a move: {:#?}",
                serving.tenant_lines()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        drop(stopping);
        mover.join().unwrap();
        request.join().unwrap()
    });
    let rows: i64 = fixture
        .client()
        .query_one(
            &format!("SELECT count(*) FROM {tasks} WHERE tenant_id = $1"),
            &[&MOVING_TENANT],
        )
        .unwrap()
        .get(0);
    assert_eq!(plan.rows(&fixture.relation("tasks")), rows as u64);
    let lines = serving.tenant_lines();
    let during = |text: &str| lines.iter().filter(|line| line.contains(text)).count();
    assert!(
        during("a row moved into the tenant during its build without all its values") >= 1
            && during("tenant built again after a move") >= 5,
        "{lines:#?}"
    );
    let warned = lines
        .iter()
        .position(|line| line.contains("rows kept moving"))
        .unwrap();
    let reopened = lines[warned..]
        .iter()
        .position(|line| line.contains("tenant opened"))
        .map_or(lines.len(), |offset| warned + offset);
    assert!(
        !lines[warned..reopened]
            .iter()
            .any(|line| line.contains("tenant build started")),
        "a tenant that gave up was built before it was asked for again: {lines:#?}"
    );

    serving.shutdown();
}

/// What one tenant's page holds of `projects`: its plan and artifact, the
/// cursor it read to, the rows it counts, and every text it was sent since its
/// plan.
struct Page {
    tenant: i64,
    plan: Plan,
    /// The table id of `projects` in the plan.
    projects: String,
    bytes: Vec<u8>,
    cursor: String,
    rows: u64,
    texts: Vec<String>,
}

impl Page {
    /// Bootstraps `tenant`, replays its catch-up and follows it to the head,
    /// again from a new plan while a move refuses the one it follows.
    fn open(fixture: &Fixture, port: u16, tenant: i64) -> Self {
        let grant = fixture.tenant_grant(tenant, 1);
        let relation = fixture.relation("projects");
        loop {
            let (plan, _) = bootstrap(fixture, port, &grant);
            let replayed = replay(port, &plan);
            let mut page = Self {
                tenant,
                projects: plan.table(&relation).table_id.clone(),
                rows: plan.rows(&relation),
                bytes: artifact_bytes(port, &plan),
                cursor: plan.activation_cursor.clone(),
                plan,
                texts: Vec::new(),
            };
            page.fold(replayed);
            match follow(port, &page.plan, &page.cursor.clone(), None) {
                Ok(followed) => {
                    page.fold(followed);
                    return page;
                }
                Err((409, code)) if code == StreamErrorCode::PartitionMoved as i32 => {}
                Err(refusal) => panic!("tenant {tenant}'s new plan was refused: {refusal:?}"),
            }
        }
    }

    /// Applies what one response delivered to the row count of `projects`.
    fn fold(&mut self, batch: Batch) {
        for (table, kind) in &batch.operations {
            if *table != self.projects {
                continue;
            }
            match OperationKind::try_from(*kind).unwrap() {
                OperationKind::InsertFullRow => self.rows += 1,
                OperationKind::DeleteByKey => {
                    self.rows = self
                        .rows
                        .checked_sub(1)
                        .expect("a delete of a row it holds");
                }
                OperationKind::TruncateAuthorizedTable => self.rows = 0,
                _ => {}
            }
        }
        self.texts.extend(batch.texts);
        self.cursor = batch.through;
    }

    /// Asserts the page holds exactly `tenant`'s rows of `projects` in
    /// PostgreSQL, no other tenant's marker, and `text` once if it is given.
    fn assert_matches(&self, fixture: &Fixture, port: u16, text: Option<&str>, event: &str) {
        let tenant = self.tenant;
        let rows: i64 = fixture
            .client()
            .query_one(
                &format!(
                    "SELECT count(*) FROM {} WHERE tenant_id = $1",
                    fixture.table("projects")
                ),
                &[&tenant],
            )
            .unwrap()
            .get(0);
        assert_eq!(
            self.rows, rows as u64,
            "{event}: tenant {tenant}'s page counts {} projects, PostgreSQL {rows}",
            self.rows
        );
        assert_only_tenant(port, &self.plan, Some(tenant));
        for other in [SMALL_TENANT, OTHER_TENANT] {
            if other != tenant {
                assert!(
                    !self
                        .texts
                        .iter()
                        .any(|delivered| delivered.contains(&marker(other))),
                    "{event}: tenant {tenant} was sent tenant {other}'s row: {:?}",
                    self.texts
                );
            }
        }
        if let Some(text) = text {
            let delivered = self
                .texts
                .iter()
                .filter(|delivered| *delivered == text)
                .count();
            assert_eq!(
                usize::from(holds(&self.bytes, text)) + delivered,
                1,
                "{event}: tenant {tenant} holds {text} in its artifact or was sent it once"
            );
        }
    }
}

/// Every write a table keyed by a replica identity index can take reaches
/// its tenant's working set once and no other tenant's. Each one commits while
/// a build of tenant 1 waits for its cut, and tenant 2 follows the change
/// stream throughout. `projects` is keyed by `(tenant_id, id)` beside its
/// primary key `id`, a text whose long values are stored out of line.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_table_keyed_by_an_identity_index_routes_every_write_to_its_tenants_alone() {
    struct Write {
        name: &'static str,
        sql: &'static str,
        /// The write moves a row to tenant 2 without a value stored out of
        /// line, which the log then does not hold.
        rebuilds: bool,
        /// A text the write leaves in one tenant's working set.
        text: Option<(i64, &'static str)>,
    }
    let writes = [
        Write {
            name: "an insert",
            sql: "INSERT INTO {projects} VALUES (1, 'p1-new', 'tenant-1-only inserted')",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only inserted")),
        },
        Write {
            name: "an update that leaves the key alone",
            sql: "UPDATE {projects} SET name = 'tenant-1-only updated' WHERE id = 'p1-new'",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only updated")),
        },
        Write {
            name: "an update beside a key stored out of line",
            sql: "UPDATE {projects} SET name = 'tenant-1-only long updated'
                   WHERE id = repeat('k', 2500)",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only long updated")),
        },
        Write {
            name: "a change of id",
            sql: "UPDATE {projects} SET id = 'p1-renamed', name = 'tenant-1-only id changed'
                   WHERE id = 'p1-new'",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only id changed")),
        },
        Write {
            name: "a change of an id stored out of line",
            sql: "UPDATE {projects} SET id = repeat('m', 2500), name = 'tenant-1-only long renamed'
                   WHERE id = repeat('k', 2500)",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only long renamed")),
        },
        Write {
            name: "an upsert of the tenant's own row",
            sql: "INSERT INTO {projects} VALUES (1, 'p1-1', 'tenant-1-only upserted')
                  ON CONFLICT (id) DO UPDATE SET name = excluded.name",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only upserted")),
        },
        Write {
            name: "an upsert in another tenant's name",
            sql: "INSERT INTO {projects} VALUES (2, 'p1-1', 'tenant-1-only claimed')
                  ON CONFLICT (id) DO UPDATE SET name = excluded.name",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only claimed")),
        },
        Write {
            name: "a delete",
            sql: "DELETE FROM {projects} WHERE id = 'p1-renamed'",
            rebuilds: false,
            text: None,
        },
        Write {
            name: "a delete of a key stored out of line",
            sql: "DELETE FROM {projects} WHERE id = repeat('m', 2500)",
            rebuilds: false,
            text: None,
        },
        Write {
            name: "a move of tenant",
            sql: "UPDATE {projects} SET tenant_id = 2, name = 'tenant-2-only moved'
                   WHERE id = 'p1-2'",
            rebuilds: false,
            text: Some((OTHER_TENANT, "tenant-2-only moved")),
        },
        Write {
            name: "a move of tenant and id",
            sql: "UPDATE {projects} SET tenant_id = 1, id = 'p1-back',
                         name = 'tenant-1-only moved back'
                   WHERE id = 'p1-2'",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only moved back")),
        },
        Write {
            name: "a move of two rows",
            sql: "UPDATE {projects} SET tenant_id = 2,
                         name = replace(name, 'tenant-1-only', 'tenant-2-only')
                   WHERE tenant_id = 1 AND id IN ('p1-1', 'p1-back')",
            rebuilds: false,
            text: Some((OTHER_TENANT, "tenant-2-only moved back")),
        },
        Write {
            name: "a move through an upsert",
            sql: "INSERT INTO {projects} VALUES (1, 'p1-1', 'tenant-1-only upsert moved')
                  ON CONFLICT (id) DO UPDATE SET tenant_id = excluded.tenant_id,
                                                 name = excluded.name",
            rebuilds: false,
            text: Some((SMALL_TENANT, "tenant-1-only upsert moved")),
        },
        Write {
            name: "a move without a value stored out of line",
            sql: "INSERT INTO {projects} VALUES (1, repeat('n', 2500), 'tenant-1-only long');
                  UPDATE {projects} SET tenant_id = 2, name = 'tenant-2-only long moved'
                   WHERE id = repeat('n', 2500)",
            rebuilds: true,
            text: Some((OTHER_TENANT, "tenant-2-only long moved")),
        },
        Write {
            name: "a truncate",
            sql: "TRUNCATE {projects}",
            rebuilds: false,
            text: None,
        },
    ];

    let _exclusive = exclusive();
    let fixture = Fixture::keyed("routing", Keys::IdentityIndex);
    fixture.seed();
    let projects = fixture.table("projects");
    fixture.execute(&format!(
        "INSERT INTO {projects} VALUES (1, repeat('k', 2500), 'tenant-1-only long')"
    ));
    let stored_out_of_line: bool = fixture
        .client()
        .query_one(
            &format!(
                // Over the heap: an index-only scan reads the index's own copy.
                "SELECT bool_or(pg_column_toast_chunk_id(id) IS NOT NULL) FROM {projects}"
            ),
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        stored_out_of_line,
        "the long id is stored in the TOAST table"
    );
    let serving = serve(&fixture);
    let port = serving.port;
    let small_built =
        || serving.logged(&["tenant build started", &format!("tenant={SMALL_TENANT} ")]);

    let mut other = Page::open(&fixture, port, OTHER_TENANT);
    other.assert_matches(&fixture, port, None, "the start");
    for (number, write) in writes.iter().enumerate() {
        let event = write.name;
        let evicted = tenant_order(port, &fixture.order(TenantAction::Evict, SMALL_TENANT));
        assert_eq!(evicted.status, 200, "{}", evicted.text());
        let builds = small_built();
        let mut held = hold_builds(&fixture);
        let barrier = format!("barrier {number}");
        let small = std::thread::scope(|scope| {
            let small = scope.spawn(|| Page::open(&fixture, port, SMALL_TENANT));
            let deadline = Instant::now() + DELIVERY_TIMEOUT;
            while small_built() == builds {
                assert!(Instant::now() < deadline, "{event}: tenant 1 was not built");
                std::thread::sleep(Duration::from_millis(20));
            }
            // A write that waits on the build's own locks commits after its
            // cut instead.
            let written = scope.spawn(|| {
                fixture.execute(&write.sql.replace("{projects}", &projects));
            });
            let deadline = Instant::now() + Duration::from_secs(2);
            while !written.is_finished() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            held.batch_execute("COMMIT").unwrap();
            written.join().unwrap();
            fixture.execute(&format!(
                "INSERT INTO {} VALUES ({}, '{barrier}')",
                fixture.table("priorities"),
                1000 + number
            ));
            small.join().unwrap()
        });
        let text = |tenant| {
            write
                .text
                .filter(|(of, _)| *of == tenant)
                .map(|(_, text)| text)
        };
        small.assert_matches(&fixture, port, text(SMALL_TENANT), event);

        match follow(port, &other.plan, &other.cursor.clone(), Some(&barrier)) {
            Ok(followed) => {
                assert!(!write.rebuilds, "{event}: tenant 2 was not stopped");
                other.fold(followed);
            }
            Err((status, code)) => {
                assert!(write.rebuilds, "{event}: tenant 2 was refused with {code}");
                assert_eq!(
                    (status, code),
                    (409, StreamErrorCode::PartitionMoved as i32)
                );
                other = Page::open(&fixture, port, OTHER_TENANT);
            }
        }
        other.assert_matches(&fixture, port, text(OTHER_TENANT), event);
    }

    // With its index dropped, the table logs no key: PostgreSQL refuses its
    // updates and deletes, and the relation of its next insert stops change
    // capture before the insert reaches a tenant.
    let small = Page::open(&fixture, port, SMALL_TENANT);
    fixture.execute(&format!("DROP INDEX {projects}_key"));
    for refused in [
        format!("UPDATE {projects} SET name = 'tenant-2-only unkeyed' WHERE tenant_id = 2"),
        format!("DELETE FROM {projects} WHERE tenant_id = 2"),
    ] {
        let error = fixture.client().batch_execute(&refused).unwrap_err();
        assert!(
            error
                .as_db_error()
                .is_some_and(|error| error.message().contains("replica identity")),
            "{refused}: {error:?}"
        );
    }
    fixture.execute(&format!(
        "INSERT INTO {projects} VALUES (1, 'p1-unkeyed', 'tenant-1-only unkeyed')"
    ));
    let deadline = Instant::now() + DELIVERY_TIMEOUT;
    while serving.logged(&["CDC runtime stopped"]) == 0 {
        assert!(
            Instant::now() < deadline,
            "change capture went on without a key: {:#?}",
            serving.tenant_lines()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    for page in [&small, &other] {
        let Ok(response) = try_http(
            port,
            "POST",
            "/v1/changes",
            &[("content-type", CHANGE_CONTENT_TYPE.to_owned())],
            Some(
                change_request(&page.plan, &page.cursor)
                    .encode_to_vec()
                    .as_slice(),
            ),
        ) else {
            continue;
        };
        assert!(
            !holds(&response.body, "tenant-1-only unkeyed"),
            "tenant {} was sent a row of the unkeyed table",
            page.tenant
        );
    }

    // Keyed again, the source serves its next schema generation, which holds
    // the row.
    fixture.execute(&format!(
        "CREATE UNIQUE INDEX {projects}_key ON {projects} (tenant_id, id);
         ALTER TABLE {projects} REPLICA IDENTITY USING INDEX {projects}_key;"
    ));
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    while try_bootstrap(&fixture, port, &grant).map_or(true, |response| response.status != 200) {
        assert!(
            Instant::now() < deadline,
            "the next schema generation never served"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let small = Page::open(&fixture, port, SMALL_TENANT);
    assert_ne!(small.projects, other.projects, "a new generation's table");
    small.assert_matches(
        &fixture,
        port,
        Some("tenant-1-only unkeyed"),
        "the next generation",
    );

    serving.shutdown();
}

/// One gauge of a metrics scrape.
fn gauge(port: u16, name: &str) -> u64 {
    let scrape = http(port, "GET", "/metrics", &[], None);
    assert_eq!(scrape.status, 200);
    let body = String::from_utf8(scrape.body).unwrap();
    body.lines()
        .find_map(|line| line.strip_prefix(&format!("calque_{name} ")))
        .unwrap_or_else(|| panic!("the scrape has no {name}: {body}"))
        .parse::<f64>()
        .unwrap() as u64
}

/// A warm tenant is cut again by the re-cut's rule: once the bytes it
/// receives since its cut outgrow the ratio of its artifact, at most once per
/// interval. The log-tail gauges follow that tenant.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_warm_tenant_is_refreshed_by_the_re_cut_rule_and_the_tail_gauges_follow_it() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("refresh");
    fixture.seed();
    let metrics_port = reserved_port();
    let metrics = format!("127.0.0.1:{metrics_port}");
    let start = |interval: &str| {
        serve_with(
            &fixture,
            &[
                "--recut-tail-ratio",
                "0.5",
                "--recut-min-interval",
                interval,
                "--metrics-bind-address",
                &metrics,
            ],
        )
    };
    let serving = start("0");
    let port = serving.port;
    let builds = |serving: &Serving| {
        serving.logged(&["tenant build started", &format!("tenant={WARMED_TENANT} ")])
    };
    let warm = |serving: &Serving| {
        let deadline = Instant::now() + PREPARATION_TIMEOUT;
        loop {
            let report = tenant_state(&fixture, serving.port, WARMED_TENANT);
            if report["state"] == "warm" {
                return report;
            }
            assert!(Instant::now() < deadline, "the tenant never got warm");
            std::thread::sleep(Duration::from_millis(200));
        }
    };
    let settled = || std::thread::sleep(Duration::from_secs(3));

    let warmed = tenant_order(port, &fixture.order(TenantAction::Warm, WARMED_TENANT));
    assert_eq!(warmed.status, 200, "{}", warmed.text());
    let size = warm(&serving)["sizeBytes"].as_u64().unwrap();
    settled();
    let threshold = gauge(metrics_port, "artifact_recut_threshold_bytes");
    assert_eq!(threshold, size.div_ceil(2));
    assert_eq!(gauge(metrics_port, "canonical_log_tail_bytes"), 0);

    // A write well under the threshold is counted and refreshes nothing.
    fixture.retitle(WARMED_TENANT, 1, "tenant-4-only small", 1);
    settled();
    let tail = gauge(metrics_port, "canonical_log_tail_bytes");
    assert!(
        tail > 0 && tail < threshold,
        "tail {tail}, threshold {threshold}"
    );
    assert!(gauge(metrics_port, "canonical_log_tail_entries") >= 1);
    assert_eq!(builds(&serving), 1);

    // Writes past it refresh the tenant once, and its tail starts again.
    let title = format!("tenant-4-only {}", "y".repeat(200));
    let writes = usize::try_from(threshold / 200).unwrap() + 1;
    fixture.retitle(WARMED_TENANT, 1, &title, writes);
    let deadline = Instant::now() + PREPARATION_TIMEOUT;
    while builds(&serving) < 2 {
        assert!(Instant::now() < deadline, "the tenant was not cut again");
        std::thread::sleep(Duration::from_millis(200));
    }
    warm(&serving);
    settled();
    assert_eq!(builds(&serving), 2);
    assert!(gauge(metrics_port, "canonical_log_tail_bytes") < threshold);
    serving.shutdown();

    // Within the interval of its cut, a tenant past the ratio waits.
    let serving = start("3600");
    warm(&serving);
    fixture.retitle(WARMED_TENANT, 1, &title, writes * 2);
    settled();
    assert!(gauge(metrics_port, "canonical_log_tail_bytes") >= threshold);
    assert_eq!(builds(&serving), 0, "the restored cut was not replaced");

    serving.shutdown();
}

/// A renewal of `held`, a plan's JSON, presenting its proof and its tables at
/// `cursor` under `grant`.
fn renewal_response(
    fixture: &Fixture,
    port: u16,
    grant: &str,
    held: &Value,
    cursor: &str,
) -> HttpResponse {
    let document = serde_json::json!({
        "protocolVersion": 1,
        "requiredTables": fixture.relations(),
        "residentStateProof": held["nextResidentStateProof"],
        "residentTables": held["requiredTables"],
        "residentCursor": cursor,
        "cachedArtifactHints": [],
        "acceptedEncodings": ["zstd", "identity"],
        "memoryBudgetBytes": 1_073_741_824_u64,
        "clientHeapReserveBytes": 67_108_864_u64,
        "clientInstanceId": "tenants-live",
        "deviceId": "tenants-live-device",
    });
    http(
        port,
        "POST",
        "/v1/bootstrap",
        &[
            ("authorization", format!("Bearer {grant}")),
            ("content-type", "application/json".to_owned()),
            ("accept", "application/json".to_owned()),
            ("accept-encoding", "identity".to_owned()),
            ("x-calque-artifact-profile", ARTIFACT_PROFILE.to_owned()),
        ],
        Some(serde_json::to_vec(&document).unwrap().as_slice()),
    )
}

/// A page renews its tenant's plan with the proof of the plan it holds. The
/// renewal installs nothing, opens nothing and builds nothing, the renewed
/// plan carries the tenant's changes on from the page's cursor, and another
/// tenant's grant cannot renew the page's rows.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_page_renews_its_tenant_s_plan_without_opening_or_building_it() {
    let _exclusive = exclusive();
    let fixture = Fixture::new("renewal");
    fixture.seed();
    let serving = serve(&fixture);
    let port = serving.port;
    let grant = fixture.tenant_grant(SMALL_TENANT, 1);
    bootstrap(&fixture, port, &grant);
    let response = bootstrap_response(&fixture, port, &grant);
    assert_eq!(response.status, 200, "{}", response.text());
    let held = response.json();
    let plan = Plan::parse(&held);
    let (_, cursor) = drain(port, &plan, &plan.activation_cursor);
    let tenant = format!("tenant={SMALL_TENANT} ");
    let opened = serving.logged(&["tenant opened", &tenant]);
    let built = serving.logged(&["tenant build started", &tenant]);

    let renewal = renewal_response(
        &fixture,
        port,
        &fixture.tenant_grant(SMALL_TENANT, 1),
        &held,
        &cursor,
    );
    assert_eq!(renewal.status, 200, "{}", renewal.text());
    let renewed = renewal.json();
    assert_eq!(renewed["artifacts"], serde_json::json!([]), "{renewed}");
    assert_eq!(renewed["activationCursor"], cursor.as_str(), "{renewed}");
    assert_eq!(serving.logged(&["tenant opened", &tenant]), opened);
    assert_eq!(serving.logged(&["tenant build started", &tenant]), built);
    assert!(
        tenant_state(&fixture, port, SMALL_TENANT)["lastOpenedUnixSeconds"].is_u64(),
        "a renewal keeps its tenant in use"
    );

    let renewed = Plan {
        plan_id: renewed["planId"].as_str().unwrap().to_owned(),
        scope_token: renewed["authorization"]["scopeToken"]
            .as_str()
            .unwrap()
            .as_bytes()
            .to_vec(),
        activation_cursor: cursor.clone(),
        ..plan
    };
    fixture.execute(&format!(
        "INSERT INTO {tasks} VALUES (1, 200, 1, 'tenant-1-only after renewal', false);",
        tasks = fixture.table("tasks"),
    ));
    wait_for(port, &renewed, &cursor, "tenant-1-only after renewal");

    let foreign = renewal_response(
        &fixture,
        port,
        &fixture.tenant_grant(OTHER_TENANT, 1),
        &held,
        &cursor,
    );
    assert_eq!(foreign.status, 409, "{}", foreign.text());
    assert!(
        foreign.text().contains("RESNAPSHOT_REQUIRED"),
        "{}",
        foreign.text()
    );

    serving.shutdown();
}
