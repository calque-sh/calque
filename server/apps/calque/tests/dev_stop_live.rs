//! `calque dev` stops gracefully when nothing is left to stop it: when the
//! reader of its stderr goes away, as it does when the launcher that started
//! it dies, and on SIGHUP. Either way it releases its source lease, so the
//! next start takes the lease at once instead of waiting it out. A `dev`
//! whose PostgreSQL stops answering still stops on SIGTERM. A running `dev`
//! also answers a bootstrap that presents any bearer but its own with 401,
//! serves the scrape only on the metrics port it is given, and under
//! `--tenant-column` serves its bearer one tenant's rows. A state directory
//! deleted and made anew at the same path is refused with the `calque destroy`
//! that removes the old one's enrollment, and starts once it has run. With
//! a manifest, `dev` publishes and serves only the columns it names.
//!
//! These tests are `#[ignore]`d and run through
//! `scripts/live-postgres-suite.sh`; without `TEST_DATABASE_URL` they fail
//! rather than silently pass.

use std::{
    collections::VecDeque,
    io::{BufRead, BufReader, Read as _, Write as _},
    net::{Shutdown, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, ChildStderr, Command, ExitStatus, Output, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use calque_engine::{LocalNames, StateStore};
use postgres::{Client, NoTls};
use prost::Message as _;
use sync_protocol::change;

const DATABASE_ENV: &str = "CALQUE_LIVE_DEV_STOP_DATABASE_URL";
const READY_TIMEOUT: Duration = Duration::from_secs(300);
/// A stop that took longer than one source lease TTL (10 s) would release
/// the lease no sooner than letting it expire does.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// How long `dev` gives a stop before it exits without finishing it.
const STOP_BOUND: Duration = Duration::from_secs(10);

/// One `calque dev` at a time from this binary: each drives a fenced canonical
/// writer and a replication slot against the one shared PostgreSQL.
static ONE_DEV_AT_A_TIME: Mutex<()> = Mutex::new(());

fn exclusive() -> std::sync::MutexGuard<'static, ()> {
    ONE_DEV_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn database_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL is required; run through scripts/live-postgres-suite.sh")
}

fn reserved_port() -> u16 {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reservation.local_addr().unwrap().port();
    drop(reservation);
    port
}

/// A disposable table for `dev` to serve, and the state directory it serves
/// it from. Dropping it removes what `dev` created in PostgreSQL.
struct Fixture {
    table: String,
    directory: tempfile::TempDir,
}

impl Fixture {
    fn create() -> Self {
        let table = format!("dev_stop_{}", uuid::Uuid::new_v4().simple());
        let mut client = Client::connect(&database_url(), NoTls).unwrap();
        client
            .batch_execute(&format!(
                "CREATE TABLE public.{table} (id uuid PRIMARY KEY, title text NOT NULL);
                 INSERT INTO public.{table}
                 SELECT md5('dev-stop:' || n)::uuid, 'row ' || n FROM generate_series(1, 3) n;"
            ))
            .unwrap();
        Self {
            table,
            directory: tempfile::tempdir().unwrap(),
        }
    }

    /// Tenant 1's and tenant 2's rows in a table keyed by `tenant_id` first,
    /// and a table every tenant shares, `<table>_shared`.
    fn partitioned() -> Self {
        Self::partitioned_with("PRIMARY KEY (tenant_id, id)")
    }

    /// [`Fixture::partitioned`] with the tenant table's `key` constraint.
    fn partitioned_with(key: &str) -> Self {
        let table = format!("dev_tenants_{}", uuid::Uuid::new_v4().simple());
        let mut client = Client::connect(&database_url(), NoTls).unwrap();
        client
            .batch_execute(&format!(
                "CREATE TABLE public.{table} (
                     tenant_id int8, id int8, title text NOT NULL, {key});
                 INSERT INTO public.{table} VALUES (1, 1, 'tenant-1-only'), (2, 1, 'tenant-2-only');
                 CREATE TABLE public.{table}_shared (id int8 PRIMARY KEY, name text NOT NULL);
                 INSERT INTO public.{table}_shared VALUES (1, 'shared-row');"
            ))
            .unwrap();
        Self {
            table,
            directory: tempfile::tempdir().unwrap(),
        }
    }

    fn state(&self) -> PathBuf {
        self.directory.path().join("state")
    }

    /// Writes a manifest serving the fixture's table with `columns`, and
    /// returns its path.
    fn manifest(&self, columns: &[&str]) -> PathBuf {
        let manifest = serde_json::json!({
            "application": { "id": "app", "version": "0.1.0" },
            "protocol": { "manifest": 1, "artifact": 1, "changeStream": 1, "mutation": 1 },
            "sources": [{
                "id": "primary",
                "databaseUrlEnv": DATABASE_ENV,
                "publication": "calque_app",
                "slot": "calque_app_slot",
            }],
            "scopes": [{ "id": "all", "source": "primary", "kind": "source-wide", "dataVersion": 1 }],
            "collections": [{
                "id": self.table,
                "source": "primary",
                "kind": "table",
                "relation": { "schema": "public", "table": self.table },
                "columns": columns
                    .iter()
                    .map(|name| serde_json::json!({ "name": name, "postgresType": "text", "nullable": false }))
                    .collect::<Vec<_>>(),
                "primaryKey": ["id"],
                "scope": "all",
                "adapter": "direct-columnar",
                "encoding": "calque-columnar",
            }],
            "commands": [{
                "id": format!("edit-{}", self.table),
                "kind": "crud",
                "collection": self.table,
                "operations": ["insert", "update", "delete"],
                "writableColumns": columns.iter().filter(|name| **name != "id").collect::<Vec<_>>(),
            }],
        });
        let path = self.directory.path().join("calque.config.json");
        std::fs::write(&path, manifest.to_string()).unwrap();
        path
    }

    fn bearer(&self) -> String {
        let secrets: serde_json::Value =
            serde_json::from_slice(&std::fs::read(self.state().join("secrets.json")).unwrap())
                .unwrap();
        secrets["bearerToken"].as_str().unwrap().to_owned()
    }

    fn names(&self) -> LocalNames {
        StateStore::open_existing(self.state())
            .unwrap()
            .read_state()
            .unwrap()
            .names
    }

    /// The source lease row: phase, owner and expiry.
    fn lease(&self) -> (String, Option<String>, Option<SystemTime>) {
        let mut client = Client::connect(&database_url(), NoTls).unwrap();
        let row = client
            .query_one(
                "SELECT lease_phase, owner_id, expires_at
                   FROM calque_control.source_fence_lease WHERE source_id = $1",
                &[&self.names().source_id.as_str()],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let Ok(mut client) = Client::connect(&database_url(), NoTls) else {
            return;
        };
        if let Ok(store) = StateStore::open_existing(self.state()) {
            if let Ok(state) = store.read_state() {
                let names = state.names;
                let _ = client.batch_execute(&format!(
                    "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots
                         WHERE slot_name = '{slot}' AND active_pid IS NOT NULL;
                     SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                         WHERE slot_name = '{slot}';
                     DELETE FROM calque_control.source_fence_lease WHERE source_id = '{source}';
                     DELETE FROM calque_control.source_slot_enrollment WHERE source_id = '{source}';
                     DROP PUBLICATION IF EXISTS {publication};",
                    slot = names.slot_name,
                    source = names.source_id.as_str(),
                    publication = names.publication_name,
                ));
            }
        }
        let _ = client.batch_execute(&format!(
            "DROP TABLE IF EXISTS public.{table}, public.{table}_shared",
            table = self.table
        ));
    }
}

/// A `calque dev` child, killed when the guard drops if it has not exited.
struct Dev {
    child: Child,
    port: u16,
    /// What `dev` printed up to and including its readiness line.
    lines: Vec<String>,
    /// What `dev` printed after its readiness line.
    printed: Arc<Mutex<Vec<String>>>,
    /// Set to make the stderr reader close its end of the pipe.
    stderr_closing: Arc<AtomicBool>,
    stderr_reader: Option<JoinHandle<()>>,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
}

impl Dev {
    /// Starts `dev` on the fixture's table and returns once it reports
    /// readiness and answers `/readyz` with 204, so its stop signals are
    /// being listened for.
    fn start(fixture: &Fixture) -> Self {
        Self::start_with(fixture, &[])
    }

    /// [`Dev::start`], with `extra` arguments after the ones every test
    /// passes.
    fn start_with(fixture: &Fixture, extra: &[&str]) -> Self {
        Self::launch(fixture, extra, &database_url())
    }

    /// [`Dev::start`], connecting to PostgreSQL through `proxy`.
    fn start_through(fixture: &Fixture, proxy: &Proxy) -> Self {
        Self::launch(fixture, &[], &proxy.url)
    }

    fn launch(fixture: &Fixture, extra: &[&str], database_url: &str) -> Self {
        let port = reserved_port();
        let mut child = dev_command(fixture, port, database_url)
            .args(extra)
            // The stop on a closed stderr needs a log line to meet it, and
            // the replication client's idle loop writes one every 500 ms at
            // info.
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stderr_closing = Arc::new(AtomicBool::new(false));
        let stderr_tail = Arc::new(Mutex::new(VecDeque::new()));
        let stderr_reader = read_stderr(
            child.stderr.take().unwrap(),
            Arc::clone(&stderr_closing),
            Arc::clone(&stderr_tail),
        );
        let mut dev = Self {
            child,
            port,
            lines: Vec::new(),
            printed: Arc::default(),
            stderr_closing,
            stderr_reader: Some(stderr_reader),
            stderr_tail,
        };

        let started = Instant::now();
        let mut stdout = BufReader::new(dev.child.stdout.take().unwrap());
        let mut lines = Vec::new();
        loop {
            let mut line = String::new();
            if stdout.read_line(&mut line).unwrap() == 0 {
                panic!(
                    "dev exited before readiness: {:?}\nstdout: {lines:#?}\nstderr: {:#?}",
                    dev.child.wait().unwrap(),
                    dev.stderr()
                );
            }
            let ready = line.starts_with("Calque dev is ready at");
            lines.push(line.trim_end().to_owned());
            if ready {
                break;
            }
            assert!(
                started.elapsed() < READY_TIMEOUT,
                "dev did not report readiness within {READY_TIMEOUT:?}: {lines:#?}"
            );
        }
        dev.lines = lines;
        let printed = Arc::clone(&dev.printed);
        thread::spawn(move || {
            for line in stdout.lines() {
                let Ok(line) = line else { break };
                printed.lock().unwrap().push(line);
            }
        });
        while readyz(port) != Some(204) {
            assert!(
                started.elapsed() < READY_TIMEOUT,
                "dev did not answer /readyz with 204 within {READY_TIMEOUT:?}: {:#?}",
                dev.stderr()
            );
            thread::sleep(Duration::from_millis(100));
        }
        dev
    }

    /// Closes the reading end of `dev`'s stderr, once the reader has taken
    /// the line in flight.
    fn close_stderr(&mut self) {
        self.stderr_closing.store(true, Ordering::SeqCst);
        self.stderr_reader.take().unwrap().join().unwrap();
    }

    fn signal(&self, signal: &str) {
        let status = Command::new("kill")
            .args([signal, &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success(), "kill {signal} failed");
    }

    /// The exit status, and how long it took, if `dev` exits within
    /// `bound`.
    fn exit_within(&mut self, bound: Duration) -> (ExitStatus, Duration) {
        let started = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return (status, started.elapsed());
            }
            assert!(
                started.elapsed() < bound,
                "dev did not exit within {bound:?}; /readyz {:?}; stderr: {:#?}",
                readyz(self.port),
                self.stderr()
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Waits up to `bound` for `dev` to print a line starting with `line`
    /// after its readiness line.
    fn prints_within(&self, line: &str, bound: Duration) {
        let started = Instant::now();
        while !self
            .printed
            .lock()
            .unwrap()
            .iter()
            .any(|printed| printed.starts_with(line))
        {
            assert!(
                started.elapsed() < bound,
                "dev did not print {line:?} within {bound:?}: {:#?}\nstderr: {:#?}",
                self.printed.lock().unwrap(),
                self.stderr()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn stderr(&self) -> Vec<String> {
        self.stderr_tail.lock().unwrap().iter().cloned().collect()
    }

    /// Waits for a stderr line containing `text`, which the reader thread
    /// may still be taking in after `dev` has exited.
    fn says(&self, text: &str) -> bool {
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(5) {
            if self.stderr().iter().any(|line| line.contains(text)) {
                return true;
            }
            thread::sleep(Duration::from_millis(20));
        }
        false
    }
}

/// `calque dev` on the fixture's table and state directory.
fn dev_command(fixture: &Fixture, port: u16, database_url: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_calque"));
    command
        .args([
            "dev",
            "--table",
            &format!("public.{}", fixture.table),
            "--acknowledge-disposable-source",
            "--state-dir",
            fixture.state().to_str().unwrap(),
            "--port",
            &port.to_string(),
            "--database-url-env",
            DATABASE_ENV,
        ])
        .env(DATABASE_ENV, database_url);
    command
}

/// Runs `command` to its exit, failing the test if it runs past `bound`.
fn output_within(mut command: Command, bound: Duration) -> Output {
    let child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(child.wait_with_output());
    });
    match finished.recv_timeout(bound) {
        Ok(output) => output.unwrap(),
        Err(_) => {
            let _ = Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status();
            panic!("the command did not exit within {bound:?}");
        }
    }
}

impl Drop for Dev {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// A loopback TCP proxy in front of the suite's PostgreSQL, which a test can
/// make stop answering. Dropping it closes every connection it holds.
struct Proxy {
    /// The suite's connection string, through the proxy.
    url: String,
    shared: Arc<ProxyShared>,
}

#[derive(Default)]
struct ProxyShared {
    /// Set once the proxy stops answering. No byte crosses it from then on,
    /// and a connection it accepts is held open and never answered.
    silent: AtomicBool,
    /// Both ends of each connection the proxy forwarded.
    forwarded: Mutex<Vec<(TcpStream, TcpStream)>>,
    /// The connections accepted once the proxy was silent.
    unanswered: Mutex<Vec<TcpStream>>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (url, upstream) = through_port(&database_url(), listener.local_addr().unwrap().port());
        let shared = Arc::new(ProxyShared::default());
        let accepting = Arc::clone(&shared);
        thread::spawn(move || {
            for client in listener.incoming().flatten() {
                if accepting.silent.load(Ordering::SeqCst) {
                    accepting.unanswered.lock().unwrap().push(client);
                    continue;
                }
                let Ok(server) = TcpStream::connect(&upstream) else {
                    continue;
                };
                forward(&client, &server, &accepting);
                forward(&server, &client, &accepting);
                accepting.forwarded.lock().unwrap().push((client, server));
            }
        });
        Self { url, shared }
    }

    /// Stops answering and leaves every connection open, as a PostgreSQL
    /// that froze would: what is sent on one never arrives, and nothing comes
    /// back.
    fn freeze(&self) {
        self.shared.silent.store(true, Ordering::SeqCst);
    }

    /// Closes every connection, then accepts new ones and never answers
    /// them, as Docker's port proxy does while its container is unreachable.
    fn drop_connections(&self) {
        self.freeze();
        for (client, server) in self.shared.forwarded.lock().unwrap().iter() {
            let _ = client.shutdown(Shutdown::Both);
            let _ = server.shutdown(Shutdown::Both);
        }
    }

    fn unanswered(&self) -> usize {
        self.shared.unanswered.lock().unwrap().len()
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.drop_connections();
        for stream in self.shared.unanswered.lock().unwrap().iter() {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

/// Copies what arrives on `from` to `to` until either closes, and drops it
/// once the proxy is silent.
fn forward(from: &TcpStream, to: &TcpStream, shared: &Arc<ProxyShared>) {
    let mut from = from.try_clone().unwrap();
    let mut to = to.try_clone().unwrap();
    let shared = Arc::clone(shared);
    thread::spawn(move || {
        let mut buffer = [0; 16 * 1024];
        while let Ok(read @ 1..) = from.read(&mut buffer) {
            if !shared.silent.load(Ordering::SeqCst) && to.write_all(&buffer[..read]).is_err() {
                break;
            }
        }
        if !shared.silent.load(Ordering::SeqCst) {
            let _ = to.shutdown(Shutdown::Write);
        }
    });
}

/// `url` with its host and port replaced by the loopback `port`, and the
/// host and port it replaced.
fn through_port(url: &str, port: u16) -> (String, String) {
    let (scheme, rest) = url.split_once("://").unwrap();
    let end = rest.find(['/', '?']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at(end);
    let (user, address) = match authority.rsplit_once('@') {
        Some((user, address)) => (format!("{user}@"), address),
        None => (String::new(), authority),
    };
    let upstream = if address.contains(':') {
        address.to_owned()
    } else {
        format!("{address}:5432")
    };
    (format!("{scheme}://{user}127.0.0.1:{port}{path}"), upstream)
}

/// Reads `stderr` a line at a time, keeping the last 200, until it ends or
/// `close` is set; then it drops the pipe's reading end.
fn read_stderr(
    stderr: ChildStderr,
    close: Arc<AtomicBool>,
    tail: Arc<Mutex<VecDeque<String>>>,
) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut stderr = BufReader::new(stderr);
        let mut line = String::new();
        while !close.load(Ordering::SeqCst) {
            line.clear();
            if !matches!(stderr.read_line(&mut line), Ok(read) if read > 0) {
                break;
            }
            let mut tail = tail.lock().unwrap();
            if tail.len() == 200 {
                tail.pop_front();
            }
            tail.push_back(line.trim_end().to_owned());
        }
    })
}

/// The status `/readyz` answers with, or `None` when nothing answers.
fn readyz(port: u16) -> Option<u16> {
    get(port, "/readyz", &format!("127.0.0.1:{port}")).map(|(status, _)| status)
}

/// The status and body a `GET` of `path` sent as `Host: host` answers with,
/// or `None` when nothing answers.
fn get(port: u16, path: &str, host: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nhost: {host}\r\nconnection: close\r\n\r\n"
    )
    .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.split_whitespace().nth(1)?.parse().ok()?;
    let body = response.split_once("\r\n\r\n")?.1.to_owned();
    Some((status, body))
}

/// A launcher that dies leaves `dev` writing its log to a pipe nobody reads.
/// The first line that meets the closed pipe stops it as Ctrl-C does: it
/// exits 0 and leaves the lease row unowned.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_stops_and_releases_its_lease_when_nothing_reads_its_stderr() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let mut dev = Dev::start(&fixture);
    let held = fixture.lease();
    assert_eq!(held.0, "active", "{held:?}");

    dev.close_stderr();
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");
    assert_eq!(fixture.lease(), ("unowned".to_owned(), None, None));
}

/// The names a state directory gives the source derive from its path, so one
/// made anew where a deleted one was meets the enrollment that one left in
/// PostgreSQL. `dev` names the `calque destroy` that removes it, and starts
/// once it has run.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_names_the_destroy_that_clears_a_deleted_state_directorys_enrollment() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let mut dev = Dev::start(&fixture);
    let names = fixture.names();
    dev.signal("-INT");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");
    std::fs::remove_dir_all(fixture.state()).unwrap();

    let refused = output_within(
        dev_command(&fixture, reserved_port(), &database_url()),
        Duration::from_secs(60),
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "{stderr}");
    let state_dir = fixture.state().to_str().unwrap().to_owned();
    assert!(
        stderr.contains(&format!(
            "calque: this source was enrolled by another state directory at the same path. Run calque destroy --state-dir {state_dir} --database-url-env {DATABASE_ENV} --yes, then rerun dev"
        )),
        "{stderr}"
    );

    let mut destroy = Command::new(env!("CARGO_BIN_EXE_calque"));
    destroy
        .args([
            "destroy",
            "--state-dir",
            &state_dir,
            "--database-url-env",
            DATABASE_ENV,
            "--yes",
        ])
        .env(DATABASE_ENV, database_url());
    let destroyed = output_within(destroy, Duration::from_secs(60));
    assert!(
        destroyed.status.success(),
        "{}",
        String::from_utf8_lossy(&destroyed.stderr)
    );

    let _dev = Dev::start(&fixture);
    assert_eq!(fixture.names(), names);
}

/// SIGHUP, which closing a terminal sends, stops `dev` as Ctrl-C does.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_stops_and_releases_its_lease_on_sighup() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let mut dev = Dev::start(&fixture);
    let held = fixture.lease();
    assert_eq!(held.0, "active", "{held:?}");

    dev.signal("-HUP");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");
    assert_eq!(fixture.lease(), ("unowned".to_owned(), None, None));
    assert!(
        dev.says("stopping: received SIGHUP, so the terminal that started calque dev closed"),
        "{:#?}",
        dev.stderr()
    );
    assert!(dev.says("stopped"), "{:#?}", dev.stderr());
}

/// A PostgreSQL that closes every connection and then accepts new ones
/// without answering leaves change capture reconnecting. Each attempt gives up
/// once its connect timeout runs out, so SIGTERM still stops `dev` cleanly.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_stops_on_sigterm_while_its_postgres_accepts_connections_and_never_answers() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let proxy = Proxy::start();
    let mut dev = Dev::start_through(&fixture, &proxy);

    proxy.drop_connections();
    let dropped = Instant::now();
    while proxy.unanswered() == 0 {
        assert!(
            dropped.elapsed() < READY_TIMEOUT,
            "dev did not reconnect within {READY_TIMEOUT:?}: {:#?}",
            dev.stderr()
        );
        thread::sleep(Duration::from_millis(20));
    }
    // Past the first reconnect's backoff, so change capture is in a connect
    // when the signal arrives.
    thread::sleep(Duration::from_secs(1));
    dev.signal("-TERM");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(
        status.success(),
        "{status} after {took:?}: {:#?}",
        dev.stderr()
    );
    assert!(
        dev.says("stopping: received SIGTERM"),
        "{:#?}",
        dev.stderr()
    );
    assert!(dev.says("stopped"), "{:#?}", dev.stderr());
}

/// A PostgreSQL that freezes with every connection open leaves the source's
/// requests unanswered. Each fails once its reply bound runs out, so `dev`
/// finishes its stop before `STOP_BOUND`, exits 1 and says the cleanup
/// failed; the watchdog behind `STOP_BOUND` never fires.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_stops_before_its_stop_bound_when_its_postgres_freezes() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let proxy = Proxy::start();
    let mut dev = Dev::start_through(&fixture, &proxy);

    proxy.freeze();
    // Longer than a lease renewal's 3.3 s interval, so one is waiting on the
    // frozen control connection.
    thread::sleep(Duration::from_secs(5));
    dev.signal("-TERM");
    let (status, took) = dev.exit_within(STOP_BOUND + Duration::from_secs(10));
    assert_eq!(status.code(), Some(1), "{status} after {took:?}");
    assert!(took < STOP_BOUND, "{took:?}: {:#?}", dev.stderr());
    let exited = Instant::now();
    while dev.stderr().last().map(String::as_str)
        != Some("calque: persistent CDC session cleanup failed")
    {
        assert!(
            exited.elapsed() < Duration::from_secs(2),
            "{:#?}",
            dev.stderr()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Without `--metrics-port` nothing serves the scrape, and `dev` says so;
/// with it, the scrape is served on that loopback port, to that port's Host
/// alone. The HTTP listener answers `/metrics` as a path it does not route
/// either way.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_serves_the_scrape_on_its_metrics_port_alone() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let mut dev = Dev::start(&fixture);
    let http_host = format!("127.0.0.1:{}", dev.port);
    assert!(
        dev.lines
            .iter()
            .any(|line| line == "Metrics: off; pass --metrics-port to serve them"),
        "{:#?}",
        dev.lines
    );
    assert_eq!(
        get(dev.port, "/metrics", &http_host).map(|(status, _)| status),
        Some(404)
    );
    dev.signal("-TERM");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");

    let metrics_port = reserved_port();
    let metrics_host = format!("127.0.0.1:{metrics_port}");
    let mut dev = Dev::start_with(&fixture, &["--metrics-port", &metrics_port.to_string()]);
    let http_host = format!("127.0.0.1:{}", dev.port);
    let announced = format!("Metrics: http://{metrics_host}/metrics");
    assert!(dev.lines.contains(&announced), "{:#?}", dev.lines);
    let (status, body) = get(metrics_port, "/metrics", &metrics_host).unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(body.ends_with("# EOF\n"), "{body}");
    assert_eq!(
        get(metrics_port, "/metrics", &http_host).map(|(status, _)| status),
        Some(421)
    );
    assert_eq!(
        get(dev.port, "/metrics", &http_host).map(|(status, _)| status),
        Some(404)
    );
    dev.signal("-TERM");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");
}

/// The status a `dev` bootstrap for `relation` answers when it presents
/// `bearer`, and the whole response.
fn bootstrap_status(port: u16, bearer: &str, relation: &str) -> (u16, String) {
    let body = serde_json::json!({
        "protocolVersion": 1,
        "requiredTables": [relation],
        "acceptedEncodings": ["zstd", "identity"],
        "memoryBudgetBytes": 1_073_741_824_u64,
        "clientHeapReserveBytes": 67_108_864_u64,
        "clientInstanceId": "dev-bearer-live",
        "deviceId": "dev-bearer-live-device",
    })
    .to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    write!(
        stream,
        "POST /v1/bootstrap HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n\
         authorization: Bearer {bearer}\r\ncontent-type: application/json\r\n\
         accept-encoding: zstd, identity\r\n\
         x-calque-artifact-profile: chromium-native-artifact-v1\r\n\
         content-length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or_else(|| panic!("no status line in {response:?}"));
    (status, response)
}

/// What a `GET` of `path` answers with: its status and its body's bytes, in
/// identity encoding.
fn get_bytes(port: u16, path: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n\
         accept-encoding: identity\r\n\r\n"
    )
    .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a response head");
    let head = String::from_utf8_lossy(&response[..split]).to_ascii_lowercase();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    assert!(!head.contains("transfer-encoding: chunked"), "{head}");
    (status, response[split + 4..].to_vec())
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// The artifact `dev` serves its bearer for `relations`, in identity
/// encoding, and the plan that names it.
fn served_artifact(port: u16, bearer: &str, relations: &[String]) -> (serde_json::Value, Vec<u8>) {
    let body = serde_json::json!({
        "protocolVersion": 1,
        "requiredTables": relations,
        "acceptedEncodings": ["zstd", "identity"],
        "memoryBudgetBytes": 1_073_741_824_u64,
        "clientHeapReserveBytes": 67_108_864_u64,
        "clientInstanceId": "dev-artifact-live",
        "deviceId": "dev-artifact-live-device",
    })
    .to_string();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    write!(
        stream,
        "POST /v1/bootstrap HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n\
         authorization: Bearer {bearer}\r\ncontent-type: application/json\r\n\
         accept-encoding: identity\r\n\
         x-calque-artifact-profile: chromium-native-artifact-v1\r\n\
         content-length: {length}\r\n\r\n{body}",
        length = body.len()
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let (head, plan) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{response}");
    let plan: serde_json::Value = serde_json::from_str(plan).unwrap();
    let url = plan["artifacts"][0]["selectedRepresentation"]["downloadUrl"]
        .as_str()
        .unwrap();
    let path = &url[url.find("/v1/").unwrap()..];
    let (status, artifact) = get_bytes(port, path);
    assert_eq!(status, 200);
    assert_eq!(&artifact[..8], b"CALQART1");
    (plan, artifact)
}

/// A move to the next schema generation ends the streams the retired one
/// held open, rather than leaving each page to wait out its stream before it
/// learns to bootstrap again. PostgreSQL freezes first, so the next
/// generation cannot start and nothing it writes can end the stream instead.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn a_schema_generation_move_ends_the_open_streams() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let relation = format!("public.{}", fixture.table);
    Client::connect(&database_url(), NoTls)
        .unwrap()
        .batch_execute(&format!(
            "ALTER TABLE {relation} ADD COLUMN note text NOT NULL DEFAULT ''"
        ))
        .unwrap();
    let config = fixture.manifest(&["id", "title"]);
    let proxy = Proxy::start();
    let dev = Dev::launch(
        &fixture,
        &["--config", config.to_str().unwrap()],
        &proxy.url,
    );
    let (plan, _) = served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    let ended = open_change_stream(dev.port, &plan, Duration::from_secs(120));
    thread::sleep(Duration::from_secs(2));
    assert!(
        ended.try_recv().is_err(),
        "the stream ended before the move"
    );

    proxy.freeze();
    fixture.manifest(&["id", "title", "note"]);
    dev.prints_within(
        "Configuration changed: moving to the next schema generation",
        Duration::from_secs(10),
    );
    let moving = Instant::now();
    let response = ended
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|_| {
            panic!(
                "the stream was still open {:?} into the move: {:#?}",
                moving.elapsed(),
                dev.stderr()
            )
        });
    assert!(
        response.starts_with(b"HTTP/1.1 200"),
        "{}",
        String::from_utf8_lossy(&response)
    );
}

/// A SIGTERM that arrives while the source moves to its next schema
/// generation, with PostgreSQL frozen, is acted on at once rather than once
/// the move's stop and start give up on PostgreSQL. The retired generation's
/// stop cannot release its lease, so `dev` exits 1 before `STOP_BOUND` and
/// says the cleanup failed, as it does for any stop that cannot release it.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_stops_within_its_stop_bound_while_it_moves_to_its_next_schema_generation() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let relation = format!("public.{}", fixture.table);
    Client::connect(&database_url(), NoTls)
        .unwrap()
        .batch_execute(&format!(
            "ALTER TABLE {relation} ADD COLUMN note text NOT NULL DEFAULT ''"
        ))
        .unwrap();
    let config = fixture.manifest(&["id", "title"]);
    let proxy = Proxy::start();
    let mut dev = Dev::launch(
        &fixture,
        &["--config", config.to_str().unwrap()],
        &proxy.url,
    );

    proxy.freeze();
    fixture.manifest(&["id", "title", "note"]);
    dev.prints_within(
        "Configuration changed: moving to the next schema generation",
        Duration::from_secs(10),
    );
    dev.signal("-TERM");
    let (status, took) = dev.exit_within(STOP_BOUND + Duration::from_secs(20));
    assert_eq!(
        status.code(),
        Some(1),
        "{status} after {took:?}: {:#?}",
        dev.stderr()
    );
    assert!(took < STOP_BOUND, "{took:?}: {:#?}", dev.stderr());
    let exited = Instant::now();
    while dev.stderr().last().map(String::as_str)
        != Some("calque: persistent CDC session cleanup failed")
    {
        assert!(
            exited.elapsed() < Duration::from_secs(2),
            "{:#?}",
            dev.stderr()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Opens a live change stream of `plan` from its activation cursor that may
/// stay open for `wait`, and reads its response to the end on a thread of its
/// own, which sends the whole response once it ends.
fn open_change_stream(
    port: u16,
    plan: &serde_json::Value,
    wait: Duration,
) -> mpsc::Receiver<Vec<u8>> {
    let text = |value: &serde_json::Value| value.as_str().unwrap().to_owned();
    let request = change::ChangeRequest {
        protocol_version: 1,
        from_cursor_exclusive: Some(change::Cursor {
            token: text(&plan["activationCursor"]).into_bytes(),
        }),
        through_cursor_inclusive: None,
        tables: vec![change::TableSubscription {
            table_id: text(&plan["artifacts"][0]["runtime"]["tables"][0]["tableId"]),
            shard_snapshot_cursor: None,
        }],
        authorization_scope_token: text(&plan["authorization"]["scopeToken"]).into_bytes(),
        max_batch_bytes: 4 * 1024 * 1024,
        max_transactions: 512,
        long_poll_timeout_ms: u32::try_from(wait.as_millis()).unwrap(),
        client_instance_id: "dev-artifact-live".to_owned(),
        device_id: "dev-artifact-live-device".to_owned(),
        pending_mutation_ids: Vec::new(),
        accept_transaction_fragmentation: true,
        accept_revocation_barrier: true,
        plan_id: text(&plan["planId"]),
        stream: true,
        accept_compacted_batches: false,
    }
    .encode_to_vec();
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(wait * 2)).unwrap();
    write!(
        stream,
        "POST /v1/changes HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n\
         content-type: application/vnd.calque.change.v1+protobuf\r\n\
         content-length: {}\r\n\r\n",
        request.len()
    )
    .unwrap();
    stream.write_all(&request).unwrap();
    let (sender, ended) = mpsc::channel();
    thread::spawn(move || {
        let mut response = Vec::new();
        let _ = stream.read_to_end(&mut response);
        let _ = sender.send(response);
    });
    ended
}

/// With a manifest, `dev` publishes each table with a column list naming
/// the collection's columns: a column the manifest leaves out is in neither
/// the publication, the plan nor the artifact. Saving a manifest that names
/// another column moves the source to its next schema generation, which
/// serves it without a restart, and a start with the narrower manifest moves
/// it again. A manifest that leaves out a `--tenant-column` that
/// is not in the key is refused rather than served to every tenant.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_serves_only_the_columns_its_manifest_names() {
    const SECRET: &str = "dev-unlisted-secret-8f2a";
    let _one = exclusive();
    let fixture = Fixture::create();
    let relation = format!("public.{}", fixture.table);
    Client::connect(&database_url(), NoTls)
        .unwrap()
        .batch_execute(&format!(
            "ALTER TABLE {relation} ADD COLUMN secret text NOT NULL DEFAULT '{SECRET}',
                 ADD COLUMN tenant_id int8 NOT NULL DEFAULT 1"
        ))
        .unwrap();
    let published = || -> Vec<String> {
        Client::connect(&database_url(), NoTls)
            .unwrap()
            .query_one(
                "SELECT attnames::text[] FROM pg_catalog.pg_publication_tables WHERE pubname = $1",
                &[&fixture.names().publication_name],
            )
            .unwrap()
            .get(0)
    };
    let config = fixture.manifest(&["id", "title"]);
    let config_argument = config.to_str().unwrap();
    let mut dev = Dev::start_with(&fixture, &["--config", config_argument]);
    assert!(
        dev.lines.iter().any(|line| *line
            == format!(
                "Columns: the ones {} names; dev serves its edits as they are saved",
                config.display()
            )),
        "{:#?}",
        dev.lines
    );
    assert_eq!(published(), ["id", "title"]);
    let (plan, artifact) =
        served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    assert!(
        !plan.to_string().contains("secret"),
        "the plan names an unlisted column: {plan}"
    );
    assert!(holds(&artifact, "row 1"));
    assert!(
        !holds(&artifact, SECRET),
        "the artifact holds an unlisted value"
    );

    fixture.manifest(&["id", "title", "secret"]);
    dev.prints_within(
        "Configuration changed: moving to the next schema generation",
        Duration::from_secs(10),
    );
    dev.prints_within("Schema generation 2: serving", Duration::from_secs(60));
    assert_eq!(published(), ["id", "title", "secret"]);
    let (plan, artifact) =
        served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    assert!(plan.to_string().contains(":g2"), "{plan}");
    assert!(plan.to_string().contains("secret"), "{plan}");
    assert!(holds(&artifact, SECRET));

    let saved = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, &saved[..saved.len() / 2]).unwrap();
    dev.prints_within(
        "Configuration not applied, still serving the last one: ",
        Duration::from_secs(10),
    );
    let (plan, _) = served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    assert!(plan.to_string().contains(":g2"), "{plan}");
    dev.signal("-INT");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");

    fixture.manifest(&["id", "title"]);
    let mut dev = Dev::start_with(&fixture, &["--config", config_argument]);
    dev.prints_within("Schema generation 3: serving", Duration::from_secs(10));
    assert_eq!(published(), ["id", "title"]);
    let (plan, artifact) =
        served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    assert!(plan.to_string().contains(":g3"), "{plan}");
    assert!(!plan.to_string().contains("secret"), "{plan}");
    assert!(!holds(&artifact, SECRET));
    dev.signal("-INT");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");

    let mut tenant = dev_command(&fixture, reserved_port(), &database_url());
    tenant.args([
        "--config",
        config_argument,
        "--tenant-column",
        "tenant_id",
        "--tenant",
        "1",
    ]);
    let refused = output_within(tenant, Duration::from_secs(60));
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains(&format!(
            "table {relation} has a tenant_id column, but the manifest leaves it out"
        )),
        "{stderr}"
    );
}

/// Under `--tenant-column` and `--tenant`, `dev` serves the scope
/// partitioned by that column: its bearer's artifact holds the tenant's rows
/// and the shared table's, and none of another tenant's.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_serves_its_bearer_one_tenant_of_a_partitioned_scope() {
    let _one = exclusive();
    let fixture = Fixture::partitioned();
    let shared = format!("public.{}_shared", fixture.table);
    let dev = Dev::start_with(
        &fixture,
        &[
            "--table",
            &shared,
            "--tenant-column",
            "tenant_id",
            "--tenant",
            "1",
        ],
    );
    assert!(
        dev.lines
            .iter()
            .any(|line| line == "Scope: partitioned by tenant_id; the bearer reads tenant 1"),
        "{:#?}",
        dev.lines
    );
    let (_, artifact) = served_artifact(
        dev.port,
        &fixture.bearer(),
        &[format!("public.{}", fixture.table), shared],
    );
    assert!(holds(&artifact, "tenant-1-only"));
    assert!(holds(&artifact, "shared-row"));
    assert!(!holds(&artifact, "tenant-2-only"));
}

/// A tenant table whose primary key leads with another column is refused
/// with the statements that key it by an index leading with the tenant
/// column, and once they have run, `dev` serves its bearer that tenant alone.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_prints_the_statements_that_key_a_tenant_table_and_serves_it_once_they_ran() {
    let _one = exclusive();
    let fixture = Fixture::partitioned_with("PRIMARY KEY (id, tenant_id)");
    let relation = format!("public.{}", fixture.table);
    let shared = format!("{relation}_shared");
    let tenant = [
        "--table",
        &shared,
        "--tenant-column",
        "tenant_id",
        "--tenant",
        "1",
    ];
    let mut refused = dev_command(&fixture, reserved_port(), &database_url());
    refused.args(tenant);
    let refused = output_within(refused, Duration::from_secs(60));
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    let index = format!("{}_by_tenant_id", fixture.table);
    let statements = format!(
        "CREATE UNIQUE INDEX CONCURRENTLY {index} ON {relation} (tenant_id, id); \
         ALTER TABLE {relation} REPLICA IDENTITY USING INDEX {index};"
    );
    assert!(
        stderr.contains(&format!(
            "table {relation} has a tenant_id column, but its key is id, tenant_id; \
             a tenant's table leads its key with the tenant column. \
             Key it by an index that does: {statements} Or rename"
        )),
        "{stderr}"
    );

    let mut client = Client::connect(&database_url(), NoTls).unwrap();
    for statement in statements
        .split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
    {
        client.batch_execute(statement).unwrap();
    }
    let dev = Dev::start_with(&fixture, &tenant);
    let (_, artifact) = served_artifact(dev.port, &fixture.bearer(), &[relation, shared]);
    assert!(holds(&artifact, "tenant-1-only"));
    assert!(holds(&artifact, "shared-row"));
    assert!(!holds(&artifact, "tenant-2-only"));
}

/// The shared bearer is the only credential `dev` accepts. One of the same
/// length and encoding with other bytes is refused over HTTP, and the bearer
/// from the state directory is accepted for the same request.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_refuses_a_bootstrap_with_another_bearer() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let dev = Dev::start(&fixture);
    let bearer = fixture.bearer();
    let relation = format!("public.{}", fixture.table);

    let other = "A".repeat(bearer.len());
    assert_ne!(other, bearer);
    let (status, refused) = bootstrap_status(dev.port, &other, &relation);
    assert_eq!(status, 401, "{refused}");
    let (status, planned) = bootstrap_status(dev.port, &bearer, &relation);
    assert_eq!(status, 200, "{planned}");
}

/// Renaming a served column leaves a live schema the configuration does not
/// bind: `dev` suspends the source, answering a bootstrap `503`
/// `SCHEMA_SUSPENDED` and `/readyz` `503`, and serves its next schema
/// generation once the column is renamed back, with no restart.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_suspends_a_source_whose_served_column_is_renamed_until_it_binds_again() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let relation = format!("public.{}", fixture.table);
    let config = fixture.manifest(&["id", "title"]);
    let mut dev = Dev::start_with(&fixture, &["--config", config.to_str().unwrap()]);
    let alter = |statement: String| {
        Client::connect(&database_url(), NoTls)
            .unwrap()
            .batch_execute(&statement)
            .unwrap();
    };

    alter(format!(
        "ALTER TABLE {relation} RENAME COLUMN title TO heading"
    ));
    dev.prints_within("Schema suspended: ", Duration::from_secs(30));
    let (status, response) = bootstrap_status(dev.port, &fixture.bearer(), &relation);
    assert_eq!(status, 503, "{response}");
    assert!(response.contains("SCHEMA_SUSPENDED"), "{response}");
    assert_eq!(readyz(dev.port), Some(503));

    alter(format!(
        "ALTER TABLE {relation} RENAME COLUMN heading TO title"
    ));
    dev.prints_within("Schema generation 2: serving", Duration::from_secs(60));
    assert_eq!(readyz(dev.port), Some(204));
    let stderr = dev.stderr();
    assert!(
        !stderr.iter().any(|line| line.contains("retired")),
        "the move's stop is reported once: {stderr:#?}"
    );
    let (plan, artifact) =
        served_artifact(dev.port, &fixture.bearer(), std::slice::from_ref(&relation));
    assert!(plan.to_string().contains(":g2"), "{plan}");
    assert!(holds(&artifact, "row 1"));
    dev.signal("-INT");
    let (status, took) = dev.exit_within(STOP_TIMEOUT);
    assert!(status.success(), "{status} after {took:?}");
}

/// A source suspended on a renamed column starts its next schema generation
/// once the column is renamed back. When PostgreSQL has stopped answering by
/// then, `dev` retries every second and the retry line names what the driver
/// failed on, not only that it failed.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn dev_names_the_cause_when_its_next_schema_generation_cannot_reach_postgres() {
    let _one = exclusive();
    let fixture = Fixture::create();
    let relation = format!("public.{}", fixture.table);
    let config = fixture.manifest(&["id", "title"]);
    let proxy = Proxy::start();
    let dev = Dev::launch(
        &fixture,
        &["--config", config.to_str().unwrap()],
        &proxy.url,
    );
    let alter = |statement: String| {
        Client::connect(&database_url(), NoTls)
            .unwrap()
            .batch_execute(&statement)
            .unwrap();
    };

    alter(format!(
        "ALTER TABLE {relation} RENAME COLUMN title TO heading"
    ));
    dev.prints_within("Schema suspended: ", Duration::from_secs(30));
    proxy.drop_connections();
    alter(format!(
        "ALTER TABLE {relation} RENAME COLUMN heading TO title"
    ));
    const RETRY: &str = "The next schema generation did not start, retrying every second: ";
    dev.prints_within(RETRY, Duration::from_secs(60));
    let printed = dev.printed.lock().unwrap().clone();
    let retry = printed.iter().find(|line| line.starts_with(RETRY)).unwrap();
    assert!(
        retry.ends_with("error connecting to server: connection timed out"),
        "{retry}"
    );
}
