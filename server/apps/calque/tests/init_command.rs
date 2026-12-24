//! `calque init` run through the binary: input that is not an inspection
//! document is refused under the name of where it came from, because in
//! `calque inspect ... | calque init --from-inspection -` a failed inspect
//! leaves init reading nothing at all. The live test runs the statements init
//! prints for a tenant's child tables; it is `#[ignore]`d and runs through
//! `scripts/live-postgres-suite.sh`.

use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};

use postgres::{error::SqlState, Client, NoTls};

/// Runs `calque init` on `from` with `stdin` as its standard input, writing
/// into a fresh directory, and returns `(status success, stderr)`.
fn init(from: &str, stdin: &str) -> (bool, String) {
    let directory = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_calque"))
        .args(["init", "--from-inspection", from, "--application-id", "app"])
        .current_dir(directory.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    (
        output.status.success(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[test]
fn empty_standard_input_is_refused_as_standard_input() {
    let (success, stderr) = init("-", "");
    assert!(!success);
    assert!(
        stderr.starts_with("calque: standard input is not a calque inspect document: "),
        "{stderr}"
    );
}

#[test]
fn a_file_that_is_not_an_inspection_is_refused_by_its_path() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("inspection.json");
    std::fs::write(&path, "{\"tables\": 1}").unwrap();
    let (success, stderr) = init(path.to_str().unwrap(), "");
    assert!(!success);
    assert!(
        stderr.starts_with(&format!(
            "calque: {} is not a calque inspect document: ",
            path.display()
        )),
        "{stderr}"
    );
}

#[test]
fn the_earlier_flag_name_is_refused_with_the_current_one() {
    let directory = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_calque"))
        .args([
            "init",
            "--from-inspection",
            "-",
            "--application-id",
            "app",
            "--connection-env",
            "APP_DATABASE_URL",
        ])
        .current_dir(directory.path())
        .stdin(Stdio::null())
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        "calque: --connection-env is now --database-url-env\n"
    );
}

/// Inspects `tables` and runs `init` on the result, and returns `(status
/// success, stderr)`.
fn init_from_source(
    directory: &Path,
    publication: &str,
    tables: &[String],
    extra: &[&str],
) -> (bool, String) {
    let database = std::env::var("TEST_DATABASE_URL")
        .expect("TEST_DATABASE_URL is required; run through scripts/live-postgres-suite.sh");
    let mut inspect = Command::new(env!("CARGO_BIN_EXE_calque"));
    inspect
        .args(["inspect", "--source", "test", "--publication", publication])
        .env("CALQUE_DATABASE_URL", database);
    for table in tables {
        inspect.args(["--table", table]);
    }
    let inspected = inspect.output().unwrap();
    assert!(
        inspected.status.success(),
        "{}",
        String::from_utf8_lossy(&inspected.stderr)
    );
    let document = directory.join("inspection.json");
    std::fs::write(&document, &inspected.stdout).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_calque"))
        .args(["init", "--application-id", "app", "--force"])
        .args(["--tenant-attribute", "project"])
        .arg("--from-inspection")
        .arg(&document)
        .arg("--output")
        .arg(directory.join("calque.config.json"))
        .args(extra)
        .output()
        .unwrap();
    (
        output.status.success(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

/// Runs what `init` printed for a tenant's child tables, and checks that the
/// tables then hold their tenant through every write.
#[test]
#[ignore = "requires TEST_DATABASE_URL"]
fn the_statements_printed_for_child_tables_keep_each_row_with_its_tenant() {
    let mut source = Client::connect(&std::env::var("TEST_DATABASE_URL").unwrap(), NoTls).unwrap();
    let schema = format!("children_{}", std::process::id());
    let publication = format!("{schema}_publication");
    source
        .batch_execute(&format!(
            "CREATE SCHEMA {schema};
             SET search_path = {schema};
             CREATE TABLE project (id int8 PRIMARY KEY);
             CREATE TABLE task (
                 id int8 PRIMARY KEY,
                 project_id int8 NOT NULL REFERENCES project
             );
             CREATE UNIQUE INDEX task_by_project_id ON task (project_id, id);
             ALTER TABLE task REPLICA IDENTITY USING INDEX task_by_project_id;
             CREATE TABLE \"order\" (
                 id int8 PRIMARY KEY,
                 task_id int8 NOT NULL REFERENCES task ON DELETE CASCADE
             );
             CREATE TABLE line (
                 id int8 PRIMARY KEY,
                 \"order\" int8 REFERENCES \"order\" ON DELETE SET NULL
             );
             INSERT INTO project VALUES (1), (2);
             INSERT INTO task VALUES (10, 1), (20, 2);
             INSERT INTO \"order\" VALUES (100, 10), (200, 20);
             INSERT INTO line VALUES (1000, 100), (2000, 200);
             CREATE PUBLICATION {publication} FOR TABLE project, task, \"order\", line;"
        ))
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let tables = ["project", "task", "order", "line"].map(|table| format!("{schema}.{table}"));
    let root = format!("{schema}.project=id");
    let by_project = ["--tenant-column", "project_id", "--tenant-column", &root];

    let (success, refusal) = init_from_source(directory.path(), &publication, &tables, &by_project);
    assert!(!success, "{refusal}");
    let statements = refusal
        .lines()
        .filter_map(|line| line.strip_prefix("  "))
        .filter(|line| line.ends_with(';'))
        .collect::<Vec<_>>();
    assert_eq!(statements.len(), 14, "{refusal}");
    for line in statements {
        // CREATE INDEX CONCURRENTLY runs alone, outside a transaction.
        if line.contains("CONCURRENTLY") {
            for statement in line.split_inclusive(';') {
                source.batch_execute(statement).unwrap();
            }
        } else {
            source.batch_execute(line).unwrap();
        }
    }
    let (success, stderr) = init_from_source(directory.path(), &publication, &tables, &by_project);
    assert!(success, "{stderr}");
    assert!(!stderr.contains("reads these tables whole"), "{stderr}");

    let held = |source: &mut Client| {
        source
            .query(
                "SELECT 'order', id, project_id FROM \"order\"
                 UNION ALL SELECT 'line', id, project_id FROM line ORDER BY 2",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get::<_, i64>(1), row.get::<_, i64>(2)))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        held(&mut source),
        [(100, 1), (200, 2), (1000, 1), (2000, 2)]
    );

    // A child inserted without its tenant takes its parent's, and a parent
    // that moves takes its children and theirs along.
    source
        .batch_execute(
            "INSERT INTO \"order\" (id, task_id) VALUES (101, 10);
             INSERT INTO line (id, \"order\") VALUES (1001, 101);
             UPDATE task SET project_id = 2 WHERE id = 10;",
        )
        .unwrap();
    assert_eq!(
        held(&mut source),
        [
            (100, 2),
            (101, 2),
            (200, 2),
            (1000, 2),
            (1001, 2),
            (2000, 2)
        ]
    );
    // A child that changes parents changes tenants, its own children too.
    source
        .batch_execute(
            "UPDATE task SET project_id = 1 WHERE id = 10;
             UPDATE \"order\" SET task_id = 20 WHERE id = 101;",
        )
        .unwrap();
    assert_eq!(
        held(&mut source),
        [
            (100, 1),
            (101, 2),
            (200, 2),
            (1000, 1),
            (1001, 2),
            (2000, 2)
        ]
    );
    // No write leaves a child under a tenant its parent does not have.
    let refused = source
        .batch_execute("UPDATE \"order\" SET project_id = 2 WHERE id = 100")
        .unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::FOREIGN_KEY_VIOLATION));

    // A reference PostgreSQL empties leaves the row with its tenant, and a
    // cascade still deletes.
    source
        .batch_execute("DELETE FROM task WHERE id = 10")
        .unwrap();
    assert_eq!(
        held(&mut source),
        [(101, 2), (200, 2), (1000, 1), (1001, 2), (2000, 2)]
    );

    source
        .batch_execute(&format!(
            "DROP PUBLICATION {publication}; DROP SCHEMA {schema} CASCADE;"
        ))
        .unwrap();
}
