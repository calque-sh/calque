//! Tables that reference a tenant's rows and do not name the tenant
//! themselves. Shared, every tenant would read their rows whole.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

use source_control::{
    quote_identifier, ForeignKey, QualifiedTable, MAX_POSTGRES_IDENTIFIER_BYTES as MAX_NAME_BYTES,
};

use crate::{init::tenant_key_statements, tenant_columns::TenantColumns};

/// One served table, as far as its tenant goes.
pub struct ServedTable {
    pub table: QualifiedTable,
    /// The tenant column and its type, or `None` for a table left shared.
    pub tenant: Option<(String, String)>,
    pub key: Vec<String>,
    /// Every column's name, and whether it allows null.
    pub columns: BTreeMap<String, bool>,
    pub foreign_keys: Vec<ForeignKey>,
}

/// Where the rows of a table find their tenant.
struct Owner {
    column: String,
    type_name: String,
    /// The columns a unique index leading with `column` ends with.
    key: Vec<String>,
}

/// Refuses a shared table that references a tenant's table, unless `meant`
/// names it, with the statements that give its rows their tenant.
pub fn check(
    tables: &[ServedTable],
    meant: &[QualifiedTable],
    tenants: &TenantColumns,
) -> Result<(), String> {
    for name in meant {
        match tables.iter().find(|table| table.table == *name) {
            None => {
                return Err(format!(
                    "--shared-table names table {}, which is not one of the tables served",
                    name.display_name()
                ))
            }
            Some(ServedTable {
                tenant: Some((column, _)),
                ..
            }) => {
                return Err(format!(
                    "--shared-table names table {}, which --tenant-column partitions by {column}",
                    name.display_name()
                ))
            }
            Some(_) => {}
        }
    }

    let mut owners = tables
        .iter()
        .filter_map(|table| {
            let (column, type_name) = table.tenant.clone()?;
            let key = without(&table.key, &column);
            Some((
                &table.table,
                Owner {
                    column,
                    type_name,
                    key,
                },
            ))
        })
        .collect::<BTreeMap<_, _>>();
    let meant = meant.iter().collect::<BTreeSet<_>>();
    let mut refused = 0_usize;
    let mut advice = String::new();
    // Each pass reaches the tables one reference further from the tenant's
    // own, so a table's statements follow those of the table it references.
    loop {
        let mut found = Vec::new();
        for table in tables {
            if owners.contains_key(&table.table) || meant.contains(&table.table) {
                continue;
            }
            if let Some((owner, text)) = advise(table, &owners, tenants) {
                found.push((&table.table, owner));
                advice.push_str(&text);
            }
        }
        if found.is_empty() {
            break;
        }
        refused += found.len();
        owners.extend(found);
    }
    if refused == 0 {
        return Ok(());
    }
    Err(format!(
        "{} a tenant's rows without naming the tenant, so every tenant would read {} whole:\n{advice}\nIf every tenant may read one of them whole, pass --shared-table SCHEMA.TABLE for it",
        if refused == 1 {
            "a table references".to_owned()
        } else {
            format!("{refused} tables reference")
        },
        if refused == 1 { "it" } else { "them" },
    ))
}

/// The tenant of `table`'s rows once the statements returned have run, or
/// `None` when it references no table in `owners`.
fn advise(
    table: &ServedTable,
    owners: &BTreeMap<&QualifiedTable, Owner>,
    tenants: &TenantColumns,
) -> Option<(Owner, String)> {
    let name = table.table.display_name();
    let references = || {
        table
            .foreign_keys
            .iter()
            .filter_map(|key| Some((key, owners.get(&key.references)?)))
    };
    // A foreign key to the tenant column itself already holds the tenant.
    for (key, owner) in references() {
        let Some(position) = key
            .referenced_columns
            .iter()
            .position(|column| *column == owner.column)
        else {
            continue;
        };
        let column = key.columns[position].clone();
        let text = format!(
            "\n{name}.{column} references {}.{}: pass --tenant-column {name}={column}\n",
            key.references.display_name(),
            owner.column,
        );
        return Some((
            Owner {
                key: without(&table.key, &column),
                type_name: owner.type_name.clone(),
                column,
            },
            text,
        ));
    }

    let nullable = |key: &ForeignKey| {
        key.columns
            .iter()
            .any(|column| table.columns.get(column).copied().unwrap_or(true))
    };
    let (key, parent) = references().min_by_key(|(key, _)| nullable(key))?;
    let mut column = parent.column.clone();
    if table.columns.contains_key(&column) {
        column = shortened(&format!("{}_{column}", key.references.table), "");
    }
    let through = key.columns.join(", ");
    let mut text = format!(
        "\n{name} references {} through {through}. These statements give each row the tenant of the row it references, and keep it when that row moves:\n",
        key.references.display_name(),
    );
    for statement in statements(table, key, parent, &column) {
        let _ = writeln!(text, "  {statement}");
    }
    if nullable(key) {
        let _ = writeln!(
            text,
            "  A row with no {through} takes no tenant from them: give it one, or the SET NOT NULL fails"
        );
    }
    let others = references()
        .filter(|(other, _)| *other != key)
        .map(|(other, _)| {
            format!(
                "{} through {}",
                other.references.display_name(),
                other.columns.join(", ")
            )
        })
        .collect::<Vec<_>>();
    if !others.is_empty() {
        let _ = writeln!(
            text,
            "  It also references {}: a row whose references have different tenants is read only by the tenant of its {through}",
            others.join(" and ")
        );
    }
    if tenants.of(&table.table, |name| name == column) != Ok(Some(column.as_str())) {
        let _ = writeln!(text, "  Then pass --tenant-column {name}={column}");
    }
    Some((
        Owner {
            type_name: parent.type_name.clone(),
            key: without(&table.key, &column),
            column,
        },
        text,
    ))
}

/// Adds `column` to `child`, filled from the row `key` references. The foreign
/// key on both columns is what keeps it right: PostgreSQL carries a parent's
/// new tenant to its children, and refuses a child whose tenant is not its
/// parent's, whatever runs at the same time.
fn statements(child: &ServedTable, key: &ForeignKey, parent: &Owner, column: &str) -> Vec<String> {
    let table = &child.table;
    let child_name = relation(table);
    let parent_name = relation(&key.references);
    let quoted = name(column);
    let tenant = name(&parent.column);
    let trigger = shortened(&table.table, &format!("_fill_{column}"));
    let constraint = shortened(&table.table, &format!("_{column}_fkey"));
    let list = |columns: &[String]| {
        columns
            .iter()
            .map(|column| name(column))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let holds = |row: &str| {
        key.columns
            .iter()
            .zip(&key.referenced_columns)
            .map(|(own, referenced)| format!("parent.{} = {row}.{}", name(referenced), name(own)))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    let present = key
        .columns
        .iter()
        .map(|column| format!("NEW.{} IS NOT NULL", name(column)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let own = list(&key.columns);
    let referenced = list(&key.referenced_columns);
    // Only the reference is emptied: the row keeps its tenant.
    let on_delete = match key.on_delete.as_str() {
        action @ ("SET NULL" | "SET DEFAULT") => format!("{action} ({own})"),
        action => action.to_owned(),
    };

    let mut statements = Vec::new();
    if parent.key.iter().collect::<BTreeSet<_>>()
        != key.referenced_columns.iter().collect::<BTreeSet<_>>()
    {
        statements.push(format!(
            "CREATE UNIQUE INDEX CONCURRENTLY {} ON {parent_name} ({tenant}, {referenced});",
            name(&shortened(
                &key.references.table,
                &format!(
                    "_{}_{}_key",
                    parent.column,
                    key.referenced_columns.join("_")
                )
            )),
        ));
    }
    let function = relation(&QualifiedTable {
        schema: table.schema.clone(),
        table: trigger.clone(),
    });
    statements.extend([
        format!("ALTER TABLE {child_name} ADD COLUMN {quoted} {};", parent.type_name),
        format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF {present} THEN SELECT parent.{tenant} INTO NEW.{quoted} FROM {parent_name} AS parent WHERE {}; END IF; RETURN NEW; END $$;",
            holds("NEW")
        ),
        format!(
            "CREATE TRIGGER {} BEFORE INSERT OR UPDATE OF {own} ON {child_name} FOR EACH ROW EXECUTE FUNCTION {function}();",
            name(&trigger)
        ),
        format!(
            "ALTER TABLE {child_name} ADD CONSTRAINT {} FOREIGN KEY ({quoted}, {own}) REFERENCES {parent_name} ({tenant}, {referenced}) ON UPDATE CASCADE ON DELETE {on_delete} NOT VALID;",
            name(&constraint)
        ),
        format!(
            "UPDATE {child_name} AS child SET {quoted} = parent.{tenant} FROM {parent_name} AS parent WHERE {} AND child.{quoted} IS NULL;",
            holds("child")
        ),
        format!(
            "ALTER TABLE {child_name} VALIDATE CONSTRAINT {};",
            name(&constraint)
        ),
        tenant_key_statements(
            &table.schema,
            &table.table,
            column,
            &child.key,
            true,
        ),
    ]);
    statements
}

fn without(key: &[String], column: &str) -> Vec<String> {
    key.iter().filter(|name| *name != column).cloned().collect()
}

/// `table` cut so that `suffix` still fits after it.
fn shortened(table: &str, suffix: &str) -> String {
    let mut name = table.to_owned();
    while !name.is_empty() && name.len() + suffix.len() > MAX_NAME_BYTES {
        name.pop();
    }
    name.push_str(suffix);
    while name.len() > MAX_NAME_BYTES {
        name.pop();
    }
    name
}

fn relation(table: &QualifiedTable) -> String {
    format!("{}.{}", name(&table.schema), name(&table.table))
}

/// `value` as SQL reads it back, quoted only when it has to be.
pub(crate) fn name(value: &str) -> String {
    let plain = value.bytes().enumerate().all(|(index, byte)| match byte {
        b'a'..=b'z' | b'_' => true,
        b'0'..=b'9' => index > 0,
        _ => false,
    });
    if plain && !value.is_empty() && !RESERVED.contains(&value) {
        value.to_owned()
    } else {
        quote_identifier(value)
    }
}

/// The words PostgreSQL 17 and 18 refuse as a bare table or column name.
#[rustfmt::skip]
const RESERVED: &[&str] = &[
    "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
    "authorization", "binary", "both", "case", "cast", "check", "collate", "collation",
    "column", "concurrently", "constraint", "create", "cross", "current_catalog",
    "current_date", "current_role", "current_schema", "current_time", "current_timestamp",
    "current_user", "default", "deferrable", "desc", "distinct", "do", "else", "end",
    "except", "false", "fetch", "for", "foreign", "freeze", "from", "full", "grant", "group",
    "having", "ilike", "in", "initially", "inner", "intersect", "into", "is", "isnull",
    "join", "lateral", "leading", "left", "like", "limit", "localtime", "localtimestamp",
    "natural", "not", "notnull", "null", "offset", "on", "only", "or", "order", "outer",
    "overlaps", "placing", "primary", "references", "returning", "right", "select",
    "session_user", "similar", "some", "symmetric", "system_user", "table", "tablesample",
    "then", "to", "trailing", "true", "union", "unique", "user", "using", "variadic",
    "verbose", "when", "where", "window", "with",
];

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> QualifiedTable {
        QualifiedTable {
            schema: "public".to_owned(),
            table: name.to_owned(),
        }
    }

    fn served(name: &str, tenant: Option<&str>, foreign_keys: Vec<ForeignKey>) -> ServedTable {
        let mut columns = BTreeMap::from([("id".to_owned(), false)]);
        for key in &foreign_keys {
            columns.insert(key.columns[0].clone(), key.on_delete == "SET NULL");
        }
        if let Some(tenant) = tenant {
            columns.insert(tenant.to_owned(), false);
        }
        ServedTable {
            table: table(name),
            tenant: tenant.map(|column| (column.to_owned(), "int8".to_owned())),
            key: tenant
                .filter(|column| *column != "id")
                .into_iter()
                .chain(["id"])
                .map(str::to_owned)
                .collect(),
            columns,
            foreign_keys,
        }
    }

    fn references(column: &str, parent: &str, on_delete: &str) -> ForeignKey {
        ForeignKey {
            columns: vec![column.to_owned()],
            references: table(parent),
            referenced_columns: vec!["id".to_owned()],
            on_delete: on_delete.to_owned(),
        }
    }

    fn tenants(values: &[&str]) -> TenantColumns {
        TenantColumns::new(values.iter().map(|value| value.parse().unwrap()).collect())
            .unwrap()
            .unwrap()
    }

    fn by_project() -> TenantColumns {
        tenants(&["project_id", "public.project=id"])
    }

    #[test]
    fn a_child_of_a_tenants_table_is_refused_with_the_statements_that_key_it() {
        let tables = [
            served(
                "comment",
                None,
                vec![references("task_id", "task", "CASCADE")],
            ),
            served("task", Some("project_id"), Vec::new()),
            served("color", None, Vec::new()),
        ];
        assert_eq!(
            check(&tables, &[], &by_project()).unwrap_err(),
            "a table references a tenant's rows without naming the tenant, so every tenant would read it whole:\n\
             \n\
             public.comment references public.task through task_id. These statements give each row the tenant of the row it references, and keep it when that row moves:\n\
             \x20 ALTER TABLE public.comment ADD COLUMN project_id int8;\n\
             \x20 CREATE FUNCTION public.comment_fill_project_id() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.task_id IS NOT NULL THEN SELECT parent.project_id INTO NEW.project_id FROM public.task AS parent WHERE parent.id = NEW.task_id; END IF; RETURN NEW; END $$;\n\
             \x20 CREATE TRIGGER comment_fill_project_id BEFORE INSERT OR UPDATE OF task_id ON public.comment FOR EACH ROW EXECUTE FUNCTION public.comment_fill_project_id();\n\
             \x20 ALTER TABLE public.comment ADD CONSTRAINT comment_project_id_fkey FOREIGN KEY (project_id, task_id) REFERENCES public.task (project_id, id) ON UPDATE CASCADE ON DELETE CASCADE NOT VALID;\n\
             \x20 UPDATE public.comment AS child SET project_id = parent.project_id FROM public.task AS parent WHERE parent.id = child.task_id AND child.project_id IS NULL;\n\
             \x20 ALTER TABLE public.comment VALIDATE CONSTRAINT comment_project_id_fkey;\n\
             \x20 ALTER TABLE public.comment ALTER COLUMN project_id SET NOT NULL; CREATE UNIQUE INDEX CONCURRENTLY comment_by_project_id ON public.comment (project_id, id); ALTER TABLE public.comment REPLICA IDENTITY USING INDEX comment_by_project_id;\n\
             \n\
             If every tenant may read one of them whole, pass --shared-table SCHEMA.TABLE for it"
        );
        assert_eq!(check(&tables, &[table("comment")], &by_project()), Ok(()));
    }

    #[test]
    fn a_table_is_refused_after_the_one_it_references_however_far_the_tenant_is() {
        let tables = [
            served(
                "attachment",
                None,
                vec![references("comment_id", "comment", "CASCADE")],
            ),
            served(
                "comment",
                None,
                vec![references("task_id", "task", "CASCADE")],
            ),
            served("task", Some("project_id"), Vec::new()),
        ];
        let refusal = check(&tables, &[], &by_project()).unwrap_err();
        assert!(refusal.starts_with("2 tables reference"), "{refusal}");
        let comment = refusal.find("ALTER TABLE public.comment ADD COLUMN project_id int8;");
        let attachment = refusal.find("ALTER TABLE public.attachment ADD COLUMN project_id int8;");
        assert!(comment.unwrap() < attachment.unwrap(), "{refusal}");
        assert!(
            refusal.contains("REFERENCES public.comment (project_id, id)"),
            "{refusal}"
        );
        // A table shared on purpose ends the chain through it.
        assert_eq!(check(&tables, &[table("comment")], &by_project()), Ok(()));
    }

    #[test]
    fn a_reference_to_the_tenant_itself_only_has_to_be_named() {
        let tables = [
            served("project", Some("id"), Vec::new()),
            served(
                "board",
                None,
                vec![references("owner", "project", "CASCADE")],
            ),
        ];
        let refusal = check(&tables, &[], &by_project()).unwrap_err();
        assert!(
            refusal.contains(
                "\npublic.board.owner references public.project.id: pass --tenant-column public.board=owner\n"
            ),
            "{refusal}"
        );
        assert!(!refusal.contains("ALTER TABLE"), "{refusal}");
    }

    #[test]
    fn the_reference_that_cannot_be_null_gives_the_tenant() {
        let refusal = check(
            &[
                served("task", Some("project_id"), Vec::new()),
                served(
                    "link",
                    None,
                    vec![
                        references("a_blocked", "task", "SET NULL"),
                        references("source", "task", "CASCADE"),
                    ],
                ),
            ],
            &[],
            &by_project(),
        )
        .unwrap_err();
        assert!(
            refusal.contains("FOREIGN KEY (project_id, source) REFERENCES public.task (project_id, id) ON UPDATE CASCADE ON DELETE CASCADE NOT VALID;"),
            "{refusal}"
        );
        assert!(
            refusal.contains("It also references public.task through a_blocked: a row whose references have different tenants is read only by the tenant of its source\n"),
            "{refusal}"
        );
        assert!(!refusal.contains("takes no tenant"), "{refusal}");
    }

    #[test]
    fn a_reference_that_may_be_null_keeps_the_tenant_when_it_is_emptied() {
        let refusal = check(
            &[
                served("task", Some("project_id"), Vec::new()),
                served(
                    "note",
                    None,
                    vec![references("task_id", "task", "SET NULL")],
                ),
            ],
            &[],
            &by_project(),
        )
        .unwrap_err();
        assert!(
            refusal.contains("ON DELETE SET NULL (task_id) NOT VALID;"),
            "{refusal}"
        );
        assert!(
            refusal.contains("A row with no task_id takes no tenant from them"),
            "{refusal}"
        );
    }

    #[test]
    fn a_column_of_another_name_is_quoted_and_named_on_the_command_line() {
        let refusal = check(
            &[
                served("order", Some("Org"), Vec::new()),
                served("line", None, vec![references("order", "order", "CASCADE")]),
            ],
            &[],
            &tenants(&["public.order=Org"]),
        )
        .unwrap_err();
        for expected in [
            "ALTER TABLE public.line ADD COLUMN \"Org\" int8;",
            "SELECT parent.\"Org\" INTO NEW.\"Org\" FROM public.\"order\" AS parent WHERE parent.id = NEW.\"order\";",
            "Then pass --tenant-column public.line=Org\n",
        ] {
            assert!(refusal.contains(expected), "{refusal}");
        }
    }

    #[test]
    fn a_parent_referenced_by_a_column_outside_its_key_gets_an_index_for_it() {
        let mut key = references("task_code", "task", "NO ACTION");
        key.referenced_columns = vec!["code".to_owned()];
        let refusal = check(
            &[
                served("task", Some("project_id"), Vec::new()),
                served("comment", None, vec![key]),
            ],
            &[],
            &by_project(),
        )
        .unwrap_err();
        assert!(
            refusal.contains("CREATE UNIQUE INDEX CONCURRENTLY task_project_id_code_key ON public.task (project_id, code);"),
            "{refusal}"
        );
    }

    #[test]
    fn a_shared_table_that_is_not_served_or_not_shared_is_refused() {
        let tables = [served("task", Some("project_id"), Vec::new())];
        for (name, expected) in [
            ("tasks", "--shared-table names table public.tasks, which is not one of the tables served"),
            ("task", "--shared-table names table public.task, which --tenant-column partitions by project_id"),
        ] {
            assert_eq!(
                check(&tables, &[table(name)], &by_project()).unwrap_err(),
                expected
            );
        }
    }

    #[test]
    fn a_long_name_keeps_its_suffix() {
        let cut = shortened(&"t".repeat(70), "_fkey");
        assert_eq!(cut, format!("{}_fkey", "t".repeat(58)));
    }
}
