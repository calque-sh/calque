//! `--tenant-column`: which column of each table holds its tenant.

use std::{collections::BTreeMap, str::FromStr};

use source_control::QualifiedTable;

use crate::init::postgres_identifier;

/// One `--tenant-column` value: `COLUMN` for every table that has it, or
/// `SCHEMA.TABLE=COLUMN` for one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantColumn {
    table: Option<QualifiedTable>,
    column: String,
}

impl FromStr for TenantColumn {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, String> {
        let (table, column) = match value.split_once('=') {
            Some((table, column)) => (Some(QualifiedTable::parse_dotted(table)?), column),
            None => (None, value),
        };
        postgres_identifier("the column", column).map_err(|error| error.to_string())?;
        Ok(Self {
            table,
            column: column.to_owned(),
        })
    }
}

/// Every `--tenant-column` of a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantColumns {
    /// The column of each table no value names.
    default: Option<String>,
    tables: BTreeMap<QualifiedTable, String>,
}

impl TenantColumns {
    /// `None` when `values` is empty, so the scope is not partitioned.
    pub fn new(values: Vec<TenantColumn>) -> Result<Option<Self>, String> {
        let mut columns = Self {
            default: None,
            tables: BTreeMap::new(),
        };
        for TenantColumn { table, column } in values {
            match table {
                Some(table) => {
                    let name = table.display_name();
                    if columns.tables.insert(table, column).is_some() {
                        return Err(format!(
                            "--tenant-column names table {name} more than once; a table has one tenant column"
                        ));
                    }
                }
                None => {
                    if let Some(first) = columns.default.replace(column.clone()) {
                        return Err(format!(
                            "--tenant-column is given both {first} and {column} for every table; name the table of one of them, as SCHEMA.TABLE={column}"
                        ));
                    }
                }
            }
        }
        Ok((columns.default.is_some() || !columns.tables.is_empty()).then_some(columns))
    }

    /// The tenant column of `table`, or `None` when every tenant shares it.
    /// `has_column` tells whether the table has a column of that name.
    pub fn of<'a>(
        &'a self,
        table: &QualifiedTable,
        has_column: impl Fn(&str) -> bool,
    ) -> Result<Option<&'a str>, String> {
        if let Some(column) = self.tables.get(table) {
            return if has_column(column) {
                Ok(Some(column))
            } else {
                Err(format!(
                    "--tenant-column names column {column} of table {}, which has no such column",
                    table.display_name()
                ))
            };
        }
        Ok(self.default.as_deref().filter(|column| has_column(column)))
    }

    /// Refuses a named table that is not among `served`: a misspelt name
    /// would leave the table it meant shared by every tenant.
    pub fn check_tables<'a>(
        &self,
        served: impl IntoIterator<Item = &'a QualifiedTable>,
    ) -> Result<(), String> {
        let served = served
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>();
        match self.tables.keys().find(|table| !served.contains(table)) {
            Some(table) => Err(format!(
                "--tenant-column names table {}, which is not one of the tables served",
                table.display_name()
            )),
            None => Ok(()),
        }
    }

    /// The one name every tenant column has, if they share one.
    pub fn common_name(&self) -> Option<&str> {
        let mut names = self.default.iter().chain(self.tables.values());
        let first = names.next()?;
        names.all(|name| name == first).then_some(first)
    }

    /// The names, for a message.
    pub fn describe(&self) -> String {
        let names = self
            .default
            .iter()
            .chain(self.tables.values())
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        names.into_iter().collect::<Vec<_>>().join(" or ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn columns(values: &[&str]) -> Result<Option<TenantColumns>, String> {
        TenantColumns::new(
            values
                .iter()
                .map(|value| value.parse())
                .collect::<Result<Vec<_>, _>>()?,
        )
    }

    fn table(name: &str) -> QualifiedTable {
        QualifiedTable::parse_dotted(name).unwrap()
    }

    #[test]
    fn a_named_table_takes_its_own_column_and_the_rest_take_the_default() {
        let columns = columns(&["tenant_id", "public.project=id"])
            .unwrap()
            .unwrap();
        assert_eq!(
            columns.of(&table("public.project"), |_| true),
            Ok(Some("id"))
        );
        assert_eq!(
            columns.of(&table("public.task"), |_| true),
            Ok(Some("tenant_id"))
        );
        assert_eq!(columns.of(&table("public.icon"), |_| false), Ok(None));
        assert_eq!(columns.common_name(), None);
        assert_eq!(columns.describe(), "id or tenant_id");
    }

    #[test]
    fn a_table_no_value_names_is_shared_without_a_default() {
        let columns = columns(&["public.task=project_id"]).unwrap().unwrap();
        assert_eq!(columns.of(&table("public.icon"), |_| true), Ok(None));
        assert_eq!(columns.common_name(), Some("project_id"));
    }

    #[test]
    fn a_value_that_would_leave_its_table_shared_is_refused() {
        let columns = columns(&["public.task=project_id"]).unwrap().unwrap();
        assert!(columns
            .of(&table("public.task"), |_| false)
            .unwrap_err()
            .contains("has no such column"));
        assert!(columns
            .check_tables([&table("public.tasks")])
            .unwrap_err()
            .contains("public.task, which is not one of the tables served"));
        assert_eq!(columns.check_tables([&table("public.task")]), Ok(()));
    }

    #[test]
    fn ambiguous_and_malformed_values_are_refused() {
        assert_eq!(columns(&[]), Ok(None));
        for refused in [
            &["a", "b"][..],
            &["public.t=a", "public.t=b"],
            &["t=a"],
            &["public.t="],
            &[""],
        ] {
            assert!(columns(refused).is_err(), "{refused:?} must be refused");
        }
    }
}
