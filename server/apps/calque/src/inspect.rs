//! `calque inspect` — check that a PostgreSQL 17 or 18 publication's tables
//! can be served, and print their schema as a `calque.pg-inspection.v1`
//! document on stdout.

use std::{collections::BTreeSet, error::Error};

use calque_engine::{
    inspect_local_column_defaults, inspect_local_foreign_keys, inspect_local_source, DatabaseUrl,
};
use serde::{Deserialize, Serialize};
use source_control::{
    validate_enrollment, EnrollmentRequirements, ForeignKey, PgoutputLaunchProfile,
    PostgresTypeCodec, QualifiedTable, SchemaRegistry,
};

/// Schema version of the document this command prints and `calque init`
/// consumes. Both sides check it so a stale file fails loudly.
pub const INSPECTION_SCHEMA_VERSION: &str = "calque.pg-inspection.v1";

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InspectionOutput {
    pub schema_version: String,
    pub server_major: u32,
    pub source: String,
    pub publication: String,
    pub schema_fingerprint: String,
    pub relations: Vec<RelationOutput>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RelationOutput {
    pub schema: String,
    pub table: String,
    pub replica_identity: String,
    pub columns: Vec<ColumnOutput>,
    /// Columns the publication's column list leaves out that an insert must
    /// give a value, so the table takes no insert through Calque.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unlisted_required_columns: Vec<String>,
    /// The foreign keys to other inspected tables. `None` in a document of an
    /// earlier version, which did not read them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub foreign_keys: Option<Vec<ForeignKeyOutput>>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForeignKeyOutput {
    pub columns: Vec<String>,
    pub referenced_schema: String,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub on_delete: String,
}

impl From<&ForeignKey> for ForeignKeyOutput {
    fn from(key: &ForeignKey) -> Self {
        Self {
            columns: key.columns.clone(),
            referenced_schema: key.references.schema.clone(),
            referenced_table: key.references.table.clone(),
            referenced_columns: key.referenced_columns.clone(),
            on_delete: key.on_delete.clone(),
        }
    }
}

impl From<&ForeignKeyOutput> for ForeignKey {
    fn from(key: &ForeignKeyOutput) -> Self {
        Self {
            columns: key.columns.clone(),
            references: QualifiedTable {
                schema: key.referenced_schema.clone(),
                table: key.referenced_table.clone(),
            },
            referenced_columns: key.referenced_columns.clone(),
            on_delete: key.on_delete.clone(),
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ColumnOutput {
    pub name: String,
    pub type_schema: String,
    pub type_name: String,
    pub nullable: bool,
    pub generated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_key_position: Option<u32>,
    /// The pg_catalog type an enum or domain column travels as.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_as: Option<String>,
    /// PostgreSQL gives the column a value when an insert leaves it out.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub has_default: bool,
}

impl ColumnOutput {
    /// The pg_catalog type name this column's values travel as.
    pub fn carried_type_name(&self) -> &str {
        self.carried_as.as_deref().unwrap_or(&self.type_name)
    }

    pub fn codec(&self) -> Option<PostgresTypeCodec> {
        match &self.carried_as {
            Some(carried) => PostgresTypeCodec::from_catalog("pg_catalog", carried),
            None => PostgresTypeCodec::from_catalog(&self.type_schema, &self.type_name),
        }
    }
}

/// Build the inspection document for `tables` in `publication`.
///
/// `database_url` has passed the same guard as every other command's, so a
/// remote source is reached only over TLS that verifies it.
pub fn run(
    database_url: &DatabaseUrl,
    source: &str,
    publication: &str,
    tables: BTreeSet<QualifiedTable>,
) -> Result<InspectionOutput, Box<dyn Error>> {
    let snapshot = inspect_local_source(database_url, publication, &tables)?;
    let defaults = inspect_local_column_defaults(database_url, &tables)?;
    let foreign_keys = inspect_local_foreign_keys(database_url, &tables)?;
    let server_major = snapshot.settings.server_version_num / 10_000;
    let requirements = EnrollmentRequirements {
        expected_identity: snapshot.identity.clone(),
        publication_name: publication.to_owned(),
        tables,
        pgoutput_profile: PgoutputLaunchProfile::V1,
    };
    let report = validate_enrollment(&snapshot, &requirements);
    if !report.is_ready() {
        return Err(format!("source inspection is not ready: {report}").into());
    }
    let registry = SchemaRegistry::initialize(&snapshot, &requirements)?;
    let relations = registry
        .tables()
        .iter()
        .map(|registered| {
            let inspection = &registered.inspection;
            let replica_identity = match inspection.replica_identity {
                'd' => Ok("default"),
                'f' => Ok("full"),
                'i' => Ok("index"),
                value => Err(format!("unsupported replica identity {value:?}")),
            }?;
            Ok(RelationOutput {
                schema: inspection.table.schema.clone(),
                table: inspection.table.table.clone(),
                replica_identity: replica_identity.to_owned(),
                columns: inspection
                    .columns
                    .iter()
                    .map(|column| ColumnOutput {
                        name: column.name.clone(),
                        type_schema: column.type_schema.clone(),
                        type_name: column.type_name.clone(),
                        nullable: column.nullable,
                        generated: column.generated,
                        primary_key_position: column.primary_key_ordinal,
                        carried_as: column.carried_as.clone(),
                        has_default: defaults
                            .get(&inspection.table)
                            .is_some_and(|columns| columns.contains(&column.name)),
                    })
                    .collect(),
                unlisted_required_columns: inspection
                    .unlisted_columns
                    .iter()
                    .filter(|column| column.required_on_insert)
                    .map(|column| column.name.clone())
                    .collect(),
                foreign_keys: Some(
                    foreign_keys
                        .get(&inspection.table)
                        .into_iter()
                        .flatten()
                        .map(ForeignKeyOutput::from)
                        .collect(),
                ),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(InspectionOutput {
        schema_version: INSPECTION_SCHEMA_VERSION.to_owned(),
        server_major,
        source: source.to_owned(),
        publication: publication.to_owned(),
        schema_fingerprint: format!("sha256:{}", registry.source_schema_sha256()),
        relations,
    })
}
