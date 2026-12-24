//! One scope per partition value: the router, the scope hash, the grant's
//! value and the write check.
//!
//! Every tenant here repeats every key value but the partition column, so a
//! router or a check that ignored the partition would hand one tenant another's
//! row and fail.

use std::collections::BTreeMap;

use authz::{
    AuthorizationPolicy, CanonicalAuthorizationError, PartitionDefinition, PartitionTouch,
    PartitionValue, Partitions, PolicyDefinition, PolicyError, Principal, PrincipalValue,
    ScopeError, TablePermitDefinition, MAX_PARTITIONS,
};
use canonical_log::{CanonicalOperation, CanonicalOperationKind, CellValue, ColumnValue};
use source_control::{ColumnInspection, QualifiedTable, RegisteredTable, TableInspection};
use sync_protocol::{
    change::{cell_value::Kind, CellValue as WireCell, ColumnValue as WireColumn, PrimaryKey},
    encode_primary_key,
};
use sync_types::{ColumnId, TableId};

const TENANT_A: i64 = 7;
const TENANT_B: i64 = 8;
const TENANT_C: i64 = 9;

fn column(
    attribute_number: i16,
    name: &str,
    type_name: &str,
    primary_key_ordinal: Option<u32>,
) -> ColumnInspection {
    ColumnInspection {
        attribute_number,
        name: name.to_owned(),
        type_oid: u32::try_from(attribute_number).unwrap() + 1_000,
        type_modifier: -1,
        type_schema: "pg_catalog".to_owned(),
        type_name: type_name.to_owned(),
        nullable: primary_key_ordinal.is_none(),
        primary_key_ordinal,
        generated: false,
        nondeterministic_collation: false,
        carried_as: None,
    }
}

fn registered(name: &str, columns: Vec<ColumnInspection>) -> RegisteredTable {
    RegisteredTable {
        table_id: TableId::new(format!("table:{name}:g1")).unwrap(),
        column_ids: (1..=u32::try_from(columns.len()).unwrap())
            .map(ColumnId::new)
            .collect(),
        inspection: TableInspection {
            table: QualifiedTable {
                schema: "app".to_owned(),
                table: name.to_owned(),
            },
            relation_oid: 16_384,
            in_publication: true,
            relation_kind: 'r',
            persistence: 'p',
            replica_identity: 'd',
            is_partition: false,
            has_publication_row_filter: false,
            has_publication_column_list: false,
            row_security_active: false,
            unlisted_columns: Vec::new(),
            columns,
        },
    }
}

/// `issues (tenant_id int8, id int8, title text)` keyed by `(tenant_id, id)`.
fn issues() -> RegisteredTable {
    registered(
        "issues",
        vec![
            column(1, "tenant_id", "int8", Some(1)),
            column(2, "id", "int8", Some(2)),
            column(3, "title", "text", None),
        ],
    )
}

/// `plans (id int8, name text)`, shared by every tenant.
fn plans() -> RegisteredTable {
    registered(
        "plans",
        vec![
            column(1, "id", "int8", Some(1)),
            column(2, "name", "text", None),
        ],
    )
}

fn tables() -> Vec<RegisteredTable> {
    vec![issues(), plans()]
}

fn definition(generation: u64) -> PolicyDefinition {
    PolicyDefinition {
        generation,
        tables: tables()
            .into_iter()
            .map(|table| TablePermitDefinition {
                table_id: table.table_id,
                permitted_columns: table.column_ids,
            })
            .collect(),
    }
}

fn partition() -> PartitionDefinition {
    PartitionDefinition {
        attribute: "tenant".to_owned(),
        tables: BTreeMap::from([(issues().table_id, ColumnId::new(1))]),
    }
}

fn policy() -> AuthorizationPolicy {
    AuthorizationPolicy::compile_partitioned_detached(definition(3), partition(), &tables())
        .unwrap()
}

fn principal(attributes: &[(&str, PrincipalValue)]) -> Principal {
    Principal::new(
        "user",
        attributes
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect(),
    )
    .unwrap()
}

fn tenant(value: i64) -> Principal {
    principal(&[("tenant", PrincipalValue::Int8(value))])
}

fn key(parts: &[(u32, i64)]) -> Vec<u8> {
    encode_primary_key(&PrimaryKey {
        codec_version: 1,
        parts: parts
            .iter()
            .map(|(column_id, value)| WireColumn {
                column_id: *column_id,
                value: Some(WireCell {
                    kind: Some(Kind::Int64Value(*value)),
                }),
            })
            .collect(),
    })
    .unwrap()
}

fn issue_key(tenant: i64, id: i64) -> Vec<u8> {
    key(&[(1, tenant), (2, id)])
}

fn cell(column_id: u32, value: CellValue) -> ColumnValue {
    ColumnValue {
        column_id: ColumnId::new(column_id),
        value,
    }
}

fn insert_issue(tenant: i64, id: i64) -> CanonicalOperation {
    CanonicalOperation {
        table_id: issues().table_id,
        primary_key: issue_key(tenant, id),
        kind: CanonicalOperationKind::InsertFullRow {
            columns: vec![
                cell(1, CellValue::Int64(tenant)),
                cell(2, CellValue::Int64(id)),
                cell(3, CellValue::Text(format!("issue {id}"))),
            ],
        },
    }
}

/// An update at `from`'s key whose new tuple names `to`, as the canonical log
/// records an update that changes the key.
fn update_issue(from: i64, to: i64, id: i64) -> CanonicalOperation {
    CanonicalOperation {
        table_id: issues().table_id,
        primary_key: issue_key(from, id),
        kind: CanonicalOperationKind::UpdatePatch {
            changed_columns: vec![
                cell(1, CellValue::Int64(to)),
                cell(2, CellValue::Int64(id)),
                cell(3, CellValue::Text("renamed".to_owned())),
            ],
        },
    }
}

fn delete_issue(tenant: i64, id: i64) -> CanonicalOperation {
    CanonicalOperation {
        table_id: issues().table_id,
        primary_key: issue_key(tenant, id),
        kind: CanonicalOperationKind::DeleteByKey,
    }
}

fn routed(policy: &AuthorizationPolicy, tenant_value: i64, operation: &CanonicalOperation) -> bool {
    policy
        .scope_for(&tenant(tenant_value))
        .unwrap()
        .route_operation(operation)
        .unwrap()
        .is_some()
}

#[test]
fn each_tenant_receives_its_own_rows_and_no_other_tenants() {
    let policy = policy();
    for operation in [
        insert_issue(TENANT_A, 1),
        update_issue(TENANT_A, TENANT_A, 1),
        delete_issue(TENANT_A, 1),
    ] {
        assert!(routed(&policy, TENANT_A, &operation), "{operation:?}");
        assert!(!routed(&policy, TENANT_B, &operation), "{operation:?}");
    }
    // The same key values under tenant B reach B and only B.
    let insert = insert_issue(TENANT_B, 1);
    assert!(routed(&policy, TENANT_B, &insert));
    assert!(!routed(&policy, TENANT_A, &insert));
}

#[test]
fn a_shared_table_and_a_truncate_reach_every_tenant() {
    let policy = policy();
    let shared = CanonicalOperation {
        table_id: plans().table_id,
        primary_key: key(&[(1, 1)]),
        kind: CanonicalOperationKind::InsertFullRow {
            columns: vec![
                cell(1, CellValue::Int64(1)),
                cell(2, CellValue::Text("pro".to_owned())),
            ],
        },
    };
    let truncate = CanonicalOperation {
        table_id: issues().table_id,
        primary_key: Vec::new(),
        kind: CanonicalOperationKind::TruncateAuthorizedTable {
            reason: "TRUNCATE".to_owned(),
        },
    };
    for tenant_value in [TENANT_A, TENANT_B] {
        assert!(routed(&policy, tenant_value, &shared));
        assert!(routed(&policy, tenant_value, &truncate));
    }
}

fn route(
    policy: &AuthorizationPolicy,
    principal: &Principal,
    operation: &CanonicalOperation,
) -> Result<Option<CanonicalOperation>, CanonicalAuthorizationError> {
    policy
        .scope_for(principal)
        .unwrap()
        .route_operation(operation)
}

/// `update_issue` as the canonical log holds it when `title` is stored out of
/// line and the update did not write it.
fn move_without_title(from: i64, to: i64, id: i64) -> CanonicalOperation {
    let mut moved = update_issue(from, to, id);
    let CanonicalOperationKind::UpdatePatch { changed_columns } = &mut moved.kind else {
        unreachable!()
    };
    changed_columns.pop();
    moved
}

#[test]
fn a_row_changing_tenant_is_deleted_from_the_one_and_inserted_in_the_other() {
    let policy = policy();
    // The update renumbers the row as well, so each key can only be its own.
    let mut moved = update_issue(TENANT_A, TENANT_B, 1);
    let CanonicalOperationKind::UpdatePatch { changed_columns } = &mut moved.kind else {
        unreachable!()
    };
    changed_columns[1].value = CellValue::Int64(5);

    let left = route(&policy, &tenant(TENANT_A), &moved).unwrap().unwrap();
    assert_eq!(left, delete_issue(TENANT_A, 1));
    let entered = route(&policy, &tenant(TENANT_B), &moved).unwrap().unwrap();
    assert_eq!(entered.table_id, moved.table_id);
    assert_eq!(entered.primary_key, issue_key(TENANT_B, 5));
    assert_eq!(
        entered.kind,
        CanonicalOperationKind::InsertFullRow {
            columns: vec![
                cell(1, CellValue::Int64(TENANT_B)),
                cell(2, CellValue::Int64(5)),
                cell(3, CellValue::Text("renamed".to_owned())),
            ],
        }
    );
    assert!(!routed(&policy, TENANT_C, &moved));
    assert_eq!(
        policy.partition_touch(&moved).unwrap(),
        Some(PartitionTouch::Moved {
            from: PartitionValue::Int(TENANT_A),
            to: PartitionValue::Int(TENANT_B),
            complete: true,
        })
    );
    assert_eq!(
        policy
            .partition_touch(&update_issue(TENANT_A, TENANT_A, 1))
            .unwrap(),
        Some(PartitionTouch::Row(PartitionValue::Int(TENANT_A)))
    );
}

#[test]
fn a_row_that_moves_without_all_its_values_is_a_rebuild_boundary_where_it_enters() {
    let policy = policy();
    let moved = move_without_title(TENANT_A, TENANT_B, 1);
    assert_eq!(
        route(&policy, &tenant(TENANT_B), &moved).unwrap_err(),
        CanonicalAuthorizationError::PartitionMoved
    );
    // The tenant it leaves needs no value of it, and neither does a scope of
    // both, which holds the row already.
    assert_eq!(
        route(&policy, &tenant(TENANT_A), &moved).unwrap(),
        Some(delete_issue(TENANT_A, 1))
    );
    assert_eq!(
        route(&policy, &tenants(&[TENANT_A, TENANT_B]), &moved).unwrap(),
        Some(moved.clone())
    );
    assert!(!routed(&policy, TENANT_C, &moved));
    // A whole transaction holding the move is refused, not delivered in part.
    let scope = policy.scope_for(&tenant(TENANT_B)).unwrap();
    assert_eq!(
        scope
            .route_operations(&[insert_issue(TENANT_B, 2), moved.clone()])
            .unwrap_err(),
        CanonicalAuthorizationError::PartitionMoved
    );
    assert!(matches!(
        policy.partition_touch(&moved).unwrap(),
        Some(PartitionTouch::Moved {
            complete: false,
            ..
        })
    ));
}

#[test]
fn a_column_the_policy_withholds_is_neither_needed_nor_sent_where_a_row_enters() {
    let mut definition = definition(3);
    definition.tables[0].permitted_columns.pop();
    let policy =
        AuthorizationPolicy::compile_partitioned_detached(definition, partition(), &tables())
            .unwrap();
    for moved in [
        update_issue(TENANT_A, TENANT_B, 1),
        move_without_title(TENANT_A, TENANT_B, 1),
    ] {
        let entered = route(&policy, &tenant(TENANT_B), &moved).unwrap().unwrap();
        assert_eq!(
            entered.kind,
            CanonicalOperationKind::InsertFullRow {
                columns: vec![
                    cell(1, CellValue::Int64(TENANT_B)),
                    cell(2, CellValue::Int64(1)),
                ],
            }
        );
    }
}

fn tenants(values: &[i64]) -> Principal {
    principal(&[(
        "tenant",
        PrincipalValue::Several(values.iter().copied().map(PrincipalValue::Int8).collect()),
    )])
}

#[test]
fn a_grant_naming_several_tenants_reads_their_rows_and_no_other_tenants() {
    let policy = policy();
    let scope = policy.scope_for(&tenants(&[TENANT_B, TENANT_A])).unwrap();
    for tenant_value in [TENANT_A, TENANT_B] {
        for operation in [
            insert_issue(tenant_value, 1),
            update_issue(tenant_value, tenant_value, 1),
            delete_issue(tenant_value, 1),
        ] {
            assert!(scope.route_operation(&operation).unwrap().is_some());
        }
    }
    assert!(scope
        .route_operation(&insert_issue(TENANT_C, 1))
        .unwrap()
        .is_none());

    // A move between two of its tenants is an update of one row it holds, one
    // out to any other tenant a delete, and one in from any other an insert.
    let within = update_issue(TENANT_A, TENANT_B, 1);
    assert_eq!(
        scope.route_operation(&within).unwrap(),
        Some(within.clone())
    );
    assert_eq!(
        scope
            .route_operation(&update_issue(TENANT_A, TENANT_C, 1))
            .unwrap(),
        Some(delete_issue(TENANT_A, 1))
    );
    let entered = scope
        .route_operation(&update_issue(TENANT_C, TENANT_B, 1))
        .unwrap()
        .unwrap();
    assert_eq!(entered.primary_key, issue_key(TENANT_B, 1));
    assert!(matches!(
        entered.kind,
        CanonicalOperationKind::InsertFullRow { .. }
    ));
}

#[test]
fn a_set_of_tenants_is_one_scope_whatever_its_order_and_apart_from_every_other_set() {
    let policy = policy();
    let hash = |values: &[i64]| {
        policy
            .scope_for(&tenants(values))
            .unwrap()
            .scope_hash()
            .to_owned()
    };
    let both = hash(&[TENANT_A, TENANT_B]);
    assert_eq!(both, hash(&[TENANT_B, TENANT_A, TENANT_B]));
    assert_ne!(both, hash(&[TENANT_A, TENANT_C]));
    assert_ne!(both, hash(&[TENANT_A, TENANT_B, TENANT_C]));
    // A list of one is the scope the bare value names.
    assert_eq!(
        hash(&[TENANT_A]),
        *policy.scope_for(&tenant(TENANT_A)).unwrap().scope_hash()
    );
}

#[test]
fn a_list_of_tenants_that_is_empty_too_long_or_of_another_type_has_no_scope() {
    let policy = policy();
    let most: Vec<_> = (0..i64::try_from(MAX_PARTITIONS).unwrap()).collect();
    assert!(policy.scope_for(&tenants(&most)).is_ok());
    let over: Vec<_> = (0..=i64::try_from(MAX_PARTITIONS).unwrap()).collect();
    for values in [
        Vec::new(),
        over.into_iter().map(PrincipalValue::Int8).collect(),
        vec![PrincipalValue::Int8(TENANT_A), PrincipalValue::Int4(8)],
        vec![PrincipalValue::Several(vec![PrincipalValue::Int8(
            TENANT_A,
        )])],
    ] {
        assert!(policy
            .scope_for(&principal(&[("tenant", PrincipalValue::Several(values))]))
            .is_err());
    }
    assert!(Partitions::new(Vec::new()).is_none());
}

#[test]
fn a_key_that_does_not_lead_with_the_partition_column_fails_closed() {
    let policy = policy();
    let scope = policy.scope_for(&tenant(TENANT_A)).unwrap();
    let mut operation = delete_issue(TENANT_A, 1);
    operation.primary_key = key(&[(2, TENANT_A), (1, TENANT_A)]);
    assert_eq!(
        scope.route_operation(&operation).unwrap_err(),
        CanonicalAuthorizationError::InvalidPartitionKey
    );
    operation.primary_key = vec![0xff];
    assert_eq!(
        scope.route_operation(&operation).unwrap_err(),
        CanonicalAuthorizationError::InvalidPartitionKey
    );
    // A key whose tenant is of another type names no tenant, so it is not
    // taken for a row of someone else's.
    operation.primary_key = encode_primary_key(&PrimaryKey {
        codec_version: 1,
        parts: vec![WireColumn {
            column_id: 1,
            value: Some(WireCell {
                kind: Some(Kind::TextValue(TENANT_A.to_string())),
            }),
        }],
    })
    .unwrap();
    for principal in [tenant(TENANT_A), tenants(&[TENANT_A, TENANT_B])] {
        assert_eq!(
            policy
                .scope_for(&principal)
                .unwrap()
                .route_operation(&operation)
                .unwrap_err(),
            CanonicalAuthorizationError::InvalidPartitionKey
        );
    }
}

#[test]
fn the_scope_is_the_grants_value_and_its_hash_covers_it() {
    let policy = policy();
    let a = policy.scope_for(&tenant(TENANT_A)).unwrap();
    let a_again = policy.scope_for(&tenant(TENANT_A)).unwrap();
    let b = policy.scope_for(&tenant(TENANT_B)).unwrap();
    assert_eq!(a.partitions(), Some(&PartitionValue::Int(TENANT_A).into()));
    assert_eq!(b.partitions(), Some(&PartitionValue::Int(TENANT_B).into()));
    assert_eq!(a.scope_hash(), a_again.scope_hash());
    assert_ne!(a.scope_hash(), b.scope_hash());
    assert_eq!(a.policy_hash(), b.policy_hash());
    assert_eq!(
        a.scope_hash(),
        policy
            .partition_scope(PartitionValue::Int(TENANT_A))
            .unwrap()
            .scope_hash()
    );
    // Another generation, another hash for the same tenant.
    let next =
        AuthorizationPolicy::compile_partitioned_detached(definition(4), partition(), &tables())
            .unwrap();
    assert_ne!(
        next.scope_for(&tenant(TENANT_A)).unwrap().scope_hash(),
        a.scope_hash()
    );
    // The source-wide policy over the same tables hashes apart from every
    // partitioned one.
    let source_wide = AuthorizationPolicy::compile(definition(3), &tables()).unwrap();
    assert_ne!(source_wide.hash(), policy.hash());
    assert_ne!(source_wide.scope().scope_hash(), a.scope_hash());
    assert_eq!(
        a.partition_filter(&issues().table_id),
        Some((ColumnId::new(1), &PartitionValue::Int(TENANT_A).into()))
    );
    assert_eq!(a.partition_filter(&plans().table_id), None);
}

#[test]
fn a_grant_without_the_attribute_or_of_another_type_has_no_scope() {
    let policy = policy();
    assert_eq!(
        policy.scope_for(&principal(&[])).unwrap_err(),
        ScopeError::MissingPartitionAttribute
    );
    assert_eq!(
        policy
            .scope_for(&principal(&[("tenant_id", PrincipalValue::Int8(TENANT_A))]))
            .unwrap_err(),
        ScopeError::MissingPartitionAttribute
    );
    assert_eq!(
        policy
            .scope_for(&principal(&[("tenant", PrincipalValue::Int4(7))]))
            .unwrap_err(),
        ScopeError::PartitionAttributeType
    );
    // Without a partition value only the shared tables are in scope.
    let shared = policy.scope();
    assert!(shared.permits_table(&plans().table_id));
    assert!(!shared.permits_table(&issues().table_id));
    assert_eq!(shared.partitions(), None);
}

#[test]
fn a_write_names_a_row_of_the_grants_tenant() {
    let policy = policy();
    let a = policy.scope_for(&tenant(TENANT_A)).unwrap();
    assert!(a
        .admits_row_key(&issues().table_id, &issue_key(TENANT_A, 1))
        .unwrap());
    assert!(!a
        .admits_row_key(&issues().table_id, &issue_key(TENANT_B, 1))
        .unwrap());
    assert!(a
        .admits_row_key(&plans().table_id, &key(&[(1, 1)]))
        .unwrap());
    let several = policy.scope_for(&tenants(&[TENANT_A, TENANT_B])).unwrap();
    for (tenant_value, admitted) in [(TENANT_A, true), (TENANT_B, true), (TENANT_C, false)] {
        assert_eq!(
            several
                .admits_row_key(&issues().table_id, &issue_key(tenant_value, 1))
                .unwrap(),
            admitted
        );
    }
    let unknown = TableId::new("table:other:g1").unwrap();
    assert!(!a.admits_row_key(&unknown, &key(&[(1, 1)])).unwrap());
}

#[test]
fn the_partition_column_leads_a_supported_key_of_one_type() {
    let compile = |tables: Vec<RegisteredTable>, partition: PartitionDefinition| {
        let definition = PolicyDefinition {
            generation: 1,
            tables: tables
                .iter()
                .map(|table| TablePermitDefinition {
                    table_id: table.table_id.clone(),
                    permitted_columns: table.column_ids.clone(),
                })
                .collect(),
        };
        AuthorizationPolicy::compile_partitioned_detached(definition, partition, &tables)
    };
    let by_column = |table: &RegisteredTable, column: u32| PartitionDefinition {
        attribute: "tenant".to_owned(),
        tables: BTreeMap::from([(table.table_id.clone(), ColumnId::new(column))]),
    };

    // The key's second column.
    assert!(matches!(
        compile(vec![issues()], by_column(&issues(), 2)),
        Err(PolicyError::PartitionColumnNotLeadingKey)
    ));
    // A column outside the key.
    assert!(matches!(
        compile(vec![issues()], by_column(&issues(), 3)),
        Err(PolicyError::PartitionColumnNotLeadingKey)
    ));
    let bytes_keyed = registered(
        "notes",
        vec![
            column(1, "tenant", "bytea", Some(1)),
            column(2, "id", "int8", Some(2)),
        ],
    );
    assert!(matches!(
        compile(vec![bytes_keyed.clone()], by_column(&bytes_keyed, 1)),
        Err(PolicyError::UnsupportedPartitionType)
    ));
    let int4_keyed = registered(
        "labels",
        vec![
            column(1, "tenant_id", "int4", Some(1)),
            column(2, "id", "int8", Some(2)),
        ],
    );
    let mixed = PartitionDefinition {
        attribute: "tenant".to_owned(),
        tables: BTreeMap::from([
            (issues().table_id, ColumnId::new(1)),
            (int4_keyed.table_id.clone(), ColumnId::new(1)),
        ]),
    };
    assert!(matches!(
        compile(vec![issues(), int4_keyed], mixed),
        Err(PolicyError::PartitionTypesDiffer)
    ));
    assert!(matches!(
        compile(
            vec![plans()],
            PartitionDefinition {
                attribute: "tenant".to_owned(),
                tables: BTreeMap::new(),
            }
        ),
        Err(PolicyError::NoPartitionedTable)
    ));
    assert!(matches!(
        compile(vec![plans()], by_column(&issues(), 1)),
        Err(PolicyError::PartitionedTableNotPermitted)
    ));
    assert!(compile(vec![issues(), plans()], by_column(&issues(), 1)).is_ok());
}

#[test]
fn a_text_tenant_is_matched_byte_for_byte() {
    for type_name in ["text", "varchar"] {
        let notes = registered(
            "notes",
            vec![
                column(1, "tenant", type_name, Some(1)),
                column(2, "id", "int8", Some(2)),
            ],
        );
        let policy = AuthorizationPolicy::compile_partitioned_detached(
            PolicyDefinition {
                generation: 3,
                tables: vec![TablePermitDefinition {
                    table_id: notes.table_id.clone(),
                    permitted_columns: notes.column_ids.clone(),
                }],
            },
            PartitionDefinition {
                attribute: "tenant".to_owned(),
                tables: BTreeMap::from([(notes.table_id.clone(), ColumnId::new(1))]),
            },
            std::slice::from_ref(&notes),
        )
        .unwrap();
        let principal = |value: PrincipalValue| {
            Principal::new("user", BTreeMap::from([("tenant".to_owned(), value)])).unwrap()
        };
        let text = |value: &str| PrincipalValue::Text(value.to_owned());
        let deleted = |tenant: &str| CanonicalOperation {
            table_id: notes.table_id.clone(),
            primary_key: encode_primary_key(&PrimaryKey {
                codec_version: 1,
                parts: vec![
                    WireColumn {
                        column_id: 1,
                        value: Some(WireCell {
                            kind: Some(Kind::TextValue(tenant.to_owned())),
                        }),
                    },
                    WireColumn {
                        column_id: 2,
                        value: Some(WireCell {
                            kind: Some(Kind::Int64Value(1)),
                        }),
                    },
                ],
            })
            .unwrap(),
            ..delete_issue(TENANT_A, 1)
        };
        let scope = policy.scope_for(&principal(text("acme"))).unwrap();
        assert!(scope.route_operation(&deleted("acme")).unwrap().is_some());
        for other in ["Acme", "acme ", "acm", "acme2", ""] {
            assert!(
                scope.route_operation(&deleted(other)).unwrap().is_none(),
                "{type_name} {other:?}"
            );
        }
        assert_ne!(
            scope.scope_hash(),
            policy
                .scope_for(&principal(text("Acme")))
                .unwrap()
                .scope_hash()
        );
        // The digits of an integer are not the text.
        assert!(matches!(
            policy.scope_for(&principal(PrincipalValue::Int8(7))),
            Err(ScopeError::PartitionAttributeType)
        ));
    }
}

#[test]
fn a_text_tenant_is_quoted_in_the_snapshots_sql() {
    use source_control::PostgresTypeCodec::{Text, Varchar};
    let literal = |value: &str, codec| PartitionValue::Text(value.to_owned()).sql_literal(codec);
    assert_eq!(literal("acme", Text), "'acme'::text");
    assert_eq!(literal("' OR true --", Varchar), "''' OR true --'::varchar");
    assert_eq!(literal(r"\' OR true --", Text), r"E'\\'' OR true --'::text");
}
