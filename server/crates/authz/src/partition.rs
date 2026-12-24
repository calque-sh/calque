//! Partitioned scopes: one scope per set of values of the column that leads
//! every partitioned table's primary key.
//!
//! A row belongs to the partition its key's leading part names. The router
//! reads that part from the canonical key, so a row never reaches a scope that
//! does not name its partition. An update that changes it moves the row: a
//! change of key within a scope that names both partitions, a delete in one
//! that names only the partition it leaves, and an insert in one that names
//! only the partition it enters. The canonical log holds a value PostgreSQL
//! stored out of line only when the update wrote it, so a scope the row enters
//! rebuilds when one is missing.

use std::{fmt, sync::Arc};

use canonical_log::{CanonicalOperation, CanonicalOperationKind, CellValue, ColumnValue};
use postgres_protocol::escape::escape_literal;
use source_control::PostgresTypeCodec;
use sync_protocol::{
    change::{cell_value::Kind, ColumnValue as WireColumnValue, PrimaryKey},
    decode_primary_key, encode_primary_key,
};
use sync_types::ColumnId;

use crate::{CanonicalAuthorizationError, PrincipalValue};

/// The most partitions one scope names. Every scope that names a partition
/// is routed its rows, and a grant's payload holds about this many ids.
pub const MAX_PARTITIONS: usize = 64;

/// The partitions one scope reads: at least one, each once, in ascending
/// order, so two grants that name the same tenants share one scope.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Partitions(Arc<[PartitionValue]>);

impl Partitions {
    /// `None` when `values` is empty or names more than [`MAX_PARTITIONS`].
    pub fn new(values: impl IntoIterator<Item = PartitionValue>) -> Option<Self> {
        let mut values = values.into_iter().collect::<Vec<_>>();
        values.sort_unstable();
        values.dedup();
        (!values.is_empty() && values.len() <= MAX_PARTITIONS).then(|| Self(values.into()))
    }

    /// The partitions a principal attribute names for a partition column of
    /// `codec`, or `None` when any value's type is not exactly the column's.
    pub fn from_principal(value: &PrincipalValue, codec: PostgresTypeCodec) -> Option<Self> {
        match value {
            PrincipalValue::Several(values) => Self::new(
                values
                    .iter()
                    .map(|value| PartitionValue::from_principal(value, codec))
                    .collect::<Option<Vec<_>>>()?,
            ),
            value => PartitionValue::from_principal(value, codec).map(Self::from),
        }
    }

    pub fn iter(&self) -> std::slice::Iter<'_, PartitionValue> {
        self.0.iter()
    }

    pub fn contains(&self, value: &PartitionValue) -> bool {
        self.0.binary_search(value).is_ok()
    }

    /// The SQL condition that `column`, of `codec`, holds one of the values.
    pub fn sql_condition(&self, column: &str, codec: PostgresTypeCodec) -> String {
        match &*self.0 {
            [value] => format!("{column} = {}", value.sql_literal(codec)),
            values => format!(
                "{column} = ANY (ARRAY[{}])",
                values
                    .iter()
                    .map(|value| value.sql_literal(codec))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    /// One value's own frame, or a tag and each value's frame with its length.
    pub(crate) fn hash_frame(&self) -> Vec<u8> {
        let [value] = &*self.0 else {
            let mut bytes = vec![4];
            for value in self.iter() {
                let frame = value.hash_frame();
                bytes.extend_from_slice(&(frame.len() as u64).to_be_bytes());
                bytes.extend_from_slice(&frame);
            }
            return bytes;
        };
        value.hash_frame()
    }

    fn holds_key_part(&self, kind: &Kind) -> Result<bool, CanonicalAuthorizationError> {
        if let [value] = &*self.0 {
            return value.matches_key_part(kind);
        }
        self.holds(&PartitionValue::from_key_part(kind)?)
    }

    fn holds_cell(&self, value: &CellValue) -> Result<bool, CanonicalAuthorizationError> {
        self.holds(&PartitionValue::from_cell(value)?)
    }

    /// Whether the set names `value`, which must be of the set's own type.
    fn holds(&self, value: &PartitionValue) -> Result<bool, CanonicalAuthorizationError> {
        if self
            .0
            .iter()
            .any(|own| std::mem::discriminant(own) != std::mem::discriminant(value))
        {
            return Err(CanonicalAuthorizationError::InvalidPartitionKey);
        }
        Ok(self.contains(value))
    }
}

impl From<PartitionValue> for Partitions {
    fn from(value: PartitionValue) -> Self {
        Self(Arc::from([value]))
    }
}

impl fmt::Display for Partitions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, value) in self.iter().enumerate() {
            if index > 0 {
                formatter.write_str(",")?;
            }
            write!(formatter, "{value}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Partitions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_set().entries(self.iter()).finish()
    }
}

/// The value one partition is named by, typed by the partition column.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum PartitionValue {
    Int(i64),
    Uuid([u8; 16]),
    Text(String),
}

impl PartitionValue {
    /// The value a principal attribute carries for a partition column of
    /// `codec`, or `None` when the attribute's type is not exactly the
    /// column's.
    pub fn from_principal(value: &PrincipalValue, codec: PostgresTypeCodec) -> Option<Self> {
        match (codec, value) {
            (PostgresTypeCodec::Int2, PrincipalValue::Int2(value)) => {
                Some(Self::Int(i64::from(*value)))
            }
            (PostgresTypeCodec::Int4, PrincipalValue::Int4(value)) => {
                Some(Self::Int(i64::from(*value)))
            }
            (PostgresTypeCodec::Int8, PrincipalValue::Int8(value)) => Some(Self::Int(*value)),
            (PostgresTypeCodec::Uuid, PrincipalValue::Uuid(value)) => Some(Self::Uuid(*value)),
            (PostgresTypeCodec::Text | PostgresTypeCodec::Varchar, PrincipalValue::Text(value)) => {
                Some(Self::Text(value.clone()))
            }
            _ => None,
        }
    }

    /// Whether a partition column may be of `codec`.
    pub const fn supports(codec: PostgresTypeCodec) -> bool {
        matches!(
            codec,
            PostgresTypeCodec::Int2
                | PostgresTypeCodec::Int4
                | PostgresTypeCodec::Int8
                | PostgresTypeCodec::Uuid
                | PostgresTypeCodec::Text
                | PostgresTypeCodec::Varchar
        )
    }

    /// The value as a SQL literal of `codec`. An integer or a UUID is rendered
    /// from its typed value, and a text is quoted by the driver's escape rule,
    /// which holds whatever `standard_conforming_strings` says.
    pub fn sql_literal(&self, codec: PostgresTypeCodec) -> String {
        let literal = match self {
            Self::Text(value) => escape_literal(value),
            Self::Int(_) | Self::Uuid(_) => format!("'{self}'"),
        };
        format!("{}::{}", literal.trim_start(), codec.catalog_name())
    }

    pub(crate) fn hash_frame(&self) -> Vec<u8> {
        match self {
            Self::Int(value) => {
                let mut bytes = vec![1];
                bytes.extend_from_slice(&value.to_be_bytes());
                bytes
            }
            Self::Uuid(value) => {
                let mut bytes = vec![2];
                bytes.extend_from_slice(value);
                bytes
            }
            Self::Text(value) => {
                let mut bytes = vec![3];
                bytes.extend_from_slice(value.as_bytes());
                bytes
            }
        }
    }

    fn matches_key_part(&self, kind: &Kind) -> Result<bool, CanonicalAuthorizationError> {
        match (self, kind) {
            (Self::Int(expected), Kind::Int64Value(actual)) => Ok(expected == actual),
            (Self::Uuid(expected), Kind::Uuid16(actual)) => Ok(expected.as_slice() == actual),
            (Self::Text(expected), Kind::TextValue(actual)) => Ok(expected == actual),
            _ => Err(CanonicalAuthorizationError::InvalidPartitionKey),
        }
    }

    fn from_key_part(kind: &Kind) -> Result<Self, CanonicalAuthorizationError> {
        match kind {
            Kind::Int64Value(value) => Ok(Self::Int(*value)),
            Kind::TextValue(value) => Ok(Self::Text(value.clone())),
            Kind::Uuid16(value) => <[u8; 16]>::try_from(value.as_slice())
                .map(Self::Uuid)
                .map_err(|_| CanonicalAuthorizationError::InvalidPartitionKey),
            _ => Err(CanonicalAuthorizationError::InvalidPartitionKey),
        }
    }

    fn from_cell(value: &CellValue) -> Result<Self, CanonicalAuthorizationError> {
        match value {
            CellValue::Int64(value) => Ok(Self::Int(*value)),
            CellValue::Uuid16(value) => Ok(Self::Uuid(*value)),
            CellValue::Text(value) => Ok(Self::Text(value.clone())),
            _ => Err(CanonicalAuthorizationError::InvalidPartitionKey),
        }
    }
}

impl fmt::Display for PartitionValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(value) => write!(formatter, "{value}"),
            Self::Text(value) => formatter.write_str(value),
            Self::Uuid(bytes) => {
                for (index, byte) in bytes.iter().enumerate() {
                    if matches!(index, 4 | 6 | 8 | 10) {
                        formatter.write_str("-")?;
                    }
                    write!(formatter, "{byte:02x}")?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Debug for PartitionValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "PartitionValue({self})")
    }
}

/// What one operation does to the partitions of a partitioned table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionTouch {
    /// A row of one partition.
    Row(PartitionValue),
    /// An update that moves a row from one partition to another.
    Moved {
        from: PartitionValue,
        to: PartitionValue,
        /// Whether the update carries the whole row, so a scope the row
        /// enters takes it as an insert.
        complete: bool,
    },
    /// A truncate, which clears the table in every partition.
    Every,
}

/// Reads the partition one operation of a partitioned table touches from its
/// canonical key, whose leading part must be `column`, and from an update's
/// new value of that column.
pub(crate) fn partition_touch(
    operation: &CanonicalOperation,
    column: ColumnId,
    permitted: &[ColumnId],
) -> Result<PartitionTouch, CanonicalAuthorizationError> {
    if matches!(
        operation.kind,
        CanonicalOperationKind::TruncateAuthorizedTable { .. }
    ) {
        return Ok(PartitionTouch::Every);
    }
    let kind = leading_key_part(&operation.primary_key, column)?;
    let from = PartitionValue::from_key_part(&kind)?;
    if let Some(new) = moved_value(operation, column) {
        let to = PartitionValue::from_cell(new)?;
        if to != from {
            return Ok(PartitionTouch::Moved {
                from,
                to,
                complete: entering_row(operation, permitted)?.is_some(),
            });
        }
    }
    Ok(PartitionTouch::Row(from))
}

/// One operation of a partitioned table as a scope of `partitions` takes it,
/// or `None` when none of them holds the row. A row that moves out of them is
/// deleted under the key they knew, and one that moves in is inserted, or
/// [`CanonicalAuthorizationError::PartitionMoved`] when the update does not
/// carry it whole. A move between two of them stays a change of key.
pub(crate) fn route(
    operation: CanonicalOperation,
    column: ColumnId,
    permitted: &[ColumnId],
    partitions: &Partitions,
) -> Result<Option<CanonicalOperation>, CanonicalAuthorizationError> {
    if matches!(
        operation.kind,
        CanonicalOperationKind::TruncateAuthorizedTable { .. }
    ) {
        return Ok(Some(operation));
    }
    let held = partitions.holds_key_part(&leading_key_part(&operation.primary_key, column)?)?;
    let holds = match moved_value(&operation, column) {
        Some(new) => partitions.holds_cell(new)?,
        None => held,
    };
    match (held, holds) {
        (true, true) => Ok(Some(operation)),
        (false, false) => Ok(None),
        (true, false) => Ok(Some(CanonicalOperation {
            kind: CanonicalOperationKind::DeleteByKey,
            ..operation
        })),
        (false, true) => entering_row(&operation, permitted)?
            .map(Some)
            .ok_or(CanonicalAuthorizationError::PartitionMoved),
    }
}

/// The row an update that changes its key leaves, under its new key, or `None`
/// when the update does not carry every column of `permitted` and of the key.
fn entering_row(
    operation: &CanonicalOperation,
    permitted: &[ColumnId],
) -> Result<Option<CanonicalOperation>, CanonicalAuthorizationError> {
    let CanonicalOperationKind::UpdatePatch { changed_columns } = &operation.kind else {
        return Ok(None);
    };
    let value = |column: ColumnId| {
        changed_columns
            .iter()
            .find(|changed| changed.column_id == column)
            .map(|changed| &changed.value)
    };
    let old = decode_primary_key(&operation.primary_key)
        .map_err(|_| CanonicalAuthorizationError::InvalidPartitionKey)?;
    let Some(parts) = old
        .parts
        .iter()
        .map(|part| {
            value(ColumnId::new(part.column_id)).map(|value| WireColumnValue {
                column_id: part.column_id,
                value: Some(value.wire()),
            })
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some(columns) = permitted
        .iter()
        .map(|&column_id| {
            value(column_id).map(|value| ColumnValue {
                column_id,
                value: value.clone(),
            })
        })
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let primary_key = encode_primary_key(&PrimaryKey {
        codec_version: old.codec_version,
        parts,
    })
    .map_err(|_| CanonicalAuthorizationError::InvalidPartitionKey)?;
    Ok(Some(CanonicalOperation {
        table_id: operation.table_id.clone(),
        primary_key,
        kind: CanonicalOperationKind::InsertFullRow { columns },
    }))
}

/// Whether a row key of a partitioned table names one of `partitions`.
pub(crate) fn key_in_partition(
    primary_key: &[u8],
    column: ColumnId,
    partitions: &Partitions,
) -> Result<bool, CanonicalAuthorizationError> {
    partitions.holds_key_part(&leading_key_part(primary_key, column)?)
}

fn leading_key_part(
    primary_key: &[u8],
    column: ColumnId,
) -> Result<Kind, CanonicalAuthorizationError> {
    let key = decode_primary_key(primary_key)
        .map_err(|_| CanonicalAuthorizationError::InvalidPartitionKey)?;
    let first = key
        .parts
        .into_iter()
        .next()
        .ok_or(CanonicalAuthorizationError::InvalidPartitionKey)?;
    if first.column_id != column.get() {
        return Err(CanonicalAuthorizationError::InvalidPartitionKey);
    }
    first
        .value
        .and_then(|value| value.kind)
        .ok_or(CanonicalAuthorizationError::InvalidPartitionKey)
}

fn moved_value(operation: &CanonicalOperation, column: ColumnId) -> Option<&CellValue> {
    let CanonicalOperationKind::UpdatePatch { changed_columns } = &operation.kind else {
        return None;
    };
    changed_columns
        .iter()
        .find(|changed| changed.column_id == column)
        .map(|changed| &changed.value)
}
