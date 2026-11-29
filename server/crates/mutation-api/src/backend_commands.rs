//! Commands that the application's backend executes in its own transaction.
//!
//! `calque_commands.accept` is the whole surface: called in that transaction,
//! it leaves the receipt and the marker a CRUD command leaves, so the change
//! stream acknowledges both alike.

use postgres::Client;
use sync_types::{SourceEpoch, SourceId};

use crate::{MutationBatchError, INSTALL_SQL, INTERNAL_SCHEMA_BOOTSTRAP_LOCK_KEY};

/// The longest request `calque_commands.accept` takes, as `jsonb` prints it.
pub const MAX_BACKEND_COMMAND_REQUEST_BYTES: usize = 1024 * 1024;

/// SQLSTATE of a mutation id that belongs to another request.
pub const MUTATION_MISMATCH_SQLSTATE: &str = "CQ001";
/// SQLSTATE of a second mutation id in one transaction. The decoder refuses a
/// transaction with two markers.
pub const SECOND_MUTATION_SQLSTATE: &str = "CQ002";
/// SQLSTATE of a source epoch that is not served: `destroy` deletes receipts,
/// so a request of an earlier epoch may have been executed already.
pub const SOURCE_MOVED_SQLSTATE: &str = "CQ003";

// The marker is `MutationLogicalMarker` in protobuf: field 1, varint 1; field
// 2, the 36 bytes of the mutation id; field 3, the 16 of the transaction id.
//
// The row lock on the source makes `destroy` wait for the transaction, so the
// receipts it deletes include this one and a resend of the epoch is refused.
const INSTALL_COMMANDS_SQL: &str = r#"
CREATE SCHEMA IF NOT EXISTS calque_commands;
CREATE TABLE IF NOT EXISTS calque_commands.sources (
  source_id text PRIMARY KEY,
  source_epoch text NOT NULL UNIQUE
);
CREATE OR REPLACE FUNCTION calque_commands.accept(request jsonb, principal text)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  id text := request ->> 'mutationId';
  command text := request ->> 'command';
  epoch text := request ->> 'sourceEpoch';
  generation text := request ->> 'authorizationGeneration';
  policy text := request ->> 'policyHash';
  scope text := request ->> 'scopeHash';
  device text := request ->> 'deviceId';
  instance text := request ->> 'clientInstanceId';
  source text;
  digest bytea;
  transaction_id bytea := uuid_send(gen_random_uuid());
  accepted text := current_setting('calque_commands.accepted', true);
  accepting text;
BEGIN
  IF (request -> 'protocol' = '1'
      AND request ? 'input'
      AND octet_length(request::text) <= 1048576
      AND id ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
      AND command ~ '^[a-z][a-z0-9]*([._-][a-z0-9]+)*$' AND octet_length(command) <= 128
      AND generation ~ '^[0-9]{1,16}$'
      AND policy ~ '^sha256:[0-9a-f]{64}$'
      AND scope ~ '^sha256:[0-9a-f]{64}$'
      AND octet_length(device) BETWEEN 1 AND 1024
      AND octet_length(instance) BETWEEN 1 AND 1024
      AND octet_length(epoch) >= 1
      AND octet_length(principal) >= 1) IS NOT TRUE THEN
    RAISE EXCEPTION 'calque_invalid_request' USING ERRCODE = '22023',
      HINT = 'Pass the request the browser sent, and the id of the user it was authenticated as.';
  END IF;

  SELECT sources.source_id INTO source FROM calque_commands.sources
   WHERE sources.source_epoch = epoch FOR KEY SHARE;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'calque_source_moved' USING ERRCODE = 'CQ003',
      DETAIL = 'No source serves the epoch the page was loaded from.';
  END IF;

  accepting := pg_current_xact_id()::text || ' ' || id;
  IF accepted <> accepting
     AND split_part(accepted, ' ', 1) = split_part(accepting, ' ', 1) THEN
    RAISE EXCEPTION 'calque_second_mutation' USING ERRCODE = 'CQ002',
      DETAIL = 'One transaction accepts one mutation.';
  END IF;

  digest := sha256(convert_to(
    jsonb_build_array(principal, request -> 'input')::text, 'UTF8'));
  INSERT INTO calque_internal.mutation_receipts (
    mutation_id, source_id, source_epoch, authorization_generation,
    authorization_policy_hash, authorization_scope_hash,
    command_name, command_version, canonical_input_sha256,
    server_transaction_id, device_id, client_instance_id
  ) VALUES (
    id, source, epoch, generation::bigint,
    decode(substr(policy, 8), 'hex'), decode(substr(scope, 8), 'hex'),
    command, 1, digest, transaction_id, device, instance
  ) ON CONFLICT (mutation_id) DO NOTHING;
  IF FOUND THEN
    IF current_setting('synchronous_commit') IN ('off', 'local', 'remote_write') THEN
      PERFORM set_config('synchronous_commit', 'on', true);
    END IF;
    PERFORM pg_logical_emit_message(true, 'sync.mutation.v1',
      '\x08011224'::bytea || convert_to(id, 'UTF8') || '\x1a10'::bytea || transaction_id);
    PERFORM set_config('calque_commands.accepted', accepting, true);
    RETURN true;
  END IF;

  PERFORM FROM calque_internal.mutation_receipts AS receipt
   WHERE receipt.mutation_id = id
     AND receipt.source_epoch = epoch
     AND receipt.authorization_generation = generation::bigint
     AND receipt.authorization_policy_hash = decode(substr(policy, 8), 'hex')
     AND receipt.authorization_scope_hash = decode(substr(scope, 8), 'hex')
     AND receipt.device_id = device
     AND receipt.command_name = command
     AND receipt.canonical_input_sha256 = digest;
  IF FOUND THEN
    RETURN false;
  END IF;
  RAISE EXCEPTION 'calque_mutation_mismatch' USING ERRCODE = 'CQ001',
    DETAIL = 'The mutation id belongs to another request.';
END
$function$;
REVOKE ALL ON FUNCTION calque_commands.accept(jsonb, text) FROM PUBLIC;
"#;

/// Installs `calque_commands` and the receipt table behind it, lets `role`
/// accept commands, and names the epoch they are accepted under.
///
/// A deployment calls it before it grants a plan of `source_epoch`. An epoch
/// that replaces another one waits for the transactions that accepted a
/// command of it.
pub fn install_backend_commands(
    client: &mut Client,
    source_id: &SourceId,
    source_epoch: &SourceEpoch,
    role: &str,
) -> Result<(), MutationBatchError> {
    let mut transaction = client
        .transaction()
        .map_err(MutationBatchError::MetadataInstall)?;
    transaction
        .query_one(
            "SELECT pg_advisory_xact_lock($1)",
            &[&INTERNAL_SCHEMA_BOOTSTRAP_LOCK_KEY],
        )
        .map_err(MutationBatchError::MetadataInstall)?;
    transaction
        .batch_execute("SET LOCAL client_min_messages = warning")
        .map_err(MutationBatchError::MetadataInstall)?;
    transaction
        .batch_execute(INSTALL_SQL)
        .and_then(|()| transaction.batch_execute(INSTALL_COMMANDS_SQL))
        .map_err(MutationBatchError::MetadataInstall)?;
    let grant: String = transaction
        .query_opt(
            "SELECT format('GRANT USAGE ON SCHEMA calque_commands TO %1$I; \
                            GRANT EXECUTE ON FUNCTION calque_commands.accept(jsonb, text) TO %1$I', \
                           rolname) \
               FROM pg_catalog.pg_roles WHERE rolname = $1",
            &[&role],
        )
        .map_err(MutationBatchError::MetadataInstall)?
        .ok_or_else(|| MutationBatchError::CommandRoleMissing(role.to_owned()))?
        .get(0);
    transaction
        .batch_execute(&grant)
        .map_err(MutationBatchError::MetadataInstall)?;
    // `ON CONFLICT DO UPDATE` locks the row even when it changes nothing, and
    // a restart must not wait for open commands.
    transaction
        .execute(
            "INSERT INTO calque_commands.sources (source_id, source_epoch) \
             SELECT $1, $2 WHERE NOT EXISTS ( \
               SELECT FROM calque_commands.sources \
                WHERE source_id = $1 AND source_epoch = $2) \
             ON CONFLICT (source_id) DO UPDATE SET source_epoch = excluded.source_epoch",
            &[&source_id.as_str(), &source_epoch.as_str()],
        )
        .map_err(MutationBatchError::MetadataInstall)?;
    transaction
        .commit()
        .map_err(MutationBatchError::MetadataInstall)
}
