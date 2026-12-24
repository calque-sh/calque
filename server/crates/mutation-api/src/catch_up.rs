//! The command a page sends to learn when it holds every transaction
//! committed before the command.
//!
//! It writes no row. Its receipt and marker commit after every transaction
//! that had committed when it was sent, so a page that applied its echo has
//! applied those too, whoever wrote them.

use std::collections::{BTreeMap, BTreeSet};

use postgres::Transaction;
use sync_types::TableId;

use crate::{
    CommandCapability, CommandContext, CommandFailure, CommandFootprint, CommandOperation,
    MutationCommand,
};

pub const CATCH_UP_COMMAND: &str = "calque:catch-up";

/// Its input is the id of one table the page holds, because an envelope's
/// footprint names one.
pub struct CatchUp;

impl CatchUp {
    /// The capability to run this command and no other.
    pub fn capability() -> CommandCapability {
        CommandCapability::new(BTreeMap::from([(
            CATCH_UP_COMMAND.to_owned(),
            BTreeSet::from([CommandOperation::CatchUp]),
        )]))
    }
}

impl MutationCommand for CatchUp {
    fn name(&self) -> &'static str {
        CATCH_UP_COMMAND
    }

    fn version(&self) -> u32 {
        1
    }

    fn footprint(&self, canonical_input: &[u8]) -> Result<CommandFootprint, CommandFailure> {
        let table = std::str::from_utf8(canonical_input)
            .ok()
            .and_then(|table| TableId::new(table).ok())
            .ok_or(CommandFailure::Validation)?;
        Ok(CommandFootprint {
            rows: BTreeSet::new(),
            table_ids: BTreeSet::from([table]),
        })
    }

    fn operation(&self, _canonical_input: &[u8]) -> Result<CommandOperation, CommandFailure> {
        Ok(CommandOperation::CatchUp)
    }

    fn execute(
        &self,
        _transaction: &mut Transaction<'_>,
        _canonical_input: &[u8],
        _context: CommandContext<'_>,
    ) -> Result<(), CommandFailure> {
        Ok(())
    }
}
