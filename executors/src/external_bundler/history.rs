//! Bounded read-only recovery after ambiguous bundler replies. An observed
//! receipt is only a hint to the confirmation worker. That worker still needs
//! the canonical chain event, finality and a successful journal write.
use crate::recovery::{error, from_journal_error};
use alloy::primitives::{Address, Bytes, U256};
use engine_aa_types::VersionedUserOp;
use engine_core::{
    chain::Chain,
    error::{AlloyRpcErrorToEngineError, EngineError},
    recovery::RecoveryJournal,
    rpc_clients::UserOperationReceipt,
};
use std::sync::Arc;

pub(super) struct ReceiptSearch<'a> {
    pub id: &'a str,
    pub entrypoint: Address,
    pub sender: Option<Address>,
    pub nonce: U256,
    pub turn: u32,
    pub queried: Option<&'a Bytes>,
}

impl ReceiptSearch<'_> {
    pub async fn find(
        self,
        journal: &Arc<RecoveryJournal>,
        chain: &impl Chain,
    ) -> Result<Option<(VersionedUserOp, UserOperationReceipt)>, EngineError> {
        let window = journal
            .userop_poll_window(self.id, self.turn)
            .await
            .map_err(from_journal_error)?;
        let mut previous = None;
        for record in window {
            if record.chain_id != chain.chain_id()
                || record.entrypoint != self.entrypoint
                || self.sender.is_some_and(|sender| sender != record.sender)
                || record.nonce != self.nonce
            {
                return Err(error(
                    "Retained operation differs from admitted replay identity",
                ));
            }
            let hash = record.hash().map_err(from_journal_error)?;
            // The v0.6/v0.7 hash excludes the signature. Different wire
            // records can therefore share the same receipt.
            if self
                .queried
                .is_some_and(|old| old.as_ref() == hash.as_slice())
                || previous == Some(hash)
            {
                continue;
            }
            previous = Some(hash);
            let Some(receipt) = chain
                .bundler_client()
                .get_user_op_receipt(Bytes::copy_from_slice(hash.as_slice()))
                .await
                .map_err(|err| err.to_engine_bundler_error(chain))?
            else {
                continue;
            };
            if receipt.user_op_hash.as_ref() != hash.as_slice()
                || receipt.nonce != self.nonce
                || receipt.entry_point != self.entrypoint
                || receipt.sender != record.sender
            {
                return Err(error("Historical receipt differs from requested operation"));
            }
            return Ok(Some((record.user_operation, receipt)));
        }
        Ok(None)
    }
}
