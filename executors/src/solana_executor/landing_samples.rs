//! Optional evidence for a stalled bid. Never interpret another
//! transaction as evidence that one of ours has landed or can be replaced.
use super::landing_policy as policy;
use base64::{Engine, engine::general_purpose::STANDARD};
use engine_core::execution_options::solana::SolanaChainId;
use engine_solana_core::transaction::{decode_transaction_wire, validate_fresh_transaction};
use moka::future::Cache;
use solana_commitment_config::CommitmentConfig;
use solana_pubkey::Pubkey;
use solana_rpc_client::{
    nonblocking::rpc_client::RpcClient, rpc_client::GetConfirmedSignaturesForAddress2Config,
};
use solana_rpc_client_api::config::RpcTransactionConfig;
use solana_signature::Signature;
use solana_transaction_status_client_types::{
    EncodedTransaction, TransactionBinaryEncoding, TransactionConfirmationStatus,
    UiTransactionEncoding,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

type Sample = (u64, u64); // inclusion slot and signed micro-lamports per CU
const HISTORY: usize = 16;

#[derive(Clone)]
pub(super) struct Samples {
    recent: Cache<(SolanaChainId, Pubkey), Option<[Sample; 2]>>,
    capacity: Arc<Semaphore>,
}

impl Samples {
    pub fn new() -> Self {
        Self {
            recent: Cache::builder()
                .max_capacity(512)
                .time_to_live(Duration::from_millis(350))
                .build(),
            capacity: Arc::new(Semaphore::new(4)),
        }
    }

    pub async fn bid(
        &self,
        rpc: &RpcClient,
        chain: SolanaChainId,
        account: Pubkey,
        slot: u64,
    ) -> u64 {
        // Share one short lookup across all affected pool members. Cache
        // failures too, so an unsupported endpoint does not see a retry storm.
        self.recent
            .get_with((chain, account), async {
                let _permit = self.capacity.try_acquire().ok()?;
                tokio::time::timeout(Duration::from_millis(120), lookup(rpc, account, slot))
                    .await
                    .ok()
                    .flatten()
            })
            .await
            .map_or(0, |[a, b]| policy::confirmed_hint(slot, a, b))
    }
}

async fn lookup(rpc: &RpcClient, account: Pubkey, now: u64) -> Option<[Sample; 2]> {
    let list = rpc
        .get_signatures_for_address_with_config(
            &account,
            GetConfirmedSignaturesForAddress2Config {
                limit: Some(HISTORY),
                commitment: Some(CommitmentConfig::confirmed()),
                ..Default::default()
            },
        )
        .await
        .ok()?;
    if list.len() > HISTORY {
        return None;
    }
    let mut peers = list.into_iter().filter_map(|row| {
        if row.err.is_some()
            || !matches!(
                row.confirmation_status,
                Some(
                    TransactionConfirmationStatus::Confirmed
                        | TransactionConfirmationStatus::Finalized
                )
            )
            || now.checked_sub(row.slot).is_none_or(|age| age >= 4)
            || row
                .memo
                .is_some_and(|s| s.contains("ec:") || s.contains("thirdweb-engine:"))
        {
            return None;
        }
        Some((row.signature.parse::<Signature>().ok()?, row.slot))
    });
    let first = peers.next()?;
    let second = peers.find(|(sig, _)| *sig != first.0)?;
    let (a, b) = tokio::join!(sample(rpc, account, first), sample(rpc, account, second));
    Some([a?, b?])
}

async fn sample(
    rpc: &RpcClient,
    account: Pubkey,
    (signature, slot): (Signature, u64),
) -> Option<Sample> {
    let receipt = rpc
        .get_transaction_with_config(
            &signature,
            RpcTransactionConfig {
                commitment: Some(CommitmentConfig::confirmed()),
                encoding: Some(UiTransactionEncoding::Base64),
                max_supported_transaction_version: Some(0),
            },
        )
        .await
        .ok()?;
    let meta = receipt.transaction.meta?;
    if receipt.slot != slot || meta.err.is_some() || meta.status.is_err() {
        return None;
    }
    let EncodedTransaction::Binary(data, TransactionBinaryEncoding::Base64) =
        receipt.transaction.transaction
    else {
        return None;
    };
    if data.len() > 1232_usize.div_ceil(3) * 4 {
        return None;
    }
    let tx = decode_transaction_wire(&STANDARD.decode(data).ok()?).ok()?;
    validate_fresh_transaction(&tx).ok()?;
    let keys = tx.message.static_account_keys();
    let index = keys.iter().position(|k| *k == account)?;
    if tx.signatures.first() != Some(&signature) || !tx.message.is_maybe_writable(index, None) {
        return None;
    }
    tx.verify_and_hash_message().ok()?;
    let (mut units, mut price) = (None, None);
    for ix in tx.message.instructions() {
        let program = keys.get(usize::from(ix.program_id_index))?;
        if *program == spl_memo_interface::v3::id()
            && (ix.data.starts_with(b"ec:") || ix.data.starts_with(b"thirdweb-engine:"))
        {
            return None;
        }
        if solana_compute_budget_interface::check_id(program) {
            match ix.data.split_first()? {
                (2, bytes) if units.is_none() => {
                    units = Some(u32::from_le_bytes(bytes.try_into().ok()?))
                }
                (3, bytes) if price.is_none() => {
                    price = Some(u64::from_le_bytes(bytes.try_into().ok()?))
                }
                (2 | 3, _) => return None,
                _ => {}
            }
        }
    }
    // Ignore prices with no explicit unit limit or a claimed fee below
    // the price of the signed budget. The caller still enforces its own cap.
    let price = price?;
    policy::permitted(units?, price, meta.fee, None).then_some((slot, price))
}
