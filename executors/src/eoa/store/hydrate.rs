use std::collections::{HashMap, HashSet};

use crate::eoa::{
    EoaExecutorStore, EoaTransactionRequest,
    store::{
        BorrowedTransaction, BorrowedTransactionData, NO_OP_TRANSACTION_ID,
        SubmittedNoopTransaction, SubmittedTransaction, SubmittedTransactionHydrated,
        TransactionStoreError, submitted::SubmittedTransactionDehydrated,
    },
};

pub trait Dehydrated<R> {
    type Hydrated;

    fn transaction_id(&self) -> &str;

    fn hydrate(self, required_data: R) -> Self::Hydrated;
}

#[derive(Debug, Clone)]
pub enum SubmittedTransactionHydrator {
    Noop,
    Real(Box<EoaTransactionRequest>),
}

impl Dehydrated<SubmittedTransactionHydrator> for SubmittedTransactionDehydrated {
    type Hydrated = SubmittedTransactionHydrated;

    fn transaction_id(&self) -> &str {
        &self.transaction_id
    }

    fn hydrate(self, required_data: SubmittedTransactionHydrator) -> SubmittedTransactionHydrated {
        match required_data {
            SubmittedTransactionHydrator::Noop => {
                SubmittedTransactionHydrated::Noop(SubmittedNoopTransaction {
                    nonce: self.nonce,
                    transaction_hash: self.transaction_hash,
                })
            }
            SubmittedTransactionHydrator::Real(request) => {
                SubmittedTransactionHydrated::Real(SubmittedTransaction {
                    data: self,
                    user_request: *request,
                })
            }
        }
    }
}

impl Dehydrated<EoaTransactionRequest> for BorrowedTransactionData {
    type Hydrated = BorrowedTransaction;

    fn transaction_id(&self) -> &str {
        &self.transaction_id
    }

    fn hydrate(self, required_data: EoaTransactionRequest) -> BorrowedTransaction {
        BorrowedTransaction {
            data: self,
            user_request: required_data,
        }
    }
}

impl EoaExecutorStore {
    pub async fn hydrate_all<D>(
        &self,
        dehydrated: Vec<D>,
    ) -> Result<Vec<D::Hydrated>, TransactionStoreError>
    where
        D: Dehydrated<EoaTransactionRequest>,
    {
        if dehydrated.is_empty() {
            return Ok(Vec::new());
        }

        let mut pipe = twmq::redis::pipe();

        for d in &dehydrated {
            pipe.hget(
                self.keys.transaction_data_key_name(d.transaction_id()),
                "user_request",
            );
        }

        let results: Vec<Option<String>> = pipe.query_async(&mut self.redis.clone()).await?;

        let mut hydrated = Vec::with_capacity(dehydrated.len());

        let mut deletion_pipe = twmq::redis::pipe();
        let pending_key = self.keys.pending_transactions_zset_name();
        let borrowed_key = self.keys.borrowed_transactions_hashmap_name();

        for (d, r) in dehydrated.into_iter().zip(results.iter()) {
            match r {
                Some(r) => {
                    hydrated.push(d.hydrate(serde_json::from_str::<EoaTransactionRequest>(r)?))
                }
                None => {
                    // delete this transaction entry from pending, borrowed, submitted
                    deletion_pipe.zrem(&pending_key, d.transaction_id());
                    deletion_pipe.hdel(&borrowed_key, d.transaction_id());
                    tracing::warn!(
                        "Transaction {} data was missing, deleting transaction from redis",
                        d.transaction_id()
                    );
                }
            }
        }

        if !deletion_pipe.is_empty() {
            deletion_pipe
                .query_async::<()>(&mut self.redis.clone())
                .await?;
        }

        Ok(hydrated)
    }

    pub async fn hydrate_all_submitted<D>(
        &self,
        dehydrated: Vec<D>,
    ) -> Result<Vec<D::Hydrated>, TransactionStoreError>
    where
        D: Dehydrated<SubmittedTransactionHydrator>,
    {
        if dehydrated.is_empty() {
            return Ok(Vec::new());
        }

        let mut unique_ids: Vec<&str> = Vec::new();
        let mut seen: HashSet<&str> = HashSet::new();
        for d in &dehydrated {
            let id = d.transaction_id();
            if id != NO_OP_TRANSACTION_ID && seen.insert(id) {
                unique_ids.push(id);
            }
        }

        let mut id_to_eoa_request = HashMap::with_capacity(unique_ids.len());
        if !unique_ids.is_empty() {
            let mut pipe = twmq::redis::pipe();
            for id in &unique_ids {
                pipe.hget(self.keys.transaction_data_key_name(id), "user_request");
            }

            let results: Vec<Option<String>> = pipe.query_async(&mut self.redis.clone()).await?;

            for (id, raw) in unique_ids.into_iter().zip(results.into_iter()) {
                let raw = raw.ok_or_else(|| TransactionStoreError::TransactionNotFound {
                    transaction_id: id.to_string(),
                })?;
                let request = serde_json::from_str::<EoaTransactionRequest>(&raw)?;
                id_to_eoa_request.insert(request.transaction_id.clone(), request);
            }
        }

        let mut hydrated = Vec::with_capacity(dehydrated.len());

        for d in dehydrated {
            let id = d.transaction_id();
            if id == NO_OP_TRANSACTION_ID {
                hydrated.push(d.hydrate(SubmittedTransactionHydrator::Noop));
                continue;
            }

            let request = id_to_eoa_request.get(id).ok_or_else(|| {
                TransactionStoreError::TransactionNotFound {
                    transaction_id: id.to_string(),
                }
            })?;

            hydrated.push(d.hydrate(SubmittedTransactionHydrator::Real(Box::new(
                request.clone(),
            ))));
        }

        Ok(hydrated)
    }
}
