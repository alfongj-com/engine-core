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
    /// tx_data is keyed by ID across the entire execution namespace. Its
    /// owner must also match the wallet-specific queue from which we read.
    /// A read is never authorized to remove a reservation. Leave partial or
    /// inconsistent evidence in place and let the operator reconcile it.
    pub(super) fn required_request(
        &self,
        id: &str,
        raw: Option<&str>,
    ) -> Result<EoaTransactionRequest, TransactionStoreError> {
        let raw = raw.ok_or_else(|| TransactionStoreError::TransactionNotFound {
            transaction_id: id.to_string(),
        })?;
        let request: EoaTransactionRequest = serde_json::from_str(raw)?;
        if request.transaction_id != id
            || request.from != self.keys.eoa
            || request.chain_id != self.keys.chain_id
        {
            return Err(TransactionStoreError::TransactionConflict {
                transaction_id: id.to_string(),
            });
        }
        Ok(request)
    }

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

        dehydrated
            .into_iter()
            .zip(results)
            .map(|(d, r)| {
                let request = self.required_request(d.transaction_id(), r.as_deref())?;
                Ok(d.hydrate(request))
            })
            .collect()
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

            for (id, raw) in unique_ids.into_iter().zip(results) {
                let request = self.required_request(id, raw.as_deref())?;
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
