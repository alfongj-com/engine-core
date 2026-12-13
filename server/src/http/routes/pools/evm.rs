use super::invalid;
use alloy::primitives::{Address, Bytes, U256};
use engine_core::{
    defs::{AddressDef, BytesDef, U256Def},
    error::EngineError,
    transaction::{InnerTransaction, TransactionTypeData},
};
use serde::Deserialize;

#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EvmPoolRequest {
    pub chain_id: u64,
    pub idempotency_key: String,
    pub transaction: PoolCall,
}

/// One call, transfer or creation. The pool owns sender and nonce selection.
/// Fee fields use integer wei. A caller-supplied gas limit is still validated.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PoolCall {
    #[schema(value_type = Option<AddressDef>)]
    to: Option<Address>,
    #[schema(value_type = BytesDef)]
    #[serde(default)]
    data: Bytes,
    #[schema(value_type = U256Def)]
    #[serde(default)]
    value: U256,
    gas_limit: Option<u64>,
    gas_price: Option<u128>,
    max_fee_per_gas: Option<u128>,
    max_priority_fee_per_gas: Option<u128>,
}

impl PoolCall {
    pub(super) fn resolve(self) -> Result<InnerTransaction, EngineError> {
        if self.to.is_none() && self.data.is_empty() {
            return Err(invalid(
                "A transaction without a recipient requires creation bytecode",
            ));
        }
        if self.gas_limit == Some(0) {
            return Err(invalid("gasLimit must be positive"));
        }
        let transaction_type_data = TransactionTypeData::from_fields(
            self.gas_price,
            self.max_fee_per_gas,
            self.max_priority_fee_per_gas,
            None,
        )
        .map_err(invalid)?;
        Ok(InnerTransaction {
            to: self.to,
            value: self.value,
            data: self.data,
            gas_limit: self.gas_limit,
            transaction_type_data,
        })
    }
}
