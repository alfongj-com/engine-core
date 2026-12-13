use alloy::{
    primitives::{Address, B256, ChainId, Keccak256, U256, address, keccak256},
    rpc::types::{PackedUserOperation, UserOperation},
};
use serde::{Deserialize, Serialize};

/// UserOp version enum
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum VersionedUserOp {
    V0_6(UserOperation),
    V0_7(PackedUserOperation),
}

pub const ENTRYPOINT_ADDRESS_V0_6: Address = address!("0x5FF137D4b0FDCD49DcA30c7CF57E578a026d2789"); // v0.6
pub const ENTRYPOINT_ADDRESS_V0_7: Address = address!("0x0000000071727De22E5E9d8BAf0edAc6f37da032"); // v0.7

/// Error type for UserOp operations
#[derive(
    Debug,
    Clone,
    thiserror::Error,
    serde::Serialize,
    serde::Deserialize,
    schemars::JsonSchema,
    utoipa::ToSchema,
)]
#[serde(tag = "type", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UserOpError {
    #[error("Unexpected error: {0}")]
    UnexpectedError(String),
}

#[inline]
fn update_abi_address(hasher: &mut Keccak256, addr: Address) {
    hasher.update([0u8; 12]);
    hasher.update(addr.as_slice());
}

#[inline]
fn update_abi_u256(hasher: &mut Keccak256, value: U256) {
    hasher.update(value.to_be_bytes::<32>());
}

#[inline]
fn hash_user_op_outer(inner_hash: B256, entrypoint: Address, chain_id: ChainId) -> B256 {
    let mut outer = Keccak256::new();
    outer.update(inner_hash.as_slice());
    update_abi_address(&mut outer, entrypoint);
    update_abi_u256(&mut outer, U256::from(chain_id));
    outer.finalize()
}

/// Compute UserOperation v0.6 hash
pub fn compute_user_op_v06_hash(
    op: &UserOperation,
    entrypoint: Address,
    chain_id: ChainId,
) -> Result<B256, UserOpError> {
    // Hash the byte fields first
    let init_code_hash = keccak256(&op.init_code);
    let call_data_hash = keccak256(&op.call_data);
    let paymaster_and_data_hash = keccak256(&op.paymaster_and_data);

    // Stream ABI-encoded static inner tuple (WITHOUT signature!) directly into Keccak256
    let mut inner = Keccak256::new();
    update_abi_address(&mut inner, op.sender);
    update_abi_u256(&mut inner, op.nonce);
    inner.update(init_code_hash.as_slice());
    inner.update(call_data_hash.as_slice());
    update_abi_u256(&mut inner, op.call_gas_limit);
    update_abi_u256(&mut inner, op.verification_gas_limit);
    update_abi_u256(&mut inner, op.pre_verification_gas);
    update_abi_u256(&mut inner, op.max_fee_per_gas);
    update_abi_u256(&mut inner, op.max_priority_fee_per_gas);
    inner.update(paymaster_and_data_hash.as_slice());

    Ok(hash_user_op_outer(inner.finalize(), entrypoint, chain_id))
}

/// Compute UserOperation v0.7 hash
pub fn compute_user_op_v07_hash(
    op: &PackedUserOperation,
    entrypoint: Address,
    chain_id: ChainId,
) -> Result<B256, UserOpError> {
    // Stream initCode hash directly from factory and factoryData without intermediate allocation
    let init_code_hash = match op.factory {
        Some(factory) => {
            let mut hasher = Keccak256::new();
            if factory != Address::ZERO {
                hasher.update(factory.as_slice());
            }
            if let Some(factory_data) = &op.factory_data {
                hasher.update(factory_data.as_ref());
            }
            hasher.finalize()
        }
        None => keccak256([]),
    };

    // Construct accountGasLimits
    let vgl_u128: u128 = op.verification_gas_limit.try_into().map_err(|_| {
        UserOpError::UnexpectedError("verification_gas_limit too large".to_string())
    })?;
    let cgl_u128: u128 = op
        .call_gas_limit
        .try_into()
        .map_err(|_| UserOpError::UnexpectedError("call_gas_limit too large".to_string()))?;

    let mut account_gas_limits_bytes = [0u8; 32];
    account_gas_limits_bytes[0..16].copy_from_slice(&vgl_u128.to_be_bytes());
    account_gas_limits_bytes[16..32].copy_from_slice(&cgl_u128.to_be_bytes());

    // Construct gasFees
    let mpfpg_u128: u128 = op.max_priority_fee_per_gas.try_into().map_err(|_| {
        UserOpError::UnexpectedError("max_priority_fee_per_gas too large".to_string())
    })?;
    let mfpg_u128: u128 = op
        .max_fee_per_gas
        .try_into()
        .map_err(|_| UserOpError::UnexpectedError("max_fee_per_gas too large".to_string()))?;

    let mut gas_fees_bytes = [0u8; 32];
    gas_fees_bytes[0..16].copy_from_slice(&mpfpg_u128.to_be_bytes());
    gas_fees_bytes[16..32].copy_from_slice(&mfpg_u128.to_be_bytes());

    // Stream paymasterAndData hash without intermediate allocation
    let paymaster_and_data_hash = match op.paymaster {
        Some(paymaster) => {
            let mut hasher = Keccak256::new();
            if paymaster != Address::ZERO {
                let pm_vgl_u128: u128 = op
                    .paymaster_verification_gas_limit
                    .unwrap_or_default()
                    .try_into()
                    .map_err(|_| {
                        UserOpError::UnexpectedError(
                            "paymaster_verification_gas_limit too large".to_string(),
                        )
                    })?;
                let pm_pogl_u128: u128 = op
                    .paymaster_post_op_gas_limit
                    .unwrap_or_default()
                    .try_into()
                    .map_err(|_| {
                        UserOpError::UnexpectedError(
                            "paymaster_post_op_gas_limit too large".to_string(),
                        )
                    })?;
                hasher.update(paymaster.as_slice());
                hasher.update(pm_vgl_u128.to_be_bytes());
                hasher.update(pm_pogl_u128.to_be_bytes());
            }
            if let Some(paymaster_data) = &op.paymaster_data {
                hasher.update(paymaster_data.as_ref());
            }
            hasher.finalize()
        }
        None => keccak256([]),
    };

    let call_data_hash = keccak256(&op.call_data);

    // Stream ABI-encoded static inner tuple directly into Keccak256
    let mut inner = Keccak256::new();
    update_abi_address(&mut inner, op.sender);
    update_abi_u256(&mut inner, op.nonce);
    inner.update(init_code_hash.as_slice());
    inner.update(call_data_hash.as_slice());
    inner.update(account_gas_limits_bytes);
    update_abi_u256(&mut inner, op.pre_verification_gas);
    inner.update(gas_fees_bytes);
    inner.update(paymaster_and_data_hash.as_slice());

    Ok(hash_user_op_outer(inner.finalize(), entrypoint, chain_id))
}

impl VersionedUserOp {
    /// Read the identity from the wire fields, independently of queue metadata.
    pub fn sender_and_nonce(&self) -> (Address, U256) {
        match self {
            Self::V0_6(op) => (op.sender, op.nonce),
            Self::V0_7(op) => (op.sender, op.nonce),
        }
    }

    pub fn hash(&self, chain_id: ChainId) -> Result<B256, UserOpError> {
        self.hash_with_custom_entrypoint(chain_id, self.default_entrypoint())
    }

    pub fn hash_with_custom_entrypoint(
        &self,
        chain_id: ChainId,
        entrypoint: Address,
    ) -> Result<B256, UserOpError> {
        match self {
            VersionedUserOp::V0_6(op) => compute_user_op_v06_hash(op, entrypoint, chain_id),
            VersionedUserOp::V0_7(op) => compute_user_op_v07_hash(op, entrypoint, chain_id),
        }
    }

    pub fn default_entrypoint(&self) -> Address {
        match self {
            VersionedUserOp::V0_6(_) => ENTRYPOINT_ADDRESS_V0_6,
            VersionedUserOp::V0_7(_) => ENTRYPOINT_ADDRESS_V0_7,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy::{core::sol_types::SolValue, primitives::Bytes};

    #[test]
    fn streaming_v06_hash_matches_abi_encode_reference() {
        let op = UserOperation {
            sender: address!("0x1111111111111111111111111111111111111111"),
            nonce: U256::from(42),
            init_code: Bytes::from_static(&[0xaa, 0xbb, 0xcc]),
            call_data: Bytes::from_static(&[0x12, 0x34, 0x56, 0x78]),
            call_gas_limit: U256::from(100_000),
            verification_gas_limit: U256::from(200_000),
            pre_verification_gas: U256::from(50_000),
            max_fee_per_gas: U256::from(2_000_000_000u64),
            max_priority_fee_per_gas: U256::from(1_000_000_000u64),
            paymaster_and_data: Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef]),
            signature: Bytes::from_static(&[0xff; 65]),
        };
        let chain_id = 137;
        let inner = (
            op.sender,
            op.nonce,
            keccak256(&op.init_code),
            keccak256(&op.call_data),
            op.call_gas_limit,
            op.verification_gas_limit,
            op.pre_verification_gas,
            op.max_fee_per_gas,
            op.max_priority_fee_per_gas,
            keccak256(&op.paymaster_and_data),
        )
            .abi_encode();
        let expected = keccak256(
            (
                keccak256(&inner),
                ENTRYPOINT_ADDRESS_V0_6,
                U256::from(chain_id),
            )
                .abi_encode(),
        );

        let actual = compute_user_op_v06_hash(&op, ENTRYPOINT_ADDRESS_V0_6, chain_id).unwrap();
        assert_eq!(actual, expected);
        assert_eq!(VersionedUserOp::V0_6(op).hash(chain_id).unwrap(), expected);
    }

    #[test]
    fn streaming_v07_hash_matches_abi_encode_reference_across_factory_and_paymaster_variants() {
        let cases = [
            (
                Some(address!("0x2222222222222222222222222222222222222222")),
                Some(Bytes::from_static(&[1, 2, 3])),
                Some(address!("0x3333333333333333333333333333333333333333")),
                Some(U256::from(11_000)),
                Some(U256::from(22_000)),
                Some(Bytes::from_static(&[4, 5, 6, 7])),
            ),
            (
                Some(Address::ZERO),
                Some(Bytes::from_static(&[9, 8])),
                Some(Address::ZERO),
                None,
                None,
                Some(Bytes::from_static(&[7, 6])),
            ),
            (None, None, None, None, None, None),
        ];

        for (factory, factory_data, paymaster, pm_vgl, pm_pogl, paymaster_data) in cases {
            let op = PackedUserOperation {
                sender: address!("0x1111111111111111111111111111111111111111"),
                nonce: U256::from(7),
                factory,
                factory_data: factory_data.clone(),
                call_data: Bytes::from_static(&[0xca, 0xfe]),
                call_gas_limit: U256::from(123_456),
                verification_gas_limit: U256::from(654_321),
                pre_verification_gas: U256::from(21_000),
                max_fee_per_gas: U256::from(5_000_000_000u64),
                max_priority_fee_per_gas: U256::from(1_500_000_000u64),
                paymaster,
                paymaster_verification_gas_limit: pm_vgl,
                paymaster_post_op_gas_limit: pm_pogl,
                paymaster_data: paymaster_data.clone(),
                signature: Bytes::from_static(&[0x11; 65]),
            };

            let init_code: Bytes = match factory {
                Some(f) if f != Address::ZERO => [&f[..], &factory_data.unwrap_or_default()[..]]
                    .concat()
                    .into(),
                Some(_) => factory_data.unwrap_or_default(),
                None => Bytes::default(),
            };
            let paymaster_and_data: Bytes = match paymaster {
                Some(p) if p != Address::ZERO => {
                    let v: u128 = pm_vgl.unwrap_or_default().try_into().unwrap();
                    let po: u128 = pm_pogl.unwrap_or_default().try_into().unwrap();
                    [
                        &p[..],
                        &v.to_be_bytes()[..],
                        &po.to_be_bytes()[..],
                        &paymaster_data.unwrap_or_default()[..],
                    ]
                    .concat()
                    .into()
                }
                Some(_) => paymaster_data.unwrap_or_default(),
                None => Bytes::default(),
            };
            let mut agl = [0u8; 32];
            agl[0..16].copy_from_slice(&654_321u128.to_be_bytes());
            agl[16..32].copy_from_slice(&123_456u128.to_be_bytes());
            let mut gf = [0u8; 32];
            gf[0..16].copy_from_slice(&1_500_000_000u128.to_be_bytes());
            gf[16..32].copy_from_slice(&5_000_000_000u128.to_be_bytes());

            let chain_id = 8453;
            let inner = (
                op.sender,
                op.nonce,
                keccak256(&init_code),
                keccak256(&op.call_data),
                B256::from(agl),
                op.pre_verification_gas,
                B256::from(gf),
                keccak256(&paymaster_and_data),
            )
                .abi_encode();
            let expected = keccak256(
                (
                    keccak256(&inner),
                    ENTRYPOINT_ADDRESS_V0_7,
                    U256::from(chain_id),
                )
                    .abi_encode(),
            );

            let actual = compute_user_op_v07_hash(&op, ENTRYPOINT_ADDRESS_V0_7, chain_id).unwrap();
            assert_eq!(actual, expected);
            assert_eq!(VersionedUserOp::V0_7(op).hash(chain_id).unwrap(), expected);
        }
    }
}
