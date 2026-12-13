//! UserOperationEvent has two indexed address words after its signature and
//! operation hash, followed by four ABI words in the log body. Compare every
//! byte, including padding. Partial or extended words are not valid evidence.

pub(super) struct Outcome {
    pub sender: [u8; 20],
    pub paymaster: [u8; 20],
    pub nonce: [u8; 32],
    pub success: bool,
    pub gas_cost: [u8; 32],
    pub gas_used: [u8; 32],
}

impl Outcome {
    pub(super) fn matches(&self, sender: &[u8; 32], paymaster: &[u8; 32], data: &[u8]) -> bool {
        sender[..12] == [0; 12]
            && sender[12..] == self.sender
            && paymaster[..12] == [0; 12]
            && paymaster[12..] == self.paymaster
            && data.len() == 128
            && data[..32] == self.nonce
            && data[32..63] == [0; 31]
            && data[63] == u8::from(self.success)
            && data[64..96] == self.gas_cost
            && data[96..] == self.gas_used
    }
}
