//! Disposable load generator for scripts/solana_landing.py. No network access,
//! key files or external signing input. Only emits zero-value transfers with
//! a long, unique memo so the local validator does real competing work.
use base64::{Engine, engine::general_purpose::STANDARD};
use engine_solana_core::transaction::encode_transaction_wire;
use solana_compute_budget_interface::ComputeBudgetInstruction as Budget;
use solana_keypair::Keypair;
use solana_message::{VersionedMessage, v0};
use solana_pubkey::Pubkey;
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use std::io::{self, BufRead, Write};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let payer = Keypair::new();
    let mut output = io::BufWriter::new(io::stdout().lock());
    writeln!(output, "{}", payer.pubkey())?;
    output.flush()?;
    let mut sequence = 0u64;
    for line in io::stdin().lock().lines() {
        let line = line?;
        let fields = line.split_whitespace().collect::<Vec<_>>();
        let [hash, recipient, count, price, limit, length] = fields.as_slice() else {
            return Err("expected hash, recipient, count, price, limit, memo length".into());
        };
        let hash = hash.parse()?;
        let recipient: Pubkey = recipient.parse()?;
        let count: u32 = count.parse()?;
        let length: usize = length.parse()?;
        if !(20..=900).contains(&length) || !(1..=1024).contains(&count) {
            return Err("unbounded batch".into());
        }
        let limit = Budget::set_compute_unit_limit(limit.parse()?);
        let price = Budget::set_compute_unit_price(price.parse()?);
        let transfer =
            solana_system_interface::instruction::transfer(&payer.pubkey(), &recipient, 0);
        for _ in 0..count {
            sequence += 1;
            let memo = format!("{sequence:0length$}");
            let instructions = [
                limit.clone(),
                price.clone(),
                transfer.clone(),
                spl_memo_interface::instruction::build_memo(
                    &spl_memo_interface::v3::id(),
                    memo.as_bytes(),
                    &[],
                ),
            ];
            let message = VersionedMessage::V0(v0::Message::try_compile(
                &payer.pubkey(),
                &instructions,
                &[],
                hash,
            )?);
            let transaction = VersionedTransaction {
                signatures: vec![payer.sign_message(&message.serialize())],
                message,
            };
            writeln!(
                output,
                "{}",
                STANDARD.encode(encode_transaction_wire(&transaction)?)
            )?;
        }
        output.flush()?;
    }
    Ok(())
}
