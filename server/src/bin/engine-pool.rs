//! Offline pool provisioning. Only public identities are printed.
use engine_core::pools::SignerPools;
use std::{collections::BTreeMap, path::Path};

const HELP: &str =
    "Create, extend or inspect local signer pools. Keep each file private and backed up.
Only public addresses are printed. No chain or RPC access is needed.

  engine-pool generate --name payments --evm 4 --solana 4 --out payments.pool.json
  engine-pool inspect --file payments.pool.json
  engine-pool extend --file payments.pool.json --name payments --evm 2 --out next.pool.json

Counts are additions. Omit an unused chain family. Output paths must be new.";

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next();
    let command = match command.as_deref().and_then(|x| x.to_str()) {
        Some("generate") => "generate",
        Some("inspect") => "inspect",
        Some("extend") => "extend",
        Some("--help" | "-h") | None => {
            println!("{HELP}");
            return Ok(());
        }
        _ => anyhow::bail!("Unknown command. Run engine-pool --help"),
    };
    let mut flags = BTreeMap::new();
    while let Some(flag) = args.next() {
        let Some(flag @ ("--name" | "--file" | "--out" | "--evm" | "--solana")) = flag.to_str()
        else {
            anyhow::bail!("Unknown option. Run engine-pool --help");
        };
        let value = args
            .next()
            .ok_or_else(|| anyhow::anyhow!("Missing option value"))?;
        anyhow::ensure!(
            !value.as_encoded_bytes().starts_with(b"--")
                && flags.insert(flag.to_owned(), value).is_none(),
            "Missing or duplicate option"
        );
    }
    let source = flags.get("--file").map(Path::new);
    let public = if command == "inspect" {
        anyhow::ensure!(flags.len() == 1, "inspect only accepts --file");
        SignerPools::read(source.ok_or_else(|| anyhow::anyhow!("--file is required"))?)?.addresses()
    } else {
        anyhow::ensure!(
            (command == "extend") == source.is_some(),
            "Only extend requires an existing --file"
        );
        let count = |flag| match flags.get(flag) {
            None => Ok(0),
            Some(value) => value
                .to_str()
                .and_then(|value| value.parse::<usize>().ok())
                .ok_or_else(|| anyhow::anyhow!("Expected a nonnegative signer count")),
        };
        let name = flags
            .get("--name")
            .and_then(|x| x.to_str())
            .ok_or_else(|| anyhow::anyhow!("--name is required"))?;
        let output = flags
            .get("--out")
            .ok_or_else(|| anyhow::anyhow!("--out is required"))?;
        SignerPools::generate(
            Path::new(output),
            name,
            count("--evm")?,
            count("--solana")?,
            source,
        )?
    };
    println!("{}", serde_json::to_string_pretty(&public)?);
    Ok(())
}
