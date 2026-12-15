//! Offline pool provisioning. Only public identities are printed.
use engine_core::pools::{MemberChange, SignerPools};
use std::{collections::BTreeMap, path::Path};

const HELP: &str =
    "Manage local signer pools offline. Keep each private file backed up.
Only public addresses are printed. Every output path must be new.
Use a private directory (0700) on a local Unix filesystem.

  engine-pool generate --name payments --evm 4 --solana 4 --out payments.pool.json
  engine-pool inspect --file payments.pool.json
  engine-pool extend --file payments.pool.json --name payments --evm 2 --out next.pool.json
  engine-pool add --file payments.pool.json --name refunds --solana 2 --out both.pool.json
  engine-pool drain --file payments.pool.json --name payments --address PUBLIC_KEY --out paused.pool.json
  engine-pool resume --file paused.pool.json --name payments --address PUBLIC_KEY --out restored.pool.json
  engine-pool retire --file paused.pool.json --name payments --address PUBLIC_KEY --out smaller.pool.json

Counts are additions. Omit unused families. Repeat --address for multiple members.
Drain stops fresh assignments after restart. Resume or retire a draining member.
Retire only after its work settles. Offline commands cannot check the journal.";

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args_os().skip(1);
    let command = args.next();
    let command = match command.as_deref().and_then(|x| x.to_str()) {
        Some(
            command @ ("generate" | "inspect" | "extend" | "add" | "drain" | "resume" | "retire"),
        ) => command,
        Some("--help" | "-h") if args.next().is_none() => {
            println!("{HELP}");
            return Ok(());
        }
        None if command.is_none() => {
            println!("{HELP}");
            return Ok(());
        }
        _ => anyhow::bail!("Unknown command. Run engine-pool --help"),
    };
    let action = match command {
        "drain" => Some(MemberChange::Drain),
        "resume" => Some(MemberChange::Resume),
        "retire" => Some(MemberChange::Retire),
        _ => None,
    };
    let mut flags = BTreeMap::new();
    let mut addresses = Vec::new();
    while let Some(flag) = args.next() {
        let Some(flag @ ("--name" | "--file" | "--out" | "--evm" | "--solana" | "--address")) =
            flag.to_str()
        else {
            anyhow::bail!("Unknown option. Run engine-pool --help");
        };
        let value = args
            .next()
            .ok_or_else(|| anyhow::anyhow!("Missing option value"))?;
        anyhow::ensure!(
            !value.as_encoded_bytes().starts_with(b"--"),
            "Missing option value"
        );
        if flag == "--address" {
            anyhow::ensure!(
                action.is_some(),
                "Use --address with drain, resume or retire"
            );
            addresses.push(
                value
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("Invalid public address"))?,
            );
        } else {
            anyhow::ensure!(
                flags.insert(flag.to_owned(), value).is_none(),
                "Duplicate option"
            );
        }
    }
    let source = flags.get("--file").map(Path::new);
    let existing = || source.ok_or_else(|| anyhow::anyhow!("--file is required"));
    let public = if command == "inspect" {
        anyhow::ensure!(flags.len() == 1, "inspect only accepts --file");
        SignerPools::read(existing()?)?.addresses()
    } else {
        let name = flags
            .get("--name")
            .and_then(|x| x.to_str())
            .ok_or_else(|| anyhow::anyhow!("--name is required"))?;
        let output = flags
            .get("--out")
            .map(Path::new)
            .ok_or_else(|| anyhow::anyhow!("--out is required"))?;
        if let Some(change) = action {
            let source = existing()?;
            anyhow::ensure!(
                flags.len() == 3 && !addresses.is_empty(),
                "Use --name, --file, --out and at least one --address"
            );
            SignerPools::change_members(output, name, source, change, &addresses)?
        } else {
            let count = |flag| match flags.get(flag) {
                None => Ok(0),
                Some(value) => value
                    .to_str()
                    .and_then(|value| value.parse::<usize>().ok())
                    .ok_or_else(|| anyhow::anyhow!("Expected a nonnegative signer count")),
            };
            let (evm, solana) = (count("--evm")?, count("--solana")?);
            if command == "add" {
                SignerPools::add(output, name, evm, solana, existing()?)?
            } else {
                anyhow::ensure!(
                    (command == "extend") == source.is_some(),
                    "Use --file for extend and omit it for generate"
                );
                SignerPools::generate(output, name, evm, solana, source)?
            }
        }
    };
    println!("{}", serde_json::to_string_pretty(&public)?);
    Ok(())
}
