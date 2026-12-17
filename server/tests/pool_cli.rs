//! Exercise the installed CLI surface, including the no-overwrite path.
use serde_json::Value;
use std::{
    fs,
    path::PathBuf,
    process::{Command, Output},
};

struct PrivateDir(PathBuf);
impl PrivateDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("pool-cli-{}", rand::random::<u128>()));
        let mut dir = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dir.mode(0o700);
        }
        dir.create(&path).unwrap();
        Self(path)
    }
    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_engine-pool"))
            .current_dir(&self.0)
            .args(args)
            .output()
            .unwrap()
    }
    fn json(&self, args: &[&str]) -> Value {
        let result = self.run(args);
        assert!(result.status.success() && result.stderr.is_empty());
        serde_json::from_slice(&result.stdout).unwrap()
    }
}
impl Drop for PrivateDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn generate_verify_extend_and_never_overwrite_expose_public_members_only() {
    let dir = PrivateDir::new();
    let args = [
        "generate",
        "--name",
        "pay",
        "--out",
        "a.pool.json",
        "--evm",
        "2",
        "--solana",
        "2",
    ];
    let initial = dir.json(&args);
    assert_eq!(dir.json(&["inspect", "--file", "a.pool.json"]), initial);
    let bytes = fs::read(dir.0.join("a.pool.json")).unwrap();
    assert!(!dir.run(&args).status.success());
    for args in [
        vec![
            "generate",
            "--name",
            "pay",
            "--evm",
            "1",
            "--evm",
            "2",
            "--out",
            "bad.pool.json",
        ],
        vec!["generate", "--name", "pay", "--out", "bad.pool.json"],
        vec![
            "extend",
            "--name",
            "pay",
            "--out",
            "bad.pool.json",
            "--evm",
            "2",
        ],
        vec!["inspect", "--file", "a.pool.json", "--evm", "2"],
    ] {
        let output = dir.run(&args);
        assert!(!output.status.success() && output.stdout.is_empty());
        assert!(!dir.0.join("bad.pool.json").exists());
    }
    let expanded = dir.json(&[
        "extend",
        "--name",
        "pay",
        "--file",
        "a.pool.json",
        "--out",
        "b.pool.json",
        "--evm",
        "1",
    ]);
    assert_eq!(bytes, fs::read(dir.0.join("a.pool.json")).unwrap());
    let raw: Value = serde_json::from_slice(&fs::read(dir.0.join("b.pool.json")).unwrap()).unwrap();
    let public = expanded.to_string();
    for family in ["evm", "solana"] {
        let members = expanded[0][family].as_array().unwrap();
        assert_eq!(members.len(), if family == "evm" { 3 } else { 2 });
        for old in initial[0][family].as_array().unwrap() {
            assert!(members.contains(old));
        }
        for secret in raw["pools"][0][family].as_array().unwrap() {
            assert!(!public.contains(&secret.to_string()));
        }
    }
    // Private file and supplied key material must never appear in errors.
    fs::write(dir.0.join("broken.pool.json"), b"secret-must-not-escape").unwrap();
    let result = dir.run(&["inspect", "--file", "broken.pool.json"]);
    assert!(result.stdout.is_empty() && !result.status.success());
    assert!(!String::from_utf8_lossy(&result.stderr).contains("secret-must-not-escape"));
}

#[test]
fn all_three_help_screens_run_without_configuration_or_side_effects() {
    let dir = PrivateDir::new();
    for (binary, expected) in [
        (
            env!("CARGO_BIN_EXE_thirdweb-engine"),
            "--initialize-recovery",
        ),
        (env!("CARGO_BIN_EXE_engine-recovery"), "--new-namespace"),
        (env!("CARGO_BIN_EXE_engine-pool"), "extend"),
    ] {
        for option in ["--help", "-h"] {
            let output = Command::new(binary)
                .arg(option)
                .current_dir(&dir.0)
                .env_clear()
                .output()
                .unwrap();
            assert!(output.status.success() && output.stderr.is_empty());
            assert!(String::from_utf8(output.stdout).unwrap().contains(expected));
        }
    }
    for (binary, args) in [
        (
            env!("CARGO_BIN_EXE_thirdweb-engine"),
            &["--initialize-recovery", "--help"][..],
        ),
        (env!("CARGO_BIN_EXE_thirdweb-engine"), &["--unknown"]),
        (
            env!("CARGO_BIN_EXE_engine-recovery"),
            &["init", "--path", "--help"],
        ),
        (
            env!("CARGO_BIN_EXE_engine-recovery"),
            &["--help", "--path", "unused"],
        ),
    ] {
        let result = Command::new(binary)
            .args(args)
            .current_dir(&dir.0)
            .env_clear()
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&result.stderr).contains("panicked"));
    }
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 0);
}

#[test]
fn partial_rotation_uses_public_identities_and_preserves_other_pools() {
    let dir = PrivateDir::new();
    let a = dir.json(&[
        "generate", "--name", "pay", "--out", "a", "--evm", "3", "--solana", "2",
    ]);
    let b = dir.json(&[
        "add", "--name", "refund", "--file", "a", "--out", "b", "--evm", "1",
    ]);
    assert_eq!(b[0], a[0]);
    assert_eq!(b[1]["name"], "refund");
    let original = fs::read(dir.0.join("b")).unwrap();
    let evm = b[0]["evm"][1].as_str().unwrap();
    let sol = b[0]["solana"][0].as_str().unwrap();
    let lower = evm.to_ascii_lowercase();
    let other = b[1]["evm"][0].as_str().unwrap();
    for (command, extra) in [
        ("drain", vec!["--address", evm, "--address", &lower]),
        ("drain", vec!["--address", evm, "--address", other]),
        ("drain", vec!["--address", "secret-must-not-escape"]),
        ("drain", vec!["--address", sol, "--evm", "1"]),
        ("resume", vec!["--address", evm]),
        ("retire", vec!["--address", sol]),
        ("add", vec!["--evm", "1"]),
        ("extend", vec!["--address", evm, "--evm", "1"]),
        ("retire", vec![]),
    ] {
        let mut args = vec![command, "--file", "b", "--name", "pay", "--out", "bad"];
        args.extend(extra);
        let result = dir.run(&args);
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&result.stderr).contains("secret-must-not-escape"));
        assert!(!dir.0.join("bad").exists());
    }
    let mut args = [
        "drain",
        "--file",
        "b",
        "--name",
        "pay",
        "--address",
        &lower,
        "--address",
        sol,
        "--out",
        "paused",
    ];
    let paused = dir.json(&args);
    assert_eq!(dir.json(&["inspect", "--file", "paused"]), paused);
    assert_eq!(paused[1], b[1]);
    assert_eq!(paused[0]["evm"], b[0]["evm"]);
    assert_eq!(paused[0]["solana"], b[0]["solana"]);
    let draining = paused[0]["draining"].as_array().unwrap();
    assert_eq!(draining.len(), 2);
    assert!(draining.contains(&Value::from(evm)) && draining.contains(&Value::from(sol)));
    assert!(!dir.run(&args).status.success());
    args[2] = "paused";
    args[10] = "resumed";
    assert!(!dir.run(&args).status.success());
    args[0] = "resume";
    assert_eq!(dir.json(&args), b);
    let grown = dir.json(&[
        "extend", "--file", "paused", "--out", "grown", "--name", "pay", "--evm", "1",
    ]);
    assert_eq!(grown[0]["draining"], paused[0]["draining"]);
    assert_eq!(grown[1], b[1]);
    args[0] = "retire";
    args[10] = "retired";
    let retired = dir.json(&args);
    assert_eq!(retired[1], b[1]);
    assert!(retired[0].get("draining").is_none());
    for (family, address) in [("evm", evm), ("solana", sol)] {
        let expected: Vec<_> = b[0][family]
            .as_array()
            .unwrap()
            .iter()
            .filter(|a| *a != address)
            .cloned()
            .collect();
        assert_eq!(retired[0][family], Value::Array(expected));
    }
    assert_eq!(fs::read(dir.0.join("b")).unwrap(), original);
    assert_eq!(dir.json(&["inspect", "--file", "paused"]), paused);
}

#[test]
fn invalid_workers_stop_before_storage_or_intake_without_exposing_values() {
    let dir = PrivateDir::new();
    let config = dir.0.join("configuration");
    fs::create_dir(&config).unwrap();
    fs::write(
        config.join("server_base.yaml"),
        include_bytes!("../configuration/server_base.yaml"),
    )
    .unwrap();
    fs::write(
        config.join("server_production.yaml"),
        include_bytes!("../configuration/server_production.yaml"),
    )
    .unwrap();
    let journal = dir.0.join("must-not-open.db");
    for (field, value) in [
        ("WEBHOOK_WORKERS", "0"),
        ("EXTERNAL_BUNDLER_SEND_WORKERS", "0"),
        ("USEROP_CONFIRM_WORKERS", "0"),
        ("EOA_EXECUTOR_WORKERS", "0"),
        ("SOLANA_EXECUTOR_WORKERS", "0"),
        ("POLLING_INTERVAL_MS", "0"),
        ("LEASE_DURATION_SECONDS", "0"),
        ("LEASE_DURATION_SECONDS", "9007199254740992"),
        ("COMPLETED_TRANSACTION_TTL_SECONDS", "0"),
        ("COMPLETED_TRANSACTION_TTL_SECONDS", "18446744073709551615"),
        ("EOA_MAX_INFLIGHT", "secret-must-not-escape"),
        ("EOA_EXECUTOR_WORKERS", "secret-must-not-escape"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_thirdweb-engine"))
            .current_dir(&dir.0)
            .env_clear()
            .env("APP_ENVIRONMENT", "production")
            .env("APP__RECOVERY__JOURNAL_PATH", &journal)
            .env("APP__REDIS__URL", "redis://127.0.0.1:1/")
            .env(format!("APP__QUEUE__{field}"), value)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{field}");
        assert!(
            stderr
                .to_ascii_lowercase()
                .contains(&field.to_ascii_lowercase()),
            "{field}: {stderr}"
        );
        assert!(!stderr.contains("panicked") && !stderr.contains("secret-must-not-escape"));
        assert!(!journal.exists());
    }
}
