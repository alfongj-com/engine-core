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
