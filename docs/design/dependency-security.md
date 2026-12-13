# Signing dependency security

## Decision

Use released RustCrypto k256 0.14 / crypto-bigint >=0.7.6 and LRU >=0.18.2.
These fix [RUSTSEC-2026-0387](https://rustsec.org/advisories/RUSTSEC-2026-0387.html)
and [RUSTSEC-2026-0253](https://rustsec.org/advisories/RUSTSEC-2026-0253.html).
Alloy's published compatible versions still select the older crypto stack.
Until upstream releases compatible fixes, pin these small compatibility forks:

- [Alloy patch](https://github.com/alfongj-com/alloy/compare/v1.8.3...12003e896f89eb9c9263102a5d7c9ec58fb113b9):
  dependency/API migration; current LRU; remove unsupported Turnkey/YubiHSM
  feature graphs. Neither backend is exposed by Engine. The compatibility changes
  also adapt low-S normalization to the new return type, parse Anvil keys with
  `from_slice`, and preserve the rand 0.8 API by rejection-sampling 32-byte keys
  with the caller's CSPRNG and zeroizing temporary bytes. They do not use modulo
  reduction or change signing bytes for existing keys.
- [Alloy primitives patch](https://github.com/alfongj-com/alloy-core/compare/v1.7.3...36b85284347fcc45158f120e201492d3634acde8):
  k256 dependency and SEC1 point-trait rename, following upstream core PR #1147.

The Alloy fixes require no local cryptographic arithmetic, advisory exceptions
or version disguises.
Solana uses modular host-side types. The worker takes transaction status
types directly from the RPC client's type crate. This keeps the validator
account decoder, unrelated SPL proof generators and the interactive progress
display out of the engine. KMS receives an explicit credential provider and
region, so the build also omits interactive SSO and external credential
process support. The SDK still uses Tokio and its default HTTPS transport.

Full commit pins protect source identity, not hosting availability. Production
builds must retain their verified dependency sources in a mirror or vendor
snapshot with `Cargo.lock`. `cargo vendor --locked --versioned-dirs` supplies the
source configuration; verify that snapshot with an offline `cargo build --frozen`
before retaining it as a build artifact. Discovery tags must never replace the
full `rev` pins. Both forks have an `engine-security-2026-11-08` discovery tag;
complete Git source bundles for the pinned revisions are retained with the local
review evidence independently of GitHub. Unused GCP signer features add lockfile
entries without compiling them; they remain outside Engine's qualified backends.

## Compatibility and removal

Retained signed bytes remain authoritative. An upgrade may never re-sign an
unknown transaction to accommodate a dependency change. Environment keys use
native secp256k1; AWS signature decoding/recovery uses fixed upstream RustCrypto.
Validate published wire vectors, low-S recovery, hash boundaries, full functional
suites and cross-binary crash/replay before changing these pins.

Replace both forks once maintained upstream releases pass those checks and
`cargo audit` reports no vulnerabilities or unsoundness. The lockfile uses
`ecdsa` 0.17.1 and `pin-project-lite` 0.2.19 to replace withdrawn releases.
The dependency audit still flags bincode (two versions), chrono, derivative,
paste and pin-utils as unmaintained.

## Temporary Solana audit exception

The Rust correctness workflow accepts
[RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620) only when
the lockfile contains a single `curve25519-dalek` version at 4.1.3 and the
compiler is the pinned stable Rust 1.98.1. The affected AVX-512 backend for
that crate version is built on nightly Rust. The audit continues to gate CI
on every other vulnerability. Remove the exception once Solana can resolve
`curve25519-dalek` 5.1.0 or later.
[AAO-268](https://linear.app/a-a-o/issue/AAO-268/upgrade-solanas-curve25519-dependency-and-remove-the-engine-core-audit)
