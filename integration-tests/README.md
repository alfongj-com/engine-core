# Integration tests

Run the signing tests from the repository root with disposable keys. They
need no funded wallet, AWS account or RPC endpoint.

```sh
cargo test --locked -p engine-integration-tests
cargo test --locked -p engine-core --test solana_signing
```

The [EVM tests](tests/signing.rs) check recovered identities, EIP-191
encoding, transaction fields, queued credentials and ERC-4337 account
digests. Independent fixtures cover the [reviewed account profiles](../docs/design/userop-signing.md).
Deployed-account validation needs a separate network test.

The [Solana tests](../core/tests/solana_signing.rs) exercise Ed25519 signing
and serialized transactions. See [local testing](../LOCAL_TESTING.md) for
the Redis, HTTP and validator suites.
