# Shared HTTP response contract check

Run from the repository root:

```sh
python3 tools/check-api-contracts.py
```

This runs the Rust response comparison and the targeted existing TypeScript runtime validators. It does not rewrite fixtures, install packages, access the network, start a service listener, or generate a client. Cargo may build its normal test artifacts. A stale fixture stops the check before the frontend step.

For an intentional DTO change:

```sh
python3 tools/check-api-contracts.py --update
```

Rust serializes actual production DTOs into an exclusive temporary candidate, then Vitest checks that candidate. Only an accepted candidate replaces `tests/resources/api-contracts-v1.json`; the tool prints a reviewable diff and rechecks Rust. A frontend rejection leaves the checked-in fixture unchanged. Review the diff even when both checks pass: compatibility is a product decision, not automatic permission to change the API. `schemaVersion: 1` versions the fixture envelope, not the public API.

`contract_tests::api_contract_export_candidate` is one explicitly ignored tooling test, not an unexecuted behavior test. The update tool runs it with `--ignored --exact` and `RBITTORRENT_API_CONTRACT_OUTPUT`; ordinary tests never write expected files. To export manually, the output path must not exist. `RBITTORRENT_API_CONTRACT_INPUT` selects a candidate for the isolated frontend test; the default unified command strips inherited overrides so they cannot bypass checked-in fixture validation.

Coverage:

- Torrent summary/detail: seven statuses, retry/error fields, both stop reasons, omitted optionals, null/filled download path, all four source/protocol values, empty/full nested collections. Production `From<TorrentTaskSnapshot>` is exercised before serialization.
- Peers: both directions, null and all four transports, null/filled client and inventory, all telemetry fields; nested tracker status/source and diagnostics source/status variants.
- Settings, health, auth status/login: existing Rust response types built by `cfg(test)` helpers only; no production visibility or validation changes. Deterministic synthetic token is not a credential.
- Traffic: the real router response, with only the two process-global counter **values** normalized to zero after asserting their unsigned numeric types. Additional/renamed fields are not stripped and trigger drift.
- Discovery: 48 version × status × observation-source rows, empty/full pages and detail files, five bootstrap outcomes and all stages, null/filled diagnostics. Collector booleans and null/filled limits, including maximum permitted safe integer/u32 limits.
- Rust comparison catches any checked-in field/value/enum/null/omission drift. Frontend positive cases use that exact file. Per-field mutations reject wrong types, absent mandatory properties and illegal nulls; explicit enum/range and cross-field invariant mutations cover semantic checks. Coverage assertions prevent silently empty or reduced fixture families.

Boundaries: This is serialization-to-parser compatibility, not request/authorization/routing lifecycle coverage or proof that every constructed diagnostic combination occurs in a real session. It does not generate endpoint request DTOs, define a formal JSON schema, enforce arbitrary unknown-property rejection in production, or prove every u64 is safely representable by JavaScript. The web-owned backend catalogue `isBackend` has no Rust service DTO and remains in its existing frontend tests. Static string vocabularies require explicit matrix maintenance when intentionally expanded. All production HTTP and validator rules remain unchanged.

Tool control-flow tests (no Cargo/npm execution):

```sh
python3 tools/test_check_api_contracts.py
```
