# Native integration qualification (#138)

Install matching base and native wheels plus the development and async dependencies.
The native extension is required when `rust-sync` or `rust-async` is requested;
missing wheels, missing targets and missing TLS fixtures fail the selected tests.
No native data request falls back to a Python SDK.

## Real targets and commands

The local Scylla target is the three-node `scylladb/scylla:2026.2.0` cluster in
`docker-compose.yml`. `make scylla-start` validates/generates the ignored TLS
fixture and starts the targets. The certificate helper also rotates old cached
CA:TRUE certificates, expiring certificates and mismatched key pairs. Restart
already-running Scylla containers after rotating their mounted certificate.
HTTPS tests always verify the endpoint; they never disable certificate checks.

Transactions use the pinned `amazon/dynamodb-local:3.3.2` image in the same
Compose file. It runs in memory with shared databases and telemetry disabled.
It can also be started separately with `docker compose up -d --wait dynamodb-local`.
The tests use dummy static credentials (`LOCALTESTKEY` / `local-test-secret`),
not a real AWS account. Its normal HTTP 400 at `/` is a valid readiness response.
Native `/localnodes` discovery returns no usable list on this target; the native
engine retains its configured seed and sends the real DynamoDB APIs directly.
There is no transaction proxy or transaction emulation.

```sh
# Set SCYLLA_VERSION to the actual image version for existing feature gates.
export SCYLLA_HOST=localhost SCYLLA_PORT=9998 SCYLLA_HTTPS_PORT=9999
export SCYLLA_VERSION=2026.2.0 DYNAMODB_LOCAL_HOST=localhost DYNAMODB_LOCAL_PORT=8000
export AWS_EC2_METADATA_DISABLED=true
uv run pytest tests/integration --timeout=120 \
  --integration-sync-backend=python --integration-sync-backend=rust \
  --contract-backend=python-sync --contract-backend=python-async \
  --contract-backend=rust-sync --contract-backend=rust-async \
  --junitxml=integration.xml
# Loopback fault/wire tests require OpenSSL on PATH and the installed extension.
uv run pytest native/tests/test_backend_failures.py --timeout=60
uv run pytest scripts/testing/test_scylla_certificate.py --timeout=60
```

For tests inside the Compose network, use the reachable service/IP addresses
instead of the host-published ports. Use the same source tree and matching wheel
for all runs. Full native startup qualification additionally requires the normal
wheel build context described in [STARTUP.md](../native/tests/STARTUP.md).
The final release qualification must build with the pinned native Rust toolchain
and complete all 20 supported interpreter/platform cells.

`--integration-sync-backend` repeats existing synchronous scenarios without
changing their assertions. Its default is Python. The shared
`--contract-backend` selection runs new scenarios over both sync and async
factories; its default is both Python factories. Both selections must be supplied
as above for complete integration qualification. The original suite remains
included in the full command.

## Transaction target limitation

Scylla `2026.2.0-0.20260618.ccb141ab3d0c` returns HTTP 400
`UnknownOperationException` with `Unsupported operation` for both transaction
APIs. `test_scylla_transaction_capability_is_explicit` requires that result from
all four backends. Successful transaction semantics are qualified against real
DynamoDB Local 3.3.2, following the accepted internal milestone target decision.
This establishes eight supported methods and transaction rejection parity on
this Scylla build; it does not claim successful Scylla transactions.

`test_transactions.py` requires real ConditionCheck/Put/Update/Delete success,
ordered TransactGet responses (including a missing item), nested/binary values,
conditional failure Items, ordered cancellation reasons, atomic rollback and
idempotent explicit request tokens, including mismatched-token errors.
[DynamoDB Local does not emit TransactionConflictException](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html).
The scripted four-backend contract covers PutItem conflict errors and ordered
TransactionConflict cancellation reasons from both transaction APIs. STANDARD
SDKs surface these HTTP 400 responses without automatic retries; the tests
require one request and RetryAttempts=0 with a two-attempt limit. Retryable server
failures are covered separately by native SDK retry tests. The scripted peer
supplies error bytes and faults, while the real targets establish service semantics.

## Applicability of the original 108 cases

The inventory below covers every original integration module at the #137 base.
A Python-specific case remains in the full run when its observable interface is
excluded from the native contract. Equivalent native behavior is tested through
real service operations and captured native wire traffic, without substituting
Python event hooks or SDK client introspection for evidence.

| Original module | Cases | Native coverage / retained Python-specific cases |
| --- | ---: | --- |
| `test_batch_transactions.py` | 4 | All existing batch cases parameterized over both sync factories; original file contained no transaction cases. New real transaction suite covers all four factories. |
| `test_composite_keys.py` | 8 | All cases parameterized, including explicit/auto-discovered HASH-key affinity with RANGE keys. |
| `test_key_affinity_operations.py` | 14 | All cases parameterized: NONE/read behavior, RMW/ANY_WRITE conditions, return values, batch reads and mixed writes. Native deterministic vote/tie/retry-node coverage is in `native/tests/test_operations.py`. |
| `test_sync_client.py` | 19 | New four-factory table/data/error/concurrency, compression, static-auth, verified TLS and scope scenarios cover the supported surface. Python helper distribution inspection, custom header whitelist and trust-all TLS remain Python-only. Factory/close/repeated-construction ownership has native lifecycle tests. |
| `test_async_client.py` | 9 | New four-factory workflows exercise concurrent reads, affinity through the sync cases plus native async operation routing tests, compression, optimized headers and lazy admin lifecycle. Native cancellation/concurrent close tests exercise real held requests. |
| `test_connection_reuse.py` | 11 | New native mTLS HTTP/1 peer checks equal connection IDs across serial requests with discovery held separately. Real HTTP/HTTPS workflows mix admin/data, paginate, batch and run concurrent reads; existing native operation tests cover concurrent metadata and dropped connections. Python event hooks/pool internals remain Python-only. |
| `test_request_compression.py` | 4 | Native raw wire proves threshold (small Get uncompressed, large Put gzip), decompressed bytes, static-credential signature over compressed bytes and optimized headers. New real compressed payload tests cover all four factories. Python wire-capture event hooks remain Python-only. |
| `test_response_compression.py` | 2 | Real gzip/deflate settings and large values over all four factories; native peer requires actual gzip/deflate decoding and preserved metadata. Existing Python tests continue asserting actual server encoding. |
| `test_header_optimization.py` | 3 | Native raw headers explicitly check filtered `amz-sdk-request`, retained custom agent and valid SigV4/session token with optimization on/off; real compressed authenticated data exercises both settings. Python event-hook capture remains Python-only. |
| `test_sdk_config.py` | 2 | Python `meta.config`, pool=37 and exact SDK identity are excluded. Native config tests reject nondefault pool and unsupported options before callbacks/network; native operation/wire tests enforce retries, timeouts, region/signature and configured agent. |
| `test_wrong_dc_rack.py` | 13 | Real four-factory valid DC/rack and explicit DC/cluster or rack/DC fallbacks. Native peer checks exact URL encoding, valid-empty fallback, denied-discovery retention, and initial seed exhaustion. Python Helper validation/query formatting and fail-on-exhaustion expectations remain unchanged. |
| `test_node_health.py` | 8 | Python Helper/node-client snapshots remain Python-only. Real concurrent workflows, native scoped discovery tests and operation tests cover refresh, failed candidates, retry nodes and cleanup; a denied refresh must retain a distinct previously discovered address. |
| `test_live_nodes.py` | 4 | Python Helper DNS/node-client/partition-key introspection is excluded. Native lifecycle/discovery tests assert GET `/localnodes`, scoped candidates and absence of topology system-table Scans; real native tables exercise schema discovery without Python transport. |
| `test_tls.py` | 7 | Custom session-cache and key-log controls are explicitly rejected by the native config contract. Verified native custom CA, client PEM/key, system/custom trust bundle freezing, failure/close cleanup and real HTTPS are covered separately. |
| **Total** | **108** | The full command also adds 26 native repetitions of existing cases and 60 new four-factory real-service cases: **194 cases**. |

## Explicit native expectations

Native discovery starts with seed nodes. A valid empty scoped list advances an
explicit fallback chain. HTTP errors, malformed lists or exhausted discovery
retain the previous snapshot, or initial seeds when no snapshot exists; HTTP 403
does not broaden the scope. Thus a native data call can still use its seed after
scope exhaustion, while the existing Python factory can raise
`NoNodesAvailableError`. Native tests prove both initial-seed and previous-snapshot
retention without changing Python behavior. Discovery never scans topology system
tables, even when topology/schema permissions are denied. Missing affinity schema
metadata uses normal routing while native DescribeTable discovery retries.

The pinned native optimizer filters `amz-sdk-request` but reinstalls an explicitly
configured `User-Agent`, matching Python's final configured-agent handler.
Native raw-wire tests verify this behavior with optimization enabled and disabled,
along with required SigV4/session-token headers. SDK-generated headers may differ.
The native node generator/coordinator ordering and Botocore's optional
`MaxAttemptsReached` annotation also retain the documented differences in
[native-compatibility.md](native-compatibility.md).

Native data calls run with Python SDK validators, serializers and both transports
patched to fail in the real parity/transaction scenarios. Values, empty/absent
members, service errors and retry metadata retain their original assertions.
Existing native operation tests additionally cover retry exhaustion, final-attempt
metadata, deadlines, disconnects, transaction conflicts, cancellation and caller
request ownership. Existing native facade tests cover all ten methods, native
paginators, mixed admin/data calls and concurrent close of held admin/data calls.

The private facade freezes CA/certificate/key bytes and its allowed callback once
at construction. Its lazy Python admin transport receives an explicit private
verify bundle with custom CAs and, when enabled, system roots. Legacy Python
factories still use their existing explicit `verify` option. Frozen files live
until delegate cleanup and are removed after close or failed native construction.
