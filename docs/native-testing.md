# Trying the internal Rust backend

This unsupported opt-in backend uses an additional CI wheel. Ordinary installs
and public factories continue to use Python. There is no native extra or public
native package release. CI artifacts in this public repository are not private.

## Install a matching pair of wheels

Choose a successful CI run for the exact source commit you want to evaluate.
Download `native-base`, `native-cell-<python>-<platform>` and `native-complete`
from that same run. `native-summary.json` must report the complete 20-cell
`internal-native` matrix and its required Linux integration cohorts. Match the
standard GIL-enabled CPython version and platform: 3.10–3.14, Linux manylinux
x86_64, macOS Intel/ARM64 or Windows MSVC x86_64. Linux ARM64, free-threaded
Python, subinterpreters and clients inherited after fork are outside this scope.

Compare the wheel SHA-256 values with the same-run build/installation receipts
and summary. On trusted push builds, also download the complete attestation
bundle and verify each wheel and its receipts against that run's workflow source:

```sh
gh attestation verify /path/to/downloaded.whl \
  --bundle /path/to/native-attestation.sigstore.json \
  --repo scylladb/alternator-client-python \
  --signer-workflow scylladb/alternator-client-python/.github/workflows/native.yml \
  --source-digest FULL_WORKFLOW_COMMIT_SHA --source-ref refs/heads/main \
  --deny-self-hosted-runners
```

Use the actual trusted run's workflow commit and ref; a prepared source commit
can differ from the workflow commit, so also compare the source commit in the
same-run matrix/build receipts. Repeat verification for the base wheel and JSON
receipts/summary. PR artifacts do not receive trusted push attestations. `release_qualified: false` is intentional for this milestone.
A successful local build alone does not establish platform matrix qualification.

```sh
python -m venv /tmp/native-try
. /tmp/native-try/bin/activate
python -m pip install '/path/to/alternator_client-<version>-py3-none-any.whl[async]'
python -m pip install /path/to/alternator_client_rust_backend-<matching-tags>.whl
python -I -c 'import alternator, _alternator_rust; print(alternator.__version__, _alternator_rust.__version__)'
```

Use a new environment and install outside a source checkout. The installation
requires no Rust compiler. Both wheels must have the same package version and
come from the same source/run; matching version strings alone are insufficient.
On Windows, activate `Scripts\\activate` instead. No `maturin develop` is needed.

## Select the private factories explicitly

```python
from alternator import Config, Auth
from alternator._experimental.rust import client

config = Config(seed_hosts=["127.0.0.1"], port=9998)
with client(config, auth=Auth.disabled()) as db:
    print(db.get_item(TableName="example", Key={"pk": {"S": "key"}}))
```

```python
from alternator._experimental.rust.async_client import client

async def read(config):
    async with client(config, auth=Auth.disabled()) as db:
        return await db.get_item(TableName="example", Key={"pk": {"S": "key"}})
```

The sync module exposes `create_client`, `close_client`, and `client`; the async
module exposes async equivalents with those same names. Always close clients,
preferably with the context managers. Async clients belong to the loop that
created them. Close is idempotent and cancels outstanding work, but cancellation
cannot reverse a write already accepted by the server. Missing/incompatible
native wheels raise clear import errors; data failures never fall back to Python.

Ten data methods use Rust: `get_item`, `put_item`, `update_item`, `delete_item`,
`query`, `scan`, `batch_get_item`, `batch_write_item`, `transact_get_items`, and
`transact_write_items`. Admin operations use lazy Python delegates; query/scan
paginators invoke the native methods. Boto3 resources, event hooks, arbitrary
`boto_kwargs`, PartiQL and exact boto3 identity are excluded. Supported settings
and native defaults are listed in [the compatibility manifest](native-compatibility.md).
Unsupported nondefault settings fail during construction.

Permit HTTP `GET /localnodes` on the configured seeds and discovered peers,
including scoped discovery queries. Restrict those endpoints consistently with
your deployment; the native client does not scan system tables for topology.
Data operations need their normal table permissions. Automatic partition-key
schema lookup can require `DescribeTable`; provide explicit key mappings when
needed. Python admin methods need their normal admin permissions. Use verified
TLS with configured CA/client certificates for secured endpoints.

Scylla 2026.2 rejects the transaction APIs. Transaction success is separately
tested on DynamoDB Local; see [integration qualification](native-integration.md).
Do not infer transaction support from successful nontransactional calls.

## Reproduce the measurements

Start the disposable three-node targets with `make scylla-start`. Install the
same-run wheels and async dependencies in a fresh environment, then run the
tracked script from that commit:

```sh
SCYLLA_HOST=localhost SCYLLA_PORT=9998 AWS_EC2_METADATA_DISABLED=true \
  python -I scripts/native/benchmark.py run --output /tmp/native-bench \
  --commit FULL_SOURCE_SHA --run-id RUN_ID
```

Run on Linux for `/proc` RSS and process CPU measurements. The runner uses
unsigned HTTP against the disposable local cluster, creates uniquely named
benchmark tables, and deletes them in `finally`. Do not target production.
It seeds a fixed 256-key dataset per payload size, using request index modulo
256 for single items and indexed pairs for batches to avoid a hot partition.
It uses identical settings, keys, binary values and request counts across the
Python and Rust clients. Each backend/mode/size/concurrency group has a fresh
process and client; every operation warms at least 16 calls (64 at concurrency
64), reusing its pools during measurement. Startup/admin work is excluded.

The full grid has 216 cells: six operations (Get/Put/Query/Scan/BatchGet/BatchWrite),
sync/async, both backends, 1/16/256 KiB binary values and concurrency 1/16/64.
Each cell measures 128 requests by default. Increase `--requests` for stable tail
estimates; 128 observations make p99 noisy. Batch requests contain two items;
query/scan measure one page with `Limit=1`, not a complete-table scan. Payload
sizes exclude key/attribute overhead and remain below item/batch limits.
Incomplete batches or mismatched response values fail the run.

`results.json` retains throughput, interpolated p50/p95/p99 call latency,
process CPU seconds/percent, current RSS before/after, cumulative process peak
RSS, sample counts, settings, dependency versions, extension digest and host
information. Latency excludes queue wait/assertions; wall throughput and CPU
include scheduling and response assertions. Peak RSS is cumulative over a
six-operation worker process, not a per-operation allocation delta. Python and
native pools/runtime differ by design; supported public settings are identical.

Conversion measurements have explicit, different boundaries: the native generated
Python-to-owned-SDK-to-Python request conversion, Python parameter validation,
and Python request serialization without validation. They exclude network work;
there is no conversion-only speed ratio because those phases do different work.
End-to-end summaries report measured Rust/Python throughput ratios without
assuming an improvement. Shared CI hardware, background load and thermal state
can affect results; repeat on quiet hardware before drawing conclusions.

The Linux CPython 3.11 wheel CI cell runs this complete grid on its sealed
installed wheel, outside the checkout with no Rust compiler, before stopping the
services. Its `native-cell-3.11-manylinux_2_28_x86_64` artifact retains
`benchmark-results.json` and `benchmark-summary.md` for 90 days. The JSON binds
source/run, original native wheel build receipt and base wheel digest. No
performance threshold gates the experimental milestone. Failed runs retain
partial local `results.json` for diagnosis and are not marked complete.

After local testing, close all clients and run `make scylla-stop` (or
`docker compose down -v`) to remove only your disposable Compose project and its
volumes. An interrupted process may leave `native_bench_*` tables; delete those
in your disposable cluster. Keep any result artifacts you want to compare.
