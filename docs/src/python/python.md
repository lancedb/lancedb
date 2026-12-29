# Python API Reference

This section contains the API reference for the Python API of [LanceDB](https://github.com/lancedb/lancedb), the multimodal lakehouse for AI. Both synchronous and asynchronous APIs are available.

The general flow of using the API is:

1. Use [lancedb.connect][] or [lancedb.connect_async][] to connect to a database.
2. Use the returned [lancedb.DBConnection][] or [lancedb.AsyncConnection][] to
   create or open tables.
3. Use the returned [lancedb.table.Table][] or [lancedb.AsyncTable][] to query
   or modify tables.


## Installation

```shell
pip install lancedb
```

The following methods describe the synchronous API client. There
is also an [asynchronous API client](#connections-asynchronous).

Connections to `db://` databases reject local-only options with
`NotImplementedError`. These include `session` and `manifest_enabled=True` on
connect, per-table storage and write options on create, and `index_cache_size`,
`storage_options`, or `location` on open (where the method accepts them).
Omit these options to use server-managed storage and caching. Connection-level
`storage_options` supported by an Enterprise deployment remain available.

The synchronous LanceDB Enterprise `create_table` uses the same positional order as the
LanceDB Embedded API: `name, data, schema, mode, exist_ok, on_bad_vectors, fill_value,
embedding_functions`. Prefer keyword arguments for optional parameters.

## Connections (Synchronous)

::: lancedb.connect

::: lancedb.db.DBConnection

Embedded connections support `location=` on `open_table` to open a table from an
explicit dataset URI instead of the derived `<database>/<name>.lance` path:

```python
db = lancedb.connect("./data")
table = db.open_table("events", location="./datasets/events.lance")
```

Use `db.server_info()` (or `await db.server_info()` on an asynchronous connection)
to include the responding server's release, Git revision, build date and Function
runtime information in a bug report. It returns a JSON-compatible dictionary and
does not submit a query or job. Configured images are distinct from the version
of an already running job. During a rolling upgrade, successive requests can
reach different query-node builds. Embedded connections and older servers without
the endpoint raise `NotImplementedError`.

::: lancedb.server_info.ServerBuildInfo

::: lancedb.server_info.ServerInfo

Resource listings return iterators. Use `list(db.list_tables())` to collect all
table names. `db.list_tables().tables` is a list of the first page; `limit`
controls its page size and `page_token` resumes at a saved token. The same
patterns apply to `list_namespaces()`. Other resource listings use `page_limit`.

A synchronous connection can also be iterated directly. It yields the table
names in the root namespace, across all pages:

```python
for name in db:
    print(name)
```

`list(db)` works too, but Python calls `len(db)` first to size the list, so it
lists every page twice. `list(db.list_tables())` lists each page once.

For existence checks, use `db.table_exists(["events"])` or `"events" in db`.
These look up the table directly and work even when the database has more than
100 tables. For a table in a namespace, include the namespace segments:

```python
exists = db.table_exists(["analytics", "events"])
```

When migrating from `name in db.table_names()`, use `name in db` or
`db.table_exists([name])`. Checking `name in db.list_tables().tables` only
searches the first page and can miss an existing table.

Resource listings (`list_storage_integrations`, `list_secrets`, `list_views`, `list_jobs`, `list_functions`, and
`list_materialized_views`) return lazy iterators. Use `list(db.list_views())` to
collect synchronous results, or `[name async for name in db.list_views()]` with
an asynchronous connection. `page_limit` controls each request, and `page_token`
resumes a listing. Drain the iterator's cached results before saving its token.

::: lancedb.listing.Listing

::: lancedb.listing.TableListing

::: lancedb.listing.NamespaceListing

::: lancedb.Session

::: lancedb.ObjectStoreRegistry

::: lancedb.ObjectStoreProvider

## Catalogs (Synchronous)

Remote catalogs manage databases through a server's root namespace. Opened databases
are ordinary connections. Dropping a database requires it to be empty.

::: lancedb.connect_catalog

::: lancedb.catalog.Catalog

::: lancedb.catalog.DatabaseNames


## Authorization

Some catalogs support the authorization API. This is an API that can be used to
bind access control lists (ACLs) to individual catalog objects.

Each ACL contains a subject, an object, and privilege.

### Subjects

There are three kinds of subjects: principals, groups, and roles.

A principal uniquely identifies each user accessing the system. Each LanceDB
Enterprise API key corresponds to a unique principal, and each OpenID user has
a unique principal.

All principals have an immutable ID which never changes, and is safe to include
in log files. For example, the API key
`sk_AAAQEAYEAUDAOCAJBIFQYDIOB4IBCEQTCQKRMFYYDENBWHA5DYPQ====` maps to the
principal ID `pk_aaaqeayeaudaocajbifqydiob4`. APIs such as `list_acls` will
return the principal ID, never the API key.

OpenID principals also typically have a human-readable name associated with
them. For example, a principal might be named `bob@example.com` and might have
a principal ID of `8a004400-9443-4fab-9997-b9372a7ca8fd`. Whenever
possible, APIs will return the principal name for convenience. However,
principal names are mutable and can be changed by the identity provider.

Here is an example of getting information about an API key:
```python
from lancedb.authz import Subject

catalog = lancedb.connect_catalog("https://catalog.example.com", api_key=api_key)
principal = catalog.authz.get_principal(Subject.principal_api_key(api_key))
print(f"Found principal {principal.principal_id}")
```

OpenID principals can be members of groups. Like principals, groups also have
IDs and human-readable names. It is not possible to modify group membership via
this API; it is managed by the OpenID identity provider.

Here is an example of getting information about a group based on its name:
```python
from lancedb.authz import Subject

catalog = lancedb.connect_catalog("https://catalog.example.com", api_key=api_key)
group = catalog.authz.get_group(Subject.group_name("Engineering"))
print(f"Found group {group.group_id} with name {group.group_name}")
```

Roles can contain either principals or groups. Unlike groups, they are managed
by the catalog, not the identity provider. Roles can also contain API key
principals.

Here is an example of managing the `reader` role:
```python
from lancedb.authz import Subject

catalog = lancedb.connect_catalog("https://catalog.example.com", api_key=api_key)
catalog.authz.add_role_binding(subject=Subject.principal_name("Alice"), role="reader")
```
It may take a few milliseconds for changes to role bindings to become visible
to all clients.

More subject types may be added in the future.

### Objects

An object is any resource in the system that we can attach authorization rules to.
The Python builders and Rust client share resource validation and wire encoding.
Methods also accept literal strings such as `table:tenant/db:public$events`;
malformed names for known resource types raise `ValueError` locally before a
request is sent. Unknown resource types are preserved for compatibility with
newer servers.

Object types include:

The System object, a singleton which represents the entire system. You can
refer to it as `Object.system()`.

Database objects which represents specific databases. For example,
`Object.database("analytics")` represents the "analytics" database.

Table objects which represent specific tables. For example,
`Object.table(database="analytics", name="events")` represents the "events"
table inside the "analytics" database. Tables are in the default namespace (which
is named "public") unless a specific namespace is given.

Similarly, View objects represent specific views. For example,
`Object.view(database="analytics", name="recent_events")` represents the
"recent_events" view inside the "analytics" database. Views are in the default
namespace (which is named "public") unless a specific namespace is given.

Secret objects identify named credentials, for example,
`Object.secret(database="analytics", name="api-key")`. Function objects identify
registered functions, for example,
`Object.function(database="analytics", name="caption")`. Both default to the
`public` namespace. Pass `namespace_path=["platform", "ml"]` to select a nested
namespace. These objects identify resources for ACL operations; a secret object
contains the credential's name, not its value.

Storage integration objects identify database-owned storage configuration, for
example `Object.storage_integration(database="default", name="raw")`. Pass
`namespace_path` for nested namespaces. Their keyspace is separate from Secrets,
Functions, and relations; the wire name is `storage_integration:default:public$raw`.

More object types may be added in the future.

### Access control lists

An access control list attaches a specific set of privileges to a specific
(subject, object) pair. So, for example, we might have an access control list
that gives `bob@example.com` the ability to read the foo table, that looks like
this:

```python
from lancedb.authz import Object, Subject, Privilege

catalog = lancedb.connect_catalog("https://catalog.example.com", api_key=api_key)
catalog.authz.add_acl(
    object=Object.table(database="analytics", name="foo"),
    subject=Subject.principal_name("bob@example.com"),
    privilege=Privilege.SELECT,
)
```

Reading a table generally requires USAGE on its database and namespace, plus
SELECT on the table. Each object has at most one owner.

OWNERSHIP is a special privilege which grants all the other privileges. By
default, the principal who created an object owns it. Only one subject can own
an object; granting OWNERSHIP to a new subject removes it from the previous
owner. OWNERSHIP cannot be deleted.

To delegate secret or function creation, grant `CREATE_SECRET` or
`CREATE_FUNCTION` on the containing namespace. This preserves namespace ownership:

```python
for privilege in [Privilege.CREATE_SECRET, Privilege.CREATE_FUNCTION]:
    catalog.authz.add_acl(
        object=Object.namespace(database="analytics", namespace_path=["public"]),
        subject=Subject.role("developer"),
        privilege=privilege,
    )
```

Both privileges also accept their string names in synchronous and asynchronous
ACL methods.

Storage integration creation requires `CREATE_STORAGE_INTEGRATION` on its containing
namespace, together with database and namespace `USAGE`:

```python
catalog.authz.add_acl(
    object=Object.namespace(database="default"),
    subject=Subject.role("developer"),
    privilege=Privilege.CREATE_STORAGE_INTEGRATION,
)
catalog.authz.add_acl(
    object=Object.storage_integration(database="default", name="raw"),
    subject=Subject.role("reader"),
    privilege=Privilege.USAGE,
)
```

Creation grants ownership to the creator. Describing an integration requires
`USAGE` on that integration; dropping it requires `OWNERSHIP`. Listing integrations
requires `USAGE` on the selected database and namespace. Describing and dropping
also require parent `USAGE` grants. Manage these grants through `catalog.authz`.

By default, the `list_acls` function lists all the access control entries in
the system. By adding a function parameter, the output is filtered to just ACLs
matching that parameter. For example, this code lists all the ACLs for the
"reader" role:

```python
from lancedb.authz import Subject

catalog = lancedb.connect_catalog("https://catalog.example.com", api_key=api_key)
for entry in catalog.authz.list_acls(subject=Subject.role("reader")):
    print(entry)
```

Or, when using the async API:
```python
catalog = await lancedb.connect_catalog_async(endpoint, api_key=api_key)
async for entry in catalog.authz.list_acls(subject=Subject.role("reader")):
    print(entry)
```

## Remote SQL

Submit SQL against a LanceDB Enterprise database through the connection.
The connected database and `default_namespace_path=["public"]` are used for
unqualified tables. Fully qualified references can still query other databases
and namespaces available to the same deployment. `execute_query` returns a
reader as soon as its initial result stream is available. `execute_query_async`
returns a query handle once submission is accepted; use it to inspect progress, open a reader,
or cancel the query. The SQL client is initialized by the first query and
retained for the lifetime of the connection. Query ids are random,
connection-scoped references rather than encoded SQL or durable resume tokens.

Both APIs start with one Flight call. The server can stream results on that
call or return a polling continuation that the SDK follows automatically.
This behavior is the same with and without parameters. Open the reader directly;
a directly streamed query needs its reader to make progress. Dropping an unread
handle or its reader stops direct streaming. Deferred execution continues until
explicitly cancelled by default; use `cancel_on_drop=True` to attempt cancellation
when its unread handle or reader is dropped.

For example:

```python
import lancedb

db = lancedb.connect(
    "db://analytics",
    api_key="ldb_...",
    host_override="https://api.example.com",
    sql_host_override="grpc+tls://sql.example.com:10026",
)
reader = db.execute_query(
    """
    SELECT events.id, accounts.name
    FROM analytics.public.events AS events
    JOIN users.public.accounts AS accounts ON events.user_id = accounts.id
    """,
    default_namespace_path=["public"],
)
for batch in reader:
    print(batch.num_rows)

query = db.execute_query_async("SELECT * FROM events")
print(query.id)
print(query.describe().status)
for batch in query.reader():
    print(batch.num_rows)

# Values bind to $1 / $name placeholders and travel as Arrow, so a float32
# stays a float32 and a vector stays a compact fixed-size list:
import numpy as np

reader = db.execute_query(
    "SELECT id FROM docs ORDER BY distance(vector, $vector) LIMIT $k",
    parameters={"vector": np.random.rand(768).astype(np.float32), "k": 10},
)

# The async connection exposes the same lifecycle without blocking:
# async_db = await lancedb.connect_async(
#     "db://analytics",
#     api_key="ldb_...",
#     host_override="https://api.example.com",
#     sql_host_override="grpc+tls://sql.example.com:10026",
# )
# reader = await async_db.execute_query("SELECT * FROM events")
# query = await async_db.execute_query_async("SELECT * FROM events")
# description = await async_db.describe_query(query.id)
# async for batch in await query.reader():
#     print(batch.num_rows)
# await query.cancel()
```

For a deferred query, `finished` means the result is ready to read. The server
may still need to compute rows as you read them. Call `query.cancel()` to
discard an unread result or close an active stream, even after `finished`.
After the stream ends, cancelling has no effect. Directly streamed queries
report `running` until the stream ends.

Set `timeout` to bound submission and result consumption together, including
any time before opening a reader. Set `read_timeout` to limit each server read.
Both accept `datetime.timedelta` and apply to one execution. An expired timeout
or failed result read stops reading and attempts to cancel Flight execution.
Cancellation on drop requires the submitting runtime to remain alive. Durable
server-side jobs require explicit `db.cancel_job(query.job_id)`.

```python
from datetime import timedelta

query = db.execute_query_async(
    "SELECT * FROM events",
    timeout=timedelta(seconds=30),
    read_timeout=timedelta(seconds=5),
    cancel_on_drop=True,
)
# To stop this execution explicitly:
query.cancel()
```

## Namespaces (Synchronous)

A namespace-backed connection resolves tables through a
[Lance namespace](https://lance-format.github.io/lance-namespace/) service instead of
listing a storage directory.

::: lancedb.connect_namespace

::: lancedb.namespace.LanceNamespaceDBConnection

## Tables (Synchronous)

LanceDB Embedded and LanceDB Enterprise tables use the same arguments for index creation, deletion,
index statistics, and search. For example, `table.delete(where="id = 1")`,
`table.create_index("cosine", 2)` (the deprecated vector API), and
`table.search([1.0, 1.0], fast_search=True)` work with either backend.
`fast_search=True` excludes rows that have not been indexed.

`create_scalar_index` defaults to `replace=True` on both backends. Both scalar
and full-text index creation accept `wait_timeout`. LanceDB Enterprise maintenance methods
accept the LanceDB Embedded options: cleanup and compaction warn that they are no-ops.
`optimize` submits a durable compaction job and returns once that submission is
accepted, not once compaction itself finishes. Pruning and index optimization
are not yet supported remotely, so it silently skips them and returns with
zeroed pruning statistics. Remote `compaction_options` support per-job
`target_rows_per_fragment`, `max_source_rows`, `io_buffer_size`, and `batch_size`
on compatible servers. Other non-default settings raise `NotImplementedError`
before submission; older-server errors are returned without dropping options.
The source-row budget selects whole tasks and can produce no work if the first
task exceeds it. An I/O buffer size of zero disables byte-based I/O backpressure.
Use a positive size to limit I/O read-ahead; this is not a total-memory limit.
Each field resolves as invocation option → table tuning → deployment/built-in
default. These options apply only to the submitted job and leave table policy
unchanged. Table `enabled` controls automatic scheduling; explicit manual runs
remain allowed.

```python
table.optimize(compaction_options={
    "target_rows_per_fragment": 100_000,
    "max_source_rows": 1_000_000,
    "io_buffer_size": 64 * 1024 * 1024,
    "batch_size": 1024,
})
```

Removed Tantivy options produce the same explanatory errors on both backends.

The old LanceDB Enterprise keyword names `predicate` for `delete`, `index_name` for
`drop_index`, `index_uuid` for `index_stats`, and `column` for `create_fts_index`
remain available with deprecation warnings. Use `where`, `name`, `index_name`,
and `field_names`, respectively. For positional calls, use the argument order
documented by `Table` below; specify index options by keyword when migrating
code that used the former LanceDB Enterprise-only argument order.

::: lancedb.table.Table

::: lancedb.table.StagedWrite

::: lancedb.table.CompactionOptions

::: lancedb.table.FragmentStatistics

::: lancedb.table.FragmentSummaryStats

::: lancedb.table.TableStatistics

::: lancedb.table.Tags

::: lancedb.table.Branches

::: lancedb.table.TableDelta

::: lancedb.RTEWriteSpec

### Stage writes across processes

A staged write groups the output of multiple workers into one table version.
Create the table with a schema first if it is new. Pass the opaque write ID to
workers that can open the same writable table and branch. Wait for workers to
finish before committing or aborting from the coordinator.

```python
# Coordinator
write = table.begin_write(mode="append")
write_id = write.id

# Worker with its own connection, using a retry key unique to the task
worker = worker_db.open_table("items").open_write(write_id)
worker.add(batch, idempotency_key="partition-7")

# Coordinator, possibly in a new process with its own connection
result = table.open_write(write_id).commit()
print(result.version)
```

Use `mode="overwrite"` to replace the table with the staged rows. Every
worker must use the same output schema. An intervening table version causes
an overwrite to fail. An append can rebase over concurrent appends. Calls to
`table.add()` continue to publish immediately.

An empty worker input stages zero rows. An empty session fails to commit.
Call `abort()` to discard the staged write if the coordinator decides to
stop. Dropping a coordinator or worker handle leaves the write open. If
completion reports an unknown outcome, inspect the table before any retry
or cleanup.

- **Embedded.** The write uses the base version captured at `begin_write()`.
  Keep that version and its staged files available until finalization. Schedule
  cleanup of unverified files after staged writes finish. A backend must
  support atomic object creation and consistent metadata reads and listings.
  Retrying a worker with the same key replaces its previous staged part.
  After a confirmed commit, calling `commit()` again returns the same version
  and retries cleanup. Retain the committed version until cleanup finishes.
  The table keeps one terminal record per finalized write to protect against
  delayed worker and coordinator requests. A submission with no durable
  outcome stays fenced until Lance history can confirm publication. This
  includes a rejection whose receipt could not be written during a storage
  outage.
- **Enterprise.** Requires a server with multipart write support. A worker
  retry needs the same data, ordering, batching, and request byte limit.
  If changed input produces fewer chunks, the original trailing chunks remain
  staged. Current servers discard an aborted overwrite session and leave its
  unreferenced data files for storage cleanup.

### Registering a table with DataFusion

With DataFusion Python 55.x installed, register a LanceDB Embedded `Table` or
`AsyncTable` directly with a DataFusion `SessionContext` for SQL reads.
Each new query follows the LanceDB handle's version and
`read_consistency_interval`. The registration uses the table's schema when
registered. Deregister and re-register it after changing its schema.

```python
from datetime import timedelta

import lancedb
from datafusion import SessionContext

db = lancedb.connect("./data", read_consistency_interval=timedelta(0))
table = db.open_table("items")
ctx = SessionContext()
ctx.register_table("items", table)
rows = ctx.sql("SELECT * FROM items").to_arrow_table()
```

## Functions and Jobs

Use `progress=True` when waiting for Function registration in a notebook or
terminal. A callback receives structured snapshots instead:

```python
fn = db.create_function(my_function, progress=True)
registration = db.create_function_async(other_function)
fn = registration.wait(progress=lambda snapshot: print(snapshot))
print(fn.image.describe())
```

Registration uses the existing SQL query handle. The current handle reports
lifecycle state and `client_elapsed_time_millis` since the handle was created;
detailed build phases and build logs are unavailable. Keep the same handle after
a wait timeout to resume waiting. Failures retain the server error and request
identifiers. `fn.image` has a concise representation; `describe()` exposes Python
and CUDA requirements without inspecting Pydantic internals. Platforms, base image
and size are `None` until the service reports them. The full image descriptor and
canonical JSON remain available.
Jobs retain an attempt identity through `job_id()`, and explicit server retries
report `operation_id()`, `attempt()`, and `retry_of()` when the server supports
them.
`lifecycle_state()` and `status_typed()` expose detailed `JobState` values while
the existing string `status()` remains available. Unknown future states retain
their value and never imply success. `source_table_version()` identifies the
attempt's pinned input snapshot when reported.

```python
from datetime import timedelta
from lancedb import JobState

job = db.open_job(job_id)
state = job.status_typed()
if state is JobState.SUCCEEDED:
    print(job.operation_id(), job.attempt(), job.source_table_version())
job.wait(timeout=timedelta(seconds=5))
for page in job.history(limit=1000):
    print(page)
```

A wait timeout leaves execution running and the handle reusable. Cancellation
can be refused when publication has already acquired its commit claim; inspect
the job again to learn that attempt's outcome. LanceDB Embedded handles have a
stable identity for their lifetime and share typed lifecycle and wait semantics;
their IDs cannot be reopened after a process restart. Event history, durable
retries, and per-row Function errors require a backend that records them.

Explicit retries name the exact failed attempt and preserve its resolved
Function version and source snapshot. Repeating `job.retry()` selects the same
successor; call `retry()` on that successor to request another attempt. Safely
retryable states and publication outcomes are validated by the backend.

```python
retry = failed_job.retry()
retry.refresh()
attempt_job_id = retry.job_id()
token = ""
while token is not None:
    errors = table.function_errors(job_id=attempt_job_id, limit=1000, page_token=token)
    print(errors.records, errors.fragments)
    token = errors.page_token
```

An empty error page can still carry a continuation. Keep the table, branch,
job, and column filters unchanged while paging. Diagnose a terminal attempt for
its complete retained row errors; an executing attempt is a partial observation.

A `@function` definition is also a local callable. Call a decorated function
directly with row inputs, or call a decorated class with its initialization fields
and then call the returned instance; call `close()` if the class defines it. This
path uses the current Python environment and does not create a registered
`FunctionVersion`, build the declared remote runtime, resolve Secrets, or execute
the remote Arrow adapter. A registered `FunctionVersion` call instead binds
`col(...)` inputs and returns a remote `FunctionApplication`. Passing an `Expr`
such as `col("value")` to a definition raises `TypeError` before the callable
runs; bind it on the registered `FunctionVersion` instead.

```python
from lancedb import function


@function
def normalize(text: str) -> str:
    return text.strip().lower()


@function
class Scale:
    def __init__(self, factor: float):
        self.factor = factor

    def __call__(self, value: float) -> float:
        return value * self.factor

    def close(self) -> None:
        self.factor = 0.0


assert normalize(" Hello ") == "hello"
scaler = Scale(factor=2.0)
assert scaler(3.0) == 6.0
scaler.close()
```

### Function packaging restrictions

The decorator snapshots the Function's source and referenced globals into a new
module. It supports three statically recognizable diagnostic operations:
`sys.stderr`, `sys.version_info`, and `importlib.metadata.version`. Direct
imports, `from` imports, and aliases are treated the same way, whether the
import appears inside a function or class body or at module level.

Other imports of `sys`, `builtins`, `importlib`, `inspect`, `gc`, `ctypes`, and
`types`, including submodules such as `ctypes.util` and `importlib.resources`,
remain blocked. This applies to imports inside function or class bodies and
references to module-level aliases. Even ordinary uses such as `sys.version`
and `ctypes.util.find_library` are blocked: these modules can reach names
outside the reconstructed Function namespace. References to `globals`, `locals`,
`vars`, `eval`, `exec`, `compile`, and `__import__` are rejected as dynamic
namespace access. These restrictions also apply to the deprecated `@udf` alias.

For example, a diagnostic Function can report its Python version and NumPy
version without a helper module:

```python
import importlib.metadata
import sys

from lancedb import function


@function(pip=["numpy"])
def report(value: int) -> str:
    print("diagnostic", file=sys.stderr)
    return f"numpy {importlib.metadata.version('numpy')} on {sys.version_info}"
```

For other restricted uses, move the code into an importable helper module and
ship it with `code=`, or install its package with `pip=` or `conda=`. Imported
helpers keep their own namespace; the packager does not scan their bodies.
Helpers defined in `__main__` are copied by source and have the same
restrictions as the Function.

For example, put this helper in `native_diagnostics/__init__.py`:

```python
import ctypes.util


def find_library(name: str) -> str:
    return ctypes.util.find_library(name) or ""
```

Then import the helper and include its source in the Function's artifact:

```python
import native_diagnostics
from lancedb import function


@function(code=[native_diagnostics])
def probe_library(name: str) -> str:
    return native_diagnostics.find_library(name)
```

Captured globals are copied into the Function's source. They can be `None`,
booleans, integers, strings, bytes, and finite floats; tuples, lists, dicts,
sets, and frozensets of supported values; PyArrow data types, fields, and
schemas; and NumPy arrays and scalars of bool, integer, `float16`, `float32`,
and `float64` dtypes. The copy is taken when the decorator runs and rebuilt in
each worker process, so later changes on either side are not shared. NumPy
values need `numpy` in the remote environment; declare it with `pip=` or
`conda=`. Each value is limited to 1 MiB of source and 32 levels of nesting;
load larger data inside the Function, for example from a table or a package
resource shipped with `code=`. Construct other objects inside the Function or
helper module instead. Values used only in the decorator's `input_schema` or
`output_schema` are not captured globals and can be defined outside the
Function.

```python
import pyarrow as pa
from lancedb import function

LABELS = {"pick": 0, "place": 1}
RESULT = pa.struct([pa.field("label", pa.string()), pa.field("id", pa.int32())])


@function(
    input_schema=pa.schema([pa.field("action", pa.string(), nullable=False)]),
    output_schema=pa.field("result", RESULT, nullable=False),
)
def label(action: pa.Array) -> pa.Array:
    rows = [{"label": name, "id": LABELS[name]} for name in action.to_pylist()]
    return pa.array(rows, type=RESULT)
```

Annotate a blob input with `lancedb.BlobReader` for lazy, seekable access, or
with `bytes` to materialize its contents before the Function runs. Reader
inputs infer the Blob V2 type without an explicit input schema. Readers are
scoped to each invocation and support `read`, `readinto`, `seek`, `tell`,
`size`, and cursor-independent `read_range`. For a local test or another
engine, construct `BlobReader(read_range, size)` with a callback over an
in-memory bytes fixture or the engine's byte-range reader; `read_range` does
not advance the cursor.

```python
from lancedb import BlobReader

payload = b"0123456789"


def read_range(offset: int, length: int) -> bytes:
    return payload[offset : offset + length]


with BlobReader(read_range, len(payload)) as reader:
    assert reader.read_range(6, 4) == b"6789"
    assert reader.tell() == 0
```

::: lancedb.BlobReader

::: lancedb.functions.BlobWriter

::: lancedb.functions.FunctionArtifact

::: lancedb.functions.FunctionParameter

::: lancedb.functions.FunctionResultField

::: lancedb.functions.FunctionOutput

::: lancedb.functions.FixedInitialization

::: lancedb.functions.FunctionSignature

::: lancedb.functions.PythonEnvironmentSpec

::: lancedb.functions.RequestedPythonEnvironment

::: lancedb.functions.PythonEnvironmentBuild

::: lancedb.functions.function

::: lancedb.functions.FunctionDefinition

### Register a Function from a checkout

Use a clean Git checkout with a static `uv_build` project and a committed
`uv.lock`. Put `pyarrow` in the project's runtime dependencies and the LanceDB
SDK in its default authoring dependency group. Export a Function definition
from a module included in the project wheel.

Pin the same uv version in each authoring environment when repeated builds
must produce the same Function version. uv versions can differ in the wheel
metadata they generate.

```python
# acme/scoring.py
def score(value: int) -> int:
    return value + 1
```

```python
# acme/registration.py
from lancedb import FunctionDefinition
from .scoring import score

score_function = FunctionDefinition.from_module(score)
```

```python
from lancedb import CheckoutProject

project = CheckoutProject.from_checkout("./acme-project")
version = db.create_function_from_checkout(
    project, "acme.registration", "score_function"
)
```

The SDK imports the selected module locally from the built wheel. Register
trusted checkouts only. The server installs the wheel alongside the locked
dependencies. An edit to the packaged source can create a new Function version
while reusing the dependency layers. This path requires an Enterprise deployment
with checkout Function support.

To record the Git commit that produced the checkout, pass its full 40- or
64-digit hexadecimal object ID as `git_commit` to either registration method.
For example, a CI job can pass `git_commit=os.environ["GITHUB_SHA"]` when
it builds that commit. The SDK sends the ID in lowercase. It does not use
the ID to select or verify the checkout.

Read `version.git_commit` or fetch the version again with `db.get_function`
to see its current commit. Registering identical content updates the commit
on the same version. Omitting the ID clears it. An unknown commit reads as
`None`. Omit the argument on servers without Git provenance support.

::: lancedb.CheckoutProject

### Worker types in Python module Functions

Use `@lancedb.function(source="module")` to declare a Function in the Python
module the worker imports. To register a plain callable from a module that
uses worker types, use `FunctionDefinition.from_module(..., worker_api=True)`.
Import `BlobReader` for streaming Blob v2 inputs and `BlobWriter` for streaming
Blob v2 outputs during computed-column refresh. Both are available from
`lancedb.worker`.

This mode requires an Enterprise deployment with module Function support.
The worker provides these imports when its environment has no LanceDB SDK.
If the environment installs LanceDB, use a version with module Function
worker support. The worker imports the authored module when it initializes.
An incompatible SDK, a missing dependency, or another import error can fail
initialization after the Function version has been published.

::: lancedb.worker
    options:
      members: false

::: lancedb.functions.FunctionDryRunResult

::: lancedb.functions.FunctionDryRunRowError

::: lancedb.functions.FunctionDryRunError

::: lancedb.functions.FunctionDryRunEnvironment

::: lancedb.secrets.EnvVarSecret

::: lancedb.secrets.SecretInfo

::: lancedb.functions.FunctionRegistrationRequest

::: lancedb.functions.FunctionRetryPolicy
::: lancedb.functions.FunctionErrorClassification
::: lancedb.functions.FunctionErrorRule

::: lancedb.functions.FunctionArtifactRequest

::: lancedb.functions.FunctionArtifactContent

::: lancedb.functions.PythonAdapterSpec

::: lancedb.functions.FunctionImage

::: lancedb.functions.FunctionVersion

::: lancedb.functions.FunctionEnvironment

::: lancedb.functions.ResolvedEnvironment

::: lancedb.functions.ResolvedPackage

::: lancedb.functions.ResolvedEnvironmentProvenance

::: lancedb.functions.HuggingFaceModel

::: lancedb.functions.PythonRuntimeSpec

::: lancedb.functions.RequestedPythonRuntime

::: lancedb.GpuClass

::: lancedb.functions.FunctionVersionRef

::: lancedb.functions.ApplicationInput

::: lancedb.functions.FunctionApplication

::: lancedb.functions.InputBinding

::: lancedb.functions.LiteralInputBinding

::: lancedb.functions.ExpressionInputBinding

::: lancedb.functions.OutputMapping

::: lancedb.functions.AssignmentMapping

::: lancedb.functions.FunctionBinding

::: lancedb.functions.RefreshColumnResult

::: lancedb.functions.FunctionErrorGroup

::: lancedb.functions.FunctionProvenance

::: lancedb.functions.FunctionValueProvenance

::: lancedb.functions.AsyncFunctionErrors

::: lancedb.functions.FunctionErrors

::: lancedb.FunctionErrorRecord

::: lancedb.FunctionErrorFragment

::: lancedb.FunctionColumnStatus

::: lancedb.FunctionColumnVersionStatus

::: lancedb.FunctionColumnLastRefreshJob

::: lancedb.FunctionColumnAutoRefreshStatus

::: lancedb.job.Job

::: lancedb.job.JobState

::: lancedb.job.AsyncJob

::: lancedb.job.JobInfo

::: lancedb.job.JobDescription

::: lancedb.job.JobFailureInfo

::: lancedb.profiling.FunctionProfile

::: lancedb.profiling.FunctionProfileKind

::: lancedb.profiling.FunctionProfileStatus

::: lancedb.sql.Query

::: lancedb.sql.AsyncQuery

::: lancedb.sql.QueryDescription

::: lancedb.sql.QueryParameters

## Materialized Views (Synchronous)

In the 0.41 SDK release, LanceDB Embedded materialized-view creation and refresh require a
source build with the `experimental-functions` Cargo feature. Published Python
packages leave it disabled. Opening, reading, listing and dropping existing views
remain available, as do LanceDB Enterprise operations. The same feature
requirement applies to LanceDB Embedded SQL computed-column declaration and refresh; ordinary
eager `add_columns` transforms remain available.

Pass a complete defining SQL query with `query=` to use grouping, Functions
in `FROM`, or `UNNEST`:

```python
view = db.create_materialized_view(
    "events_by_kind",
    query="SELECT kind, count(*) AS n FROM events GROUP BY kind",
)
```

`query` is mutually exclusive with `source`, `select`, `where`, and `limit`.
It is also accepted by asynchronous connections and `create_materialized_view_async`.
The backend SQL parser determines which query shapes are supported.

In LanceDB Enterprise, creation accepts `auto_refresh_enabled` and
`auto_refresh_interval_seconds`:

```python
view = db.create_materialized_view(
    "recent_orders",
    "orders",
    auto_refresh_enabled=True,
    auto_refresh_interval_seconds=300,
)
```

Omit `auto_refresh_interval_seconds` to let the server determine when to refresh.
These options also apply to asynchronous creation and creation jobs. Embedded
connections built with `experimental-functions` support manual refresh and reject
automatic scheduling requests.

::: lancedb.materialized_view.MaterializedView

::: lancedb.materialized_view.MaterializedViewDefinition

## Views

::: lancedb.view.ViewDescription

## Property Graphs

A property graph is defined over tables of its namespace: which tables hold
nodes and which hold edges, each node table's key and label, and the node keys
each edge table's source and destination columns reference -- the shape of
SQL/PGQ's `CREATE PROPERTY GRAPH`. It stores no rows of its own; a query reads
its tables as nodes and edges through SQL `GRAPH_TABLE`.

Create one with
[create_property_graph][lancedb.db.DBConnection.create_property_graph], and
manage it with
[open_property_graph][lancedb.db.DBConnection.open_property_graph],
[list_property_graphs][lancedb.db.DBConnection.list_property_graphs] and
[drop_property_graph][lancedb.db.DBConnection.drop_property_graph].

::: lancedb.graph.NodeTable

::: lancedb.graph.EdgeTable

::: lancedb.graph.Endpoint

::: lancedb.graph.PropertyGraph

::: lancedb.graph.PropertyGraphDescription

## Expressions

Type-safe expression builder for filters and projections. Use these instead
of raw SQL strings with [where][lancedb.query.LanceQueryBuilder.where] and
[select][lancedb.query.LanceQueryBuilder.select].

::: lancedb.expr.Expr

::: lancedb.expr.col

::: lancedb.expr.lit

::: lancedb.expr.func

## Querying (Synchronous)

::: lancedb.query.Query

Use `query.to_result(track_total_hits=True)` to stream a page and read its exact
pre-pagination count after EOF. A positive integer up to `2**64 - 1` requests a
capped count. At the cap, `relation` is `"gte"`. Call `result.close()` or use a
context manager to cancel an unfinished read.

Embedded scalar queries and supported row-level lexical queries can request counts.
A requested count on an unsupported plan raises
`lancedb.exceptions.UnsupportedMetadata` before yielding batches. The rich terminal
supports `with_row_address()` on plain Embedded scans. Each returned row's
`_rowaddr` identifies its physical fragment and offset in the query snapshot.
`with_fragments()` and `fragment_ids()` raise `UnsupportedMetadata`.
Before EOF, `metadata()` raises `MetadataPending`.
An early close raises `MetadataCancelled` on subsequent access. Stream failures
retain the underlying exception, including its request ID when supplied. An
explicit count can still take time or fail after the final data batch. For
example, a full-text query may scan visible text to establish the count.

```python
with table.search().where("year >= 2020").limit(10).to_result(track_total_hits=100) as result:
    for batch in result.batches:
        print(batch.num_rows)
    hits = result.metadata().total_hits
    print(hits.relation, hits.value)  # "gte", 100 if at least 100 rows match
```

::: lancedb.query_result.QueryResult

::: lancedb.query_result.QueryPage

::: lancedb.query_result.QueryMetadata

::: lancedb.query_result.TotalHits

::: lancedb.query.ColumnOrdering

::: lancedb.query.LanceQueryBuilder

::: lancedb.query.LanceVectorQueryBuilder

::: lancedb.query.LanceFtsQueryBuilder

::: lancedb.query.LanceHybridQueryBuilder

::: lancedb.query.LanceEmptyQueryBuilder

::: lancedb.query.LanceTakeQueryBuilder
    options:
      inherited_members: true

## Full text queries

Structured full text queries can be passed to
[Table.search][lancedb.table.Table.search] or
[AsyncTable.search][lancedb.table.AsyncTable.search] in place of a query string,
and combined with [BooleanQuery][lancedb.query.BooleanQuery].

::: lancedb.query.FullTextQuery

::: lancedb.query.MatchQuery

::: lancedb.query.PhraseQuery

::: lancedb.query.BoostQuery

::: lancedb.query.MultiMatchQuery

::: lancedb.query.CombinedFieldsQuery

::: lancedb.query.BooleanQuery

::: lancedb.query.FullTextOperator

::: lancedb.query.DocumentGranularity

::: lancedb.query.Occur

## Embeddings

The `open-clip`, `siglip`, `jina`, and `colpali` functions share the image download
settings documented on [ImageEmbeddingFunction][lancedb.embeddings.ImageEmbeddingFunction].
HTTP(S) image downloads default to a 10-second connect/read inactivity timeout and
a 50 MiB response limit. Configure these when creating the function:

```python
from lancedb.embeddings import get_registry

func = get_registry().get("jina").create(
    image_download_timeout=5.0,
    image_download_max_bytes=10 * 1024 * 1024,
)
```

Set `allow_image_downloads=False` to reject image URLs while continuing to accept
local paths, bytes, and PIL images. Applications must still validate untrusted
image references, including hosts and redirect destinations. The timeout applies
to socket inactivity rather than the total download duration; the size limit
applies to each response rather than the decoded image or a batch of images.

::: lancedb.embeddings
    options:
      show_root_heading: false
      show_root_toc_entry: false

## Remote configuration

::: lancedb.remote
    options:
      show_root_heading: false
      show_root_toc_entry: false

## Context

::: lancedb.context.contextualize

::: lancedb.context.Contextualizer

::: lancedb.context.search_with_context

::: lancedb.context.search_with_document_cap

## Full text search

### Rebuilding indexes after the 0.38.0 stemmer change

LanceDB Embedded 0.38.0 changed the Snowball stemmer used by native full-text
indexes. If you open an index built with 0.37.x or earlier using 0.38.0 or later,
and that index has stemming enabled (the default for the `simple` tokenizer),
some words can silently stop matching. For example, `university`,
`international`, and `organic` produce different stems. The source rows remain
intact, but the saved terms no longer agree with the query's stems.

Rebuild each affected index from the source text using its original FTS
configuration and index name. For an index originally created with `FTS()`
and the default name:

```python
from lancedb.index import FTS

table.create_index("text", config=FTS(), replace=True)
```

If you customized the index, pass those same options again, including the
language, tokenizer, stemming, stop words, and token positions. For example,
an index originally created with `FTS(with_position=True,
remove_stop_words=False)` and named `text_fts` must be rebuilt with:

```python
table.create_index(
    "text",
    config=FTS(with_position=True, remove_stop_words=False),
    name="text_fts",
    replace=True,
)
```

`table.optimize()` does not retokenize already indexed text and does not repair
this mismatch. The index metadata does not identify the stemmer version, so
LanceDB cannot reliably detect affected indexes or warn automatically. Indexes
built with `stem=False` are unaffected by this change. Rebuilding updates the
index to the current stemmer; readers using 0.37.x or earlier can then miss
terms, so use the upgraded version for all readers and writers of that index.

### Custom stop words

Pass `custom_stop_words` to [lancedb.index.FTS][]:

```python
from lancedb.index import FTS

table.create_index(
    "text",
    config=FTS(remove_stop_words=True, custom_stop_words=["acme", "internal"]),
)
```

The list replaces the built-in stop words and is used only when
`remove_stop_words=True`:

- `custom_stop_words=None` uses the built-in list for `language`.
- `custom_stop_words=[]` removes no words.
- Values are passed through without trimming, lowercasing, or other rewriting.

The same option is available on `lancedb.tokenize(...)` and the deprecated
[lancedb.table.Table.create_fts_index][] compatibility helper:

```python
import lancedb

tokens = list(
    lancedb.tokenize("acme makes searchable data", custom_stop_words=["acme"])
)
```

::: lancedb.tokenize

::: lancedb.FtsToken

## Blobs

Blob columns store large binary values out of line so they can be read lazily
instead of being materialized with the rest of the row.

`lancedb.BlobType` is `lance.blob.BlobType` when pylance is installed. Without
pylance, LanceDB uses a matching `lance.blob.v2` extension type so blob columns
still work. Native table queries return descriptors. Call
[`fetch_blob_files`][lancedb.table.Table.fetch_blob_files] for lazy reads or
[`fetch_blobs`][lancedb.table.Table.fetch_blobs] for eager bytes.
LanceDB Embedded supports these fetch APIs for both legacy blob v1 columns
(`lance-encoding:blob`) and blob v2 columns. For legacy columns, obtain row IDs
with `search().with_row_id(True).to_arrow()` and pass the result to the fetch API.
One missing or deleted row ID rejects the entire blob-read batch; the APIs do
not return partial results.

Use [`Table.take_blob_files`][lancedb.table.Table.take_blob_files] or
[`AsyncTable.take_blob_files`][lancedb.table.AsyncTable.take_blob_files] to open
files by zero-based row position in the table's visible snapshot. The result
follows the requested order and gives every duplicate its own file cursor.
Negative or out-of-range positions fail the entire call. Enterprise supports
Blob V2 columns on native tables with a gateway that verifies query snapshots.

For row-ID based fetches, get `_rowid` from a query. A query result table that
carries snapshot metadata keeps the snapshot that produced it on LanceDB
Enterprise, so the fetched bytes or files stay pinned if the table changes. Metadata-free
inputs, including legacy query responses and plain row-ID lists, are read from
the table handle's current snapshot; keep the source unchanged between selection
and fetching. Partial snapshot metadata fails explicitly. For `fetch_blob_files`,
a snapshot-bound read also fails explicitly when the serving node cannot echo
the immutable identity. The basic remote Blob API floor (server 0.5.0) does not
by itself provide that echo capability.

Embedded and Enterprise `BlobFile` handles prefetch 512 KiB for sequential reads
by default. Pass `buffer_size=0` to `take_blob_files`, `fetch_blob_files`,
`open_blob_file`, or `open_blob_files` for sparse reads, or choose another window
size in bytes.
Call `file.set_buffer_size(size)` to change it without moving the cursor;
changing the size discards unused prefetched bytes. Explicit `read_range` and
`read_ranges` calls always read exactly the requested intervals and leave the
cursor unchanged. Remote prefetch consumes the HTTP response completely before
returning, so idle handles do not hold request concurrency slots or connections.

To construct inline Blob V2 arrays for ingestion in record batches, use
[blob_array][lancedb.schema.blob_array]. It accepts bytes and `None`, preserving
the distinction between an empty blob (`b""`) and a null blob:

```python
import pyarrow as pa
from lancedb.schema import blob, blob_array

schema = pa.schema([pa.field("video_id", pa.string()), blob("video")])
batch = pa.RecordBatch.from_arrays(
    [pa.array(["a", "b", "c"]), blob_array([b"abc", None, b""])],
    schema=schema,
)
table = db.create_table("videos", data=iter([batch]), schema=schema)
table.add(iter([batch]))
```

`create_table(..., schema=...)` also casts plain binary values into blob columns
declared in the schema. `table.add(...)` casts them using the table's schema.
These conversions apply to Python rows and plain binary Arrow columns.
PyArrow's `RecordBatch.from_pylist(..., schema=...)` cannot convert raw bytes
into the blob extension type; use `blob_array` and `RecordBatch.from_arrays`
when constructing batches explicitly.

For external blob references, use [blob_uri_array][lancedb.blob_uri_array]. It builds the
same extension type from URI strings and optional `(position, size)` byte
ranges without requiring pylance. Inline `data` and external `uri` representations
are mutually exclusive.

Register the object prefix with [BasePath][lancedb.BasePath] on
`create_table(..., initial_bases=[...])` to store a matched absolute blob URI
relative to a base and to scope credentials with `base_<id>.<option>` storage
options. A create with data stays a single atomic request; without a matching
base, pass `allow_external_blob_outside_bases=True` to keep the absolute URI
instead. That opt-in still expects a valid absolute URI and applies to one
write; a later `add()` needs its own opt-in. When registering several bases,
supply distinct explicit non-zero IDs: the pinned Lance release can collide
when automatic and explicit IDs are mixed, leaving a listed but unopenable name
after a failed create; retrying with distinct explicit IDs succeeds.

```python
from lancedb import BasePath, blob, blob_uri_array

schema = pa.schema(
    [
        pa.field("id", pa.int64()),
        blob("video").with_metadata({"lancedb:logical_type": "mp4"}),
    ]
)
videos = blob_uri_array(
    ["s3://bucket/clip-0.mp4", "s3://bucket/clip-1.mp4"],
    positions=[0, 0],
    sizes=[1 << 20, 1 << 20],
)
db.create_table(
    "videos",
    data=pa.RecordBatch.from_arrays([pa.array([0, 1]), videos], schema=schema),
    initial_bases=[BasePath("s3://bucket")],
)
```

Cross-store base reads are **default-deny**: registered bases within the same
storage authority reuse the primary store configuration by default, while
registered bases in a different storage authority (such as another bucket or
scheme) require explicit authorization with independent storage options (primary
table credentials never inherit across storage authorities, and tables in object
storage cannot read the local filesystem):

- **Python**: `db.open_table("videos", base_store_params={"s3://bucket": {...}})`
- **TypeScript**: `await db.openTable("videos", undefined, { baseStoreParams: { "s3://bucket": { ... } } })`
- **Rust**: `db.open_table("videos").with_base_storage_options("s3://bucket", opts).execute().await?`

The legacy `allow_external_blob_outside_bases` opt-in has two separate,
independent surfaces — enabling one does not enable the other:

- **Write opt-in** (`create_table(..., allow_external_blob_outside_bases=True)` /
  `table.add(..., allow_external_blob_outside_bases=True)` /
  `table.merge_insert(...).execute(..., allow_external_blob_outside_bases=True)`
  in Python,
  `allowExternalBlobOutsideBases: true` on `createTable`/`add`/`mergeInsert` in
  TypeScript,
  and `WriteParams { allow_external_blob_outside_bases: true, .. }` or the
  `allow_external_blob_outside_bases` setter on the add and merge-insert
  builders in Rust):
  allows writing an unregistered external blob URI (`base_id = 0`) for that
  single write only.
- **Read opt-in** (`db.open_table(..., allow_external_blob_outside_bases=True)`
  in Python, `db.openTable(..., { allowExternalBlobOutsideBases: true })` in
  TypeScript, and `db.open_table(...).allow_external_blob_outside_bases(true)`
  in Rust): allows opening and reading trusted legacy tables that contain
  unregistered `base_id = 0` external blobs or ungranted storage bases. Prefer
  `base_store_params` whenever bases are registered.

LanceDB Enterprise SQL returns blob bytes by default. Select `blob_descriptor(video)` to
return an openable reference instead, then use
[`open_blob_file`][lancedb.table.Table.open_blob_file] or the lazy iterable
[`open_blob_files`][lancedb.table.Table.open_blob_files]:

```python
rows = db.execute_query("""
    SELECT f.timestamp, blob_descriptor(v.video) AS video
    FROM videos v JOIN frames f ON v.id = f.video_id
""").read_all()
videos = db.open_table("videos")
for row in rows.to_pylist():
    if row["video"] is not None:
        with videos.open_blob_file(row["video"]) as video:
            frame = extract_frame(video, row["timestamp"])
```

This example uses a LanceDB Enterprise SQL connection that produces source-bearing
descriptors. The descriptor contains `kind`, `position`, `size`, `blob_id`,
`blob_uri`, and a `source` struct with `uri`, `version`, `committed_at_micros`,
`branch`, `column`, `row_reference`, and `row_is_address`. The opener verifies
the source table and commit and reads the captured version without changing
the table handle's checkout. Raw native storage descriptors omit `source`;
use `fetch_blob_files(column, row_ids)` for those query results.

The singular API accepts a dictionary or Arrow struct scalar. The iterable
accepts Arrow arrays/chunked arrays or another iterable, opens handles as
iteration advances, and preserves order, duplicates, and nulls as `None`.
Close each non-null handle after use. Async tables provide
`await table.open_blob_file(...)` and
`async for file in table.open_blob_files(...)`.

```python
for row, video in zip(rows.to_pylist(), videos.open_blob_files(rows["video"])):
    if video is not None:
        with video:
            frame = extract_frame(video, row["timestamp"])
```

For an async table, the iterable is consumed with `async for`:

```python
async for video in async_videos.open_blob_files(rows["video"]):
    if video is not None:
        with video:
            payload = await video.aread()
```

Payload bytes load on reads. Opening an external blob with unspecified size
can issue a metadata-only HEAD request. LanceDB Enterprise reads use authenticated range
requests that validate the captured URI and commit timestamp.

Blobs inside lists can be written and queried as descriptors. They are omitted
from `blob_columns()` because row ids do not identify individual list elements,
so the fetch APIs cannot read their bytes yet.

::: lancedb.blob

::: lancedb.schema.blob_array

::: lancedb.blob_uri_array

::: lancedb.BasePath

::: lancedb._blob.BlobFile
    options:
      show_root_full_path: false

## Utilities

::: lancedb.schema.vector

::: lancedb.merge.LanceMergeInsertBuilder

::: lancedb.otel.instrument_lancedb_metrics

::: lancedb.background_loop.reset_background_loop

## Exceptions

Remote HTTP responses with structured resource details raise a subclass of
`HttpError`. Older servers that omit those details generally raise plain
`HttpError`, so `except HttpError` remains a compatible catch-all:

```python
from lancedb.remote.errors import (
    AlreadyExistsError,
    FunctionNotFoundError,
    HttpError,
    NamespaceNotFoundError,
    SecretNotFoundError,
)

try:
    db.describe_namespace(["analytics"])
except (SecretNotFoundError, FunctionNotFoundError, NamespaceNotFoundError) as error:
    print(error.error_code, error.resource_kind, error.resource_name)
except AlreadyExistsError as error:
    print("resource already exists:", error.resource_name)
except HttpError as error:
    print("request failed:", error.request_id, error.status_code)
```

Remote branch deletion sends a single request. If the server rejects it with
HTTP 409, it raises `ConflictError` with the server's reason, including when an
older server omits structured resource details. A structured `already_exists`
response keeps its more specific `AlreadyExistsError` type. Both are subclasses
of `HttpError`.

A remote query whose streamed response stops partway raises
`ResponseInterruptedError`, also a subclass of `HttpError`. It carries the number
of batches and rows already returned and, when the server reports it, the table
version the response reflected, so the query can be run again against that
version. It is never retried automatically, because the batches already returned
would be returned again.

SQL response failures raise `SqlError`, retaining the numeric `grpc_code` and
`request_id`. Servers that report a recognized `x-lancedb-error-code` select a
specific input-error subclass. HTTP failures use the corresponding `HttpError`
subclass. Missing metadata stays absent; diagnostic text is never used to guess
the error type. An Internal or Unavailable response remains a server failure,
even if its message or metadata resembles an input error.

For errors that can arrive over either transport, catch the shared input type:

```python
from lancedb.exceptions import ColumnNotFoundError, SchemaMismatchError
from lancedb.remote.errors import HttpError, SqlError

try:
    db.execute_query("SELECT missing FROM events").read_all()
except (ColumnNotFoundError, SchemaMismatchError) as error:
    print(error.request_id, error.job_id, error.job_request_id)
except (HttpError, SqlError) as error:
    print(error.request_id)
```

`ReferenceNotFoundError` identifies a missing branch or table reference. Table
errors are `TableNotFoundError` for HTTP and `SqlTableNotFoundError` for SQL;
both remain compatible with `lance_namespace.errors.TableNotFoundError`.

A background SQL job still raises `JobFailedError`. Its `__cause__` is the typed
`SqlError` when available, and both carry the current `request_id` and original
worker `job_request_id`. The outer job ID can differ from `sql_job_id`. These
fields are `None` when the server does not report them. Older servers produce
generic HTTP/SQL exceptions with their transport status and current request ID.

::: lancedb.remote.errors.HttpError

::: lancedb.remote.errors.ColumnNotFoundError

::: lancedb.remote.errors.ReferenceNotFoundError

::: lancedb.remote.errors.SchemaMismatchError

::: lancedb.remote.errors.SqlError

::: lancedb.remote.errors.SqlColumnNotFoundError

::: lancedb.remote.errors.SqlTableNotFoundError

::: lancedb.remote.errors.SqlReferenceNotFoundError

::: lancedb.remote.errors.SqlSchemaMismatchError

::: lancedb.exceptions.ColumnNotFoundError

::: lancedb.exceptions.ReferenceNotFoundError

::: lancedb.exceptions.SchemaMismatchError

::: lancedb.remote.errors.TableNotFoundError

::: lancedb.remote.errors.SecretNotFoundError

::: lancedb.remote.errors.FunctionNotFoundError

::: lancedb.remote.errors.NamespaceNotFoundError

::: lancedb.remote.errors.AlreadyExistsError

::: lancedb.remote.errors.ConflictError

::: lancedb.remote.errors.ResponseInterruptedError

::: lancedb.exceptions.BlobSourceChangedError

::: lancedb.exceptions.BlobSourceNotFoundError

::: lancedb.exceptions.MissingValueError

::: lancedb.exceptions.MissingColumnError

::: lancedb.exceptions.JobNotFoundError

::: lancedb.exceptions.JobFailedError

::: lancedb.exceptions.JobCancelledError

::: lancedb.exceptions.PaginationError

::: lancedb.exceptions.InvalidPageTokenError

::: lancedb.exceptions.SnapshotExpiredError

::: lancedb.exceptions.SnapshotMismatchError

::: lancedb.exceptions.QueryMismatchError

::: lancedb.exceptions.PaginationUnsupportedError

## Integrations

::: lancedb.integrations.TableRef

### Weights & Biases

Install the integration with `pip install "lancedb[wandb]"`.

::: lancedb.integrations.wandb.log_input

::: lancedb.integrations.wandb.open_input

## Pydantic

::: lancedb.pydantic.pydantic_to_schema

::: lancedb.pydantic.vector

::: lancedb.pydantic.Vector

::: lancedb.pydantic.MultiVector

::: lancedb.pydantic.Blob

::: lancedb.pydantic.LanceModel

## PyTorch

::: lancedb.streaming.StreamingDataset

When a transform fails for some rows, fill mode replaces each failed row in place:

```python
dataset = StreamingDataset(
    table,
    num_splits=8,
    transform=transform,
    on_transform_error="fill",
    fill_value={"id": -1, "vector": [0.0, 0.0]},
)
for row in dataset:
    train(row)
print(dataset.rows_filled)
```

The placeholder must have the same structure as a successful transform output.
Pass `repair(exc, row_batch) -> row` instead of `fill_value` to construct a
replacement from the failed one-row Arrow batch. Keep the repair deterministic
when using elastic training or checkpoints. Fill mode preserves split lengths
and sample positions.

::: lancedb.streaming.StreamingDataLoader

::: lancedb.streaming.SampleInfo

::: lancedb.streaming.sample_seed

::: lancedb.streaming.BatchLatencyObservation

::: lancedb.streaming.LatencyDistribution

::: lancedb.streaming.StageLatencySummary

::: lancedb.streaming.LatencySummary

::: lancedb.streaming.summarize_latency_observations

::: lancedb.permutation.permutation_builder

::: lancedb.permutation.PermutationBuilder

::: lancedb.permutation.Permutation
    options:
      filters: ["!^_", "^__getitem__$", "^__getitems__$"]

::: lancedb.permutation.MultiSource
    options:
      filters: ["!^_", "^__getitem__$", "^__getitems__$"]

::: lancedb.permutation.SourceSample

::: lancedb.permutation.WindowBatch

::: lancedb.permutation.Transforms

## Reranking

`TypeSafeReranker` supports opt-in request batching:

```python
from lancedb.rerankers import TypeSafeReranker

reranker = TypeSafeReranker(batch_size=40, max_concurrency=8)
```

The default `batch_size=1` keeps the query and document in request state and
sends one request per non-null candidate. With `batch_size=40`, 80 non-null
candidates require two requests. `max_concurrency` still limits simultaneous
requests, and the SDK handles retries.

In batched mode, state contains only `{"query": query}`. Each independent
question contains `{"question": instructions, "document": document}` in its
structured instructions, so it sees only its own document and the shared query.
Custom instructions and criteria are kept verbatim: adapt prompts that explicitly
reference request-state fields such as `state.document` before enabling batching.
Null documents retain a zero score without an API call; empty strings are scored.
API failures, mismatched answer IDs, and invalid probabilities raise errors.
Batching changes the payload and can affect model scores; compare quality and
latency on your workload before opting in.

::: lancedb.rerankers
    options:
      show_root_heading: false
      show_root_toc_entry: false

## Connections (Asynchronous)

::: lancedb.connect_catalog_async

::: lancedb.catalog.AsyncCatalog

::: lancedb.catalog.AsyncDatabaseNames

Connections represent a connection to a LanceDb database and
can be used to create, list, or open tables.

::: lancedb.connect_async

::: lancedb.db.AsyncConnection

::: lancedb.listing.AsyncListing

`async for name in db.list_tables()` loads pages as needed. To inspect the
first page, use `page = await db.list_tables()` and then `page.tables`. Reading
the page list does not consume the iterator. `page.page_token` is the token for
the next request; drain cached results before using it to resume in a new
listing. The same behavior applies to namespaces.

Use `await db.table_exists(["events"])` to check for a table in the root
namespace, or `await db.table_exists(["analytics", "events"])` for a table in
a namespace. Checking membership in an awaited listing's `.tables` attribute
only searches one page.

::: lancedb.listing.AsyncTableListing

::: lancedb.listing.AsyncNamespaceListing

## Namespaces (Asynchronous)

::: lancedb.connect_namespace_async

::: lancedb.namespace.AsyncLanceNamespaceDBConnection

## Tables (Asynchronous)

Table hold your actual data as a collection of records / rows.

::: lancedb.table.AsyncTable

::: lancedb.table.AsyncStagedWrite

Staging works with separate async table handles as well:

```python
write = await table.begin_write(mode="overwrite")
worker_table = await worker_db.open_table("items")
worker = await worker_table.open_write(write.id)
await worker.add(batch, idempotency_key="partition-7")
result = await write.commit()
```

::: lancedb.table.AsyncTags

::: lancedb.table.AsyncBranches

::: lancedb.table.AsyncTableDelta

## Materialized Views (Asynchronous)

::: lancedb.materialized_view.AsyncMaterializedView

## Property Graphs (Asynchronous)

`AsyncConnection` returns this handle from
[create_property_graph][lancedb.db.AsyncConnection.create_property_graph] and
[open_property_graph][lancedb.db.AsyncConnection.open_property_graph].

::: lancedb.graph.AsyncPropertyGraph

## Indices (Asynchronous)

Indices can be created on a table to speed up queries. This section
lists the indices that LanceDb supports.

::: lancedb.index
    options:
      show_root_heading: false
      show_root_toc_entry: false
      # `lang_mapping` is defined in the module rather than imported, so it is
      # picked up despite not being in `__all__`. It is an internal lookup table.
      filters: ["!^_", "!^lang_mapping$"]

::: lancedb.table.IndexStatistics

## Querying (Asynchronous)

Queries allow you to return data from your database. Basic queries can be
created with the [AsyncTable.query][lancedb.table.AsyncTable.query] method
to return the entire (typically filtered) table. Vector searches return the
rows nearest to a query vector and can be created with the
[AsyncTable.vector_search][lancedb.table.AsyncTable.vector_search] method.

Use an async context manager to release an unfinished query when leaving the
loop early. Read the count after the iterator reaches EOF.

```python
async with await table.query().limit(10).to_result(track_total_hits=True) as result:
    async for batch in result.batches:
        print(batch.num_rows)
    print(result.metadata().total_hits.value)
```

::: lancedb.query_result.AsyncQueryResult

::: lancedb.query.AsyncQuery
    options:
      inherited_members: true

::: lancedb.query.AsyncVectorQuery
    options:
      inherited_members: true

::: lancedb.query.AsyncFTSQuery
    options:
      inherited_members: true

::: lancedb.query.AsyncHybridQuery
    options:
      inherited_members: true

::: lancedb.query.AsyncTakeQuery
    options:
      inherited_members: true

## Storage integrations

::: lancedb.storage_integration.StorageIntegrationInfo

::: lancedb.storage_integration.SecretReference

Integrations belong to a database and follow the same namespace-path naming rules
as Secrets, with their own keyspace. Use a regular database under the cluster root for storage configuration needed
before opening an external database. `default` is a convention; no database with
that name is required or created automatically. The system database is read-only.
Client methods execute SQL through the existing SQL transport.

```python
catalog = lancedb.connect_catalog("https://my-server.example", api_key="secret")
db = catalog.connect_database("default")
integration = db.create_storage_integration(
    "raw", "s3://customer-bucket/raw/",
    aws_role_arn="arn:aws:iam::123456789012:role/lancedb-access",
)
print(integration.configuration_instructions)
integration = db.describe_storage_integration("raw")
for name in db.list_storage_integrations():
    print(name)
db.drop_storage_integration("raw")
```

Static credentials use two existing, single-value Secrets instead of a role:

```python
from lancedb.storage_integration import SecretReference

integration = db.create_storage_integration(
    "raw", "s3://customer-bucket/raw/",
    aws_access_key_id_secret=SecretReference("s3-key-id", database="default"),
    aws_secret_access_key_secret=SecretReference("s3-secret-key", database="default"),
)
```

Pass `namespace_path` on the object APIs and Secret references to select a namespace.
A string Secret reference selects the root namespace of the integration's database.
Cross-database references require `USAGE` on the source database, namespace, and
Secret. Role and static-credential modes are mutually exclusive. Credential values
are never included in integration metadata.

`configuration_instructions` is one sentence of display guidance whose wording may
change. Use the structured identity and policy fields for programmatic access.
Registration does not verify AWS access. `AsyncConnection` provides the same methods;
await create, describe, and drop, and use `async for` for listing.


### Azure storage integrations

Create three Secrets containing the Azure tenant ID, client ID and client secret in an ordinary database. Reference their names when registering Azure Blob access:

```python
integration = db.create_storage_integration(
    "customer_blobs",
    "az://customer-data/raw/",
    storage_provider="AZURE",
    azure_storage_account="customeraccount",
    azure_tenant_id_secret="azure_tenant",
    azure_client_id_secret="azure_client",
    azure_client_secret_secret="azure_credential",
)
print(integration.configuration_instructions)
```

Use `SecretReference` to qualify another database or namespace. Sync and async connections use the same options. Secret values are never part of integration metadata. Azure supports service principal credentials and storage account access keys.

The equivalent SQL is:

```sql
CREATE STORAGE INTEGRATION customer_blobs
    STORAGE_PROVIDER = 'AZURE'
    STORAGE_PREFIX = 'az://customer-data/raw/'
    STORAGE_AZURE_STORAGE_ACCOUNT = 'customeraccount'
    STORAGE_AZURE_TENANT_ID_SECRET = public.azure_tenant
    STORAGE_AZURE_CLIENT_ID_SECRET = public.azure_client
    STORAGE_AZURE_CLIENT_SECRET_SECRET = public.azure_credential;
DESCRIBE STORAGE INTEGRATION customer_blobs;
SHOW STORAGE INTEGRATIONS;
DROP STORAGE INTEGRATION customer_blobs;
```

For Shared Key authorization, store the storage account access key in one
Secret and pass its reference as the only credential option:

```python
integration = db.create_storage_integration(
    "customer_blobs_key",
    "az://customer-data/raw/",
    storage_provider="AZURE",
    azure_storage_account="customeraccount",
    azure_storage_account_access_key_secret="azure_key",
)
```

The equivalent SQL credential option is
`STORAGE_AZURE_STORAGE_ACCOUNT_ACCESS_KEY_SECRET = public.azure_key`. Shared
Key authorization must be enabled on the Azure storage account.

Registration returns setup instructions and leaves `access_verified` false. It stores an account-qualified prefix such as `az://customer-data@customeraccount.blob.core.windows.net/raw/`.

### GCP storage integrations

Create one Secret containing the complete GCP application credentials JSON file
content, then reference its name when registering Google Cloud Storage access:

```python
from pathlib import Path

db.create_secret("gcp_credentials", Path("credentials.json").read_text())
integration = db.create_storage_integration(
    "customer_gcs",
    "gs://customer-data/raw/",
    storage_provider="GCP",
    gcp_credentials_json_secret="gcp_credentials",
)
print(integration.configuration_instructions)
```

The equivalent SQL references the existing Secret:

```sql
CREATE STORAGE INTEGRATION customer_gcs
    STORAGE_PROVIDER = 'GCP'
    STORAGE_PREFIX = 'gs://customer-data/raw/'
    GCP_CREDENTIALS_JSON_SECRET = public.gcp_credentials;
DESCRIBE STORAGE INTEGRATION customer_gcs;
SHOW STORAGE INTEGRATIONS;
DROP STORAGE INTEGRATION customer_gcs;
```

`gcp_credentials_json_secret` names a Secret; pass the file content to
`create_secret`, not to `create_storage_integration`. Use `SecretReference` to
qualify another database or namespace. Sync and async connections accept the same
options. The service interprets the stored JSON when accessing storage; registration
does not validate its credentials format or verify access, and leaves
`access_verified` false. Integration metadata contains the Secret reference, never
its JSON content. GCP options cannot be combined with AWS or Azure options.


### Hugging Face storage integrations

Store a Hugging Face token as one Secret, then register the repository prefix
with the existing integration methods. Only the Secret name is part of the
integration configuration:

```python
import os

from lancedb.storage_integration import SecretReference

db.create_secret("hf_token", os.environ["HF_TOKEN"])
info = db.create_storage_integration(
    "private_hub",
    "hf://datasets/acme/private/raw/",
    storage_provider="HUGGINGFACE",
    huggingface_token_secret=SecretReference("hf_token"),
)
print(info.configuration_instructions)
info = db.describe_storage_integration("private_hub")
names = list(db.list_storage_integrations())
db.drop_storage_integration("private_hub")
```

The equivalent SQL references the existing Secret:

```sql
CREATE STORAGE INTEGRATION private_hub
    STORAGE_PROVIDER = 'HUGGINGFACE'
    STORAGE_PREFIX = 'hf://datasets/acme/private/raw/'
    HUGGINGFACE_TOKEN_SECRET = public.hf_token;
DESCRIBE STORAGE INTEGRATION private_hub;
SHOW STORAGE INTEGRATIONS;
SELECT * FROM 'hf://datasets/acme/private/raw/*.parquet' LIMIT 10;
DROP STORAGE INTEGRATION private_hub;
```

Omit the token Secret for anonymous access at Hugging Face's default anonymous
rate limits. A tokenless integration does not use a cluster's Hugging Face token:

```python
info = db.create_storage_integration(
    "public_hub", "hf://datasets/acme/public/raw/",
    storage_provider="HUGGINGFACE",
)
```

```sql
CREATE STORAGE INTEGRATION public_hub
    STORAGE_PROVIDER = 'HUGGINGFACE'
    STORAGE_PREFIX = 'hf://datasets/acme/public/raw/';
```

When provided, the Secret must contain the token itself, with repository read
permission.
Cross-database and namespace references use the same `SecretReference` rules as
other integrations. Sync and async APIs accept the same options. Registration
returns one sentence of instructions and leaves `access_verified` false; it does
not contact Hugging Face. Metadata contains the Secret reference, never its value.
Hugging Face options cannot be combined with AWS, Azure or GCP options.

Repository prefixes use `hf://datasets/<owner>/<repo>[/<path>]` or
`hf://models/<owner>/<repo>[/<path>]`. An optional `@revision` follows the repository
name; omitting it allows matching reads of any revision. Prefixes must be concrete
paths without wildcards or traversal. This integration does not make Hugging Face
a writable database location for `ATTACH DATABASE`. Dataset SQL sources select a
matching integration automatically, with no integration argument in the query.


### Function package resources

`@function(code=[my_package])` includes the package’s Python modules and data
files, including vendored subpackages. Resource paths and bytes are preserved,
so `importlib.resources` and package integrity checks work after deployment.
Changing a resource changes the Function artifact digest. This requires a server
that accepts `python_bundle.resources`.

Caches, hidden paths, symlinks and unsafe paths are excluded. Use `pip=` or
`conda=` for platform-specific dependencies and `models=` for large model snapshots.

::: lancedb.compaction.CompactionResult

::: lancedb.cleanup.CleanupPlan

::: lancedb.cleanup.CleanupResult

::: lancedb.prewarm.PrewarmDataResult

::: lancedb.prewarm.PrewarmDataPlan

::: lancedb.prewarm.PrewarmPruningSummary
