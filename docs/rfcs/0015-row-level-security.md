# RFC 0015: Row-level security

## Summary

Row-level security is a contract between a trusted embedding host, Moraine's
policy logic, and DuckLake's execution paths. The host supplies identity;
the core resolves policy; the query engine enforces it before rows reach
user expressions. The public authorization abstraction is a read decision
for an opaque resource ID; tenant and project access are policy examples.
Existing unrestricted catalog handles remain trusted
administrative interfaces, not security boundaries.

## Design

### Trust boundary

The host authenticates requests and owns storage credentials. It installs
an immutable authorization context for each transaction, containing the
principal, verified claims, and policy revision. SQL cannot set or replace
this context. A pooled connection cannot change identity during a
transaction; reuse clears its context and authorization-dependent plans.

This design assumes the host controls the executable query surface.
[DuckDB's security model](https://duckdb.org/security) treats SQL as code
with the privileges of its process. Giving a client arbitrary DuckDB SQL
and credentials to the underlying lake does not establish tenant isolation.
An arbitrary-SQL service needs a separately enforced execution boundary;
process isolation alone does not protect shared data if its credentials
still allow direct reads.

Restricted sessions cannot use raw Parquet readers, alternate attaches,
metadata tables, index inspection functions, secrets, extension loading,
or maintenance functions to reach protected data. The host admits supported
bound operations and rejects everything else; filtering SQL text is not
the enforcement mechanism. Raw core APIs and object-store access remain
available only to trusted application code and administrators.

### Ownership

| Layer | Responsibility |
|---|---|
| Host | Authentication, immutable claims, policy deployment, operation admission, credentials, audit |
| Core authorization module | Policy validation, table authorization, typed predicates, revision checks |
| DuckLake and DuckDB integration | Bind protected relations, enforce row barriers, reject unsupported paths |
| `store` | Ordinary storage, with no principal or SQL-expression knowledge |

The authorization module is a new core module. The extension forwards
typed decisions and row batches; it does not implement role resolution or
policy composition. Engine-specific binding and operator integration
belong in the bundled DuckLake and, where necessary, DuckDB patches.

`MoraineMetadataManager::GetFilesForTable` in
`crates/moraine-duckdb/cpp/metadata_manager_files.cpp` supplies files, not
authorized rows. `moraine_row_scan_open` covers selective reads, while
DuckLake also reads Parquet and inline rows through other paths. Neither
interface alone is a complete enforcement point.

### Initial policy model

The host installs a versioned, immutable policy bundle. Each entry names a
catalog identity, stable table ID, authorization authority, and stable
resource-column field ID. Resource IDs are opaque strings unique within that
authority's namespace. Restricted access is denied when a policy entry or
authenticated context is missing. Renaming preserves identity; dropping,
recreating, or incompatibly changing a policy column invalidates binding.

The initial public predicate is `moraine_authorized_resource(resource_id)`,
a Boolean read decision evaluated under the admitted context. The policy
provider owns the meaning of resources and grants. Tenant equality and
project membership are possible provider policies, not fixed SQL APIs.
Only `true` admits a row. Arbitrary SQL policy strings, subqueries,
user-defined functions, and implicit casts are not part of this initial
model. The bundle lives in trusted host configuration, so
this increment introduces no catalog keyspace or policy DDL.

Policy deployment and transaction admission are serialized by the host.
A transaction pins one policy revision, independently of its data
snapshot. A deployment affects subsequently admitted transactions;
already admitted transactions retain their revision. Immediate revocation
requires cancelling and draining those transactions. A historical data
snapshot never selects historical authorization policy.

### Read enforcement

Binding a protected base relation adds a mandatory row barrier. The scan
projects the policy column even when the query does not request it. Every
source feeds this barrier: ordinary Parquet scans, selective indexed
reads, inline rows, and transaction-local rows. Only admitted rows reach
user expressions, joins, aggregation, windows, or limits.

The barrier is an execution invariant, not an ordinary optimizer filter.
User expressions, including expressions that throw errors, cannot move
below it. Scan pushdown of user predicates is disabled unless the
implementation proves they cannot disclose rejected rows. Index plan
rewrites and fallback scans must preserve the barrier. This requires
engine integration and regression tests; a generic optimizer callback is
not assumed sufficient.

The tenant predicate may additionally prune files, partitions, row groups,
or index candidates. Candidate pruning never replaces exact row checks.
Metadata-only counts and aggregate shortcuts are disabled for protected
tables unless their result is computed over authorized rows. Public
explain and profiling output cannot expose unrestricted statistics.

Raw block and file caches may be shared within the trusted process.
Authorization decisions, filtered batches, and query results are either
uncached or keyed by catalog, table, data revision, policy revision, and
all effective claims. Prepared statements validate the authorization
context at execution and rebind when it changes.

Historical reads apply the admitted policy to the historical row schema;
an unresolvable policy field fails closed. Change feeds and direct index
lookup functions are denied in restricted sessions until their outputs
have equivalent enforcement, including deleted row images and counts.

### Write boundary

The initial restricted surface rejects all writes, including DDL, import,
file registration, and maintenance. Privileged maintenance runs under a
separate host identity and sees the complete table: tenant filtering must
never cause compaction to discard another tenant's rows.

The write contract for extending this surface separates existing-row
visibility from new-row validation, following the distinction between
`USING` and `WITH CHECK` in
[PostgreSQL row security](https://www.postgresql.org/docs/current/ddl-rowsecurity.html).

| Operation | Required enforcement |
|---|---|
| `SELECT` | Check every returned row |
| `DELETE` | Check every targeted old row |
| `INSERT` | Validate every final new row before publication |
| `UPDATE` | Check old-row visibility and validate final new-row values |
| `MERGE` / upsert | Enforce the contract of each selected action |

A failed new-row check aborts the statement; it never silently drops
input. Checks run after defaults and generated values, for inline and
Parquet writes alike. Metadata registration cannot prove that a file's
rows passed validation, so only the trusted checked writer may publish
files. Commit retries preserve identity and the admitted policy revision.
Unique constraints must be tenant-scoped or explicitly privileged to
avoid disclosing another tenant's keys through conflicts.

### Guarantee

The guarantee covers row visibility and the admitted operations within a
trusted host. It does not promise indistinguishable timing, resource use,
or storage access patterns. Deployments requiring physical isolation use
separate catalogs, object-store credentials, and execution environments.

### Controlled query service

Authorization is a control-plane operation. Managed query workers read
catalog and Parquet objects directly from storage and enforce the row
barriers locally. No central service relays data batches between storage
and the executor.

The gateway authenticates requests, checks tenant membership, admits the
query, and fixes its policy revision. The worker pins the data read point
and uses it across the query. Identity and policy arrive through a host
interface unavailable to SQL. The gateway owns scheduling, cancellation,
quotas, and audit; workers own planning, scans, local caches, and results.

The executor is inside the trusted computing base. Customers can submit
supported analytical SQL but cannot replace the executor, load native
code, obtain its storage credentials, or access its machine. Arbitrary
customer-controlled DuckDB processes are outside this security contract.
A compromised managed worker with access to mixed-tenant files can read
those files; an OS sandbox alone does not change that fact.

The first surface supports server-owned templates with typed parameters.
Client-authored SQL requires engine integration that admits only approved
relations and functions, preserves mandatory row barriers, and closes
alternate access paths. A SELECT-only check is insufficient: table
functions and binding can perform I/O. Syntax checks run before binding;
resolved relations and functions are checked within a restricted binding
context. Attach, external readers, extension loading, configuration
changes, metadata diagnostics, DDL, and DML are unavailable. Stock DuckDB
plus a SQL-text filter does not supply this boundary.

Workers receive the narrowest storage authority their authorized scans
need. For mixed-tenant files, object permission still grants access to
all rows in the object, and local enforcement remains essential. Short
credential lifetimes reduce exposure but do not turn object permissions
into row permissions. Raw caches stay within trusted workers; filtered
results and prepared plans carry their authorization context. Scratch
space and cached results are inaccessible to other principals.

For execution on customer-controlled machines, storage must enforce an
appropriate boundary independently of the query engine. Tenant-specific
objects and scoped credentials can support tenant isolation if each
permitted object contains only that tenant's data. The same restriction
must cover inline rows, catalog metadata, indexes, delete files, and old
snapshots. Separate tenant catalogs are the simplest complete physical
boundary. Partitioning or clustering is only a performance optimization
unless every write and maintenance operation preserves that separation.
More granular policies within a tenant still require a trusted executor
or a corresponding physical access boundary.

The service API is initially read-only and autocommit. Requests contain
a template identifier or admitted SQL plus typed parameters. Responses
contain schema, bounded result batches, an opaque query ID, and the data
snapshot. Fetch and cancel check ownership. The gateway bounds queued
work and concurrency; workers have CPU, memory, scratch-space, scan-byte,
result-size, and wall-clock budgets. Backpressure and cancellation reach
local scans, with process termination after a bounded cancellation grace
period.

Readers scale independently of the designated SlateDB writer. A later
read-after-write contract must wait for a reader to reach the committed
snapshot or route that read to the writer. Ingestion and maintenance use
a separate administrative surface and the existing single-writer
topology; query workers never acquire writer handles.

Audit records include principal, policy revision, data snapshot, tables,
query fingerprint, outcome, and resource usage. Raw parameters and rows
are excluded by default. Revocation rejects new work and cancels active
queries when immediate effect is required. Distributed workers must
acknowledge cancellation or be terminated before revocation is reported
complete; delivered rows cannot be retracted.

### Encryption for customer-controlled readers

Client-side encryption permits direct reads of shared object storage
without trusting the reader to enforce tenant filters. Authorization
controls key release. The encryption unit must contain only data the
recipient may decrypt; releasing a file key authorizes its entire
plaintext, regardless of the query predicate or delete mask.

The initial cryptographic boundary is a stable tenant domain. Every data
file belongs to exactly one domain and receives a fresh data encryption
key. A trusted writer validates domain membership, encrypts the file,
and registers the domain and key association. Compaction, inline flush,
delete-file creation, and rewrites preserve the boundary. A tenant ID in
a partition path is not proof that a file contains only that tenant.

The trusted metadata and key service authenticates a principal, resolves
authorized files, and returns their data keys over an authenticated,
confidential channel. It can batch releases for a scan. The reader fetches
ciphertext directly from S3 and decrypts locally; the service never relays
bulk Parquet bytes. Wrapping keys stay in the trusted service or its key
management system. Readers receive individual data keys, not a tenant
wrapping key that could unlock future files without another decision.
Key wrapping authenticates the domain and immutable file identity so
substituting another file's key record cannot change authorization.

The existing `ENCRYPTED` option is not this boundary. As described in
[feature mapping](0005-ducklake-feature-mapping.md#encryption), Moraine
stores usable data and delete-file keys verbatim in catalog values, and
inline rows have only catalog-at-rest protection. The current
[DuckLake encryption documentation](https://ducklake.select/docs/stable/duckdb/advanced_features/encryption)
also allows files from one write to share a key. Keys must never be shared
across authorization domains, even within one write.

This mode requires a separate key-resolution path and wrapped key records
or references, rather than exposing the current metadata key field.
It also requires a versioned storage-format and reader capability change:
existing clients must fail closed rather than interpret wrapped bytes
as a usable key. Restricted readers do not receive raw SlateDB access.
Metadata discovery is authorized by the service, including statistics,
index contents, file paths, and historical metadata. Inline data is
disabled and existing inline rows are flushed through the checked writer
before enabling this mode. Delete artifacts must be domain-scoped and
protected; an unencrypted format is rejected where its contents disclose
protected information.

[Parquet modular encryption](https://parquet.apache.org/docs/file-format/data-pages/encryption/)
supports encrypted data and metadata while preserving selective reads.
The design uses encrypted footers and protects statistics and auxiliary
structures. Column encryption can enforce column access boundaries, but
does not automatically implement a row predicate. Mixed-domain files
require a finer independently encrypted layout and compatible readers;
the current whole-file key interface cannot enforce that separation.

This mode grants access to the physical plaintext in released files.
It does not enforce snapshot-only visibility or hide deleted row versions
that remain in those files. Mutable row ownership, arbitrary predicates,
and policies depending on other tables do not map directly onto stable
tenant domains. They require physical reorganization or a trusted
executor, and reorganization cannot retract previously released data.

Revocation stops subsequent key releases. It cannot invalidate a copied
data key, make retained ciphertext unreadable with that key, or erase
plaintext already obtained. Rewrapping a data key or expiring the service
token does not revoke that key. Fresh data keys protect new files;
rewriting existing data still leaves retained old ciphertext decryptable.
The guarantee excludes object size, access-pattern, and timing leakage.

### Filter policies and key grants

Extending encryption beyond tenant equality requires translating the
complete read policy into grants for independently encrypted units.
The key service evaluates the policy; authenticated encryption verifies
bytes and their bound identity, not SQL predicates.

Policy composition can follow
[PostgreSQL's model](https://www.postgresql.org/docs/current/sql-createpolicy.html):
at least one applicable permissive policy must pass, and every applicable
restrictive policy must pass. False and null do not admit a row. Table
privileges remain a prerequisite. The service combines policies before
releasing keys; issuing one broadly usable key per predicate would not
enforce a conjunction.

A key is released only if every value obtainable with it is authorized.
For a row predicate, the entire set of rows in a shared encrypted batch
must pass. A partially matching batch cannot be made safe by accompanying
its key with a selection bitmap: the client can ignore the bitmap.
Releasing no key is safe but omits authorized rows, so partial batches
require finer independent keys, rewriting, or trusted execution to return
a complete result.

Stable policy dimensions, such as tenant and project, can define batch
boundaries. A principal's project membership selects which domain keys
are released. Membership changes need not rewrite ciphertext to change
future key grants. Policy definitions that split an existing domain do
require finer encryption units or a different execution boundary.

The service needs authoritative information to prove complete batch
membership. Trusted domain labels suffice for fixed dimensions. More
general predicates require protected policy-column indexes, maintained
membership sets, or trusted evaluation over data. Arbitrary subqueries
and functions cannot be assumed to resolve from file metadata. Policy,
membership, and row revisions must form a defined consistent read point.
This can keep bulk reads direct, but policy evaluation is not guaranteed
to be cheap or independent of data size.

Released keys grant access to retained ciphertext beyond the request that
obtained them. A policy change can stop new grants but cannot reproduce
server-enforced reevaluation for previously released keys. Read keys also
do not enforce `WITH CHECK`: trusted writers must validate new values and
their domain assignment before publication.

### Resource authorization in DuckDB

The proposed public function is
`moraine_authorized_resource(resource_id VARCHAR) -> BOOLEAN`. It checks
read access under the query's admitted authorization context. It takes
no username argument. Null and unknown resource IDs return false;
unavailable authorization services and invalid credentials fail the
query rather than silently produce an incomplete result.

A resource can identify a tenant, project, document, or application-owned
object. The core does not interpret resource IDs or hard-code a membership
schema. The configured authority defines their namespace; equal local
IDs from different tenants must not alias. The function is bound to that
authority and context when planning, and cannot be constant-folded or
cached across authorization contexts without revalidation.

The policy provider evaluates distinct resource IDs in batches. When IDs
are available in trusted scan metadata, authorization happens before
data reads. IDs discovered only in row values require a vectorized batch
check during execution. This has no per-row RPC requirement and does not
require enumerating every resource the principal can access. For the
encrypted layout, authenticated batch labels must expose enough resource
identity to authorize key release before decryption.

The service combines the full policy before releasing any data keys.
Replacing a local Boolean result with true cannot authorize a key release.
Key grants use trusted mappings from encrypted units to resources, not
resource labels asserted by the caller. Publication validates those
mappings against the rows and binds them cryptographically.

### Authentication and request lifetime

Login or credential acquisition establishes a reusable session. Service
calls authenticate using that credential, including validity and expiry
checks; they do not repeat interactive login. A caller-supplied username
or local SQL setting cannot establish identity.

By default, each autocommit query admits a fresh authorization context.
An explicit transaction pins one context for its lifetime. The context
binds the principal, authority, policy and membership revisions, and
expiry; the scan additionally pins its data read point. The first metadata
request can perform admission, avoiding a separate login round trip.

Within the context, distinct-resource decisions are memoized and data
keys are fetched in batches as needed. Decisions are scoped by authority,
principal and claims, operation, and authorization revisions. Cross-query
reuse requires service-approved validity or revalidation. Reusing an
admitted context as a bounded lease is possible only with an explicit
staleness contract: changed grants may take effect after lease expiry.
Prepared statements obtain the execution's context rather than retain
the principal that prepared them.

An application multiplexing principals supplies a separately verified
context for each request; concurrent queries never share a mutable
process-global identity. A context cannot change during a running query
or transaction. Cancellation and expiry stop new service-side grants.
Previously released keys remain usable by a customer-controlled client,
so per-query admission is not a promise of revocation for retained keys.

Normal queries still select from the logical table. The authorized scan
adapter selects encrypted units, obtains their keys, and emits decrypted
typed rows. Customer-controlled clients can replace local functions or
remove local filters, but cannot obtain additional data keys from the
service. A ciphertext that fails authentication is an error;
it is never treated as an unauthorized row to skip. A batch lacking a
grant is omitted only when the admitted metadata establishes that it
contains no authorized rows.

Normal table policies install the resource predicate automatically; a
caller need not remember to put it in a WHERE clause. The function can
also be called explicitly for inspection. A macro alone does not supply
identity verification, key authorization, or the encrypted scan adapter.

### Cell-level encryption precedents

Cell-level encryption has both research precedents for access control and
shipping field-encryption implementations. These establish feasibility,
not compatibility with Moraine's existing Parquet layout.

- [DBMask](https://www.tdp.cat/issues16/abs.a231a15.php), published in
  Transactions on Data Privacy in 2016, is a research prototype with
  cryptographically enforced reads at column, row, and cell granularity.
  It separates access-control encryption from encrypted query processing
  and uses attribute-based group key management. Its evaluation uses
  TPC-H queries against PostgreSQL; it is not a Parquet integration.
- [MongoDB explicit field encryption](https://www.mongodb.com/docs/manual/reference/method/clientencryption.encrypt/)
  accepts a key ID for an individual value. Its
  [driver specification](https://github.com/mongodb/specifications/blob/master/source/client-side-encryption/client-side-encryption.md)
  also describes per-document keys. This supplies a field-encryption
  mechanism; authorization still depends on controlling access to the
  keys and their unwrapping authority.
- [AWS Database Encryption SDK hierarchical keyrings](https://docs.aws.amazon.com/database-encryption-sdk/latest/devguide/use-hierarchical-keyring.html)
  support tenant-specific branch keys, per-request data keys, and local
  key-material caching. This is a record-encryption and key-management
  building block, not a general SQL RLS implementation. Branch-key
  access must be enforced through key-store and KMS permissions, not
  merely by configuring an untrusted client's keyring.

For Moraine, direct readers can fetch ciphertext, decrypt authorized
values locally, and execute ordinary SQL over the resulting typed
batches. Computing SQL over ciphertext is a separate requirement. A
cell does not need an independent key when it shares an access policy
with other cells; the confidentiality boundary is the set of values
decryptable with each released key.

Encrypting each value before ordinary Parquet encoding would make
protected values opaque binary payloads. That loses ordinary plaintext
statistics and dictionary opportunities and adds per-value framing and
authentication overhead. Decrypting to typed batches also needs a new
reader path. Grouping cells with identical access rights into encrypted
column segments can amortize those costs, but requires an explicit
layout and key-resolution design. Retained keys, mutable policies, and
metadata leakage remain constraints at either granularity.

### Existing DuckDB work

[VCrypt](https://github.com/ccfelius/VCrypt) is the closest implementation
precedent. The
[EDBT 2025 paper by Charlotte Felius and Peter Boncz](https://ir.cwi.nl/pub/35118)
describes a DuckDB extension for per-value encryption, encrypted types
represented as structs, and scalar encryption/decryption functions.
It batches cryptographic operations and arranges nonce metadata to
benefit from columnar compression. The paper also demonstrates client-side
decryption with MotherDuck hybrid execution.

This demonstrates an extension route for a prototype without first
changing the Parquet cipher layout. It does not supply Moraine's policy
resolution, authorization-aware key release, or DuckLake lifecycle
integration. As checked on 2026-12-16, its README marks it experimental,
documents AES-CTR support, and lists KMS integration and key wrapping as
future work. Authenticated encryption and tamper handling need explicit
design and verification before adopting this approach for isolation.
Compression of crypto metadata does not restore plaintext statistics.

VCrypt's hybrid execution trusts the client: the paper places decryption
and downstream operators consuming plaintext on the client, protecting
data from the cloud executor. Its public secret implementation stores
user-provided key material in DuckDB's secrets manager. The documented
path supplies neither enclave attestation nor enforced key expiration.
An attested adaptation would confine keys and plaintext processing to
approved code, add resource authorization and lease enforcement, and
control result release. Key-service expiry alone cannot stop an enclave
that already has a key; the approved runtime must enforce expiry with
trusted freshness and replay protection. Such an adaptation is separate
work, not a capability established by the VCrypt hybrid demonstration.

The paper claims roughly 100-fold speed and tenfold space improvements
over naive per-value encryption, without publishing a plaintext-relative
query timing table. Its shared encrypted batches must stay within one
authorization domain. Benchmark mixed-domain layouts and authenticated
encryption before inferring Moraine performance from those claims.

[DuckDB's Parquet encryption](https://duckdb.org/docs/2.0/data/parquet/encryption)
uses the footer key for all columns; distinct `column_keys` are documented
as unimplemented. Parquet's richer format capabilities must not be
confused with DuckDB's current implementation.

The
[DuckLake envelope-encryption discussion](https://github.com/duckdb/ducklake/discussions/1630)
proposes pluggable wrapping and unwrapping of data-file keys. It is relevant to
key resolution, but concerns file-level encryption rather than cell access
control. The discussion is evidence of proposed work, not a released provider
API.

### Cryptographic revocation without enclaves

Direct encrypted reads do not require an enclave. The baseline releases
small wrapped data keys through an authorization service and reads bulk
ciphertext from object storage. Revocation stops future key releases;
it cannot invalidate a saved key and the ciphertext that key decrypts.
Saving sufficient classical client state preserves offline decryption,
regardless of an expiration timestamp attached to that state.

[Mediated RSA](https://crypto.stanford.edu/semmail/) demonstrates splitting
a private key between the user and an online security mediator. Refusing
the mediator's contribution revokes future decryptions that still need
its help. Applying a vetted mediated or threshold scheme to wrapped
data keys could keep bulk reads direct and distribute trust in key
custody. Saved decryption responses or recovered data keys remain usable.
This adds no retroactive revocation guarantee over ordinary key release;
the historical RSA prototype is a precedent, not a selected dependency.

[Revocable-storage attribute-based encryption](https://eprint.iacr.org/2012/437)
combines credential revocation with ciphertext updates. A storage service
can restrict updated ciphertext without learning its plaintext. This
does not revoke an old ciphertext copy paired with sufficient old key
material. Such schemes may help distribute policy updates, but do not
provide expiring offline capabilities over unchanged objects.

[Quantum encryption with certified deletion](https://arxiv.org/abs/1910.03551)
changes the copying assumption: quantum ciphertext supports evidence
that its recipient deleted the ability to recover the message. It
requires quantum state and is not an implementation path for ordinary
DuckDB clients. It also cannot retract plaintext already learned.

## Tests

- Two tenants sharing one Parquet file see only their own rows.
- Inline, indexed, fallback, and historical reads produce the same result.
- Counts, joins, limits, and projections cannot bypass row checks.
- Throwing user expressions never evaluate rejected rows.
- Missing claims, missing policies, nulls, and incompatible schemas deny access.
- Connection reuse and prepared statements cannot retain another tenant's
  access.
- New transactions observe policy deployment; admitted ones retain their
  revision.
- Raw file reads, metadata access, diagnostics, and alternate attaches are
  denied.
- Restricted writes and maintenance are denied before side effects.
- Client SQL cannot invoke raw storage access or replace its policy context.
- Forged authorization contexts and cross-principal query IDs are rejected.
- Binding external readers cannot reach files, credentials, or the network.
- Worker failure and slow consumers release scan scopes and reservations.
- Physically isolated deployments preserve tenant boundaries during maintenance.
- Key release rejects files outside the principal's authorized tenant domain.
- Writes spanning tenants never reuse data keys across domains.
- Compaction and rewrites preserve encryption domains and protect metadata.
- Key-record substitution cannot change the authenticated file or domain.
- Encryption mode exposes neither usable keys nor inline data via raw metadata.
- Revocation blocks new releases without claiming to invalidate retained keys.
- Core integration tests use real SlateDB on an in-memory object store.
- Engine tests exercise actual DuckDB plans through `cargo xtask e2e`.

## Alternatives

- **Filter catalog metadata or file lists.** Files can contain several
  tenants, and both inline rows and execution shortcuts require row checks.
- **Enforce only in the Rust Parquet reader.** DuckLake has other read paths.
- **Tenant views alone.** Views do not prevent access to base tables or
  raw files and need the same trusted execution boundary.
- **General SQL policies first.** Subqueries, function privileges, and
  expression reordering expand the security contract before scan coverage
  is established.
- **Persist policies immediately in SlateDB.** Host configuration supports
  the initial model without adding policy migration and concurrent policy
  DDL to the catalog commit protocol.
- **Central authorized scan service.** Filtering before sending rows to an
  untrusted executor establishes a stronger boundary, but puts an extra
  service on every bulk read. Managed executors enforce locally instead.
