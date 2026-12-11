# Local DoltLite patches

Files under `../doltlite/` are vendored, unmodified upstream artifacts. Do not
make rusqdoltlite changes there: `upgrade_git.sh` replaces them on every
upstream refresh.

The bundled build copies `doltlite.c` into Cargo's `OUT_DIR`, applies the
numbered standard Git patches with `git apply`, and compiles that generated
copy. This keeps the upstream source replaceable while making local behavior
explicit and reviewable. Git is therefore required when compiling the bundled
DoltLite source.

To update DoltLite:

1. Set `DOLTLITE_GIT_REF` in `../upgrade_git.sh` to the upstream commit SHA or
   exact release tag.
2. Run `../upgrade_git.sh`. It builds the pristine amalgamation from a fresh
   shallow fetch of that exact ref, vendors matching remote sidecars, regenerates
   bindings, and runs the validation workflow.
3. If a patch no longer applies, check whether upstream incorporated that
   behavior. Remove the obsolete hunk or refresh only that patch; never edit
   `../doltlite/doltlite.c`.
4. Commit the upstream artifact update separately from any patch adjustment
   when possible.

`git apply` deliberately fails when the standard patch context no longer
matches. A failed build is an upgrade-review signal, not permission to silently
skip a local change.

## Current DoltLite master snapshot 2026-12-10 (`2a7e4ce`)

The pristine source is pinned to upstream commit
`2a7e4ce51b405804781f4c50b5d07eaa26fa12a8`. Compared with `d6f72cc`, the
amalgamation adds bulk `dolt_add` ignore caching and classifies staged renames
using their current working-table names before checking stale names against
`dolt_ignore`. A focused native SQL regression for conflicting ignore rules on
an unchanged table and a renamed table passed 2/2 on `2a7e4ce`.
On `d6f72cc`, the unchanged-table case returns a conflicting-pattern error for
`stable_table`. The rename case returns the same error for the removed
`old_table` name.

The BLAKE3 full-chunk dispatcher now sends AVX512 and AVX2 kernels batches of
16 and 8 items, respectively. It still calls the same wide-vector kernels and
does not change their calling conventions or the unoptimized Win64 GCC build
conditions. A GCC 15.2 Win64 `-O0` probe under Wine 10 confirms that
`0013-blake3-win64-gcc-vector-abi.patch` remains necessary: pristine `2a7e4ce`
passes five short KATs, then crashes in AVX2 `vmovdqa` on a 16,384-byte,
16-chunk hash. The same source with `0013` passes all 11 native KATs, including
reference lengths through 16,384 bytes and batch-equivalence checks. The other
tracked core and CBS patches do not overlap the new `dolt_add` behavior.

The final `upgrade_git.sh` run applied patches `0001`-`0013`, regenerated both
bindings, and passed 211 unit tests, 53 doctests (3 ignored), 2 compile-fail
doctests, and 30 remote-server tests.

## Previous DoltLite master snapshot 2026-12-10 (`d6f72cc`)

The pristine source is pinned to master merge commit
`d6f72cc59ed840e213da59010f1b639e19848956`. It merges the `8c68375` snapshot
with `03e229e`, which adds a zero-allocation metadata commit fast path for
catalog, workspace, and refs data, plus 4 KiB-aligned zero-tail writes.
Comparing the two snapshots shows that only `doltlite.c` changed. The public
header, remote server/client sidecars, and both generated bindings are
byte-identical. The merge does not change the HTTP reader, client transport,
or remote-server sidecar sources.

The actual `upgrade_git.sh` run fetched `d6f72cc`, applied patches `0001`-`0013`
in order, regenerated both bindings, and passed 211 unit tests, 53 doctests (3
ignored), 2 compile-fail doctests, and 29 remote-server tests. Those results
validate regeneration and the ordered patch build against `d6f72cc`. The
detailed runtime and feature probes below were measured against `8c68375` and
remain attributed to that snapshot.

The redundancy audit found no tracked core or CBS patch superseded by
`03e229e`. Its working-set fast paths, catalog-cache reuse, sequence-aware
simple-refs serialization, and 4 KiB zero-tail bound are internal changes.
Pristine `d6f72cc` still has no CBS upload-lock hooks, no-seed flag, empty-store
initializer, or no-op-push `/commit`. The simple-refs fast path does not
initialize an empty store; `tests/blockcachevfs_empty_store.rs` passes 3/3 on
`d6f72cc` with the patch set. The close-marker hunk also remains necessary:
`d6f72cc` still appends the optional marker on eligible CBS files, while its
zero-tail bound only limits padding during commit preparation. The CBS
upload-lock hooks and other behavior remain distinct; `d6f72cc` leaves the CBS
and remote sidecar sources unchanged. The directed `d6f72cc` controls also
passed reopening a 0.38.26 database,
reading its history, writing a new commit, and reopening the result; the native
VFS reports `SQLITE_NOTFOUND` for `BCV_FCNTL_FD`; and the CBS Tcl suites passed
178/178 on both GCS and S3.

## Previous DoltLite master snapshot 2026-12-10 (`8c68375`)

The pristine source is pinned to master commit
`8c6837530e472b64bf8610381d45c4283d637695`. Runtime checks against that exact
snapshot found that upstream refreshes HTTP idle timeouts after successful
reads and accepts valid chunked responses with binary payloads, chunk
extensions, and trailers. Keep the local per-URL timeout, response-size,
malformed-extension, and transport-diagnostic contracts. On loopback, a
response that dripped one byte every 100 ms completed in 0.803 seconds under a
500 ms environment idle timeout. A 750 ms stall returned SQLite `ERROR` after
0.501 seconds. The Rust
API expects `IOERR` for this phase. `http_idle_timeout_ms=300` returned
`CANTOPEN` before any request reached the server.

The feature probes show why patches `0001`-`0010` still apply:

- `0001` and `0002` retain `dolt_remote('set-url', ...)` and its stored-URL
  setter. Pristine upstream reports `unknown action: use add or remove`, and
  the setter is absent.
- `0003` retains CBS's graph-lock hooks. The pinned source has no exported
  `sqlite3_doltlite_bcvfs_upload_lock` or unlock symbol.
- `0004` lets a remote server use the selected VFS for access and ChunkStore
  opens. A custom VFS owns virtual roots even when an alias matches a host
  path. Native filesystem VFSes retain host directory, case, and inode checks.
  `tests/remote_server.rs` covers native-root rejection and named VFS routing.
- `0005` provides the CBS no-seed open flag. Pristine upstream seeded one
  default branch with that flag. The local regression expects zero.
- `0006` sends `/commit` after a successful no-op refs check. A pristine
  repeated no-op push sent `GET /refs` and `PUT /refs-if`. The patched push
  sequence also sent `POST /commit`.
- `0007` initializes a valid empty CBS store. The native helper is absent
  upstream. `tests/blockcachevfs_empty_store.rs` verifies initialization,
  persistence, first remote push, and rejection of non-empty stores.
- `0008` caps buffered HTTP upload batches at 16 MiB. A 23 MiB fixture sent
  one 24,141,271-byte `POST /chunks` on pristine upstream. The patched push
  sent 16,665,493-byte and 7,475,778-byte requests.
- `0009` retains the 128 MiB response cap and strict chunk-extension and
  trailer grammar. Upstream accepted four invalid cases: an encoded over-cap
  response and three malformed extensions. The patch also retains
  request-local idle timeouts and diagnostics, adaptive `/get-chunks` retries,
  server limits, and push progress. Upstream's streaming HTTP reader and
  verified `syncChunks` transfer path replace the former local chunk decoder
  and duplicate push walker. The patch keeps strict framing bounds and progress
  observers around those paths.
- `0010` adds opt-in clone progress on the upstream clone walker. The former
  duplicate clone walker is removed. Upstream has no clone observer.
- `0011` ports the native server's worker, socket, and TLS setup to Windows.
  The rebased patch passes Linux remote-server tests and MinGW clang syntax
  checks for the server, TLS, and socket sources. The remote-server suite
  passes 29 tests, including the named VFS namespace cases.
- `0012` skips the optional clean-close root marker for CBS-owned files,
  identified through the existing `BCV_FCNTL_FD` control. The marker could
  append a dirty block after CBS published the manifest and make detach report
  `SQLITE_BUSY` with `container has local changes`. WAL checkpointing and
  zero-tail trimming remain enabled. GCS and S3 URI database creation and race
  tests, S3 upload of an existing prefixed database, ambiguous-manifest
  recovery, maximum GCS upload concurrency, and bounded shared-database
  pressure with failed PUTs pass with this patch. The ordinary native VFS
  returns
  `SQLITE_NOTFOUND` with a null output for `BCV_FCNTL_FD`; a 0.38.26 database
  reopened with its rows and history, accepted a new commit, and reopened with
  both rows and commits.
- `0013` disables BLAKE3's AVX2 and AVX512 kernels only in unoptimized Win64
  GCC builds. GCC 15's Win64 ABI misaligns wide-vector helper arguments and
  returns in this configuration. SSE4.1 remains enabled; optimized builds and
  other targets retain full dispatch.

Two new trailer tests reject a space in a field name and a control byte in a
field value. The pristine parser only checks for a colon. Both tests pass with
the local parser delta.

The HTTP behavior details above were measured on Linux with plaintext loopback.
They do not establish TLS or Windows behavior.

## Previous DoltLite master snapshot 2026-10-30

That snapshot used master commit
`ffa0eafa93ab695f7863703a2cdaaa3fb7663374`. Upstream now refreshes its HTTP
inactivity deadline after successful reads; the existing 100 ms by eight byte
progress fixture completed after about 0.8 seconds with a 500 ms timeout.
That timer refresh can use the upstream implementation.

The same snapshot fails the tracked chunked response regression: its HTTP
parser returns `SQLITE_PROTOCOL` for the valid chunked response. The
progressing-response fixture survives its 500 ms timeout, but
`http_idle_timeout_ms` remains in the request path and fails that test's path
assertion. A separate stalled-response fixture returns `SQLITE_ERROR` instead
of the expected `SQLITE_IOERR` phase diagnostic. Preserve the tested chunk
parser, per-URL timeout handling, and transport error mapping locally. The
timeout checks above used Linux plaintext HTTP; they do not establish TLS or
Windows behavior.

Keep each patch scoped to one source tree. A behavior may have coordinated
parts in the DoltLite and CBS series; apply each series directly to its own
staged source tree and document any dependency between them. The numbered core
patches apply to `doltlite.c`; remote-server sidecar patches apply to the
staged server files before the server is appended to the amalgamation. The
current source splits the server among `doltlite_remotesrv_int.h`,
`doltlite_remotesrv.c`, and `doltlite_remotesrv_http.c`. `0009` applies to the
staged `doltlite.c`; the native TLS client transport and inactivity refresh
come from upstream. `0011` owns the local Windows server and staged
server-side TLS portability changes. Currently, `0001` and `0002` add
`dolt_remote('set-url', ...)`, `0003` adds the CBS upload lock hooks, and
`0004-remote-server-vfs.patch` lets each native remote server select an
optional named SQLite VFS while preserving the process default when omitted.
`0005-doltlite-no-seed.patch` adds an internal open flag that lets the CBS
checkpoint connection skip DoltLite's initial graph seed without changing
ordinary application opens. `0006-http-noop-push-commit.patch` finalizes a
successful no-op HTTP push through `/commit`, allowing capability-scoped remote
sessions to publish their accepted refs check. `0007-bcvfs-empty-store-initialization.patch`
adds a NO_SEED-only native helper that commits an empty refs table for a new
CBS DoltLite store without a SQL write that would create an unborn zero-tip
branch. `0008-http-upload-batch-16mb.patch` reduces the maximum buffered HTTP
upload batch from 32 MiB to 16 MiB.
`0009-http-session-transfer-and-progress.patch` carries the remaining
fork-specific HTTP behavior on the upstream master snapshot. Upstream's HTTP
reader streams chunked bodies and its `syncChunks` path retains verified writes,
leaf collection, resume, and locking. The former duplicate response decoder
and push walker were removed. The patch preserves strict framing and size bounds,
then observes transfer progress through the existing path. It keeps the public
RemoteServer limits at 64 MiB per chunk and 128 MiB per request, while a
session-owned numeric IPv4 loopback server may accept a request up to the
native signed-int bound (with 24 bytes reserved for Prolly hash and length framing).
The request URL option `http_idle_timeout_ms` is capped at five minutes and
takes precedence over `DOLTLITE_HTTP_TIMEOUT_MS`; zero is accepted only for
clear HTTP URLs with a numeric address in 127/8, as used by URI-backed session
loopback servers. Transport diagnostics retain fixed phase and configured
timeout context without including URLs, headers, credentials, provider bodies,
or false timeout claims.

The same patch provides an opt-in per-connection Rust callback for logical Dolt
chunk progress without changing public SQL or HTTP behavior. It plans reachable,
destination-missing chunks while retaining hashes and lengths only, counts
synchronous writes after success and HTTP writes after a complete successful
batch, retries oversized `/get-chunks` reads with smaller ranges after HTTP 413
or the fixed 128 MiB response limit. Response bodies use upstream's streaming
chunk reader with local extension, trailer, and encoded/decoded size checks.
A single chunk that exceeds the limit remains an error. The upstream reader
recognizes the final chunk on a keepalive connection without waiting for EOF.

`0010-clone-progress.patch` adds an opt-in connection-scoped callback to the
upstream clone walker. The former duplicate clone walker was removed. The
observer reports clone start, cumulative verified chunk transfers and
client-local reuse, finalization, and successful completion. It does not scan
the source graph for totals or percentages, so observed clones make no extra
source payload reads for planning. When a destination chunk is already present,
the existing traversal verifies it locally to find missing descendants and
count reuse. Clones without an observer keep the existing transfer path, and
lazy clones reject an active full-clone observer.
Patches under `blockcachevfs/` apply only to the staged CBS sources; patches in
this directory apply only to DoltLite sources.

Keep new behavior isolated the same way so an upstreamed fix can be removed
without rebasing unrelated changes.

`0003-support-blockcachevfs-upload-lock.patch` exports the DoltLite graph-lock
hooks used by the CBS upload integration. The upload-side patch holds that
lock across checkpointing and manifest installation so an upload observes a
stable block set; a database without a DoltLite store reports `SQLITE_NOTFOUND`
and retains CBS's stock behavior.

The blockcache VFS patch series is applied separately to the staged CBS
sources by `libdoltlite-sys/build.rs`, after the vendored VFS files have been
copied to `OUT_DIR`. `0013-streaming-and-serverless.patch` combines the bounded
staged-cache and serverless-upload-session changes. It gives
`cachefile.bcv` a block-aligned hard payload-slot limit and reuses those slots
instead of growing the file or allocating one local payload per evicted block.
On restart, persisted clean-slot mappings are discarded before the cache file
is reconciled: a clean-only tail may be truncated for a smaller limit, while
a retained dirty or unpublished high-water slot makes that reduction fail
rather than silently discarding local data. There is no general online cache
compaction.
At the cache watermark, complete immutable block objects may be PUT to the
provider and recorded in staged metadata, but those objects remain
unpublished until the existing explicit `sqlite3_bcvfs_upload` operation
successfully installs a conditional manifest. Database `xSync` forwards to the
cachefile's `xSync` and syncs local payload bytes only; it neither stages data
nor publishes a manifest. Dirty bytes written before `xSync` are outside the
committed local-durability guarantee if power is lost. The patch also
invalidates persisted clean-cache slot mappings at startup, forcing published
blocks to be fetched again rather than treating a clean slot as durable.

The patch records the logical container/database/block generation and object
ID, retains staged mappings across slot reuse and restart, and keeps them for
retry when a block PUT fails or manifest publication is lost to a CAS conflict
or an ambiguous response. Rewrites and truncates tombstone superseded staged
generations in `staged_gc`; their remote object IDs remain tracked for delayed
garbage collection instead of being deleted immediately. The next eligible
manifest publication adds those IDs to the manifest's existing delayed-GC
list, while a failed publication leaves the tombstones available for retry. A
pending-publication marker and sequence counter allow startup to reconcile a
remote manifest with local staged generations. The publication path only
attempts cleanup after a successful conditional
manifest operation, while retained mappings remain available if cleanup is
interrupted. Metadata initialization uses `synchronous=FULL` for this bounded
path because `synchronous=OFF` cannot provide the ordering needed before a
slot is reused. The implementation's crash and power-loss behavior is still
defined by the corresponding fault-injection tests; this patch does not claim
secure erasure or a bound on
all local disk bytes. Staging metadata and retryable remote objects can grow
independently of the bounded block-payload file.

The CBS test-only changes live in the separate
`blockcachevfs-tests/0014-streaming-and-serverless-tests.patch`; the emulator
runner applies it after the production patch so `build.rs` never stages test
sources into the library build.

`blockcachevfs/0014-cbs-create-upload.patch` lets CBS create and upload a new
local database before remote blocks exist. The separate DoltLite patch above
lets the CBS checkpoint-only open skip the initial seed commit; ordinary
application opens keep their seed behavior. Each patch series is applied
directly to its own staged source tree.

`blockcachevfs/0016-session-publication-after-ordinary-upload.patch` lets a
fresh session replace an older terminal `COMMITTED` publication record after
an ordinary, non-session upload advances the manifest. It still requires the
live manifest ETag to equal the fresh session's captured base, and the
conditional manifest write preserves stale-base rejection. Pending
`PUBLISHING` records remain fenced.

The consolidated CBS production patch is
`blockcachevfs/0017-session-upload-safety-and-parallel-staging.patch`. Its patch
header lists every former 0017-0025 intent as an upstream-retention checklist.
It stores payload blocks under `blocks/<block-id>.bcv` with no flat-key fallback,
requires create-only session writes and exact-byte verification for immutable
object reuse, and fences each attempt marker with before/after snapshots of the
server-owned cleanup guard and its idle epoch. Google JSON media writes include
CRC32C and full-object downloads are checked before CBS consumes them; short
blocks are rejected before cache writes. The Cargo static-curl build preserves
explicit CA settings, honors `SSL_CERT_FILE` and `SSL_CERT_DIR`, and selects
readable conventional CA locations without weakening TLS verification.

For session-owned Google JSON connections, CBS refreshes Bearer credentials at
the request dispatch boundary and after one 401/403, replaying the same body and
generation conditions once. A live upload retry accepts an exact same-byte replay
of an immutable block, while a fresh process rehydrates only an accepted durable
checkpoint/head; unaccepted overlay mappings are rebuilt from Gen's durable graph,
and attempt markers do not promise bandwidth-free resume for previously staged
blocks. It reports completed physical block uploads and
verified reuse separately from DoltLite's logical chunk progress. The URI-VFS
callback runs synchronously, and Rust callback panics are contained without
changing storage or publication results. After the explicit final checkpoint,
it reports remaining unpinned dirty blocks as a fixed plan; totals count full payload blocks rather than network traffic or WAL
and publication metadata. The first terminal storage error retains a safe phase
and explicitly typed HTTP or SQLite cause without URLs, credentials, or provider
response text.

The patch also batches dirty blocks for watermark staging and the final session
drain. Session markers remain fenced serially before payload PUTs are queued;
effective concurrency is bounded by `upload_concurrency`, 64 blocks,
cache capacity, and 64 MiB of copied payload, with a larger single block staged
alone. Create-only conflicts still require an exact-byte GET. Every queued
request drains, successful siblings are persisted independently, and completed
progress remains visible if another PUT fails. `Config::UploadConcurrency`
accepts values from 1 through `INT_MAX` and is only an upper bound; 1 retains
serial staging. The watermark measures dirty payload blocks so later writes
continue to form batches. DoltLite's 0009 patch
provides the separate logical chunk plan and callback; these CBS edits apply
only to build.rs's OUT_DIR copy and remain separate from the pristine vendored
CBS tree.

`0011-remoteserver-windows-portability.patch` is based on DoltLite master
`8c6837530e472b64bf8610381d45c4283d637695` after patches 0001-0010, including
clone progress, and enables the native RemoteServer on Windows. The POSIX
build reuses upstream `doltlitePoll`, `doltlitePollUntil`, socket
timeout/blocking/shutdown helpers, and pthread worker/lock primitives through
the portability adapters. Local platform changes add full-width Windows
sockets, Win32 workers and locks, and once-only Winsock startup. Windows I/O
uses stop-aware nonblocking waits because `shutdown()` does not cancel a
receive already in progress. The TLS client and server retain separate
connection types and share one once-only Mbed TLS alternate-lock initialization.
The patch stages one Mbed TLS configuration for the amalgamation and TLS
sidecar, enables the TLS 1.2/1.3 server and threading implementations, and uses
alternate mutex hooks to protect shared TLS 1.3/PSA state and the server DRBG.
Workers send TLS close-notify while their sockets are still tracked; final
cleanup then only frees and closes the connection after stop can no longer race
a reused handle. Each Windows readiness wait checks the server stop state while
the worker retains final socket-close ownership. This keeps partial HTTP and
TLS handshakes from delaying server shutdown without shortening the configured
request-idle timeout.

`0014-file-remote-vfs.patch` lets normal Dolt `file://` remotes select one
registered SQLite VFS with a strict `?vfs=<name>` query. URLs without a query
keep the process-default VFS behavior. Additional, duplicate, encoded, or
malformed query parameters are rejected rather than treated as part of a path.
CAB-backed cloud sessions use this to route native push and clone I/O through
the session-owned VFS. This follows master's `0013` patch and remains separate
from the CBS patch series.
