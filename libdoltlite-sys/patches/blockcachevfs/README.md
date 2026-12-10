# Cloud Backed SQLite patches

These numbered patches apply only to the pinned CBS source staged by
`build.rs`. They are kept separate from the pristine vendored checkout under
`../../cloudsqlite`.
The Google storage module accepts an HTTP or HTTPS base URL through
`endpoint=<base-url>` while retaining the default
`https://storage.googleapis.com` endpoint and the `maxresults` option.
The default Google module protocol is its existing XML-compatible API;
`api=json` selects the Google Cloud Storage JSON API. JSON mode uses the
standard `/storage/v1` and `/upload/storage/v1` resources, sends the supplied
secret as a Bearer token, percent-encodes bucket/object names and list
continuation tokens, and uses `ifGenerationMatch` for upload/delete
preconditions. A JSON container may be written as `bucket/prefix`; the bucket
is created/addressed separately and the prefix is applied to object names and
removed from list results. Conditional downloads use the JSON API's
`ifGenerationNotMatch` generation query. For example, a local GCS-compatible
service can be selected with
`google?api=json&endpoint=http://127.0.0.1:4443`.

`0003-s3-module.patch` adds a built-in `s3` module. Use
`s3?endpoint=http://127.0.0.1:9000&region=us-east-1&maxresults=1000` for an
S3-compatible service; without `endpoint`, requests use the AWS virtual-hosted
endpoint for ordinary bucket names and `us-east-1`. Dotted bucket names use the
regional AWS path-style endpoint so TLS certificate validation succeeds. The
container is `bucket/prefix`, and a configured
prefix confines object and list operations; destroying such a container is
rejected rather than deleting the bucket. S3 requests use SigV4 with the
actual SHA-256 payload hash. Temporary credentials are passed as
`secret\nsession-token`; the session token is signed and sent as
`x-amz-security-token`. The `s3` endpoint option is path-style (including a
custom endpoint path). Bucket destroy is supported for empty buckets; the
module refuses to delete a configured-prefix container and does not
recursively delete objects. The upstream `util_destroy1` non-empty-container
case is intentionally excluded until a provider-specific object-delete
workflow is added.

`0012-s3-tls-and-verbose-logging.patch` selects the TLS-valid AWS path-style
endpoint for dotted bucket names and filters verbose libcurl output. When
`CurlVerbose` is enabled, only non-header libcurl diagnostic text remains on
stderr; raw HTTP headers and payloads are omitted. This keeps authorization
and temporary-session credentials out of the raw verbose HTTP output while
preserving useful connection information.

Google JSON bucket destroy has the same empty-bucket restriction and refuses a
configured prefix. The legacy Google XML destroy behavior is unchanged.

`0004-create-if-not-exists.patch` adds the safe bootstrap primitive used by
the Rust API. It creates `manifest.bcv` with provider conditional-create
semantics (`ifGenerationMatch=0` for Google JSON, generation `0` for Google
XML, and `If-None-Match: *` for S3) and falls back to provider bucket creation
after a missing-manifest/indeterminate (5xx) preflight or failed first
request. Existing manifests therefore fail without being
overwritten, including when two initializers race.

`0005-vfs-access.patch` makes the VFS `xAccess` callback report attached
container and manifest database paths accurately. This is required by
DoltLite's normal database-open sequence, which probes the container path
before opening the remote database.

`0006-manifest-file-size.patch` reports the finite block-rounded extent of a
database instead of CBS's large compatibility sentinel. This keeps clients
that scan file extents, including DoltLite's chunk store, within the attached
manifest's blocks.

`0008-safe-wal-header-read.patch` bounds CBS's WAL-header byte adjustments to
the requested read buffer. This avoids writing beyond short SQLite header
reads used by clients such as DoltLite; the final patch below removes the
header mutation entirely.

`0009-doltlite-lock-sidecar.patch` recognizes DoltLite's `.<db>-lock`
sidecar as an internal local lock file when the inner database exists in the
attached manifest. It keeps the container client reference and delegates
locking to the underlying local VFS without adding the sidecar to the main
database file list, writing a marker, or opening a cache file.

`0010-doltlite-truncate-noop.patch` permits a block-rounded no-op truncate
when the manifest database has no dirty-block allocation. Actual shrinking
still requires the allocation and uses the existing undirty path.

`0011-doltlite-upload-lock.patch` calls DoltLite's upload-lock hook around the
checkpoint for each uploaded database and keeps the resulting graph lock until
cleanup after the upload. `SQLITE_NOTFOUND` means the database is not a
DoltLite store and preserves CBS's stock checkpoint path; other hook errors
abort the upload. The Rust build enables this integration with the
`BCV_DOLTLITE_INTEGRATION` define; standalone CBS builds therefore retain the
stock path without requiring DoltLite symbols.

`0014-cbs-create-upload.patch` lets SQLite `CREATE` initialize a new local
database and supports checkpointing and uploading it before remote blocks exist.
The Rust build applies it after the preceding CBS patches. The CBS integration
passes DoltLite's private no-seed flag for its checkpoint-only open; the flag is
defined by `../0005-doltlite-no-seed.patch`, and normal application opens retain
their existing seed behavior. Callers add schema and data before upload.

`0015-preserve-database-header.patch` removes CBS's legacy byte-18/19 WAL-mode
rewrite from both database and proxy reads. CBS now returns stored database
header bytes unchanged; DoltLite seals its chunk-store header, so changing those
bytes invalidates the file. Uploads retain the `SQLITE_CHECKPOINT_TRUNCATE`
path and its held checkpointer snapshot lock for WAL databases. SQLite may
report `(-1, -1)` when a successful checkpoint finds no WAL present; the upload
path accepts that result and uploads any already-dirty main-file blocks without
requiring a `-wal` file. This does not imply that attached rollback-journal
writes are supported.

`0017-session-upload-safety-and-parallel-staging.patch` consolidates the
former 0017-0025 production patches as one regenerated net diff. Its patch
header is the change-retention checklist for future CBS upgrades; regenerate it
from the pinned pristine source after applying 0001-0016, and keep
`../../cloudsqlite` untouched.

The retained behavior includes the `blocks/<block-id>.bcv` immutable payload
namespace with no flat-key fallback. This path lets a client CAB grant access to
immutable payloads without granting mutable session-control objects. Session
writes are create-only, and an already-present object requires exact-byte
verification. A staged block PUT does not publish the database; only the explicit
`sqlite3_bcvfs_upload` operation can install the conditional manifest. Session
block writes
are protected by an attempt marker fenced between two reads of the server-owned
cleanup guard. Both observations must show the same idle epoch, or both must
show no guard; cleanup changes the idle epoch when it releases a sweep, and
clients retry a transition for up to 12 seconds.

Ordinary unscoped writers retain one shared writer-guard CAS before any
payload PUT in a staging batch. If cleanup owns SWEEP, the batch queues no
payload and leaves dirty local blocks for retry after the guard returns to
IDLE. Session-owned CAB VFS connections cannot write the shared guard; they
continue to use the read-idle, attempt-marker, read-epoch fence above. The
`bcvfs_session_gc.test` regression keeps the zero-PUT-under-SWEEP and
idle-transition recovery checks.

Google JSON media uploads include CRC32C. CBS verifies the matching checksum
before handing full-object downloads to cache consumers, rejects short blocks,
and preserves conditional 304 behavior. Google JSON media GETs for immutable
blocks must also return the exact block size. Missing, malformed, or mismatched
checksums and wrong-sized block bodies are replayed through the existing
bounded request backoff; exhaustion returns `SQLITE_CORRUPT` without publishing
the unverified body to the block cache. Variable-length fetches, other provider
requests, and upload retries retain their existing behavior. The Cargo-bundled static curl build
keeps `CLOUDSQLITE_CAINFO`, honors `SSL_CERT_FILE` and `SSL_CERT_DIR`, and uses
readable conventional CA paths only when neither environment setting is
present. It does not weaken peer or hostname verification, and standalone CBS
keeps its upstream curl configuration.

Session-owned Google JSON requests obtain a current Bearer token immediately
before dispatch, then refresh and replay the same request once after a 401/403.
The replay preserves its body and generation preconditions; a second denial is
terminal. Static auth and Google XML/S3 retain their existing behavior, and
token-bearing headers stay out of verbose output. A live upload retry accepts an
exact same-byte replay of an immutable block. A fresh process rehydrates only an
accepted durable checkpoint/head; unaccepted overlay-to-block mappings are
disposable and rebuilt from Gen's durable local graph. Attempt markers do not
reconstruct those mappings, so CBS does not promise bandwidth-free resume for
every block staged before acceptance. The optional URI-VFS progress
callback reports completed block uploads and exact-byte-verified reuse during
streaming staging, checkpoint flushes, and ordinary uploads. After the explicit
final checkpoint has quiesced the WAL, it reports the remaining unpinned dirty
blocks as a fixed plan. Plan bytes count full payloads, not predicted network
traffic, WAL, or publication metadata; no plan is emitted during production or
when dirty blocks are blocked. Callback code runs synchronously on the upload
thread, so callers must keep it quick and must not re-enter the same VFS. Rust
callback panics are contained and cannot change storage or publication results.

A session-owned URI VFS also retains its first terminal storage failure as a
safe phase and explicitly typed HTTP-status or SQLite-code cause. It covers
block transfers, local cache I/O, session protection, checkpoints, accepted
heads, and publication writes. It excludes transient retries, missing guards,
expected head CAS conflicts, verified immutable-object reuse, URLs, credentials,
and provider response text.

Dirty payload blocks are staged in bounded parallel batches both at the
watermark and during the final session drain. Attempt markers remain fenced
serially before payload requests are queued. `SQLITE_BCV_NREQUEST` accepts
values from 1 through `INT_MAX` and supplies an upper bound on parallel uploads;
1 retains serial staging. Effective batch size is
also capped at 64 blocks, cache capacity, and 64 MiB of copied payload;
a single larger block stages alone. Exact-byte checks remain mandatory for
create-only conflicts. All requests drain before buffers, pins, or the dispatcher
are released, and each successful PUT or verified reuse is recorded and cleaned
independently. Completed sibling progress remains visible when another request
fails. The watermark measures dirty payload blocks so later writes continue to
form batches; hard cache-capacity staging remains in place.

Ordinary final uploads continue scanning past each durable staged block so an
initial request chain can still dispatch later dirty blocks. The regression in
`blockcachevfs-tests/bcvfs_staging_fault.test` verifies a staged prefix longer
than the configured upload concurrency followed by a dirty tail, then checks a
cold read after publication. Keep this test enabled alongside the `remote_server` and
`remote_progress` Rust suites, `blockcachevfs_security`, focused
`blockcachevfs_emulator` tests, and the shared CBS Tcl emulator runner when
refreshing the patch series.

The CBS block callback and DoltLite logical chunk plan are paired by the Rust
integration but remain separate native interfaces. Standalone CBS builds do not
require DoltLite. This patch is applied only to staged CBS source; the separate
`blockcachevfs-tests/` series carries CBS test changes and the emulator runner
applies those tests after the production patch.

`0018-pending-publish-byte-verification.patch` recovers an ambiguous manifest
publication only when the durable candidate matches the fetched remote
manifest, no newer staged rows exist, and every dirty resident block exactly
matches the full immutable object at its candidate database/block position.
After installation, verified resident mappings are persisted as clean and
returned to the LRU. A newer local rewrite remains dirty and follows normal
manifest conflict handling.

`0019-google-json-crc-retry.patch` retries Google JSON media GET responses for
immutable blocks that fail CRC32C or exact-size validation, using CBS's
existing bounded transport retry sequence. Exhausted retries return the
corruption error, and the unverified response body is never handed to the block
cache. The focused `google_json_emulator_crc32c_guards_media_integrity`
regression passes 1/1. It rejects corrupt bodies, missing or malformed CRC32C,
and a short immutable block with a valid CRC. A permanently bad body exhausts
the seven attempts in the existing retry budget and returns `SQLITE_CORRUPT`;
a later clean GET fetches and reads the verified block. The expected-size
signal applies only to immutable-block fetches. Conditional 304 responses and
variable-size metadata keep native behavior.

`0028-local-writes-only.patch` adds an opt-in VFS mode that leaves ordinary
SQLite writes in the bounded local dirty-block cache and disables automatic
staging, including the separate session staging path. When cache pressure
cannot be relieved by evicting clean blocks, SQLite receives `SQLITE_FULL`
without an upload attempt. Explicit CBS cloud-write and publication APIs fail
before dispatch; reads continue fetching missing blocks on demand. The native
default remains the existing staging behavior.

`0021-local-logical-file-size.patch` keeps the in-memory exact EOF current
after successful ordinary local copy-on-write writes and truncates. The
published manifest remains unchanged until the normal upload path runs.
Manifests without exact-size metadata retain the existing block-rounded size
fallback. The session publication test appends across a block boundary through
two ordinary VFS handles, checks truncate and reopen sizes, and verifies the
session upload fence while keeping database content and the remote manifest
unchanged. Run that focused test against a local Google JSON emulator with:

```sh
BLOCKCACHEVFS_GOOGLE_JSON_ENDPOINT=http://127.0.0.1:4443 \
BLOCKCACHEVFS_TEST_PATTERN=bcvfs_session_publication.test \
tools/run_blockcachevfs_cbs_tests
```

`0026-read-through-full-dirty-cache.patch` lets a cache-miss read fetch a block
directly into the caller's buffer when cache allocation is full and the normal
staging path has an eligible unpinned dirty block. It temporarily pins that
dirty entry as a read permit, so concurrent direct fetches still consume bounded
cache capacity and an all-pinned cache retains its existing full/busy error.
The requested block ID must be confirmed by the published manifest or durable
staged-object ledger. The read uses the same fixed-size dispatch and block
integrity checks as a cached fetch; it neither evicts nor rewrites a dirty cache
slot or stages unrelated writes merely to answer a read. Writes and reads of
unverified local generations retain the existing staging and error behavior.

## Upstream overlap review, 2026-12-10

Compared the checked-in CBS Fossil source `50e099ad7b` (2026-07-14) with
upstream trunk `997acb171b` (2026-11-24).

- Production patches `0001-0004` and `0012` add endpoint-configurable Google
  access, the JSON API, conditional manifest creation, and S3 support. The
  S3 patch selects TLS-valid path-style URLs for dotted bucket names. Raw
  `bcvmodule.c` registers Google and Azure only, hardcodes the Google XML
  endpoint, and contains no S3 module or conditional-create operation. Raw
  `bcvutil.c` enables curl verbose output without a credential-filtering
  callback.
- Production patches `0005`, `0006`, and `0008` add manifest-aware `xAccess`,
  a finite database extent, and bounded header reads. In both raw trees
  `bcvfsAccess()` returns false for every path, `bcvfsFileSize()` returns the
  large sentinel, and reads at offset zero rewrite header bytes 18 and 19
  without checking the requested length. Patches `0009-0011` add DoltLite
  lock-sidecar handling, successful no-op truncation, and upload-lock hooks.
  Raw `bcvfsOpen()` treats the lock sidecar as a database name,
  `bcvfsTruncate()` asserts that a cache allocation exists after its no-op
  case, and `bcvfsUpload()` has no DoltLite hook.
- Production patches `0013-0018` and `0021` add bounded staged slots, session
  publication and recovery, and exact logical sizes. Both raw trees have
  `SQLITE_BCV_CACHESIZE`, `SQLITE_BCV_NREQUEST`, and local database IDs. Their
  allocator can take an unused slot before enforcing the cache limit, the
  open path rejects a missing or empty manifest database, and the upload loop
  uses `nRequest` for ordinary uploads. Neither tree contains the session
  tables, guard protocol, pending-publication recovery, or exact-size trailer.
  The combined patch `0017` retains the former `0019-0025` intents. Patch
  `0019` adds bounded retries for invalid Google JSON immutable-block bodies.
  Trunk adds read statistics; it has no Google JSON CRC32C verification,
  Bearer refresh callback, or physical upload progress events. Raw CBS supports
  `CLOUDSQLITE_CAINFO`; the bundled-curl build also uses
  `SSL_CERT_FILE` and `SSL_CERT_DIR`.
- Across these production areas, no patch is already fully implemented in
  either raw tree. Existing cache limits, request counts, database IDs, and
  `CLOUDSQLITE_CAINFO` are partial foundations for the described changes.
- The separate `blockcachevfs-tests/` patches apply to a disposable Tcl test
  checkout in `tools/run_blockcachevfs_cbs_tests`. They are regressions and
  fixtures, separate from production changes. With both patch series applied,
  each Google JSON and S3 run reports zero errors from 178 tests.

## Browser cloud transport

`0027-browser-http-xhr.patch` sends Emscripten cloud requests through
synchronous XMLHttpRequest in the dedicated browser worker. It keeps CBS
request callbacks, response limits, conditional object writes, and one replay
of the same request after a bearer-authenticated 401/403. A retryable failure
gets at most one immediate retry because synchronous worker XHR cannot yield
to a timer. Browser requests use only explicit authorization headers and
reject same-origin requests by default. The R2 grant patch later in this series
adds S3 direct writes for browser VFS sessions. Browser callback-requested
retries for invalid successful responses are queued before the request is freed,
preserving the same bounded retry lifecycle as native CBS. Browser retries are
immediate because synchronous worker XHR cannot yield to a timer. Browser
block-name MD5 and session SHA-256 use RustCrypto wrappers; native CBS continues
using libcurl and OpenSSL.

`0030-r2-write-grants-and-browser-sigv4.patch` adds S3 to the Emscripten CBS
build and signs browser requests with the same SigV4 fields and SHA-256 bytes
as the native implementation. A configured write-grant callback changes S3
object PUTs into two requests: a conditional JSON grant POST, then the object
bytes sent directly to the returned HTTPS URL with its exact signed
`If-Match` or `If-None-Match` condition. The grant response must name the
same S3 origin and exact encoded object path, and the expected condition must
match byte for byte. A 401/403 grant response refreshes the endpoint and
retries once. Logs use fixed labels for these requests and never include their
signed URLs.

S3 authentication callbacks refresh the complete temporary credential tuple
before dispatched requests and after one 401/403 replay. The tuple includes
the access-key ID, secret, and optional session token. The callback API can
refresh credentials for read-only URI anchors as well as writable sessions.
Write-grant callbacks take the initial URL to pin its HTTPS origin, then
resolve the current signed endpoint for each object write. The callback may
rotate its signed path but a changed origin is rejected. CBS retains neither
the returned grant URL nor credentials outside the active VFS/request context.

Google JSON media writes use POST with ifGenerationMatch in the URL and
X-Goog-Hash: crc32c=... in request headers. Browser reads and writes require
response access to x-goog-generation and x-goog-hash for CBS generation
tracking and CRC32C validation. A custom endpoint or emulator must allow the
app origin, Authorization, Content-Type, and X-Goog-Hash request headers and
expose those two response headers.

`0031-debug-loopback-grant-url.patch` allows the write-grant callback and
returned upload URL to use HTTP only for localhost and loopback IPs in debug
builds, so local test servers can exercise direct writes. Release builds require
HTTPS.

`0032-browser-write-grant-same-origin.patch` permits only the explicitly marked
per-object grant POST to use the browser page's origin. All other same-origin
requests stay blocked. Because browsers can attach same-origin cookies even
when XHR credentials are disabled, the grant endpoint must authenticate from
the signed capability and ignore ambient cookies.
