# Upgrade model

The files in `doltlite/` are pristine upstream artifacts. RusqDoltLite changes
belong in [`patches/`](patches/README.md) and are applied to a build-directory
copy of the amalgamation. This separation is intentional: `upgrade_git.sh` may
replace the upstream files without erasing or hiding local behavior.

Use `upgrade_git.sh` to fetch the exact upstream Git ref configured by
`DOLTLITE_GIT_REF` in that script. It builds the amalgamation, vendors matching
remote sources, regenerates bindings, checks the local patch series, and runs
the same bundled test suites. Commit SHAs and release tags are supported; the
current vendored source is DoltLite master snapshot
`8c6837530e472b64bf8610381d45c4283d637695` from 2026-12-10.

The HTTP regression review for this snapshot confirmed that upstream refreshes
its inactivity deadline after successful reads and accepts valid chunked
responses with binary payloads, chunk extensions, and trailers. A response
dripped one byte every 100 ms completed in 0.803 seconds under a 500 ms
environment timeout.
A 750 ms stall returned `SQLITE_ERROR` after 0.501 seconds. The Rust API expects
`SQLITE_IOERR` for this phase. `http_idle_timeout_ms=300` returned
`SQLITE_CANTOPEN` before reaching the server. Keep the tested per-URL timeout,
128 MiB response cap, malformed-extension rejection, and transport-diagnostic
contracts in the local patch series.

The pinned-source feature probes also confirmed that patches 0001-0010 retain
behavior absent upstream, including remote URL updates, CBS locking and empty
store initialization, named remote-server VFS selection, no-seed opens, the
no-op push `/commit`, the 16 MiB HTTP upload batch, HTTP response limits, and
transfer progress. Patch 0011 carries the Windows remote-server portability
changes. Patch 0012 skips the optional clean-close marker for CBS-owned files
after manifest publication. The evidence is recorded in
[patches/README.md](patches/README.md).

The current master keeps the remote-server implementation in separate internal
header, server, and HTTP sidecar files. The upgrader vendors those pristine
files. For Cargo builds with the `remote` feature, `build.rs` applies the local
sidecar patches and appends an amalgamation-compatible copy only under `OUT_DIR`.
It compiles the matching server-side TLS supplement; checked-in upstream sources
remain unchanged.

# Checks
* new [error code(s)](https://sqlite.org/rescode.html)
  => Update [libsqlite3-sys/src/error.rs](https://github.com/rusqlite/rusqlite/blob/006c8b77e7d235a3072237f006ebabd66b937911/libsqlite3-sys/src/error.rs#L127)
     And [code_to_str](https://github.com/rusqlite/rusqlite/blob/006c8b77e7d235a3072237f006ebabd66b937911/libsqlite3-sys/src/error.rs#L195)
* new [SQLITE_OPEN_*](https://www.sqlite.org/c3ref/c_open_autoproxy.html)
 => Update [struct OpenFlags](https://github.com/rusqlite/rusqlite/blob/19d08871799500d64336f413dc329cc964149f10/src/lib.rs#L999)
* new [SQLITE_LIMIT_*](https://sqlite.org/c3ref/c_limit_attached.html)
 => Update [enum Limit](https://github.com/rusqlite/rusqlite/blob/66ace52c4a24a811b405ffd9e9010163352a6186/libsqlite3-sys/src/lib.rs#L27)
* new [SQLITE_DBCONFIG_*](https://sqlite.org/c3ref/c_dbconfig_defensive.html)
 => Update [enum DbConfig](https://github.com/rusqlite/rusqlite/blob/7056e656ac92330a3d78f5ac456dea1e56f6bfee/src/config.rs#L15)
* new [Authorizer Action Codes](https://sqlite.org/c3ref/c_alter_table.html)
 => Update [enum AuthAction](https://github.com/rusqlite/rusqlite/blob/2ddbebad9763ab8054e55ef509672b7537ba7cf5/src/hooks.rs#L63)
* new [SQLITE_STMTSTATUS_*](https://www.sqlite.org/c3ref/c_stmtstatus_counter.html)
 => Update [enum StatementStatus](https://github.com/rusqlite/rusqlite/blob/ce90b519bb9946bf1cbab77479bb92d0fbc467c0/src/statement.rs#L937)
* new [SQLITE_INDEX_CONSTRAINT_*](https://sqlite.org/c3ref/c_index_constraint_eq.html)
 => Update [enum IndexConstraintOp](https://github.com/rusqlite/rusqlite/blob/5d42ba7c29a35dbb8eeb047e84ae0739cb152754/src/vtab/mod.rs#L267)
* new [function flag(s)](https://sqlite.org/c3ref/c_deterministic.html)
 => Update [struct FunctionFlags](https://github.com/rusqlite/rusqlite/blob/0312937d6a75b45d7e603fa8c6b083bc7774270b/src/functions.rs#L317)
