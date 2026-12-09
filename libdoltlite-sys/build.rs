use std::env;
use std::path::Path;

#[cfg(all(feature = "loadable_extension", feature = "preupdate_hook"))]
compile_error!("feature \"loadable_extension\" and feature \"preupdate_hook\" cannot be enabled at the same time");

/// Tells whether we're building for Windows. This is more suitable than a plain
/// `cfg!(windows)`, since the latter does not properly handle cross-compilation
///
/// Note that there is no way to know at compile-time which system we'll be
/// targeting, and this test must be made at run-time (of the build script) See
/// <https://doc.rust-lang.org/cargo/reference/environment-variables.html#environment-variables-cargo-sets-for-build-scripts>
fn win_target() -> bool {
    env::var("CARGO_CFG_WINDOWS").is_ok()
}

/// Tells whether we're building for Android.
/// See [`win_target`]
#[cfg(any(feature = "bundled", feature = "bundled-windows"))]
fn android_target() -> bool {
    env::var("CARGO_CFG_TARGET_OS").is_ok_and(|v| v == "android")
}

/// Tells whether a given compiler will be used `compiler_name` is compared to
/// the content of `CARGO_CFG_TARGET_ENV` (and is always lowercase)
///
/// See [`win_target`]
fn is_compiler(compiler_name: &str) -> bool {
    env::var("CARGO_CFG_TARGET_ENV").is_ok_and(|v| v == compiler_name)
}

/// Copy bindgen file from `dir` to `out_path`.
fn copy_bindings<T: AsRef<Path>>(dir: &str, bindgen_name: &str, out_path: T) {
    let from = if cfg!(feature = "loadable_extension") {
        format!("{dir}/{bindgen_name}_ext.rs")
    } else {
        format!("{dir}/{bindgen_name}.rs")
    };
    std::fs::copy(from, out_path).expect("Could not copy bindings to output directory");
}

fn main() {
    let out_dir = env::var("OUT_DIR").unwrap();
    let out_path = Path::new(&out_dir).join("bindgen.rs");
    if cfg!(feature = "in_gecko") {
        // When inside mozilla-central, we are included into the build with
        // sqlite3.o directly, so we don't want to provide any linker arguments.
        copy_bindings("doltlite", "bindgen_bundled_version", out_path);
        return;
    }

    println!("cargo:rerun-if-env-changed=LIBSQLITE3_SYS_USE_PKG_CONFIG");
    if env::var_os("LIBSQLITE3_SYS_USE_PKG_CONFIG").is_some_and(|s| s != "0")
        || cfg!(feature = "loadable_extension")
    {
        build_linked::main(&out_dir, &out_path);
    } else if cfg!(feature = "bundled") || (win_target() && cfg!(feature = "bundled-windows")) {
        #[cfg(any(feature = "bundled", feature = "bundled-windows"))]
        build_bundled::main(&out_dir, &out_path);
        #[cfg(not(any(feature = "bundled", feature = "bundled-windows")))]
        panic!("The runtime test should not run this branch, which has not compiled any logic.")
    } else {
        build_linked::main(&out_dir, &out_path);
    }
}

#[cfg(any(feature = "bundled", feature = "bundled-windows"))]
mod build_bundled {
    use std::env;
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::process::Command;

    use super::{is_compiler, win_target};

    pub fn main(out_dir: &str, out_path: &Path) {
        let lib_name = super::lib_name();

        // This is just a sanity check, the top level `main` should ensure this.
        assert!(!(cfg!(feature = "bundled-windows") && !cfg!(feature = "bundled") && !win_target()),
            "This module should not be used: we're not on Windows and the bundled feature has not been enabled");

        cfg_select! {
            feature = "buildtime_bindgen" => {
                use super::{bindings, HeaderLocation};
                let header = HeaderLocation::FromPath(lib_name.to_owned());
                bindings::write_to_out_dir(header, out_path);
            }
            _ => {
                super::copy_bindings(lib_name, "bindgen_bundled_version", out_path);
            }
        }
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        println!("cargo:include={}/{lib_name}", manifest_dir.display());
        let source_file = "doltlite.c";
        println!("cargo:rerun-if-changed={lib_name}/{source_file}");
        println!("cargo:rerun-if-changed={lib_name}/remote/doltlite_remotesrv.c");
        println!("cargo:rerun-if-changed={lib_name}/remote/doltlite_remotesrv.h");
        println!("cargo:rerun-if-changed={lib_name}/remote/doltlite_remotesrv_int.h");
        println!("cargo:rerun-if-changed={lib_name}/remote/doltlite_remotesrv_http.c");
        println!("cargo:rerun-if-changed={lib_name}/remote/doltlite_tls.c");
        println!("cargo:rerun-if-changed=patches");
        let upstream_source = manifest_dir.join(lib_name).join(source_file);
        let patched_source = apply_local_patches(
            &upstream_source,
            &manifest_dir.join("patches"),
            &Path::new(out_dir).join("patched-doltlite"),
        );
        let staged_remote_dir = patched_source
            .parent()
            .expect("should have a parent directory for the patched DoltLite source");
        let staged_remote_tls = staged_remote_dir.join("doltlite_tls.c");
        let staged_mbedtls_net = staged_remote_dir.join("mbedtls/library/net_sockets.c");
        // The native server sidecar provides platform-specific thread and
        // socket shims for Windows and POSIX targets.
        let remote_supported = cfg!(feature = "remote")
            && !env::var("TARGET").is_ok_and(|target| target.starts_with("wasm32"));
        let remote_dir = Path::new(lib_name).join("remote");
        let auth_is_in_amalgamation = if remote_supported {
            append_remote_server_if_missing(&patched_source, staged_remote_dir)
        } else {
            false
        };
        let mut cfg = cc::Build::new();
        cfg.file(&patched_source);

        #[cfg(feature = "blockcachevfs")]
        add_blockcachevfs(&mut cfg, manifest_dir, out_dir);

        // DoltLite's amalgamation includes both Windows headers used by
        // SQLite and Winsock2 headers used by the remote implementation.
        // Without this, <windows.h> may include legacy <winsock.h>, which
        // conflicts with <winsock2.h> on current Windows SDKs.
        if win_target() {
            cfg.define("WIN32_LEAN_AND_MEAN", None);
            // The enlarged amalgamation exceeds the ordinary COFF section
            // limit once function and data sections are enabled.
            if cfg.get_compiler().is_like_msvc() {
                cfg.flag("/bigobj");
            } else {
                cfg.flag("-Wa,-mbig-obj");
            }
        }

        if remote_supported {
            let ed25519_dir = remote_dir.join("ed25519");
            let mbedtls_dir = remote_dir.join("mbedtls");
            let mbedtls_library_dir = mbedtls_dir.join("library");
            let mut mbedtls_sources = std::fs::read_dir(&mbedtls_library_dir)
                .expect("should read bundled mbedTLS sources")
                .map(|entry| {
                    entry
                        .expect("should read bundled mbedTLS source entry")
                        .path()
                })
                .filter(|path| path.extension().is_some_and(|ext| ext == "c"))
                .collect::<Vec<_>>();
            mbedtls_sources.retain(|path| {
                path.file_name().and_then(|name| name.to_str()) != Some("net_sockets.c")
            });
            mbedtls_sources.push(staged_mbedtls_net.clone());
            mbedtls_sources.sort();

            println!("cargo:rerun-if-changed={}", remote_dir.display());
            cfg.define("DOLTLITE_HAVE_AUTH", None)
                .define("DOLTLITE_REMOTE_SERVER", None)
                .include(staged_remote_dir)
                .include(&remote_dir)
                .include(&ed25519_dir)
                .include(mbedtls_dir.join("include"))
                .include(&mbedtls_library_dir);
            if auth_is_in_amalgamation {
                cfg.define("MBEDTLS_USER_CONFIG_FILE", "\"doltlite_mbedtls_config.h\"")
                    .files(
                        [
                            "threading.c",
                            "ssl_tls12_server.c",
                            "ssl_tls13_server.c",
                            "ssl_cache.c",
                            "ssl_cookie.c",
                            "ssl_ticket.c",
                        ]
                        .map(|name| mbedtls_library_dir.join(name)),
                    );
            } else {
                cfg.define("MBEDTLS_THREADING_C", None)
                    .define("MBEDTLS_THREADING_ALT", None)
                    .file(remote_dir.join("doltlite_creds.c"))
                    .file(&staged_remote_tls)
                    .files(
                        [
                            "fe.c",
                            "ge.c",
                            "sc.c",
                            "sha512.c",
                            "keypair.c",
                            "sign.c",
                            "verify.c",
                        ]
                        .map(|name| ed25519_dir.join(name)),
                    )
                    .files(mbedtls_sources);
            }
        }

        cfg.flag("-DSQLITE_CORE")
            .flag("-DSQLITE_DEFAULT_FOREIGN_KEYS=1")
            .flag("-DSQLITE_ENABLE_API_ARMOR")
            .flag("-DSQLITE_ENABLE_COLUMN_METADATA")
            .flag("-DSQLITE_ENABLE_DBSTAT_VTAB")
            .flag("-DSQLITE_ENABLE_FTS3")
            .flag("-DSQLITE_ENABLE_FTS3_PARENTHESIS")
            .flag("-DSQLITE_ENABLE_FTS5")
            .flag("-DSQLITE_ENABLE_JSON1")
            .flag("-DSQLITE_ENABLE_LOAD_EXTENSION=1")
            .flag("-DSQLITE_ENABLE_RTREE")
            .flag("-DSQLITE_ENABLE_STAT4")
            .flag("-DSQLITE_SOUNDEX")
            .flag("-DSQLITE_THREADSAFE=1")
            .flag("-DSQLITE_USE_URI")
            .flag("-DHAVE_USLEEP=1")
            .flag("-DHAVE_ISNAN")
            .flag("-D_POSIX_THREAD_SAFE_FUNCTIONS") // cross compile with MinGW
            .warnings(false);

        // on android sqlite can't figure out where to put the temp files.
        // the bundled sqlite on android also uses `SQLITE_TEMP_STORE=3`.
        // https://android.googlesource.com/platform/external/sqlite/+/2c8c9ae3b7e6f340a19a0001c2a889a211c9d8b2/dist/Android.mk
        if super::android_target() {
            cfg.flag("-DSQLITE_TEMP_STORE=3");
        }

        if cfg!(feature = "with-asan") {
            cfg.flag("-fsanitize=address");
        }

        // If explicitly requested: enable static linking against the Microsoft Visual
        // C++ Runtime to avoid dependencies on vcruntime140.dll and similar libraries.
        if env::var("CARGO_CFG_TARGET_FEATURE")
            .is_ok_and(|v| v.split(',').any(|tf| tf == "crt-static"))
            && is_compiler("msvc")
        {
            cfg.static_crt(true);
        }

        if !win_target() {
            cfg.flag("-DHAVE_LOCALTIME_R");
        }
        if env::var("TARGET").is_ok_and(|v| v.starts_with("wasm32-wasi")) {
            cfg.flag("-USQLITE_THREADSAFE")
                .flag("-DSQLITE_THREADSAFE=0")
                // https://github.com/rust-lang/rust/issues/74393
                .flag("-DLONGDOUBLE_TYPE=double")
                .flag("-D_WASI_EMULATED_MMAN")
                .flag("-D_WASI_EMULATED_GETPID")
                .flag("-D_WASI_EMULATED_SIGNAL")
                .flag("-D_WASI_EMULATED_PROCESS_CLOCKS");

            if cfg!(feature = "wasm32-wasi-vfs") {
                panic!("wasm32-wasi-vfs is not available with the bundled DoltLite backend");
            }
        }
        if env::var("TARGET").is_ok_and(|v| v.contains("emscripten")) {
            // The amalgamation's unix VFS section has `<fcntl.h>` commented out
            // unconditionally ("standard include files", ahead of unixOpen/
            // unixFileLock and the syscall table). glibc/BSD libc headers leak
            // open()/fcntl()/O_CREAT/struct flock declarations transitively
            // through other includes, masking this on macOS/Linux, but
            // Emscripten's musl libc does not, so the same code fails to compile
            // there with a string of "undeclared identifier" errors. Force-
            // including the header (rather than patching the amalgamation) fixes
            // it with no behavior change on other targets, where it's a no-op.
            cfg.flag("-include").flag("fcntl.h");
        }
        if cfg!(feature = "unlock_notify") {
            cfg.flag("-DSQLITE_ENABLE_UNLOCK_NOTIFY");
        }
        if cfg!(feature = "column_metadata") {
            cfg.flag("-DSQLITE_ENABLE_COLUMN_METADATA");
        }
        if cfg!(feature = "preupdate_hook") {
            cfg.flag("-DSQLITE_ENABLE_PREUPDATE_HOOK");
        }
        if cfg!(feature = "session") {
            cfg.flag("-DSQLITE_ENABLE_SESSION");
        }

        if let Ok(limit) = env::var("SQLITE_MAX_VARIABLE_NUMBER") {
            cfg.flag(format!("-DSQLITE_MAX_VARIABLE_NUMBER={limit}"));
        }
        println!("cargo:rerun-if-env-changed=SQLITE_MAX_VARIABLE_NUMBER");

        if let Ok(limit) = env::var("SQLITE_MAX_EXPR_DEPTH") {
            cfg.flag(format!("-DSQLITE_MAX_EXPR_DEPTH={limit}"));
        }
        println!("cargo:rerun-if-env-changed=SQLITE_MAX_EXPR_DEPTH");

        if let Ok(limit) = env::var("SQLITE_MAX_COLUMN") {
            cfg.flag(format!("-DSQLITE_MAX_COLUMN={limit}"));
        }
        println!("cargo:rerun-if-env-changed=SQLITE_MAX_COLUMN");

        if let Ok(extras) = env::var("LIBSQLITE3_FLAGS") {
            for extra in extras.split_whitespace() {
                if extra.starts_with("-D") || extra.starts_with("-U") {
                    cfg.flag(extra);
                } else if extra.starts_with("SQLITE_") {
                    cfg.flag(format!("-D{extra}"));
                } else {
                    panic!("Don't understand {extra} in LIBSQLITE3_FLAGS");
                }
            }
        }
        println!("cargo:rerun-if-env-changed=LIBSQLITE3_FLAGS");

        cfg.compile(lib_name);
        if win_target() {
            // The DoltLite amalgamation always includes its remote client and
            // auth implementation, even when the Rust `remote` feature (which
            // exposes the in-process server) is disabled. Emit these after the
            // static archive because GNU linkers resolve libraries in order.
            println!("cargo:rustc-link-lib=ws2_32");
            println!("cargo:rustc-link-lib=bcrypt");
            println!("cargo:rustc-link-lib=crypt32");
        }
        if remote_supported && auth_is_in_amalgamation {
            compile_server_tls(&remote_dir, staged_remote_dir, &staged_remote_tls);
        }

        println!("cargo:lib_dir={out_dir}");
    }

    #[cfg(feature = "blockcachevfs")]
    fn add_blockcachevfs(cfg: &mut cc::Build, manifest_dir: &Path, out_dir: &str) {
        use std::fs;

        let source_dir = manifest_dir.join("cloudsqlite/src");
        if !source_dir.is_dir() {
            panic!(
                "vendored Cloud Backed SQLite source directory is missing: {}",
                source_dir.display()
            );
        }
        println!(
            "cargo:rerun-if-changed={}",
            manifest_dir.join("cloudsqlite").display()
        );

        // CBS ships a sqlite3.h next to its sources.  Its quoted includes
        // would win over -I paths and silently compile against a second
        // SQLite ABI.  Compile from an OUT_DIR staging directory containing
        // only CBS's VFS files and the bundled DoltLite public header under
        // the name expected by CBS instead.
        let stage = Path::new(out_dir).join("blockcachevfs-src");
        if stage.exists() {
            fs::remove_dir_all(&stage).expect("could not clear CBS source staging directory");
        }
        fs::create_dir_all(&stage).expect("could not create CBS source staging directory");
        let sources = [
            "blockcachevfs.c",
            "simplexml.c",
            "bcvutil.c",
            "bcvmodule.c",
            "bcvlog.c",
            "bcvencrypt.c",
        ];
        let headers = [
            "blockcachevfs.h",
            "bcv_int.h",
            "bcvutil.h",
            "bcvmodule.h",
            "bcvencrypt.h",
            "simplexml.h",
        ];
        for name in sources.iter().chain(headers.iter()).copied() {
            let from = source_dir.join(name);
            if !from.is_file() {
                panic!("CBS source directory is missing {}", from.display());
            }
            fs::copy(&from, stage.join(name)).unwrap_or_else(|error| {
                panic!("could not stage CBS source {}: {error}", from.display())
            });
            println!("cargo:rerun-if-changed={}", from.display());
        }
        fs::copy(
            manifest_dir.join("doltlite/doltlite.h"),
            stage.join("sqlite3.h"),
        )
        .expect("could not stage bundled DoltLite header for CBS");
        apply_blockcache_patches(&stage, &manifest_dir.join("patches/blockcachevfs"));

        // curl-sys, openssl-sys, and libz-sys own native linking for this
        // feature. Their metadata keeps the static libraries registered once
        // and in Cargo's dependency order. CBS itself needs CURL_STATICLIB so
        // curl headers use static declarations on Windows as well.
        let browser_target =
            env::var("CARGO_CFG_TARGET_OS").is_ok_and(|target_os| target_os == "emscripten");
        if env::var_os("CARGO_CFG_DEBUG_ASSERTIONS").is_some() {
            cfg.define("BCV_DEBUG_LOOPBACK_HTTP", None);
        }
        if browser_target && env::var_os("CARGO_FEATURE_BROWSER_CLOUD_TESTS").is_some() {
            cfg.define("BCV_BROWSER_CLOUD_TESTS", None);
        }
        cfg.files(sources.iter().map(|name| stage.join(name)))
            .include(&stage)
            .flag("-DSQLITE_CORE")
            .flag("-DSQLITE_THREADSAFE=1")
            .define("BCV_DOLTLITE_INTEGRATION", None)
            .warnings(false);

        if !browser_target {
            // Native CBS uses the bundled curl and OpenSSL implementations.
            // The Emscripten dispatcher uses synchronous worker XHR and RustCrypto
            // hashes, so its build must not require either native library.
            cfg.define("CURL_STATICLIB", None)
                .define("DOLTLITE_BCV_BUNDLED_CURL", None);
            for (variable, library) in [
                ("DEP_CURL_INCLUDE", "bundled libcurl"),
                ("DEP_OPENSSL_INCLUDE", "vendored OpenSSL"),
            ] {
                let include = env::var_os(variable)
                    .map(PathBuf::from)
                    .unwrap_or_else(|| panic!("{variable} metadata is missing for {library}"));
                if !include.is_dir() {
                    panic!("{variable} does not name an include directory for {library}");
                }
                cfg.include(include);
            }
        }
    }

    #[cfg(feature = "blockcachevfs")]
    fn apply_blockcache_patches(stage: &Path, patch_dir: &Path) {
        use std::process::Command;

        println!("cargo:rerun-if-changed={}", patch_dir.display());
        let mut patches = std::fs::read_dir(patch_dir)
            .unwrap_or_else(|error| {
                panic!(
                    "could not read CBS patch directory {}: {error}",
                    patch_dir.display()
                )
            })
            .map(|entry| {
                entry
                    .unwrap_or_else(|error| panic!("could not read CBS patch: {error}"))
                    .path()
            })
            .filter(|path| path.extension().is_some_and(|ext| ext == "patch"))
            .collect::<Vec<_>>();
        patches.sort();
        for patch in &patches {
            println!("cargo:rerun-if-changed={}", patch.display());
        }
        if patches.is_empty() {
            panic!("the CBS patch set is empty");
        }
        let ceiling = stage.parent().unwrap_or(stage);
        let output = Command::new("git")
            .arg("apply")
            .args(&patches)
            .current_dir(stage)
            .env("GIT_CEILING_DIRECTORIES", ceiling)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output()
            .unwrap_or_else(|error| {
                panic!(
                    "could not apply CBS patches: {error}. Git is required to build blockcachevfs"
                )
            });
        if !output.status.success() {
            panic!(
                "could not apply CBS patches to {}:\n{}",
                stage.display(),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    fn append_remote_server_if_missing(amalgamation: &Path, staged_remote_dir: &Path) -> bool {
        let current = std::fs::read_to_string(amalgamation).unwrap_or_else(|error| {
            panic!(
                "could not inspect DoltLite amalgamation {}: {error}",
                amalgamation.display()
            )
        });
        let auth_is_in_amalgamation = current.contains("DOLTLITE_AMALGAMATION_AUTH");
        if current.contains("Begin file doltlite_remotesrv.c") {
            return auth_is_in_amalgamation;
        }

        let amalgamated_headers = [
            "#include \"sqliteInt.h\"",
            "#include \"chunk_store.h\"",
            "#include \"prolly_hash.h\"",
            "#include \"doltlite_remote.h\"",
            "#include \"doltlite_commit.h\"",
        ];
        let sources = [
            "doltlite_remotesrv_int.h",
            "doltlite_remotesrv.c",
            "doltlite_remotesrv_http.c",
        ]
        .map(|name| staged_remote_dir.join(name));
        let mut appended = String::new();
        appended.push_str(
            "\n/* Cargo-bundled upstream remote server sidecar. */\n\
             #undef DOLTLITE_AUTH_CLIENT_ONLY\n\
             #undef DOLTLITE_TLS_H\n",
        );
        for source_path in &sources {
            let source = std::fs::read_to_string(source_path).unwrap_or_else(|error| {
                panic!(
                    "could not read DoltLite remote-server source {}: {error}",
                    source_path.display()
                )
            });
            for line in source.lines() {
                let trimmed = line.trim();
                if amalgamated_headers.contains(&trimmed)
                    || trimmed == "#include \"doltlite_remotesrv_int.h\""
                {
                    continue;
                }
                if trimmed == "#include \"doltlite_tls.h\"" {
                    // The sidecar must re-include this header after disabling
                    // DOLTLITE_AUTH_CLIENT_ONLY to expose its server declarations.
                    // The client header also defines doltliteConnOpen inline,
                    // so give that redundant definition a private name.
                    appended
                        .push_str("#define doltliteConnOpen doltliteBundledServerHeaderConnOpen\n");
                    appended.push_str(line);
                    appended.push('\n');
                    appended.push_str("#undef doltliteConnOpen\n");
                    continue;
                }
                appended.push_str(line);
                appended.push('\n');
            }
        }

        let mut output = std::fs::OpenOptions::new()
            .append(true)
            .open(amalgamation)
            .unwrap_or_else(|error| {
                panic!(
                    "could not open patched DoltLite amalgamation {}: {error}",
                    amalgamation.display()
                )
            });
        output
            .write_all(appended.as_bytes())
            .unwrap_or_else(|error| {
                panic!(
                    "could not append DoltLite remote-server source to {}: {error}",
                    amalgamation.display()
                )
            });
        auth_is_in_amalgamation
    }

    fn compile_server_tls(remote_dir: &Path, staged_remote_dir: &Path, staged_tls_source: &Path) {
        let mbedtls_dir = remote_dir.join("mbedtls");
        let mut cfg = cc::Build::new();
        cfg.file(staged_tls_source)
            .define("DOLTLITE_REMOTE_SERVER", None)
            .define("MBEDTLS_USER_CONFIG_FILE", "\"doltlite_mbedtls_config.h\"")
            .define(
                "doltliteConnOpenTimeout",
                "doltliteBundledClientConnOpenTimeout",
            )
            .define("doltliteConnOpen", "doltliteBundledClientConnOpen")
            .define("doltliteConnWriteAll", "doltliteBundledClientConnWriteAll")
            .define("doltliteConnRead", "doltliteBundledClientConnRead")
            .define(
                "doltliteConnReadNonblock",
                "doltliteBundledClientConnReadNonblock",
            )
            .define(
                "doltliteConnSetTimeout",
                "doltliteBundledClientConnSetTimeout",
            )
            .define(
                "doltliteConnSetIdleTimeout",
                "doltliteBundledClientConnSetIdleTimeout",
            )
            .define(
                "doltliteConnTimeoutRemaining",
                "doltliteBundledClientConnTimeoutRemaining",
            )
            .define("doltliteConnIsStale", "doltliteBundledClientConnIsStale")
            .define("doltliteConnClose", "doltliteBundledClientConnClose")
            .include(staged_remote_dir)
            .include(remote_dir)
            .include(mbedtls_dir.join("include"))
            .include(mbedtls_dir.join("library"))
            .warnings(false);
        if win_target() {
            cfg.define("WIN32_LEAN_AND_MEAN", None);
        }
        cfg.compile("doltlite_server_tls");
    }

    fn apply_local_patches(upstream_source: &Path, patch_dir: &Path, output_dir: &Path) -> PathBuf {
        match std::fs::symlink_metadata(output_dir) {
            Ok(metadata) if metadata.file_type().is_dir() => {
                std::fs::remove_dir_all(output_dir).unwrap_or_else(|error| {
                    panic!(
                        "could not clear staged DoltLite patch directory {}: {error}",
                        output_dir.display()
                    )
                });
            }
            Ok(_) => {
                std::fs::remove_file(output_dir).unwrap_or_else(|error| {
                    panic!(
                        "could not remove staged DoltLite patch path {}: {error}",
                        output_dir.display()
                    )
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                panic!(
                    "could not inspect staged DoltLite patch path {}: {error}",
                    output_dir.display()
                );
            }
        }
        std::fs::create_dir_all(output_dir).unwrap_or_else(|error| {
            panic!(
                "could not create DoltLite patch directory {}: {error}",
                output_dir.display()
            )
        });
        let patched_source = output_dir.join("doltlite.c");
        std::fs::copy(upstream_source, &patched_source).unwrap_or_else(|error| {
            panic!(
                "could not copy pristine DoltLite source to {}: {error}",
                patched_source.display()
            )
        });
        for sidecar in [
            "doltlite_remotesrv.c",
            "doltlite_remotesrv.h",
            "doltlite_remotesrv_int.h",
            "doltlite_remotesrv_http.c",
            "doltlite_tls.c",
            "doltlite_tls.h",
            "doltlite_net.h",
        ] {
            let upstream_sidecar = upstream_source
                .parent()
                .expect("should have a parent directory for the DoltLite amalgamation")
                .join("remote")
                .join(sidecar);
            std::fs::copy(&upstream_sidecar, output_dir.join(sidecar)).unwrap_or_else(|error| {
                panic!(
                    "could not stage pristine DoltLite remote sidecar {}: {error}",
                    upstream_sidecar.display()
                )
            });
        }
        let upstream_mbedtls_net = upstream_source
            .parent()
            .expect("should have a parent directory for the DoltLite amalgamation")
            .join("remote/mbedtls/library/net_sockets.c");
        let staged_mbedtls_net = output_dir.join("mbedtls/library/net_sockets.c");
        std::fs::create_dir_all(
            staged_mbedtls_net
                .parent()
                .expect("should have a parent directory for the staged Mbed TLS source"),
        )
        .expect("should create the staged Mbed TLS source directory");
        std::fs::copy(&upstream_mbedtls_net, &staged_mbedtls_net).unwrap_or_else(|error| {
            panic!(
                "could not stage pristine Mbed TLS network source {}: {error}",
                upstream_mbedtls_net.display()
            )
        });

        let mut patches = std::fs::read_dir(patch_dir)
            .unwrap_or_else(|error| {
                panic!(
                    "could not read DoltLite patch directory {}: {error}",
                    patch_dir.display()
                )
            })
            .map(|entry| {
                entry
                    .unwrap_or_else(|error| panic!("could not read DoltLite patch: {error}"))
                    .path()
            })
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "patch")
            })
            .collect::<Vec<_>>();
        patches.sort();
        assert!(!patches.is_empty(), "the local DoltLite patch set is empty");
        for patch in &patches {
            println!("cargo:rerun-if-changed={}", patch.display());
        }

        let ceiling = output_dir
            .parent()
            .expect("DoltLite patch output directory must have a parent");
        let output = Command::new("git")
            .arg("apply")
            .args(&patches)
            .current_dir(output_dir)
            .env("GIT_CEILING_DIRECTORIES", ceiling)
            .env_remove("GIT_DIR")
            .env_remove("GIT_WORK_TREE")
            .env_remove("GIT_INDEX_FILE")
            .output()
            .unwrap_or_else(|error| {
                panic!(
                    "could not run `git apply` for local DoltLite patches: {error}. \
                     Git is required to build the bundled DoltLite source"
                )
            });
        if !output.status.success() {
            panic!(
                "`git apply` could not apply local DoltLite patches to {}:\n{}\
                 The upstream source may have changed or incorporated a local fix. \
                 Update the standard Git patches; do not edit the vendored amalgamation.",
                upstream_source.display(),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        patched_source
    }
}

fn env_prefix() -> &'static str {
    "DOLTLITE"
}

fn lib_name() -> &'static str {
    "doltlite"
}

pub enum HeaderLocation {
    FromEnvironment,
    Wrapper,
    FromPath(String),
}

impl From<HeaderLocation> for String {
    fn from(header: HeaderLocation) -> Self {
        match header {
            HeaderLocation::FromEnvironment => {
                let prefix = env_prefix();
                let mut header = env::var(format!("{prefix}_INCLUDE_DIR")).unwrap_or_else(|_| {
                    panic!("{prefix}_INCLUDE_DIR must be set if {prefix}_LIB_DIR is set")
                });
                header.push_str(if cfg!(feature = "loadable_extension") {
                    "/sqlite3ext.h"
                } else {
                    "/doltlite.h"
                });
                header
            }
            HeaderLocation::Wrapper => if cfg!(feature = "loadable_extension") {
                "wrapper_ext.h"
            } else {
                "wrapper.h"
            }
            .into(),
            HeaderLocation::FromPath(path) => format!(
                "{}/{}",
                path,
                if cfg!(feature = "loadable_extension") {
                    "sqlite3ext.h"
                } else if path == "doltlite" {
                    "doltlite.h"
                } else {
                    "sqlite3.h"
                }
            ),
        }
    }
}

mod build_linked {
    #[cfg(feature = "vcpkg")]
    extern crate vcpkg;

    use super::{bindings, env_prefix, is_compiler, lib_name, win_target, HeaderLocation};
    use std::env;
    use std::path::Path;

    pub fn main(_out_dir: &str, out_path: &Path) {
        let header = find_sqlite();
        if (cfg!(any(feature = "bundled_bindings", feature = "bundled",))
            || (win_target() && cfg!(feature = "bundled-windows")))
            && !cfg!(feature = "buildtime_bindgen")
        {
            // Generally means the `bundled_bindings` feature is enabled.
            // Most users are better off with turning
            // on buildtime_bindgen instead, but this is still supported as we
            // have runtime version checks and there are good reasons to not
            // want to run bindgen.
            super::copy_bindings(lib_name(), "bindgen_bundled_version", out_path);
        } else {
            bindings::write_to_out_dir(header, out_path);
        }
    }

    #[cfg(not(feature = "loadable_extension"))]
    fn find_link_mode() -> &'static str {
        // If the user specifies DOLTLITE_STATIC, do static linking unless it is
        // explicitly set to 0.
        match &env::var(format!("{}_STATIC", env_prefix())) {
            Ok(v) if v != "0" => "static",
            _ => "dylib",
        }
    }
    // Prints the necessary cargo link commands and returns the path to the header.
    fn find_sqlite() -> HeaderLocation {
        let link_lib = lib_name();

        println!("cargo:rerun-if-env-changed={}_INCLUDE_DIR", env_prefix());
        println!("cargo:rerun-if-env-changed={}_LIB_DIR", env_prefix());
        println!("cargo:rerun-if-env-changed={}_STATIC", env_prefix());
        if cfg!(feature = "vcpkg") && is_compiler("msvc") {
            println!("cargo:rerun-if-env-changed=VCPKGRS_DYNAMIC");
        }

        // Dependents can access DEP_DOLTLITE_LINK_TARGET to get this value.
        // This is useful for checking whether the backend is doltlite or
        // another SQLite-compatible library.
        #[cfg(not(feature = "loadable_extension"))]
        println!("cargo:link-target={link_lib}");

        // Allow users to specify where to find SQLite.
        if let Ok(dir) = env::var(format!("{}_LIB_DIR", env_prefix())) {
            // Try to use pkg-config to determine link commands
            let pkgconfig_path = Path::new(&dir).join("pkgconfig");
            env::set_var("PKG_CONFIG_PATH", pkgconfig_path);
            #[cfg(not(feature = "loadable_extension"))]
            if pkg_config::Config::new()
                .atleast_version("3.45.3")
                .probe(link_lib)
                .is_err()
            {
                // Otherwise just emit the bare minimum link commands.
                println!("cargo:rustc-link-lib={}={link_lib}", find_link_mode());
                println!("cargo:rustc-link-search={dir}");
            }
            return HeaderLocation::FromEnvironment;
        }

        if let Some(header) = try_vcpkg() {
            return header;
        }

        // See if pkg-config can do everything for us.
        if let Ok(mut lib) = pkg_config::Config::new()
            .atleast_version("3.45.3")
            .print_system_libs(false)
            .probe(link_lib)
        {
            if let Some(header) = lib.include_paths.pop() {
                HeaderLocation::FromPath(header.to_string_lossy().into())
            } else {
                HeaderLocation::Wrapper
            }
        } else {
            // No env var set and pkg-config couldn't help; just output the link-lib
            // request and hope that the library exists on the system paths. We used to
            // output /usr/lib explicitly, but that can introduce other linking problems;
            // see https://github.com/rusqlite/rusqlite/issues/207.
            #[cfg(not(feature = "loadable_extension"))]
            println!("cargo:rustc-link-lib={}={link_lib}", find_link_mode());
            HeaderLocation::Wrapper
        }
    }

    fn try_vcpkg() -> Option<HeaderLocation> {
        if cfg!(feature = "vcpkg") && is_compiler("msvc") {
            // See if vcpkg can find it.
            if let Ok(mut lib) = vcpkg::Config::new().probe(lib_name()) {
                if let Some(header) = lib.include_paths.pop() {
                    return Some(HeaderLocation::FromPath(header.to_string_lossy().into()));
                }
            }
            None
        } else {
            None
        }
    }
}

#[cfg(not(feature = "buildtime_bindgen"))]
#[allow(dead_code)]
mod bindings {
    use super::HeaderLocation;

    use std::path::Path;

    static PREBUILT_BINDGENS: &[&str] = &["bindgen_3.45.3"];

    pub fn write_to_out_dir(_header: HeaderLocation, out_path: &Path) {
        let name = PREBUILT_BINDGENS[PREBUILT_BINDGENS.len() - 1];
        super::copy_bindings("bindgen-bindings", name, out_path);
    }
}

#[cfg(feature = "buildtime_bindgen")]
mod bindings {
    use super::HeaderLocation;
    use bindgen::callbacks::{IntKind, ParseCallbacks};

    use std::path::Path;
    #[derive(Debug)]
    struct SqliteTypeChooser;

    impl ParseCallbacks for SqliteTypeChooser {
        fn int_macro(&self, name: &str, _value: i64) -> Option<IntKind> {
            if name == "SQLITE_SERIALIZE_NOCOPY"
                || name.starts_with("SQLITE_DESERIALIZE_")
                || name.starts_with("SQLITE_PREPARE_")
                || name.starts_with("SQLITE_TRACE_")
            {
                Some(IntKind::UInt)
            } else {
                None
            }
        }
    }

    // Are we generating the bundled bindings? Used to avoid emitting things
    // that would be problematic in bundled builds. This env var is set by
    // `upgrade_git.sh`.
    fn generating_bundled_bindings() -> bool {
        // Hacky way to know if we're generating the bundled bindings
        println!("cargo:rerun-if-env-changed=LIBDOLTLITE_SYS_BUNDLING");
        println!("cargo:rerun-if-env-changed=LIBSQLITE3_SYS_BUNDLING");
        std::env::var("LIBDOLTLITE_SYS_BUNDLING")
            .or_else(|_| std::env::var("LIBSQLITE3_SYS_BUNDLING"))
            .is_ok_and(|v| v != "0")
    }

    pub fn write_to_out_dir(header: HeaderLocation, out_path: &Path) {
        let header: String = header.into();
        let mut bindings = bindgen::builder()
            .default_macro_constant_type(bindgen::MacroTypeVariation::Signed)
            .disable_nested_struct_naming()
            .generate_comments(false)
            .generate_cstr(true)
            .use_core()
            .trust_clang_mangling(false)
            .header(header.clone())
            .parse_callbacks(Box::new(SqliteTypeChooser));
        if cfg!(feature = "loadable_extension") {
            bindings = bindings.ignore_functions(); // see generate_functions
        } else {
            bindings = bindings
                .blocklist_function("sqlite3_auto_extension")
                .raw_line(
                    r#"extern "C" {
    pub fn sqlite3_auto_extension(
        xEntryPoint: ::core::option::Option<
            unsafe extern "C" fn(
                db: *mut sqlite3,
                pzErrMsg: *mut *mut ::core::ffi::c_char,
                _: *const sqlite3_api_routines,
            ) -> ::core::ffi::c_int,
        >,
    ) -> ::core::ffi::c_int;
}"#,
                )
                .blocklist_function("sqlite3_cancel_auto_extension")
                .raw_line(
                    r#"extern "C" {
    pub fn sqlite3_cancel_auto_extension(
        xEntryPoint: ::core::option::Option<
            unsafe extern "C" fn(
                db: *mut sqlite3,
                pzErrMsg: *mut *mut ::core::ffi::c_char,
                _: *const sqlite3_api_routines,
            ) -> ::core::ffi::c_int,
        >,
    ) -> ::core::ffi::c_int;
}"#,
                )
                .blocklist_function(".*16.*")
                .blocklist_function("sqlite3_close_v2")
                .blocklist_function("sqlite3_create_collation")
                .blocklist_function("sqlite3_create_function")
                .blocklist_function("sqlite3_create_module")
                .blocklist_function("sqlite3_prepare");
        }

        if cfg!(feature = "unlock_notify") {
            bindings = bindings.clang_arg("-DSQLITE_ENABLE_UNLOCK_NOTIFY");
        }
        if cfg!(feature = "preupdate_hook") {
            bindings = bindings.clang_arg("-DSQLITE_ENABLE_PREUPDATE_HOOK");
        }
        if cfg!(feature = "session") {
            bindings = bindings.clang_arg("-DSQLITE_ENABLE_SESSION");
        }

        // When cross compiling unless effort is taken to fix the issue, bindgen
        // will find the wrong headers. There's only one header included by the
        // amalgamated `sqlite.h`: `stdarg.h`.
        //
        // Thankfully, there's almost no case where rust code needs to use
        // functions taking `va_list` (It's nearly impossible to get a `va_list`
        // in Rust unless you get passed it by C code for some reason).
        //
        // Arguably, we should never be including these, but we include them for
        // the cases where they aren't totally broken...
        let target_arch = std::env::var("TARGET").unwrap();
        let host_arch = std::env::var("HOST").unwrap();
        let is_cross_compiling = target_arch != host_arch;

        // Note that when generating the bundled file, we're essentially always
        // cross compiling.
        if generating_bundled_bindings() || is_cross_compiling {
            // Get rid of va_list, as it's not
            bindings = bindings
                .blocklist_function("sqlite3_vmprintf")
                .blocklist_function("sqlite3_vsnprintf")
                .blocklist_function("sqlite3_str_vappendf")
                .blocklist_type("va_list")
                .blocklist_item("__.*");
        }

        let bindings = bindings
            .layout_tests(false)
            .generate()
            .unwrap_or_else(|_| panic!("could not run bindgen on header {header}"));

        cfg_select! {
            feature = "loadable_extension" => {
                let mut output = Vec::new();
                bindings
                    .write(Box::new(&mut output))
                    .expect("could not write output of bindgen");
                let mut output = String::from_utf8(output).expect("bindgen output was not UTF-8?!");
                super::loadable_extension::generate_functions(&mut output);
                std::fs::write(out_path, output.as_bytes())
                    .unwrap_or_else(|_| panic!("Could not write to {out_path:?}"));
            }
            _ => bindings
                .write_to_file(out_path)
                .unwrap_or_else(|_| panic!("Could not write to {out_path:?}")),
        }
    }
}

#[cfg(all(feature = "buildtime_bindgen", feature = "loadable_extension"))]
mod loadable_extension {
    /// try to generate similar rust code for all `#define sqlite3_xyz
    /// sqlite3_api->abc` macros` in sqlite3ext.h
    pub fn generate_functions(output: &mut String) {
        // (1) parse sqlite3_api_routines fields from bindgen output
        let ast: syn::File = syn::parse_str(output).expect("could not parse bindgen output");
        let sqlite3_api_routines: syn::ItemStruct = ast
            .items
            .into_iter()
            .find_map(|i| {
                if let syn::Item::Struct(s) = i {
                    if s.ident == "sqlite3_api_routines" {
                        Some(s)
                    } else {
                        None
                    }
                } else {
                    None
                }
            })
            .expect("could not find sqlite3_api_routines");
        let sqlite3_api_routines_ident = sqlite3_api_routines.ident;
        let p_api = quote::format_ident!("p_api");
        let mut stores = Vec::new();
        let mut malloc = Vec::new();
        // (2) `#define sqlite3_xyz sqlite3_api->abc` => `pub unsafe fn
        // sqlite3_xyz(args) -> ty {...}` for each `abc` field:
        for field in sqlite3_api_routines.fields {
            let ident = field.ident.expect("unnamed field");
            let span = ident.span();
            let name = ident.to_string();
            if name.contains("16") {
                continue; // skip UTF-16 api as rust uses UTF-8
            } else if name == "vmprintf" || name == "xvsnprintf" || name == "str_vappendf" {
                continue; // skip va_list
            } else if name == "aggregate_count"
                || name == "expired"
                || name == "global_recover"
                || name == "thread_cleanup"
                || name == "transfer_bindings"
                || name == "create_collation"
                || name == "create_function"
                || name == "create_module"
                || name == "prepare"
                || name == "close_v2"
            {
                continue; // omit deprecated
            }
            let sqlite3_name = match name.as_ref() {
                "xthreadsafe" => "sqlite3_threadsafe".to_owned(),
                "interruptx" => "sqlite3_interrupt".to_owned(),
                _ => {
                    format!("sqlite3_{name}")
                }
            };
            let ptr_name =
                syn::Ident::new(format!("__{}", sqlite3_name.to_uppercase()).as_ref(), span);
            let sqlite3_fn_name = syn::Ident::new(&sqlite3_name, span);
            let method =
                extract_method(&field.ty).unwrap_or_else(|| panic!("unexpected type for {name}"));
            let arg_names: syn::punctuated::Punctuated<&syn::Ident, syn::token::Comma> = method
                .inputs
                .iter()
                .map(|i| &i.name.as_ref().unwrap().0)
                .collect();
            let args = &method.inputs;
            // vtab_config/sqlite3_vtab_config: ok
            let varargs = &method.variadic;
            if varargs.is_some() && "db_config" != name && "log" != name && "vtab_config" != name {
                continue; // skip ...
            }
            let ty = &method.output;
            let tokens = if "db_config" == name {
                quote::quote! {
                    static #ptr_name: ::core::sync::atomic::AtomicPtr<()> = ::core::sync::atomic::AtomicPtr::new(::core::ptr::null_mut());
                    pub unsafe fn #sqlite3_fn_name(#args arg3: ::core::ffi::c_int, arg4: *mut ::core::ffi::c_int) #ty {
                        let ptr = #ptr_name.load(::core::sync::atomic::Ordering::Acquire);
                        assert!(!ptr.is_null(), "SQLite API not initialized");
                        let fun: unsafe extern "C" fn(#args #varargs) #ty = ::core::mem::transmute(ptr);
                        (fun)(#arg_names, arg3, arg4)
                    }
                }
            } else if "log" == name {
                quote::quote! {
                    static #ptr_name: ::core::sync::atomic::AtomicPtr<()> = ::core::sync::atomic::AtomicPtr::new(::core::ptr::null_mut());
                    pub unsafe fn #sqlite3_fn_name(#args arg3: *const ::core::ffi::c_char) #ty {
                        let ptr = #ptr_name.load(::core::sync::atomic::Ordering::Acquire);
                        assert!(!ptr.is_null(), "SQLite API not initialized");
                        let fun: unsafe extern "C" fn(#args #varargs) #ty = ::core::mem::transmute(ptr);
                        (fun)(#arg_names, arg3)
                    }
                }
            } else {
                quote::quote! {
                    static #ptr_name: ::core::sync::atomic::AtomicPtr<()> = ::core::sync::atomic::AtomicPtr::new(::core::ptr::null_mut());
                    pub unsafe fn #sqlite3_fn_name(#args) #ty {
                        let ptr = #ptr_name.load(::core::sync::atomic::Ordering::Acquire);
                        assert!(!ptr.is_null(), "SQLite API not initialized or SQLite feature omitted");
                        let fun: unsafe extern "C" fn(#args #varargs) #ty = ::core::mem::transmute(ptr);
                        (fun)(#arg_names)
                    }
                }
            };
            output.push_str(&prettyplease::unparse(
                &syn::parse2(tokens).expect("could not parse quote output"),
            ));
            output.push('\n');
            if name == "malloc" {
                &mut malloc
            } else {
                &mut stores
            }
            .push(quote::quote! {
                if let Some(fun) = (*#p_api).#ident {
                    #ptr_name.store(
                        fun as usize as *mut (),
                        ::core::sync::atomic::Ordering::Release,
                    );
                }
            });
        }
        // (3) generate rust code similar to SQLITE_EXTENSION_INIT2 macro
        let tokens = quote::quote! {
            /// Like SQLITE_EXTENSION_INIT2 macro
            pub unsafe fn rusqlite_extension_init2(#p_api: *mut #sqlite3_api_routines_ident) -> ::core::result::Result<(), crate::InitError> {
                #(#malloc)* // sqlite3_malloc needed by to_sqlite_error
                if let Some(fun) = (*#p_api).libversion_number {
                    let version = fun();
                    if SQLITE_VERSION_NUMBER > version {
                        return Err(crate::InitError::VersionMismatch{compile_time: SQLITE_VERSION_NUMBER, runtime: version});
                    }
                } else {
                    return Err(crate::InitError::NullFunctionPointer);
                }
                #(#stores)*
                Ok(())
            }
        };
        output.push_str(&prettyplease::unparse(
            &syn::parse2(tokens).expect("could not parse quote output"),
        ));
        output.push('\n');
    }

    fn extract_method(ty: &syn::Type) -> Option<&syn::TypeFnPtr> {
        match ty {
            syn::Type::Path(tp) => tp.path.segments.last(),
            _ => None,
        }
        .map(|seg| match &seg.arguments {
            syn::PathArguments::AngleBracketed(args) => args.args.first(),
            _ => None,
        })?
        .map(|arg| match arg {
            syn::GenericArgument::Type(t) => Some(t),
            _ => None,
        })?
        .map(|ty| match ty {
            syn::Type::FnPtr(r) => Some(r),
            _ => None,
        })?
    }
}
