//! Safe, process-lifetime access to Cloud Backed SQLite's block-cache VFS.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::fmt;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt as _;
use std::path::Path;
use std::ptr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use sha2::{Digest as _, Sha256};

use crate::error::{Error, check};
use crate::{Connection, OpenFlags, Result, ffi};

use crate::ffi::bcvutil as raw_util;
use crate::ffi::blockcachevfs as raw;

const MIN_CONTAINER_BLOCK_SIZE: u32 = 32 * 1024;

#[cfg(feature = "remote")]
pub(crate) const SQLITE_OPEN_DOLTLITE_NO_SEED: i32 = 0x0080_0000;

/// An error returned by an authentication callback.
#[derive(Debug, Clone)]
pub struct AuthError(
    /// Human-readable callback failure.
    pub String,
);

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AuthError {}

/// A callback that supplies a cloud provider authentication token.
pub type AuthCallback =
    dyn Fn(&str, &str, &str) -> std::result::Result<String, AuthError> + Send + Sync + 'static;

/// Fixed block-work total once the final staging plan is known.
///
/// The plan counts all complete-block work for the VFS attachment, including
/// blocks already uploaded or verified as reused and blocks still to stage.
/// `bytes` is the full block payload size for that work; it does not predict
/// network bytes because some objects may be reused.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct UploadPlan {
    /// Total number of complete blocks in the plan.
    pub blocks: u64,
    /// Total full-size block payload bytes in the plan.
    pub bytes: u64,
}

/// Cumulative complete-block upload progress for one VFS attachment.
///
/// `expected` is unknown while DoltLite is still producing data. It becomes
/// available after the explicit final checkpoint has quiesced the WAL and
/// counted the remaining dirty blocks.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct UploadProgress {
    /// Number of blocks created successfully in cloud storage.
    pub uploaded_blocks: u64,
    /// Bytes in blocks created successfully in cloud storage.
    pub uploaded_bytes: u64,
    /// Number of existing immutable blocks accepted after exact-byte verification.
    pub reused_blocks: u64,
    /// Bytes in existing immutable blocks accepted after exact-byte verification.
    pub reused_bytes: u64,
    /// Fixed total block-work plan, available after final staging is planned.
    pub expected: Option<UploadPlan>,
}

/// Storage operation where a session-owned VFS first observed a terminal failure.
#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageFailurePhase {
    /// Reading or updating the VFS's local block cache.
    LocalBlockCache,
    /// Fetching a content-addressed block from the object store.
    BlockRead,
    /// Creating a content-addressed block before checkpoint publication.
    StageBlockPut,
    /// Reading and verifying an immutable object that already existed.
    VerifyExistingBlock,
    /// Writing the session's durable block-protection marker.
    ProtectSessionBlock,
    /// Creating a content-addressed block during final manifest upload.
    FinalBlockPut,
    /// Creating or validating a session checkpoint.
    SessionCheckpoint,
    /// Accepting a session checkpoint.
    SessionAccept,
    /// Publishing a session checkpoint to the database manifest.
    SessionPublish,
}

#[cfg(feature = "remote")]
impl StorageFailurePhase {
    fn from_raw(value: c_int) -> Option<Self> {
        match value {
            raw::SQLITE_BCVFS_STORAGE_FAILURE_LOCAL_CACHE => Some(Self::LocalBlockCache),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_BLOCK_READ => Some(Self::BlockRead),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_STAGE_PUT => Some(Self::StageBlockPut),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_VERIFY_EXISTING => Some(Self::VerifyExistingBlock),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_PROTECT_SESSION => Some(Self::ProtectSessionBlock),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_FINAL_PUT => Some(Self::FinalBlockPut),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_SESSION_CHECKPOINT => Some(Self::SessionCheckpoint),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_SESSION_ACCEPT => Some(Self::SessionAccept),
            raw::SQLITE_BCVFS_STORAGE_FAILURE_SESSION_PUBLISH => Some(Self::SessionPublish),
            _ => None,
        }
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::LocalBlockCache => "local block cache",
            Self::BlockRead => "block read",
            Self::StageBlockPut => "staged block upload",
            Self::VerifyExistingBlock => "existing block verification",
            Self::ProtectSessionBlock => "session block protection",
            Self::FinalBlockPut => "final block upload",
            Self::SessionCheckpoint => "session checkpoint",
            Self::SessionAccept => "session acceptance",
            Self::SessionPublish => "session publication",
        }
    }
}

/// Safe error code category captured at a terminal storage boundary.
#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageFailureCause {
    /// The object store returned an HTTP status code.
    HttpStatus(u16),
    /// SQLite or the CBS VFS returned an extended SQLite result code.
    SqliteCode(i32),
}

/// Credential-free snapshot of the first terminal storage failure in a server attempt.
///
/// The snapshot records the first low-level storage failure reported by the
/// session-owned VFS. It is useful diagnostic context, not proof that no other
/// failure contributed to a higher-level operation. It contains no provider
/// URL, credentials, or response body.
#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StorageFailure {
    /// Operation that first reported a terminal storage failure.
    pub phase: StorageFailurePhase,
    /// Safe failure category and numeric code.
    pub cause: StorageFailureCause,
}

#[cfg(feature = "remote")]
impl StorageFailure {
    fn from_raw(phase: c_int, kind: c_int, code: c_int) -> Option<Self> {
        let phase = StorageFailurePhase::from_raw(phase)?;
        let cause = match kind {
            raw::SQLITE_BCVFS_STORAGE_FAILURE_CAUSE_HTTP => {
                StorageFailureCause::HttpStatus(u16::try_from(code).ok()?)
            }
            raw::SQLITE_BCVFS_STORAGE_FAILURE_CAUSE_SQLITE => StorageFailureCause::SqliteCode(code),
            _ => return None,
        };
        Some(Self { phase, cause })
    }
}

#[cfg(feature = "remote")]
impl fmt::Display for StorageFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.cause {
            StorageFailureCause::HttpStatus(status) => {
                write!(f, "{} failed with HTTP {status}", self.phase.as_str())
            }
            StorageFailureCause::SqliteCode(code) => {
                write!(f, "{} failed with SQLite code {code}", self.phase.as_str())
            }
        }
    }
}

#[cfg(feature = "remote")]
pub(crate) type StorageFailureSlot = Arc<Mutex<Option<StorageFailure>>>;

#[cfg(feature = "remote")]
pub(crate) type UploadProgressCallback = dyn Fn(UploadProgress) + Send + Sync + 'static;

#[cfg(feature = "remote")]
struct UploadProgressState {
    callback: Arc<UploadProgressCallback>,
    current: Mutex<UploadProgress>,
}

#[cfg(feature = "remote")]
impl UploadProgressState {
    fn report(&self, event: c_int, blocks: u64, bytes: u64) {
        let mut current = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match event {
            raw::SQLITE_BCVFS_UPLOAD_PROGRESS_UPLOADED_BLOCK => {
                current.uploaded_blocks = current.uploaded_blocks.saturating_add(blocks);
                current.uploaded_bytes = current.uploaded_bytes.saturating_add(bytes);
            }
            raw::SQLITE_BCVFS_UPLOAD_PROGRESS_REUSED_BLOCK => {
                current.reused_blocks = current.reused_blocks.saturating_add(blocks);
                current.reused_bytes = current.reused_bytes.saturating_add(bytes);
            }
            raw::SQLITE_BCVFS_UPLOAD_PROGRESS_PLAN => {
                current.expected = Some(UploadPlan {
                    blocks: current
                        .uploaded_blocks
                        .saturating_add(current.reused_blocks)
                        .saturating_add(blocks),
                    bytes: current
                        .uploaded_bytes
                        .saturating_add(current.reused_bytes)
                        .saturating_add(bytes),
                });
            }
            _ => return,
        }
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (self.callback)(*current);
        }));
    }
}

/// Why a cloud VFS is requesting an authentication token.
#[cfg(feature = "remote")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AuthRefreshReason {
    /// A cloud request is about to be handed to the HTTP dispatcher; the
    /// provider may renew a token before the request starts.
    Request,
    /// The cloud provider rejected a request; the provider must fetch fresh
    /// credentials before the same request is retried.
    Unauthorized,
}

#[cfg(feature = "remote")]
pub(crate) type AuthRefreshCallback = dyn Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<String, AuthError>
    + Send
    + Sync
    + 'static;

/// Short-lived S3 credentials used by an S3-backed VFS.
#[derive(Clone, Eq, PartialEq)]
pub struct S3Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl fmt::Debug for S3Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Credentials")
            .field("credentials", &"[redacted]")
            .finish()
    }
}

impl S3Credentials {
    /// Construct temporary S3 credentials.
    ///
    /// All credential fields are kept private and omitted from `Debug`.
    /// Empty values or values containing control characters are rejected.
    ///
    /// # Errors
    ///
    /// Returns an error if any credential component is empty or contains a
    /// control character.
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> std::result::Result<Self, AuthError> {
        let access_key_id = access_key_id.into();
        let secret_access_key = secret_access_key.into();
        if !valid_s3_access_key_id(&access_key_id)
            || !valid_s3_credential(&secret_access_key)
            || session_token
                .as_deref()
                .is_some_and(|token| !valid_s3_credential(token))
        {
            return Err(AuthError("invalid S3 credential component".into()));
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }

    /// Return the temporary access key ID.
    #[must_use]
    pub fn access_key_id(&self) -> &str {
        &self.access_key_id
    }

    /// Return the temporary secret access key.
    #[must_use]
    pub fn secret_access_key(&self) -> &str {
        &self.secret_access_key
    }

    /// Return the optional temporary session token.
    #[must_use]
    pub fn session_token(&self) -> Option<&str> {
        self.session_token.as_deref()
    }

    fn encode_for_cbs(&self) -> String {
        format!(
            "{}\n{}\n{}",
            self.access_key_id,
            self.secret_access_key,
            self.session_token.as_deref().unwrap_or_default()
        )
    }
}

fn valid_s3_credential(value: &str) -> bool {
    !value.is_empty()
        && !value
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == 0x7f)
}

fn valid_s3_access_key_id(value: &str) -> bool {
    valid_s3_credential(value) && !value.contains('/')
}

#[cfg(feature = "remote")]
pub(crate) type S3AuthRefreshCallback = dyn Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<S3Credentials, AuthError>
    + Send
    + Sync
    + 'static;

#[cfg(feature = "remote")]
#[derive(Clone)]
pub(crate) struct S3AuthRefreshOption(Arc<S3AuthRefreshCallback>);

#[cfg(feature = "remote")]
impl S3AuthRefreshOption {
    pub(crate) fn new(callback: Arc<S3AuthRefreshCallback>) -> Self {
        Self(callback)
    }

    pub(crate) fn callback(&self) -> Arc<S3AuthRefreshCallback> {
        Arc::clone(&self.0)
    }
}

#[cfg(feature = "remote")]
impl fmt::Debug for S3AuthRefreshOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("S3AuthRefreshOption([configured])")
    }
}

#[cfg(feature = "remote")]
pub(crate) type WriteGrantUrlCallback =
    dyn Fn() -> std::result::Result<String, AuthError> + Send + Sync + 'static;

#[cfg(feature = "remote")]
#[derive(Clone)]
pub(crate) struct WriteGrantUrlState {
    callback: Arc<WriteGrantUrlCallback>,
    origin: Arc<Mutex<Option<String>>>,
}

#[cfg(feature = "remote")]
impl WriteGrantUrlState {
    fn new(
        initial_url: &str,
        callback: Arc<WriteGrantUrlCallback>,
    ) -> std::result::Result<Self, AuthError> {
        let origin = write_grant_origin(initial_url).ok_or_else(|| {
            AuthError("write grant endpoint must use HTTPS or debug-only loopback HTTP".into())
        })?;
        Ok(Self {
            callback,
            origin: Arc::new(Mutex::new(Some(origin))),
        })
    }

    fn current_url(&self) -> std::result::Result<String, AuthError> {
        let url = (self.callback)()?;
        let origin = write_grant_origin(&url).ok_or_else(|| {
            AuthError("write grant endpoint must use HTTPS or debug-only loopback HTTP".into())
        })?;
        let mut configured_origin = self
            .origin
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match configured_origin.as_deref() {
            Some(configured_origin) if configured_origin != origin => Err(AuthError(
                "write grant endpoint origin changed during the session".into(),
            )),
            Some(_) => Ok(url),
            None => {
                *configured_origin = Some(origin);
                Ok(url)
            }
        }
    }
}

#[cfg(feature = "remote")]
fn write_grant_origin(url: &str) -> Option<String> {
    let (scheme, remainder) = if let Some(remainder) = url.strip_prefix("https://") {
        ("https", remainder)
    } else if cfg!(debug_assertions) {
        ("http", url.strip_prefix("http://")?)
    } else {
        return None;
    };
    if remainder.contains('#')
        || remainder
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return None;
    }
    let authority = remainder.split(['/', '?', '#']).next()?;
    let host = grant_endpoint_host(authority)?;
    if scheme == "http" && !is_loopback_host(host) {
        return None;
    }
    Some(format!("{}://{}", scheme, authority.to_ascii_lowercase()))
}

#[cfg(feature = "remote")]
fn grant_endpoint_host(authority: &str) -> Option<&str> {
    if authority.is_empty()
        || authority.contains('@')
        || authority
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return None;
    }
    if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, suffix) = bracketed.split_once(']')?;
        host.parse::<std::net::Ipv6Addr>().ok()?;
        if !suffix.is_empty() {
            valid_grant_endpoint_port(suffix.strip_prefix(':')?)?;
        }
        return Some(host);
    }
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') => {
            valid_grant_endpoint_port(port)?;
            host
        }
        Some(_) => return None,
        None => authority,
    };
    (!host.is_empty()).then_some(host)
}

#[cfg(feature = "remote")]
fn valid_grant_endpoint_port(port: &str) -> Option<()> {
    if port.is_empty()
        || !port.bytes().all(|byte| byte.is_ascii_digit())
        || port.parse::<u16>().ok().filter(|port| *port != 0).is_none()
    {
        return None;
    }
    Some(())
}

#[cfg(feature = "remote")]
fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Encode temporary S3 credentials for the CBS authentication callback.
///
/// CBS receives the access key in [`Storage::s3`] and the value returned by
/// the callback as its secret.  A session token is represented by one newline
/// separator: `secret-access-key\nsession-token`.  The native S3 module
/// signs the token as `x-amz-security-token`; it is not placed in the module
/// selector or URL.  Both values must be non-empty and may not contain a
/// newline.
pub fn s3_secret_with_session_token(
    secret_access_key: impl AsRef<str>,
    session_token: impl AsRef<str>,
) -> std::result::Result<String, AuthError> {
    let secret_access_key = secret_access_key.as_ref();
    let session_token = session_token.as_ref();
    if secret_access_key.is_empty()
        || session_token.is_empty()
        || secret_access_key.contains(['\r', '\n'])
        || session_token.contains(['\r', '\n'])
    {
        return Err(AuthError(
            "S3 secret access keys and session tokens must be non-empty and newline-free".into(),
        ));
    }
    Ok(format!("{secret_access_key}\n{session_token}"))
}

/// Cloud storage identity and container.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Storage {
    /// CBS provider name, such as `google`, `s3`, or `azure`.
    pub provider: String,
    /// Provider account or project name.
    pub account: String,
    /// Provider container or bucket name.
    pub container: String,
}

impl Storage {
    /// Construct a provider-specific storage specification.
    pub fn new(
        provider: impl Into<String>,
        account: impl Into<String>,
        container: impl Into<String>,
    ) -> Self {
        Self {
            provider: provider.into(),
            account: account.into(),
            container: container.into(),
        }
    }

    /// Construct a Google Cloud Storage specification.
    ///
    /// `bucket` may be `bucket/prefix` for a multi-tenant container. When
    /// attaching such a container, use a slash-free local alias.
    pub fn google(project: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self::new("google", project, bucket)
    }

    /// Construct a Google Cloud Storage specification using the JSON API.
    ///
    /// `bucket` may be `bucket/prefix` for a multi-tenant container.  The
    /// authentication callback must return a Google bearer token.
    pub fn google_json(project: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self::new("google?api=json", project, bucket)
    }

    /// Construct a Google-compatible storage specification with a custom HTTP
    /// endpoint. `bucket` may be `bucket/prefix` for a multi-tenant container;
    /// when attaching it, use a slash-free local alias. The endpoint is an
    /// HTTP or HTTPS base URL and is encoded as the CBS module selector
    /// `google?endpoint=<base-url>`; it must not contain `&`, and trailing
    /// slashes are normalized by CBS.
    pub fn google_with_endpoint(
        project: impl Into<String>,
        bucket: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(
            format!("google?endpoint={}", endpoint.as_ref()),
            project,
            bucket,
        )
    }

    /// Construct a Google-compatible JSON API specification with a custom
    /// HTTP endpoint.  The endpoint is inserted into the CBS selector and
    /// therefore must not contain `&` (or other selector syntax).
    pub fn google_json_with_endpoint(
        project: impl Into<String>,
        bucket: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(
            format!("google?api=json&endpoint={}", endpoint.as_ref()),
            project,
            bucket,
        )
    }

    /// Construct an AWS S3 specification using the standard AWS endpoint.
    ///
    /// `access_key` is passed as the CBS account.  Return the secret access
    /// key (or [`s3_secret_with_session_token`]) from the authentication
    /// callback.  `bucket` may be `bucket/prefix`. AWS uses virtual-hosted
    /// addressing for ordinary bucket names and path-style addressing for
    /// dotted bucket names so HTTPS certificate validation succeeds.
    pub fn s3(
        access_key: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        Self::new(format!("s3?region={}", region.into()), access_key, bucket)
    }

    /// Construct an S3-compatible specification using a custom HTTP(S)
    /// endpoint.  Custom endpoints use path-style addressing in the native
    /// module, which makes this suitable for local S3 emulators.
    pub fn s3_with_endpoint(
        access_key: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(
            format!("s3?region={}&endpoint={}", region.into(), endpoint.as_ref()),
            access_key,
            bucket,
        )
    }
}

/// Return the selector spelling used for session attachment and scope
/// derivation. CBS normalizes trailing slashes on its HTTP endpoint before
/// making requests, while the native session fence hashes the selector text
/// stored on the container. Normalize that spelling before attachment so
/// equivalent endpoint selectors cannot create distinct fence identities.
pub(crate) fn canonical_storage_provider(provider: &str) -> Result<String> {
    let Some((module, query)) = provider.split_once('?') else {
        return Ok(provider.to_owned());
    };
    let canonical_module = if module.eq_ignore_ascii_case("s3") {
        "s3"
    } else if module.eq_ignore_ascii_case("google") {
        "google"
    } else {
        return Ok(provider.to_owned());
    };

    let mut changed = module != canonical_module;
    let mut parameters = Vec::new();
    for parameter in query.split('&') {
        let Some((key, value)) = parameter.split_once('=') else {
            parameters.push(parameter.to_owned());
            continue;
        };
        let canonical_key = key.to_ascii_lowercase();
        if canonical_key == "endpoint" {
            let canonical_value = value.trim_end_matches('/');
            if canonical_value.is_empty() {
                return Err(Error::SqliteFailure(
                    crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
                    Some("storage endpoint must not be empty".to_owned()),
                ));
            }
            if canonical_value != value || canonical_key != key {
                changed = true;
                parameters.push(format!("{canonical_key}={canonical_value}"));
                continue;
            }
        }
        if canonical_key != key {
            changed = true;
            parameters.push(format!("{canonical_key}={value}"));
        } else {
            parameters.push(parameter.to_owned());
        }
    }
    if changed {
        Ok(format!("{canonical_module}?{}", parameters.join("&")))
    } else {
        Ok(provider.to_owned())
    }
}

/// Canonicalize the provider selectors accepted by session attachments.
///
/// Native CBS accepts defaults and tuning parameters that can address the
/// same object namespace while producing different selector strings. Session
/// fences therefore use one spelling: S3 requires an explicit region, and
/// Google requires the JSON API. Max-results, the XML Google selector, and
/// currently un-audited Azure selector forms are intentionally not accepted.
pub(crate) fn canonical_session_storage_provider(provider: &str) -> Result<String> {
    let provider = canonical_storage_provider(provider)?;
    let (module, query) = provider
        .split_once('?')
        .map_or((provider.as_str(), ""), |(module, query)| (module, query));
    match module {
        "s3" => {
            let mut region = None;
            let mut endpoint = None;
            if query.is_empty() {
                return Err(noncanonical_session_selector(
                    "S3 sessions require an explicit region selector",
                ));
            }
            for parameter in query.split('&') {
                let Some((key, value)) = parameter.split_once('=') else {
                    return Err(noncanonical_session_selector(
                        "S3 sessions require region=<region> and may use endpoint=<url>",
                    ));
                };
                match key {
                    "region"
                        if region.is_none()
                            && !value.is_empty()
                            && value == value.to_ascii_lowercase() =>
                    {
                        region = Some(value);
                    }
                    "endpoint" if endpoint.is_none() && !value.is_empty() => {
                        endpoint = Some(value);
                    }
                    _ => {
                        return Err(noncanonical_session_selector(
                            "S3 sessions require region=<region> and may use endpoint=<url>",
                        ));
                    }
                }
            }
            let Some(region) = region else {
                return Err(noncanonical_session_selector(
                    "S3 sessions require an explicit region selector",
                ));
            };
            let mut canonical = format!("s3?region={region}");
            if let Some(endpoint) = endpoint {
                canonical.push_str("&endpoint=");
                canonical.push_str(endpoint);
            }
            Ok(canonical)
        }
        "google" => {
            let mut json_api = false;
            let mut endpoint = None;
            for parameter in query.split('&') {
                let Some((key, value)) = parameter.split_once('=') else {
                    return Err(noncanonical_session_selector(
                        "Google sessions require api=json and may use endpoint=<url>",
                    ));
                };
                match key {
                    "api" if !json_api && value.eq_ignore_ascii_case("json") => {
                        json_api = true;
                    }
                    "endpoint" if endpoint.is_none() && !value.is_empty() => {
                        endpoint = Some(value);
                    }
                    _ => {
                        return Err(noncanonical_session_selector(
                            "Google sessions require api=json and may use endpoint=<url>",
                        ));
                    }
                }
            }
            if !json_api {
                return Err(noncanonical_session_selector(
                    "Google sessions require the api=json selector",
                ));
            }
            let mut canonical = "google?api=json".to_owned();
            if let Some(endpoint) = endpoint {
                canonical.push_str("&endpoint=");
                canonical.push_str(endpoint);
            }
            Ok(canonical)
        }
        "azure" => Err(noncanonical_session_selector(
            "Azure session selectors are unavailable until their canonical form is defined",
        )),
        _ => Err(noncanonical_session_selector(
            "unknown CBS provider selectors are unavailable for session attachments",
        )),
    }
}

fn noncanonical_session_selector(message: &str) -> Error {
    Error::SqliteFailure(
        crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
        Some(message.to_owned()),
    )
}

/// A container attachment request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttachSpec {
    /// Cloud storage identity.
    pub storage: Storage,
    /// Local VFS alias. Defaults to the remote container name. Use a
    /// slash-free alias when the remote container contains `/`.
    pub alias: Option<String>,
    /// Request secure daemon-mode cache handling.
    pub secure: bool,
    /// Treat an existing alias as success.
    pub if_not: bool,
}

impl AttachSpec {
    /// Construct a generic attachment request.
    pub fn new(storage: Storage) -> Self {
        Self {
            storage,
            alias: None,
            secure: false,
            if_not: false,
        }
    }

    /// Construct a Google Cloud Storage attachment. `bucket` may be
    /// `bucket/prefix`; use [`Self::alias`] with a slash-free alias in that
    /// case.
    pub fn google(project: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self::new(Storage::google(project, bucket))
    }

    /// Construct a Google Cloud Storage JSON API attachment. `bucket` may be
    /// `bucket/prefix`; use [`Self::alias`] with a slash-free alias in that
    /// case.
    pub fn google_json(project: impl Into<String>, bucket: impl Into<String>) -> Self {
        Self::new(Storage::google_json(project, bucket))
    }

    /// Construct a Google-compatible attachment with a custom HTTP endpoint.
    /// `bucket` may be `bucket/prefix`; use [`Self::alias`] with a slash-free
    /// alias in that case. The endpoint is an HTTP or HTTPS base URL without
    /// `&`; its selector is encoded as `google?endpoint=<base-url>`.
    #[must_use]
    pub fn google_with_endpoint(
        project: impl Into<String>,
        bucket: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(Storage::google_with_endpoint(project, bucket, endpoint))
    }

    /// Construct a Google-compatible JSON API attachment with a custom
    /// endpoint. `bucket` may be `bucket/prefix`; use [`Self::alias`] with a
    /// slash-free alias in that case. The endpoint is an HTTP or HTTPS base
    /// URL, must not contain `&`, and is sent the callback's bearer token.
    #[must_use]
    pub fn google_json_with_endpoint(
        project: impl Into<String>,
        bucket: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(Storage::google_json_with_endpoint(
            project, bucket, endpoint,
        ))
    }

    /// Construct an AWS S3 attachment.  The authentication callback should
    /// return the secret access key, optionally encoded with
    /// [`s3_secret_with_session_token`].
    pub fn s3(
        access_key: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
    ) -> Self {
        Self::new(Storage::s3(access_key, bucket, region))
    }

    /// Construct an S3-compatible attachment using a custom endpoint.
    #[must_use]
    pub fn s3_with_endpoint(
        access_key: impl Into<String>,
        bucket: impl Into<String>,
        region: impl Into<String>,
        endpoint: impl AsRef<str>,
    ) -> Self {
        Self::new(Storage::s3_with_endpoint(
            access_key, bucket, region, endpoint,
        ))
    }

    /// Set the local alias.
    #[must_use]
    pub fn alias(mut self, alias: impl Into<String>) -> Self {
        self.alias = Some(alias.into());
        self
    }

    /// Enable secure daemon-mode cache handling.
    #[must_use]
    pub fn secure(mut self, secure: bool) -> Self {
        self.secure = secure;
        self
    }

    /// Make an existing alias a successful no-op.
    #[must_use]
    pub fn if_not(mut self, if_not: bool) -> Self {
        self.if_not = if_not;
        self
    }
}

/// A session identifier bound to one block-cache attachment.
///
/// Session identifiers are carried by the Rust attachment context and copied
/// into the alias-scoped native CBS container metadata. They are never stored
/// in process-global "current session" state; the native value exists only to
/// validate ownership and recovery for this attachment alias.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionId(String);

impl SessionId {
    /// Validate and store a canonical UUID session identifier.
    pub fn new(session_id: impl AsRef<str>) -> Result<Self> {
        let session_id = session_id.as_ref();
        if session_id.len() != 36 {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
                Some("block-cache session ID must be a canonical non-nil UUID".to_owned()),
            ));
        }
        let session_id = session_id.to_ascii_lowercase();
        if !is_canonical_uuid(&session_id) {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
                Some("block-cache session ID must be a canonical non-nil UUID".to_owned()),
            ));
        }
        Ok(Self(session_id))
    }

    /// Return the validated UUID text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Number of bytes in a per-request session operation identifier.
pub const SESSION_OPERATION_ID_BYTES: usize = raw::SQLITE_BCVFS_SESSION_HASH_BYTES;

/// Opaque, non-zero identifier for one application request operation.
///
/// This is distinct from the client session UUID. Applications may derive it
/// deterministically from the exact request bytes to make retries idempotent,
/// but the VFS treats it only as an opaque fence key.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct SessionOperationId([u8; SESSION_OPERATION_ID_BYTES]);

impl SessionOperationId {
    /// Derive an operation identifier from the exact HTTP request fields.
    ///
    /// Length-prefixing each field makes the encoding unambiguous. Identical
    /// method, target, and body bytes produce the same identifier so a caller
    /// can retry one request without advancing the session twice.
    ///
    /// # Arguments
    ///
    /// * `method` - Exact HTTP method bytes.
    /// * `target` - Exact request-target bytes, including the path and query.
    /// * `body` - Exact HTTP request body bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the resulting digest is the reserved all-zero ID.
    pub fn from_request(method: &str, target: &str, body: &[u8]) -> Result<Self> {
        let mut digest = Sha256::new();
        digest.update(b"rusqdoltlite-session-operation-v1\0");
        for field in [method.as_bytes(), target.as_bytes(), body] {
            digest.update((field.len() as u64).to_be_bytes());
            digest.update(field);
        }
        Self::new(digest.finalize())
    }

    /// Create a fresh opaque operation identifier from SQLite's native
    /// randomness source.
    #[must_use]
    pub fn random() -> Self {
        let mut operation_id = [0_u8; SESSION_OPERATION_ID_BYTES];
        unsafe {
            crate::ffi::sqlite3_randomness(
                operation_id.len() as c_int,
                operation_id.as_mut_ptr().cast::<c_void>(),
            );
        }
        if operation_id.iter().all(|byte| *byte == 0) {
            operation_id[SESSION_OPERATION_ID_BYTES - 1] = 1;
        }
        Self(operation_id)
    }

    /// Validate and store a fixed-size, non-zero operation identifier.
    pub fn new(operation_id: impl AsRef<[u8]>) -> Result<Self> {
        let operation_id = operation_id.as_ref();
        if operation_id.len() != SESSION_OPERATION_ID_BYTES
            || operation_id.iter().all(|byte| *byte == 0)
        {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
                Some(format!(
                    "session operation ID must be exactly {SESSION_OPERATION_ID_BYTES} non-zero bytes"
                )),
            ));
        }
        let mut value = [0_u8; SESSION_OPERATION_ID_BYTES];
        value.copy_from_slice(operation_id);
        Ok(Self(value))
    }

    /// Return the operation identifier bytes for the native session fence.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8; SESSION_OPERATION_ID_BYTES] {
        &self.0
    }
}

/// Result of checking a session operation before invoking or retrying its
/// mutating handler.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionOperationStatus {
    /// This operation has not been accepted and its captured predecessor is
    /// still current. This does not prove that an earlier handler invocation
    /// did not run.
    New,
    /// This operation has been accepted but not published.
    Accepted,
    /// This operation has been published and is complete.
    Committed,
    /// The operation was rejected or expired.
    Failed,
    /// A different operation owns the current session head.
    Conflict,
}

impl SessionOperationStatus {
    fn from_native(value: c_int) -> Result<Self> {
        match value {
            raw::SQLITE_BCVFS_SESSION_STATUS_NEW => Ok(Self::New),
            raw::SQLITE_BCVFS_SESSION_STATUS_ACCEPTED => Ok(Self::Accepted),
            raw::SQLITE_BCVFS_SESSION_STATUS_COMMITTED => Ok(Self::Committed),
            raw::SQLITE_BCVFS_SESSION_STATUS_FAILED => Ok(Self::Failed),
            raw::SQLITE_BCVFS_SESSION_STATUS_CONFLICT => Ok(Self::Conflict),
            _ => Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_CORRUPT),
                Some("native CBS returned an unknown session operation status".to_owned()),
            )),
        }
    }
}

enum SessionVfs {
    Static(&'static BlockCacheVfs),
    Owned(Arc<BlockCacheVfs>),
}

impl SessionVfs {
    fn get(&self) -> &BlockCacheVfs {
        match self {
            Self::Static(vfs) => vfs,
            Self::Owned(vfs) => vfs,
        }
    }
}

/// A block-cache attachment owned by one server/application session.
///
/// The attachment stores its session identity locally and never changes a
/// process-wide current session. Its alias is attached with IFNOT disabled,
/// so an existing alias cannot be silently reused under another storage
/// context. A second live owner is rejected while the mutable request overlay
/// is active; same-session reuse is allowed after the prior owner releases it.
pub struct SessionAttachment {
    vfs: SessionVfs,
    alias: String,
    session_id: SessionId,
    operation_id: Option<SessionOperationId>,
}

impl fmt::Debug for SessionAttachment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionAttachment")
            .field("alias", &self.alias)
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

impl SessionAttachment {
    fn vfs(&self) -> &BlockCacheVfs {
        self.vfs.get()
    }

    /// Return the validated session identifier bound to this attachment.
    #[must_use]
    pub fn session_id(&self) -> &str {
        self.session_id.as_str()
    }

    /// Return the opaque operation identifier bound to this attachment.
    #[must_use]
    pub fn operation_id(&self) -> Option<&SessionOperationId> {
        self.operation_id.as_ref()
    }

    /// Check this operation's durable session state before invoking or
    /// retrying a mutating handler. A conflict means another operation owns
    /// the current session head and must not be retried blindly.
    pub fn operation_status(&self) -> Result<SessionOperationStatus> {
        let alias = CString::new(self.alias.as_str()).map_err(Error::NulError)?;
        let session_id = CString::new(self.session_id.as_str()).map_err(Error::NulError)?;
        let mut status = raw::SQLITE_BCVFS_SESSION_STATUS_NEW;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_session_operation_status(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                &mut status,
                &mut err,
            )
        };
        result_with_err(rc, &mut err)?;
        SessionOperationStatus::from_native(status)
    }

    /// Return the local alias used by the native VFS.
    #[must_use]
    pub fn alias(&self) -> &str {
        &self.alias
    }

    /// Persist the current logical database state as an immutable session
    /// checkpoint without advancing the accepted or published heads.
    #[cfg(feature = "remote")]
    pub(crate) fn checkpoint(&self) -> Result<()> {
        let alias = CString::new(self.alias.as_str()).map_err(Error::NulError)?;
        let session_id = CString::new(self.session_id.as_str()).map_err(Error::NulError)?;
        let mut checkpoint_hash = [0_u8; raw::SQLITE_BCVFS_SESSION_HASH_BYTES];
        let mut etag = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_session_checkpoint(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                checkpoint_hash.as_mut_ptr(),
                &mut etag,
                &mut err,
            )
        };
        let result = result_with_err(rc, &mut err);
        if !etag.is_null() {
            unsafe { crate::ffi::sqlite3_free(etag.cast::<c_void>()) };
        }
        result
    }

    /// Advance the accepted request head after the final checkpoint. Native
    /// CBS performs the predecessor ETag CAS and exact duplicate
    /// reconciliation; this does not publish the ordinary manifest.
    #[cfg(feature = "remote")]
    pub(crate) fn accept(&self) -> Result<()> {
        let alias = CString::new(self.alias.as_str()).map_err(Error::NulError)?;
        let session_id = CString::new(self.session_id.as_str()).map_err(Error::NulError)?;
        let mut etag = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_session_accept(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                &mut etag,
                &mut err,
            )
        };
        let result = result_with_err(rc, &mut err);
        if !etag.is_null() {
            unsafe { crate::ffi::sqlite3_free(etag.cast::<c_void>()) };
        }
        result
    }

    /// Publish the accepted session checkpoint through native CBS's fenced
    /// publication state machine. The native call resolves storage and the
    /// candidate from the owned alias; no caller-supplied tip or container is
    /// accepted.
    pub fn upload(&self) -> Result<()> {
        let alias = CString::new(self.alias.as_str()).map_err(Error::NulError)?;
        let session_id = CString::new(self.session_id.as_str()).map_err(Error::NulError)?;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_session_upload(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                &mut err,
            )
        };
        result_with_err(rc, &mut err)
    }

    /// Checkpoint and publish this operation while claiming the session head
    /// directly in PUBLISHING state. Unlike [`Self::upload`], this is the
    /// first publication attempt for a still-NEW operation and does not
    /// expose an intermediate ACCEPTED head to a successor request.
    #[cfg(feature = "remote")]
    pub(crate) fn finalize(&self) -> Result<()> {
        let alias = CString::new(self.alias.as_str()).map_err(Error::NulError)?;
        let session_id = CString::new(self.session_id.as_str()).map_err(Error::NulError)?;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_session_finalize(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                &mut err,
            )
        };
        result_with_err(rc, &mut err)
    }
}

impl Drop for SessionAttachment {
    fn drop(&mut self) {
        // Native detach can legitimately return SQLITE_BUSY while a database
        // or unpublished local changes are still present. The session-aware
        // native release clears the exclusive owner state while preserving
        // durable session metadata for later recovery.
        let Ok(alias) = CString::new(self.alias.as_str()) else {
            return;
        };
        let Ok(session_id) = CString::new(self.session_id.as_str()) else {
            return;
        };
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_detach_session(
                self.vfs().fs,
                alias.as_ptr(),
                session_id.as_ptr(),
                &mut err,
            )
        };
        let _ = result_with_err(rc, &mut err);
    }
}

fn is_canonical_uuid(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                *byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        })
        && bytes
            .iter()
            .enumerate()
            .any(|(index, byte)| !matches!(index, 8 | 13 | 18 | 23) && *byte != b'0')
}

pub(crate) fn session_alias(spec: &AttachSpec, session_id: &SessionId) -> Result<String> {
    let alias = spec
        .alias
        .clone()
        .unwrap_or_else(|| format!("session-{}", session_id.as_str()));
    if alias.is_empty()
        || alias == "."
        || alias == ".."
        || alias.contains('/')
        || alias.contains('\\')
    {
        return Err(Error::SqliteFailure(
            crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
            Some("session attachment alias must be one non-empty path component".into()),
        ));
    }
    Ok(alias)
}

/// Integer configuration options accepted by the CBS VFS.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Config {
    /// Maximum local cache size in bytes.
    CacheSize(i64),
    /// Upper bound on parallel cloud block uploads.
    ///
    /// Native staging may use fewer uploads to fit the local cache and its
    /// bounded staging buffer. Values from 1 through `i32::MAX` are accepted;
    /// the default is supplied by the native VFS.
    UploadConcurrency(i64),
    /// HTTP timeout in seconds.
    HttpTimeout(i64),
    /// Enable verbose libcurl logging. Only non-header diagnostic text is
    /// written to stderr; raw HTTP headers and payloads are omitted, excluding
    /// raw credential-bearing HTTP headers from verbose output.
    CurlVerbose(bool),
    /// HTTP-log entry timeout in seconds.
    HttpLogTimeout(i64),
    /// Maximum HTTP-log entries; negative means unlimited.
    HttpLogEntries(i64),
    /// Dirty-block payload occupancy percentage at which blocks are
    /// proactively staged. The percentage is relative to the configured cache
    /// capacity and excludes clean cached blocks. The native VFS accepts
    /// values from 1 through 100, inclusive; its default is 90. Values outside
    /// that range make VFS initialization fail with `SQLITE_MISUSE`.
    StageWatermark(i64),
    /// Keep SQLite writes in the local dirty-block cache and prevent this VFS
    /// from staging or publishing them to cloud storage. Reads still fetch
    /// missing blocks on demand. A full cache that contains only dirty blocks
    /// returns `SQLITE_FULL` until the caller closes or discards the VFS.
    /// The default is `false`.
    LocalWritesOnly(bool),
}

impl Config {
    fn raw(self) -> (c_int, i64) {
        match self {
            Self::CacheSize(v) => (raw::SQLITE_BCV_CACHESIZE, v),
            Self::UploadConcurrency(v) => (raw::SQLITE_BCV_NREQUEST, v),
            Self::HttpTimeout(v) => (raw::SQLITE_BCV_HTTPTIMEOUT, v),
            Self::CurlVerbose(v) => (raw::SQLITE_BCV_CURLVERBOSE, i64::from(v)),
            Self::HttpLogTimeout(v) => (raw::SQLITE_BCV_HTTPLOG_TIMEOUT, v),
            Self::HttpLogEntries(v) => (raw::SQLITE_BCV_HTTPLOG_NENTRY, v),
            Self::StageWatermark(v) => (raw::SQLITE_BCV_STAGEWATERMARK, v),
            Self::LocalWritesOnly(v) => (raw::SQLITE_BCV_LOCALWRITESONLY, i64::from(v)),
        }
    }
}

/// Builder for the process-lifetime block-cache VFS.
pub struct Builder {
    directory: std::path::PathBuf,
    name: CString,
    auth: Box<AuthCallback>,
    #[cfg(feature = "remote")]
    auth_refresh: Option<Box<AuthRefreshCallback>>,
    #[cfg(feature = "remote")]
    write_grant_url: Option<WriteGrantUrlState>,
    #[cfg(feature = "remote")]
    upload_progress: Option<Arc<UploadProgressCallback>>,
    #[cfg(feature = "remote")]
    storage_failure: Option<StorageFailureSlot>,
    config: Vec<Config>,
}

struct AuthState {
    callback: Box<AuthCallback>,
    #[cfg(feature = "remote")]
    refresh_callback: Option<Box<AuthRefreshCallback>>,
    #[cfg(feature = "remote")]
    write_grant_url: Option<WriteGrantUrlState>,
    #[cfg(feature = "remote")]
    upload_progress: Option<UploadProgressState>,
    #[cfg(feature = "remote")]
    storage_failure: Option<StorageFailureSlot>,
}

impl Builder {
    /// Create a builder using `directory` for the local block cache.
    pub fn new(directory: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            directory: directory.as_ref().to_owned(),
            name: CString::new("rusqdoltlite-bcvfs").map_err(Error::NulError)?,
            auth: Box::new(|_, _, _| Err(AuthError("no CBS auth callback configured".into()))),
            #[cfg(feature = "remote")]
            auth_refresh: None,
            #[cfg(feature = "remote")]
            write_grant_url: None,
            #[cfg(feature = "remote")]
            upload_progress: None,
            #[cfg(feature = "remote")]
            storage_failure: None,
            config: Vec::new(),
        })
    }

    /// Set the registered VFS name.
    pub fn name(mut self, name: &str) -> Result<Self> {
        self.name = CString::new(name).map_err(Error::NulError)?;
        Ok(self)
    }

    /// Set the cloud authentication callback.
    ///
    /// The callback owns the provider credential material.  Google returns a
    /// bearer token, while S3 returns the secret access key (or the newline
    /// encoding produced by [`s3_secret_with_session_token`]); the native
    /// module keeps those credentials out of request URLs and logs.  Use test
    /// credentials when targeting an emulator.
    #[must_use]
    pub fn auth_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, &str, &str) -> std::result::Result<String, AuthError> + Send + Sync + 'static,
    {
        self.auth = Box::new(callback);
        self
    }

    #[cfg(feature = "remote")]
    pub(crate) fn auth_refresh_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<String, AuthError>
            + Send
            + Sync
            + 'static,
    {
        self.auth_refresh = Some(Box::new(callback));
        self
    }

    #[cfg(feature = "remote")]
    pub(crate) fn write_grant_url_callback(mut self, callback: WriteGrantUrlState) -> Self {
        self.write_grant_url = Some(callback);
        self
    }

    #[cfg(feature = "remote")]
    pub(crate) fn upload_progress_callback(
        mut self,
        callback: Arc<UploadProgressCallback>,
    ) -> Self {
        self.upload_progress = Some(callback);
        self
    }

    #[cfg(feature = "remote")]
    pub(crate) fn storage_failure_slot(mut self, slot: StorageFailureSlot) -> Self {
        self.storage_failure = Some(slot);
        self
    }

    /// Add a numeric VFS configuration option.
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config.push(config);
        self
    }

    /// Initialize and return the process-global VFS singleton.
    ///
    /// The first successful call owns the native VFS, callback, directory, and
    /// configuration for the remainder of the process. Later calls return the
    /// existing instance and ignore the later builder's settings.
    pub fn init(self) -> Result<&'static BlockCacheVfs> {
        let _guard = INIT_LOCK.lock().expect("CBS VFS init lock was poisoned");
        if let Some(existing) = INSTANCE.get() {
            return Ok(existing);
        }
        let vfs = self.build()?;
        if let Err(vfs) = INSTANCE.set(vfs) {
            // INIT_LOCK makes this unreachable for ordinary callers, but do
            // not drop a native VFS and its callback context if initialization
            // ever races with another path that sets the OnceLock.
            let _leaked = Box::leak(Box::new(vfs));
            return Ok(INSTANCE
                .get()
                .expect("CBS VFS singleton was initialized concurrently"));
        }
        Ok(INSTANCE
            .get()
            .expect("CBS VFS singleton was just initialized"))
    }

    /// Initialize and return an independently owned CBS VFS instance.
    ///
    /// The caller is responsible for keeping the returned handle alive while
    /// database connections use it. Dropping the handle unregisters and
    /// destroys the native VFS after its database clients have closed.
    pub fn init_owned(mut self) -> Result<BlockCacheVfs> {
        if self.name.as_bytes() == b"rusqdoltlite-bcvfs" {
            let id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
            self.name = CString::new(format!("rusqdoltlite-bcvfs-{}-{id}", std::process::id()))
                .map_err(Error::NulError)?;
        }
        self.build()
    }

    fn build(self) -> Result<BlockCacheVfs> {
        let local_writes_only = self
            .config
            .iter()
            .rev()
            .find_map(|config| match config {
                Config::LocalWritesOnly(value) => Some(*value),
                _ => None,
            })
            .unwrap_or(false);
        check(crate::ffi::initialize_doltlite())?;
        let directory = cstring_path(&self.directory)?;
        let mut fs = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_create(directory.as_ptr(), self.name.as_ptr(), &mut fs, &mut err)
        };
        result_with_err(rc, &mut err)?;
        if fs.is_null() {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_ERROR),
                None,
            ));
        }

        let mut auth = Box::new(AuthState {
            callback: self.auth,
            #[cfg(feature = "remote")]
            refresh_callback: self.auth_refresh,
            #[cfg(feature = "remote")]
            write_grant_url: self.write_grant_url,
            #[cfg(feature = "remote")]
            upload_progress: self.upload_progress.map(|callback| UploadProgressState {
                callback,
                current: Mutex::new(UploadProgress::default()),
            }),
            #[cfg(feature = "remote")]
            storage_failure: self.storage_failure,
        });
        let auth_ptr = (&mut *auth) as *mut AuthState as *mut c_void;
        let rc = unsafe { raw::sqlite3_bcvfs_auth_callback(fs, auth_ptr, Some(auth_trampoline)) };
        if let Err(error) = check(rc) {
            return Err(destroy_failed(fs, auth, error));
        }
        #[cfg(feature = "remote")]
        if auth.refresh_callback.is_some() {
            let auth_ptr = (&mut *auth) as *mut AuthState as *mut c_void;
            let rc = unsafe {
                raw::sqlite3_bcvfs_auth_refresh_callback(
                    fs,
                    auth_ptr,
                    Some(auth_refresh_trampoline),
                )
            };
            if let Err(error) = check(rc) {
                return Err(destroy_failed(fs, auth, error));
            }
        }
        #[cfg(feature = "remote")]
        if auth.write_grant_url.is_some() {
            let auth_ptr = (&mut *auth) as *mut AuthState as *mut c_void;
            let rc = unsafe {
                raw::sqlite3_bcvfs_write_grant_callback(
                    fs,
                    auth_ptr,
                    Some(write_grant_url_trampoline),
                )
            };
            if let Err(error) = check(rc) {
                return Err(destroy_failed(fs, auth, error));
            }
        }
        #[cfg(feature = "remote")]
        if auth.upload_progress.is_some() {
            let auth_ptr = (&mut *auth) as *mut AuthState as *mut c_void;
            let rc = unsafe {
                raw::sqlite3_bcvfs_upload_progress_callback(
                    fs,
                    auth_ptr,
                    Some(upload_progress_trampoline),
                )
            };
            if let Err(error) = check(rc) {
                return Err(destroy_failed(fs, auth, error));
            }
        }
        #[cfg(feature = "remote")]
        if auth.storage_failure.is_some() {
            let auth_ptr = (&mut *auth) as *mut AuthState as *mut c_void;
            let rc = unsafe {
                raw::sqlite3_bcvfs_storage_failure_callback(
                    fs,
                    auth_ptr,
                    Some(storage_failure_trampoline),
                )
            };
            if let Err(error) = check(rc) {
                return Err(destroy_failed(fs, auth, error));
            }
        }
        for config in &self.config {
            let (op, value) = config.raw();
            if let Err(error) = check(unsafe { raw::sqlite3_bcvfs_config(fs, op, value) }) {
                return Err(destroy_failed(fs, auth, error));
            }
        }
        Ok(BlockCacheVfs {
            fs,
            name: self.name,
            local_writes_only,
            _auth: Some(auth),
        })
    }
}

/// Process-lifetime CBS VFS handle.
pub struct BlockCacheVfs {
    fs: *mut raw::sqlite3_bcvfs,
    name: CString,
    local_writes_only: bool,
    _auth: Option<Box<AuthState>>,
}

unsafe impl Send for BlockCacheVfs {}
unsafe impl Sync for BlockCacheVfs {}

static INSTANCE: OnceLock<BlockCacheVfs> = OnceLock::new();
static INIT_LOCK: Mutex<()> = Mutex::new(());
static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

impl Drop for BlockCacheVfs {
    fn drop(&mut self) {
        if self.fs.is_null() {
            return;
        }
        let rc = unsafe { raw::sqlite3_bcvfs_destroy(self.fs) };
        if rc == crate::ffi::SQLITE_OK {
            self.fs = ptr::null_mut();
            self._auth.take();
        } else if let Some(auth) = self._auth.take() {
            // Native code could still invoke the callback if a client remains
            // open after a failed destroy. Leak the callback context rather
            // than leave a dangling pointer.
            let _leaked = Box::leak(auth);
            eprintln!(
                "rusqdoltlite: failed to destroy a CBS VFS (SQLite result {rc}); native resources were retained"
            );
        }
    }
}

impl BlockCacheVfs {
    /// Start building a process-lifetime VFS.
    pub fn builder(directory: impl AsRef<Path>) -> Result<Builder> {
        Builder::new(directory)
    }

    /// Return the VFS name used with SQLite open calls.
    pub fn name(&self) -> &str {
        self.name
            .to_str()
            .expect("VFS name was constructed from UTF-8")
    }

    /// Attach a remote storage container.
    pub fn attach(&self, spec: &AttachSpec) -> Result<()> {
        let storage = CString::new(spec.storage.provider.as_str()).map_err(Error::NulError)?;
        let account = CString::new(spec.storage.account.as_str()).map_err(Error::NulError)?;
        let container = CString::new(spec.storage.container.as_str()).map_err(Error::NulError)?;
        let alias = spec
            .alias
            .as_deref()
            .map(CString::new)
            .transpose()
            .map_err(Error::NulError)?;
        let flags = (spec.secure as c_int * raw::SQLITE_BCV_ATTACH_SECURE)
            | (spec.if_not as c_int * raw::SQLITE_BCV_ATTACH_IFNOT);
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_attach(
                self.fs,
                storage.as_ptr(),
                account.as_ptr(),
                container.as_ptr(),
                alias.as_ref().map_or(ptr::null(), |v| v.as_ptr()),
                flags,
                &mut err,
            )
        };
        result_with_err(rc, &mut err)
    }

    /// Attach a container to an explicitly scoped application session.
    ///
    /// This method requires the caller principal, exact target database,
    /// permitted operations, and a unique request operation ID so the native
    /// VFS can authorize database opens and bind the session context. It is an
    /// alias for [`Self::attach_session_scoped`].
    pub fn attach_session(
        &'static self,
        spec: &AttachSpec,
        session_id: impl AsRef<str>,
        principal: &str,
        database: &str,
        operations: &str,
        operation_id: &SessionOperationId,
    ) -> Result<SessionAttachment> {
        self.attach_session_scoped(
            spec,
            session_id,
            principal,
            database,
            operations,
            operation_id,
        )
    }

    /// Attach and atomically bind an authorized request context.
    ///
    /// The native operation ID is mandatory and distinct from the client
    /// session UUID. Native CBS rehydrates the accepted head internally after
    /// binding this context; a missing head selects the zero initial
    /// predecessor and sequence. Callers never supply an expected tip.
    ///
    /// Session attachments intentionally do not honor [`AttachSpec::if_not`]:
    /// accepting an existing alias would make it impossible to prove that the
    /// alias belongs to this session and storage scope. When no alias is
    /// supplied, a session-specific local alias is derived from the UUID so
    /// independent sessions for one remote container do not collide. A second
    /// live owner is rejected; same-session recovery is allowed only after the
    /// prior owner released the attachment. A different session or storage
    /// scope is always rejected. The native storage scope currently includes
    /// [`Storage::account`]. For S3 this is the access key, so rotating that
    /// key requires a fresh VFS/cache instance until rehydration can replace
    /// the local container credentials; changing only the callback's secret or
    /// session token does not change this local identity.
    pub fn attach_session_scoped(
        &'static self,
        spec: &AttachSpec,
        session_id: impl AsRef<str>,
        principal: &str,
        database: &str,
        operations: &str,
        operation_id: &SessionOperationId,
    ) -> Result<SessionAttachment> {
        let (session_id, alias) = self.attach_session_scoped_inner(
            spec,
            session_id,
            principal,
            database,
            operations,
            operation_id,
        )?;
        Ok(SessionAttachment {
            vfs: SessionVfs::Static(self),
            alias,
            session_id,
            operation_id: Some(*operation_id),
        })
    }

    fn attach_session_scoped_inner(
        &self,
        spec: &AttachSpec,
        session_id: impl AsRef<str>,
        principal: &str,
        database: &str,
        operations: &str,
        operation_id: &SessionOperationId,
    ) -> Result<(SessionId, String)> {
        self.ensure_cloud_writes_allowed("session attachment")?;
        let session_id = SessionId::new(session_id)?;
        if self.is_daemon() {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
                Some("session-aware attachments are unavailable through the CBS daemon".to_owned()),
            ));
        }
        let mut canonical_spec = spec.clone();
        canonical_spec.storage.provider =
            canonical_session_storage_provider(&canonical_spec.storage.provider)?;
        let alias_text = session_alias(&canonical_spec, &session_id)?;

        let storage =
            CString::new(canonical_spec.storage.provider.as_str()).map_err(Error::NulError)?;
        let account =
            CString::new(canonical_spec.storage.account.as_str()).map_err(Error::NulError)?;
        let container =
            CString::new(canonical_spec.storage.container.as_str()).map_err(Error::NulError)?;
        let alias = CString::new(alias_text.as_str()).map_err(Error::NulError)?;
        let session_id_c = CString::new(session_id.as_str()).map_err(Error::NulError)?;
        let principal = CString::new(principal).map_err(Error::NulError)?;
        let database = CString::new(database).map_err(Error::NulError)?;
        let operations = CString::new(operations).map_err(Error::NulError)?;
        let flags = canonical_spec.secure as c_int * raw::SQLITE_BCV_ATTACH_SECURE;
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_attach_session_scoped(
                self.fs,
                storage.as_ptr(),
                account.as_ptr(),
                container.as_ptr(),
                alias.as_ptr(),
                session_id_c.as_ptr(),
                principal.as_ptr(),
                database.as_ptr(),
                operations.as_ptr(),
                operation_id.as_bytes().as_ptr(),
                flags,
                &mut err,
            )
        };
        result_with_err(rc, &mut err)?;
        Ok((session_id, alias_text))
    }

    pub(crate) fn attach_session_scoped_owned(
        self: &Arc<Self>,
        spec: &AttachSpec,
        session_id: impl AsRef<str>,
        principal: &str,
        database: &str,
        operations: &str,
        operation_id: &SessionOperationId,
    ) -> Result<SessionAttachment> {
        let (session_id, alias) = self.attach_session_scoped_inner(
            spec,
            session_id,
            principal,
            database,
            operations,
            operation_id,
        )?;
        Ok(SessionAttachment {
            vfs: SessionVfs::Owned(Arc::clone(self)),
            alias,
            session_id,
            operation_id: Some(*operation_id),
        })
    }

    /// Detach a container with no open clients or unuploaded changes.
    pub fn detach(&self, alias: &str) -> Result<()> {
        self.with_container(alias, |alias, err| unsafe {
            raw::sqlite3_bcvfs_detach(self.fs, alias.as_ptr(), err)
        })
    }

    /// Return whether this VFS is connected to a CBS daemon.
    pub fn is_daemon(&self) -> bool {
        unsafe { raw::sqlite3_bcvfs_isdaemon(self.fs) != 0 }
    }

    /// Open a database path inside an attached container.
    pub fn open(&self, path: impl AsRef<Path>) -> Result<Connection> {
        self.open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
    }

    /// Open a database path with explicit SQLite flags.
    pub fn open_with_flags(&self, path: impl AsRef<Path>, flags: OpenFlags) -> Result<Connection> {
        let db = Connection::open_with_flags_and_vfs(path, flags, self.name())?;
        check(unsafe { raw::sqlite3_bcvfs_register_vtab(db.handle()) })?;
        Ok(db)
    }

    /// Refresh an attached container's manifest.
    pub fn poll(&self, container: &str) -> Result<()> {
        self.with_container(container, |container, err| unsafe {
            raw::sqlite3_bcvfs_poll(self.fs, container.as_ptr(), err)
        })
    }

    /// Upload local changes in an attached container.
    pub fn upload(&self, container: &str) -> Result<()> {
        self.ensure_cloud_writes_allowed("upload")?;
        self.with_container(container, |container, err| unsafe {
            raw::sqlite3_bcvfs_upload(self.fs, container.as_ptr(), None, ptr::null_mut(), err)
        })
    }

    /// Delete a database from an attached container locally.
    ///
    /// The remote database is deleted only after [`Self::upload`] is called
    /// for the same container.
    pub fn delete_database(&self, container: &str, database: &str) -> Result<()> {
        self.ensure_cloud_writes_allowed("database deletion")?;
        let database = CString::new(database).map_err(Error::NulError)?;
        self.with_container(container, |container, err| unsafe {
            raw::sqlite3_bcvfs_delete(self.fs, container.as_ptr(), database.as_ptr(), err)
        })
    }

    /// Initialize a new CBS container and manifest if it does not exist.
    ///
    /// This operation is non-destructive: an existing manifest is rejected
    /// by a provider conditional-create request and remains unchanged. Only
    /// call it for a new storage container or prefix. CBS also attempts to
    /// create a provider bucket when its backend supports that operation; for
    /// providers where bucket creation is privileged, create it with the
    /// provider's management API first. Pass `None` to use CBS's native
    /// default block size of 4 MiB. An explicit `Some(block_size)` is measured
    /// in bytes and must be a power of two, at least 32 KiB, and representable
    /// as the native signed C `int`. The choice applies only when creating a
    /// new manifest. If a manifest already exists, initialization fails and
    /// leaves it unchanged, regardless of its block size.
    ///
    /// Every container attached to one VFS/cache must use the same block size.
    /// Configure the local cache to hold at least one block and to be an exact
    /// multiple of the block size.
    pub fn initialize_container(&self, storage: &Storage, block_size: Option<u32>) -> Result<()> {
        self.ensure_cloud_writes_allowed("container initialization")?;
        let block_size = block_size
            .map(validate_container_block_size)
            .transpose()?
            .unwrap_or(0);
        let handle = self.open_bcv(storage, "initialize_container")?;
        let rc = unsafe { raw_util::sqlite3_bcv_create_if_not_exists(handle.0, 0, block_size) };
        bcv_result("initialize_container", rc, &handle)
    }

    /// Remove eligible orphaned blocks from a remote CBS storage target.
    ///
    /// This opens an independent CBS management handle for `storage`; it does
    /// not require an attached database. Applications should call it from
    /// their own scheduled maintenance job. It is never run automatically by
    /// request handling, attachment, `xSync`, or [`Self::upload`].
    ///
    /// `minimum_age` is the minimum age of an orphan before CBS may remove
    /// it. Fractional seconds are rounded up so an object is never treated as
    /// older than the requested duration.
    pub fn cleanup(&self, storage: &Storage, minimum_age: Duration) -> Result<()> {
        self.ensure_cloud_writes_allowed("orphan cleanup")?;
        let minimum_age_seconds = cleanup_age_seconds(minimum_age)?;
        let handle = self.open_bcv(storage, "cleanup")?;
        let rc = unsafe { raw_util::sqlite3_bcv_cleanup(handle.0, minimum_age_seconds) };
        bcv_result("cleanup", rc, &handle)
    }

    /// Upload a valid, non-empty local SQLite database under a new remote name.
    ///
    /// The storage container must already have been initialized with
    /// [`Self::initialize_container`]. This is the bootstrap operation for a
    /// new remote database; [`Self::upload`] flushes changes to an attached
    /// database and is not a replacement for this method. `remote_name` must
    /// be one path component; names containing `/` or `\` are rejected.
    pub fn create_database(
        &self,
        storage: &Storage,
        local_path: impl AsRef<Path>,
        remote_name: &str,
    ) -> Result<()> {
        self.ensure_cloud_writes_allowed("database creation")?;
        let local_path = local_path.as_ref();
        let metadata = std::fs::metadata(local_path).map_err(|error| {
            Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_CANTOPEN),
                Some(format!(
                    "create_database: cannot inspect local database: {error}"
                )),
            )
        })?;
        if metadata.len() == 0 {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISMATCH),
                Some("create_database: local database is empty".into()),
            ));
        }
        let local = cstring_path(local_path)?;
        let remote = CString::new(remote_name).map_err(Error::NulError)?;
        if remote_name.is_empty() {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISMATCH),
                Some("create_database: remote name is empty".into()),
            ));
        }
        if remote_name.contains('/') || remote_name.contains('\\') {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_MISMATCH),
                Some("create_database: remote name must be a single path component".into()),
            ));
        }

        // Open read-only through rusqlite first so an arbitrary non-empty
        // file cannot be advertised as a database to the native uploader.
        let connection = Connection::open_with_flags(
            local_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let _: i64 = connection.query_row("PRAGMA schema_version", [], |row| row.get(0))?;
        connection.close().map_err(|(_, error)| error)?;

        let handle = self.open_bcv(storage, "create_database")?;
        let rc = unsafe { raw_util::sqlite3_bcv_upload(handle.0, local.as_ptr(), remote.as_ptr()) };
        bcv_result("create_database", rc, &handle)
    }

    fn open_bcv(&self, storage: &Storage, operation: &str) -> Result<BcvHandle> {
        let module = CString::new(storage.provider.as_str()).map_err(Error::NulError)?;
        let account = CString::new(storage.account.as_str()).map_err(Error::NulError)?;
        let container = CString::new(storage.container.as_str()).map_err(Error::NulError)?;
        let auth = self.auth_for(storage)?;
        let mut handle = ptr::null_mut();
        let rc = unsafe {
            raw_util::sqlite3_bcv_open(
                module.as_ptr(),
                account.as_ptr(),
                auth.as_ptr(),
                container.as_ptr(),
                &mut handle,
            )
        };
        let handle = BcvHandle(handle);
        if rc == crate::ffi::SQLITE_OK {
            if handle.0.is_null() {
                return Err(Error::SqliteFailure(
                    crate::ffi::Error::new(crate::ffi::SQLITE_NOMEM),
                    Some(format!("{operation}: native API returned a null handle")),
                ));
            }
            Ok(handle)
        } else {
            Err(bcv_error(operation, rc, &handle))
        }
    }

    fn auth_for(&self, storage: &Storage) -> Result<CString> {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (self
                ._auth
                .as_ref()
                .expect("CBS VFS auth context is present while the VFS is alive")
                .callback)(
                storage.provider.as_str(),
                storage.account.as_str(),
                storage.container.as_str(),
            )
        }));
        let token = match result {
            Ok(Ok(token)) => token,
            Ok(Err(error)) => {
                return Err(Error::SqliteFailure(
                    crate::ffi::Error::new(crate::ffi::SQLITE_AUTH),
                    Some(format!("CBS authentication callback failed: {error}")),
                ));
            }
            Err(_) => {
                return Err(Error::SqliteFailure(
                    crate::ffi::Error::new(crate::ffi::SQLITE_ERROR),
                    Some("CBS authentication callback panicked".into()),
                ));
            }
        };
        CString::new(token).map_err(Error::NulError)
    }

    fn ensure_cloud_writes_allowed(&self, operation: &str) -> Result<()> {
        // Management and publication methods bypass SQLite's write path, so
        // they need an explicit guard before calling the native cloud API.
        if self.local_writes_only {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_READONLY),
                Some(format!(
                    "{operation} is disabled for a local-writes-only CBS VFS"
                )),
            ));
        }
        Ok(())
    }

    fn with_container<F>(&self, name: &str, call: F) -> Result<()>
    where
        F: FnOnce(&CStr, *mut *mut c_char) -> c_int,
    {
        let container = CString::new(name).map_err(Error::NulError)?;
        let mut err = ptr::null_mut();
        result_with_err(call(&container, &mut err), &mut err)
    }
}

/// CBS resources retained for the lifetime of a URI-opened connection.
pub(crate) struct ConnectionVfs {
    vfs: Arc<BlockCacheVfs>,
    alias: String,
    path: String,
    directory: String,
    attached: bool,
    session: Option<SessionAttachment>,
    cache_directory: std::path::PathBuf,
}

impl ConnectionVfs {
    pub(crate) fn close(&mut self) -> Result<()> {
        // Session detachment preserves its durable accepted head. It must
        // happen after SQLite closes the database and before VFS destruction.
        self.session.take();
        if self.attached {
            self.vfs.detach(&self.alias)?;
            self.attached = false;
        }
        let vfs = Arc::get_mut(&mut self.vfs).ok_or_else(|| {
            Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_BUSY),
                Some("CBS VFS still has live session owners".into()),
            )
        })?;
        let rc = unsafe { raw::sqlite3_bcvfs_destroy(vfs.fs) };
        if rc != crate::ffi::SQLITE_OK {
            return Err(Error::SqliteFailure(
                crate::ffi::Error::new(rc),
                Some("cannot destroy CBS VFS while it has open clients".into()),
            ));
        }
        vfs.fs = ptr::null_mut();
        vfs._auth.take();
        let _ = std::fs::remove_dir_all(&self.cache_directory);
        Ok(())
    }

    #[cfg(feature = "remote")]
    pub(crate) fn session(&self) -> Option<&SessionAttachment> {
        self.session.as_ref()
    }
}

impl Drop for ConnectionVfs {
    fn drop(&mut self) {
        // Dropping never uploads changes. After SQLite drops its DB field, a
        // dirty connection can destroy its VFS and discard its local cache.
        // Explicit close reports errors returned while destroying resources.
        if self.close().is_err() {
            if let Some(vfs) = Arc::get_mut(&mut self.vfs) {
                if !vfs.fs.is_null() {
                    let rc = unsafe { raw::sqlite3_bcvfs_destroy(vfs.fs) };
                    if rc == crate::ffi::SQLITE_OK {
                        vfs.fs = ptr::null_mut();
                        vfs._auth.take();
                        let _ = std::fs::remove_dir_all(&self.cache_directory);
                    }
                }
            }
        }
    }
}

/// A validated `gcs://` or `s3://` BlockCacheVFS connection URI.
///
/// Use [`CloudConnectionUri::parse`] for an existing URI or
/// [`CloudConnectionUri::gcs`] to build a GCS URI safely. Debug output omits
/// all credentials. The value returned by [`CloudConnectionUri::as_str`]
/// contains the credentials and must be treated as a secret.
///
/// # Examples
///
/// ```
/// use rusqlite::blockcachevfs::CloudConnectionUri;
///
/// let uri = CloudConnectionUri::gcs(
///     "bucket",
///     "repos/alice/project/.gen/graph_db/",
///     "my-gcp-project",
///     "short-lived-token",
///     "default.db",
///     None,
/// )?;
/// assert_eq!(uri.gcs_access_token(), Some("short-lived-token"));
/// let identity = uri.identity();
/// assert_eq!(identity, uri.identity());
/// # Ok::<(), rusqlite::Error>(())
/// ```
#[derive(Clone)]
pub struct CloudConnectionUri {
    bucket: String,
    prefix: String,
    database: String,
    storage: CloudStorageUri,
    endpoint: Option<String>,
    upload_concurrency: Option<u32>,
    local_writes_only: bool,
    uri: String,
    block_size: Option<u32>,
}

#[derive(Clone)]
enum CloudStorageUri {
    Google {
        project: String,
        access_token: String,
    },
    S3 {
        region: String,
        access_id: String,
        auth_secret: String,
        credentials_to_redact: Vec<String>,
        credentials: S3Credentials,
    },
}

impl fmt::Debug for CloudConnectionUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudConnectionUri")
            .field("identity", &self.identity())
            .field("credentials", &"[redacted]")
            .finish()
    }
}

/// Credential-free identity of one cloud database URI.
///
/// This value is intentionally opaque. It includes the cloud provider and its
/// non-secret project/region, bucket, normalized graph prefix, database name,
/// endpoint, and upload-concurrency setting. Access keys and tokens never
/// participate in equality, so credential refreshes preserve identity.
#[derive(Clone, Eq, PartialEq)]
pub struct CloudConnectionIdentity {
    provider: &'static str,
    storage_scope: String,
    bucket: String,
    prefix: String,
    database: String,
    endpoint: Option<String>,
    upload_concurrency: Option<u32>,
}

impl fmt::Debug for CloudConnectionIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CloudConnectionIdentity")
    }
}

/// Version 1 object keys for one BlockCacheVFS session.
///
/// The fields include the supplied repository graph prefix and are full
/// bucket object keys/prefixes. For example, when `prefix` is
/// `repos/alice/repo/.gen/graph_db/`, `blocks_prefix` is
/// `repos/alice/repo/.gen/graph_db/blocks/`.
///
/// This type only formats paths. It does not authorize them or issue a CAB;
/// callers must independently validate every returned path against the
/// authenticated repository, permitted namespace, and session before granting
/// access.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionStorageLayout {
    /// Layout version. Current layouts use version 1.
    pub layout_version: u32,
    /// Prefix for immutable content-addressed block payloads.
    pub blocks_prefix: String,
    /// Prefix for per-session attempt markers.
    pub attempt_prefix: String,
    /// Prefix for per-session durable checkpoints.
    pub checkpoint_prefix: String,
    /// Prefix for per-session operation history.
    pub history_prefix: String,
    /// Object key for the session's accepted request head.
    pub head_object: String,
    /// Object key for the database's published manifest.
    pub manifest_object: String,
    /// Shared object key used to fence cleanup and writers.
    pub guard_object: String,
}

impl SessionStorageLayout {
    /// Format the version 1 object paths under a repository graph prefix.
    ///
    /// `prefix` is the full object prefix of the graph database within its
    /// bucket, such as `repos/alice/repo/.gen/graph_db/`. The `session_id`
    /// must be a validated [`SessionId`]. Returned paths include `prefix`;
    /// they are not relative to the already-prefixed database container.
    ///
    /// This method performs path validation and formatting only. In
    /// particular, it does not establish that the caller may grant access to
    /// any of these paths.
    ///
    /// # Errors
    ///
    /// Returns an error if `prefix` contains an empty, dot, or parent path
    /// segment, a leading separator, or URI/path control characters.
    ///
    /// # Examples
    ///
    /// ```
    /// use rusqlite::blockcachevfs::{SessionId, SessionStorageLayout};
    ///
    /// let session = SessionId::new("550e8400-e29b-41d4-a716-446655440000")?;
    /// let layout = SessionStorageLayout::new("repos/alice/repo/.gen/graph_db/", &session)?;
    /// assert_eq!(layout.layout_version, 1);
    /// assert_eq!(
    ///     layout.blocks_prefix,
    ///     "repos/alice/repo/.gen/graph_db/blocks/"
    /// );
    /// assert_eq!(
    ///     layout.head_object,
    ///     "repos/alice/repo/.gen/graph_db/bcv-session/v1/head/550e8400-e29b-41d4-a716-446655440000.bcv"
    /// );
    /// # Ok::<(), rusqlite::Error>(())
    /// ```
    pub fn new(prefix: &str, session_id: &SessionId) -> Result<Self> {
        let prefix = normalize_cloud_prefix(prefix.to_owned())?;
        let base = prefix.strip_suffix('/').unwrap_or(&prefix);
        let key = |suffix: &str| {
            if base.is_empty() {
                suffix.to_owned()
            } else {
                format!("{base}/{suffix}")
            }
        };
        let session_root = key("bcv-session/v1");
        Ok(Self {
            layout_version: 1,
            blocks_prefix: format!("{}/", key("blocks")),
            attempt_prefix: format!("{session_root}/attempt/{}/", session_id.as_str()),
            checkpoint_prefix: format!("{session_root}/checkpoint/{}/", session_id.as_str()),
            history_prefix: format!("{session_root}/history/{}/", session_id.as_str()),
            head_object: format!("{session_root}/head/{}.bcv", session_id.as_str()),
            manifest_object: key("manifest.bcv"),
            guard_object: format!("{session_root}/guard.bcv"),
        })
    }
}

pub(crate) struct UriSessionContext {
    pub(crate) session_id: SessionId,
    pub(crate) principal: String,
    pub(crate) target_database: String,
    pub(crate) operations: String,
    pub(crate) operation_id: SessionOperationId,
    pub(crate) upload_concurrency: Option<u32>,
    #[cfg(feature = "remote")]
    pub(crate) auth_refresh: Option<Arc<AuthRefreshCallback>>,
    #[cfg(feature = "remote")]
    pub(crate) s3_auth_refresh: Option<Arc<S3AuthRefreshCallback>>,
    #[cfg(feature = "remote")]
    pub(crate) write_grant_url: Option<WriteGrantUrlState>,
    #[cfg(feature = "remote")]
    pub(crate) upload_progress: Option<Arc<UploadProgressCallback>>,
    #[cfg(feature = "remote")]
    pub(crate) storage_failure: StorageFailureSlot,
}

/// Build a credential-free SQLite error for session validation and lifecycle failures.
fn session_error(code: c_int, message: &str) -> Error {
    Error::SqliteFailure(crate::ffi::Error::new(code), Some(message.to_owned()))
}

/// Maximum UTF-8 bytes accepted for one session-scope field.
///
/// This mirrors the limit used by the staged native scope-hash format. These
/// values bind caller-supplied context into session records and accepted-head
/// fences; they are not credentials, and the library neither authenticates the
/// caller nor derives or enforces database and operation permissions. An
/// application must perform those checks before opening or publishing a
/// session.
#[cfg(feature = "remote")]
pub const SESSION_SCOPE_MAX_FIELD_BYTES: usize = 4096;

/// Caller-authorized context bound to one session-owned cloud database.
///
/// `principal` identifies the already-authenticated caller, `target_database`
/// is the exact database name this context is for, and `operations` is an
/// opaque permitted-operation scope supplied by the caller. The library does
/// not authenticate the principal or infer, grant, or enforce permissions from
/// this value.
#[cfg(feature = "remote")]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SessionScope {
    principal: String,
    target_database: String,
    operations: String,
}

#[cfg(feature = "remote")]
impl SessionScope {
    /// Validate and construct a caller-authorized session scope.
    ///
    /// # Errors
    ///
    /// Returns an error if a field is empty, too long, or contains control
    /// characters, or if the target database is not a safe DoltLite name or
    /// ends with a reserved SQLite sidecar suffix.
    pub fn new(
        principal: impl AsRef<str>,
        target_database: impl AsRef<str>,
        operations: impl AsRef<str>,
    ) -> Result<Self> {
        let target_database = validate_scope_field("target database", target_database)?;
        if !is_native_database_name(&target_database) {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "session target database must be an ASCII DoltLite database name",
            ));
        }
        // SQLite interprets these exact lowercase endings as sidecars of a
        // shorter database name. Leading-dot names are already excluded by
        // `is_native_database_name`; that also prevents `.repo.db-lock` from
        // colliding with DoltLite's local lock sidecar. Longer suffix
        // near-misses such as `repo.db-wal-old` remain valid database names.
        if ["-wal", "-shm", "-journal"]
            .iter()
            .any(|suffix| target_database.ends_with(*suffix))
        {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "session target database must not end in a reserved SQLite sidecar suffix",
            ));
        }
        Ok(Self {
            principal: validate_scope_field("principal", principal)?,
            target_database,
            operations: validate_scope_field("operation scope", operations)?,
        })
    }

    /// Return the caller-supplied principal binding.
    #[must_use]
    pub fn principal(&self) -> &str {
        &self.principal
    }

    /// Return the exact target database name.
    #[must_use]
    pub fn target_database(&self) -> &str {
        &self.target_database
    }

    /// Return the opaque permitted-operation scope.
    #[must_use]
    pub fn operations(&self) -> &str {
        &self.operations
    }

    /// Check an exact database-name match without normalizing or interpreting
    /// the caller's value. This comparison alone does not authenticate the
    /// caller or authorize access to the database.
    #[must_use]
    pub fn matches_database(&self, database: &str) -> bool {
        self.target_database == database
    }
}

/// Reject malformed caller-supplied values before binding them into CBS session metadata.
#[cfg(feature = "remote")]
fn validate_scope_field(name: &str, value: impl AsRef<str>) -> Result<String> {
    let value = value.as_ref();
    let invalid = value.is_empty()
        || value.len() > SESSION_SCOPE_MAX_FIELD_BYTES
        || value.bytes().any(|byte| byte < 0x20 || byte == 0x7f);
    if invalid {
        return Err(session_error(
            ffi::SQLITE_MISUSE,
            &format!(
                "session {name} must be non-empty, control-free, and at most {SESSION_SCOPE_MAX_FIELD_BYTES} bytes"
            ),
        ));
    }
    Ok(value.to_owned())
}

/// Keep the scoped database name to one safe DoltLite path component.
#[cfg(feature = "remote")]
fn is_native_database_name(value: &str) -> bool {
    !value.starts_with('.')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

/// Distinguish a shared VFS attachment from a URI-owned cloud VFS session.
#[cfg(feature = "remote")]
#[derive(Clone)]
enum BlockCacheSessionTarget {
    Vfs {
        vfs: &'static BlockCacheVfs,
        attachment: AttachSpec,
        alias: String,
    },
    Uri,
}

/// One-call construction payload for a scoped cloud session.
///
/// A payload can attach an existing process-lifetime VFS or own a VFS opened
/// from a GCS/S3 database URI. Both forms bind a session UUID, caller-supplied
/// scope, and one opaque per-request operation ID. The application remains
/// responsible for authenticating the caller and authorizing the operation.
#[cfg(feature = "remote")]
#[derive(Clone)]
pub struct BlockCacheSessionOptions {
    target: BlockCacheSessionTarget,
    session_id: crate::blockcachevfs::SessionId,
    scope: SessionScope,
    operation_id: SessionOperationId,
    auth_refresh: Option<Arc<AuthRefreshCallback>>,
    s3_auth_refresh: Option<Arc<S3AuthRefreshCallback>>,
    write_grant_url: Option<WriteGrantUrlState>,
    upload_progress: Option<Arc<UploadProgressCallback>>,
    pub(crate) upload_concurrency: Option<u32>,
}

#[cfg(feature = "remote")]
impl fmt::Debug for BlockCacheSessionOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("BlockCacheSessionOptions");
        match &self.target {
            BlockCacheSessionTarget::Vfs {
                vfs,
                attachment,
                alias,
            } => {
                debug
                    .field("vfs", &vfs.name())
                    .field("attachment", attachment)
                    .field("alias", alias);
            }
            BlockCacheSessionTarget::Uri => {
                debug.field("target", &"uri");
            }
        }
        debug
            .field("session_id", &self.session_id)
            .field("scope", &self.scope)
            .field("operation_id", &self.operation_id)
            .field("upload_concurrency", &self.upload_concurrency)
            .field("auth_callback_configured", &self.auth_refresh.is_some())
            .field(
                "s3_auth_callback_configured",
                &self.s3_auth_refresh.is_some(),
            )
            .field(
                "write_grant_callback_configured",
                &self.write_grant_url.is_some(),
            )
            .field(
                "upload_progress_callback_configured",
                &self.upload_progress.is_some(),
            )
            .finish()
    }
}

#[cfg(feature = "remote")]
impl BlockCacheSessionOptions {
    /// Construct a session payload for an existing process-lifetime VFS.
    ///
    /// The session UUID, caller-authorized scope, and per-request operation
    /// ID are validated before the storage attachment is opened.
    ///
    /// # Errors
    ///
    /// Returns an error if the session ID is invalid, the provider is not
    /// supported for scoped attachments, or a safe local alias cannot be
    /// derived from the attachment and session ID.
    pub fn new(
        vfs: &'static BlockCacheVfs,
        attachment: AttachSpec,
        session_id: impl AsRef<str>,
        scope: SessionScope,
        operation_id: SessionOperationId,
    ) -> Result<Self> {
        let mut attachment = attachment;
        let canonical_provider =
            crate::blockcachevfs::canonical_session_storage_provider(&attachment.storage.provider)?;
        attachment.storage.provider = canonical_provider;
        let session_id = crate::blockcachevfs::SessionId::new(session_id)?;
        let alias = session_alias(&attachment, &session_id)?;
        Ok(Self {
            target: BlockCacheSessionTarget::Vfs {
                vfs,
                attachment,
                alias,
            },
            session_id,
            scope,
            operation_id,
            auth_refresh: None,
            s3_auth_refresh: None,
            write_grant_url: None,
            upload_progress: None,
            upload_concurrency: None,
        })
    }

    /// Construct a session payload whose VFS is owned by a GCS/S3 URI open.
    ///
    /// `session_id` is the client-stable UUID for one logical transfer.
    /// `operation_id` identifies one logical request and should remain stable
    /// for exact retries. The URI's decoded database option must match
    /// `scope.target_database()`.
    ///
    /// # Arguments
    ///
    /// * `session_id` - Canonical non-nil UUID shared by requests in one transfer.
    /// * `scope` - Caller-authorized principal, exact database, and operation scope.
    /// * `operation_id` - Opaque identifier for this request or exact retry.
    ///
    /// # Errors
    ///
    /// Returns an error if `session_id` is not a canonical non-nil UUID.
    pub fn for_uri(
        session_id: impl AsRef<str>,
        scope: SessionScope,
        operation_id: SessionOperationId,
    ) -> Result<Self> {
        Ok(Self {
            target: BlockCacheSessionTarget::Uri,
            session_id: crate::blockcachevfs::SessionId::new(session_id)?,
            scope,
            operation_id,
            auth_refresh: None,
            s3_auth_refresh: None,
            write_grant_url: None,
            upload_progress: None,
            upload_concurrency: None,
        })
    }

    /// Set the upper bound on simultaneous block uploads for this URI-owned
    /// session. When both this option and the URI's `upload_concurrency` query
    /// parameter are set, this explicit option takes precedence. The VFS may
    /// use fewer requests to stay within its cache and staging-buffer
    /// limits. Values outside `1..=i32::MAX` are rejected before opening the
    /// cloud database. This option is supported only for URI-backed sessions;
    /// static VFS sessions configure the shared VFS with
    /// [`crate::blockcachevfs::Config::UploadConcurrency`] when it is built.
    #[must_use]
    pub fn upload_concurrency(mut self, upload_concurrency: u32) -> Self {
        self.upload_concurrency = Some(upload_concurrency);
        self
    }

    /// Supply credentials for a session-owned Google Cloud Storage URI.
    ///
    /// The callback runs once while the URI-owned VFS attaches its storage
    /// container, before each cloud request, and again after an authorization
    /// failure. It should return the current token for the requested storage
    /// identity. This supplies refreshed tokens without rebuilding the URI
    /// and lets an open database continue after a short-lived token expires. The callback
    /// is supported only by [`Self::for_uri`] with a GCS URI; using it with a
    /// static VFS session or S3 URI causes session open to fail.
    ///
    /// # Example
    ///
    /// ```
    /// use rusqlite::blockcachevfs::AuthRefreshReason;
    /// use rusqlite::{BlockCacheSessionOptions, SessionOperationId, SessionScope};
    ///
    /// # fn main() -> rusqlite::Result<()> {
    /// let scope = SessionScope::new("alice", "default.db", "read,write")?;
    /// let operation = SessionOperationId::from_request("POST", "/default.db/commit", b"")?;
    /// let session = BlockCacheSessionOptions::for_uri(
    ///     "9c539f0e-3913-4875-9f93-23627c3c015d",
    ///     scope,
    ///     operation,
    /// )?
    /// .auth_callback(|_storage, _project, _container, reason| match reason {
    ///     AuthRefreshReason::Request | AuthRefreshReason::Unauthorized => {
    ///         Ok("current-access-token".to_owned())
    ///     }
    /// });
    /// let _ = session;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn auth_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<String, AuthError>
            + Send
            + Sync
            + 'static,
    {
        self.auth_refresh = Some(Arc::new(callback));
        self
    }

    /// Supply rotating temporary S3 credentials for this URI-owned session.
    ///
    /// The callback runs before S3 requests and once after an authorization
    /// failure. It returns the complete access-key ID, secret, and optional
    /// session-token tuple. The URI's bucket, prefix, region, endpoint, and
    /// database remain fixed.
    #[must_use]
    pub fn s3_auth_refresh<F>(mut self, callback: F) -> Self
    where
        F: Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<S3Credentials, AuthError>
            + Send
            + Sync
            + 'static,
    {
        self.s3_auth_refresh = Some(Arc::new(callback));
        self
    }

    /// Supply the initial and current per-object write-grant endpoint for this session.
    ///
    /// The initial URL pins the endpoint origin. The callback is called for
    /// each object PUT, allowing its signed path to rotate while rejecting an
    /// origin change. The returned URL and object bytes are never retained by
    /// this API after the corresponding grant request completes.
    ///
    /// # Errors
    ///
    /// Returns an error unless the initial URL is an absolute HTTPS URL with
    /// no user information or fragment. Debug builds also accept HTTP for
    /// `localhost`, `127.0.0.0/8`, and `::1` to support local test servers.
    #[must_use]
    pub fn write_grant_url_callback<F>(
        mut self,
        initial_url: impl AsRef<str>,
        callback: F,
    ) -> std::result::Result<Self, AuthError>
    where
        F: Fn() -> std::result::Result<String, AuthError> + Send + Sync + 'static,
    {
        self.write_grant_url = Some(WriteGrantUrlState::new(
            initial_url.as_ref(),
            Arc::new(callback),
        )?);
        Ok(self)
    }

    /// Report cumulative, complete-block upload progress for this URI-owned VFS.
    ///
    /// The callback runs synchronously after a complete block write succeeds
    /// or an existing immutable block passes an exact-byte check. It also
    /// reports a fixed `expected` plan after the
    /// explicit final checkpoint has quiesced the WAL and counted remaining
    /// dirty blocks. The plan includes already uploaded and verified-reused
    /// blocks; its byte count is full block payload bytes, not predicted network
    /// traffic, and excludes WAL, checkpoint, manifest, and other metadata
    /// requests. `expected` stays `None` while DoltLite is producing data. A
    /// complete block-work plan can reach 100% before the session manifest is
    /// accepted or published. This callback may run during a remote transfer
    /// or while the database is checkpointed. Do not re-enter this VFS or
    /// connection from the callback. Panics are contained and never alter
    /// upload or publication results. Keep the callback quick. This option is supported only for
    /// URI-backed session options.
    ///
    /// ```
    /// use rusqlite::blockcachevfs::UploadProgress;
    /// use rusqlite::{BlockCacheSessionOptions, SessionOperationId, SessionScope};
    ///
    /// # fn main() -> rusqlite::Result<()> {
    /// let scope = SessionScope::new("alice", "default.db", "push,read")?;
    /// let operation = SessionOperationId::from_request("POST", "/default.db/commit", b"")?;
    /// let session = BlockCacheSessionOptions::for_uri(
    ///     "9c539f0e-3913-4875-9f93-23627c3c015d",
    ///     scope,
    ///     operation,
    /// )?
    /// .upload_progress_callback(|progress: UploadProgress| {
    ///     eprintln!(
    ///         "Uploaded {} blocks ({} bytes); reused {} blocks ({} bytes); plan {:?}",
    ///         progress.uploaded_blocks,
    ///         progress.uploaded_bytes,
    ///         progress.reused_blocks,
    ///         progress.reused_bytes,
    ///         progress.expected,
    ///     );
    /// });
    /// let _ = session;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn upload_progress_callback<F>(mut self, callback: F) -> Self
    where
        F: Fn(crate::blockcachevfs::UploadProgress) + Send + Sync + 'static,
    {
        self.upload_progress = Some(Arc::new(callback));
        self
    }

    /// Return the caller-authorized context carried by this payload.
    #[must_use]
    pub fn scope(&self) -> &SessionScope {
        &self.scope
    }

    /// Return the opaque per-request operation identifier.
    #[must_use]
    pub fn operation_id(&self) -> &SessionOperationId {
        &self.operation_id
    }

    pub(crate) fn is_uri(&self) -> bool {
        matches!(self.target, BlockCacheSessionTarget::Uri)
    }

    /// Let crate tests inspect static attachment canonicalization without exposing session internals publicly.
    #[cfg(test)]
    pub(crate) fn attachment_for_test(&self) -> Option<&AttachSpec> {
        match &self.target {
            BlockCacheSessionTarget::Vfs { attachment, .. } => Some(attachment),
            BlockCacheSessionTarget::Uri => None,
        }
    }

    pub(crate) fn vfs_name(&self) -> Option<&str> {
        match &self.target {
            BlockCacheSessionTarget::Vfs { vfs, .. } => Some(vfs.name()),
            BlockCacheSessionTarget::Uri => None,
        }
    }

    /// Attach the configured static VFS with this payload's validated scope.
    pub(crate) fn attach(&self) -> Result<SessionAttachment> {
        if self.auth_refresh.is_some()
            || self.s3_auth_refresh.is_some()
            || self.write_grant_url.is_some()
        {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "cloud credential and write-grant callbacks require a session-owned cloud URI",
            ));
        }
        if self.upload_progress.is_some() {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "upload progress callbacks require a URI-backed session",
            ));
        }
        match &self.target {
            BlockCacheSessionTarget::Vfs {
                vfs, attachment, ..
            } => vfs.attach_session_scoped(
                attachment,
                self.session_id.as_str(),
                self.scope.principal(),
                self.scope.target_database(),
                self.scope.operations(),
                &self.operation_id,
            ),
            BlockCacheSessionTarget::Uri => Err(session_error(
                ffi::SQLITE_MISUSE,
                "URI-backed sessions are attached while opening the cloud connection",
            )),
        }
    }

    /// Return the only directory a server may use for a static-VFS attachment.
    pub(crate) fn expected_directory(&self) -> Option<String> {
        match &self.target {
            BlockCacheSessionTarget::Vfs { alias, .. } => Some(format!("/{alias}")),
            BlockCacheSessionTarget::Uri => None,
        }
    }

    /// Transfer validated scope and callbacks into the URI-owned attachment path.
    pub(crate) fn uri_context(&self, storage_failure: StorageFailureSlot) -> UriSessionContext {
        UriSessionContext {
            session_id: self.session_id.clone(),
            principal: self.scope.principal().to_owned(),
            target_database: self.scope.target_database().to_owned(),
            operations: self.scope.operations().to_owned(),
            operation_id: self.operation_id,
            upload_concurrency: self.upload_concurrency,
            auth_refresh: self.auth_refresh.as_ref().map(Arc::clone),
            s3_auth_refresh: self.s3_auth_refresh.as_ref().map(Arc::clone),
            write_grant_url: self.write_grant_url.clone(),
            upload_progress: self.upload_progress.as_ref().map(Arc::clone),
            storage_failure,
        }
    }

    /// Opens a cloud-backed Dolt database for direct file-remote operations.
    ///
    /// The returned handle uses the caller-scoped session overlay and exposes
    /// a Dolt `file://` URL that selects the owned VFS. It does not start a
    /// listener or publish the cloud manifest. The application stages only a
    /// successful transfer and authorizes publication separately.
    ///
    /// # Errors
    ///
    /// Returns an error if this is not a URI-backed session, if the URI is
    /// invalid or its database does not match the scope, if the cloud database
    /// cannot be opened, or if the operation is already in conflict.
    pub fn open_cloud_uri(self, uri: &str) -> Result<CloudSession> {
        if !self.is_uri() {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "direct cloud sessions require URI-backed session options",
            ));
        }
        if let Some(upload_concurrency) = self.upload_concurrency {
            crate::blockcachevfs::validate_upload_concurrency(upload_concurrency)?;
        }

        let storage_failure = Arc::new(Mutex::new(None));
        let open_flags = OpenFlags::from_bits_retain(
            OpenFlags::SQLITE_OPEN_READ_WRITE.bits()
                | OpenFlags::SQLITE_OPEN_CREATE.bits()
                | SQLITE_OPEN_DOLTLITE_NO_SEED,
        );
        let database = crate::blockcachevfs::open_connection_uri_with_session(
            uri,
            open_flags,
            self.uri_context(Arc::clone(&storage_failure)),
        )?;
        let database_path = database.blockcachevfs_path().ok_or_else(|| {
            session_error(
                ffi::SQLITE_MISUSE,
                "cloud session URI did not open with blockcachevfs",
            )
        })?;
        let vfs_name = database.blockcachevfs_name().ok_or_else(|| {
            session_error(
                ffi::SQLITE_MISUSE,
                "cloud session URI did not register a blockcachevfs VFS",
            )
        })?;
        let database_url = format!("file://{database_path}?vfs={vfs_name}");
        let session = database.blockcache_session().ok_or_else(|| {
            session_error(
                ffi::SQLITE_MISUSE,
                "cloud session URI did not retain its scoped session attachment",
            )
        })?;
        if session.operation_status()? == SessionOperationStatus::Conflict {
            return Err(session_error(
                ffi::SQLITE_CONSTRAINT,
                "session operation conflicts with the durable accepted head",
            ));
        }

        Ok(CloudSession {
            database: Some(database),
            database_url,
            storage_failure,
            sql_handle_open: true,
        })
    }
}

/// A direct cloud database session that stages Dolt writes through its VFS.
///
/// The owned cloud VFS connection remains bound to its caller-scoped session
/// for the lifetime of this value. Dropping or closing it never publishes the
/// database manifest; applications must explicitly stage the accepted
/// checkpoint and authorize publication separately.
#[cfg(feature = "remote")]
pub struct CloudSession {
    database: Option<Connection>,
    database_url: String,
    storage_failure: StorageFailureSlot,
    sql_handle_open: bool,
}

#[cfg(feature = "remote")]
impl CloudSession {
    /// Keep access to the anchor explicit so closed sessions return a typed error.
    fn database(&self) -> Result<&Connection> {
        self.database
            .as_ref()
            .ok_or_else(|| session_error(ffi::SQLITE_MISUSE, "cloud session is already closed"))
    }

    /// Reach the durable CBS session state retained by the anchor connection.
    fn session(&self) -> Result<&SessionAttachment> {
        self.database()?.blockcache_session().ok_or_else(|| {
            session_error(
                ffi::SQLITE_MISUSE,
                "cloud session has no scoped blockcachevfs attachment",
            )
        })
    }

    /// Returns the Dolt remote URL for this caller-scoped database session.
    ///
    /// Dolt's ordinary file remote opens this URL through the selected VFS,
    /// keeping block reads and writes in the same scoped cloud session.
    #[must_use]
    pub fn database_url(&self) -> &str {
        &self.database_url
    }

    /// Returns the connection for validating the staged branch before publication.
    ///
    /// # Errors
    ///
    /// Returns an error after the SQL handle has been closed.
    pub fn database_connection(&self) -> Result<&Connection> {
        if !self.sql_handle_open {
            return Err(session_error(
                ffi::SQLITE_MISUSE,
                "cloud session SQL handle is already closed",
            ));
        }
        self.database()
    }

    /// Returns the durable status of this request's session operation.
    ///
    /// # Errors
    ///
    /// Returns an error if the cloud session is closed or its durable status
    /// cannot be read.
    pub fn operation_status(&self) -> Result<SessionOperationStatus> {
        self.session()?.operation_status()
    }

    /// Closes the SQLite anchor, checkpoints its graph, and accepts the session operation.
    ///
    /// Acceptance keeps staged blocks private; it does not upload the database
    /// manifest or make the branch visible. Call only after all Dolt remote
    /// connections have closed and the caller has validated the target branch.
    ///
    /// # Errors
    ///
    /// Returns an error if the anchor cannot close, the operation conflicts
    /// or has failed, or the checkpoint/accept CAS fails.
    pub fn stage_request(&mut self) -> Result<()> {
        self.database
            .as_mut()
            .ok_or_else(|| session_error(ffi::SQLITE_MISUSE, "cloud session is already closed"))?
            .close_sql_handle()?;
        self.sql_handle_open = false;

        match self.session()?.operation_status()? {
            SessionOperationStatus::Accepted | SessionOperationStatus::Committed => Ok(()),
            SessionOperationStatus::Conflict => Err(session_error(
                ffi::SQLITE_CONSTRAINT,
                "another operation owns the session accepted head",
            )),
            SessionOperationStatus::Failed => Err(session_error(
                ffi::SQLITE_CONSTRAINT,
                "the session operation has already failed",
            )),
            SessionOperationStatus::New => {
                self.session()?.checkpoint()?;
                self.session()?.accept()
            }
        }
    }

    /// Returns the first typed storage failure observed by the cloud VFS.
    #[must_use]
    pub fn first_storage_error(&self) -> Option<StorageFailure> {
        *self
            .storage_failure
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Closes the cloud database and releases its session attachment without publishing it.
    ///
    /// If SQLite cannot close the database handle, the handle stays in this
    /// value so the caller can retry or continue recovery.
    ///
    /// # Errors
    ///
    /// Returns an error if SQLite cannot close its database handle or the VFS
    /// cannot detach. This method never publishes a manifest.
    pub fn close(&mut self) -> Result<()> {
        if let Some(database) = self.database.take() {
            match database.close() {
                Ok(()) => {
                    self.sql_handle_open = false;
                }
                Err((database, error)) => {
                    self.database = Some(database);
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

/// Optional callbacks for opening a cloud URI without creating a write session.
#[derive(Default)]
struct UriOpenCallbacks {
    #[cfg(feature = "remote")]
    auth_refresh: Option<Arc<AuthRefreshCallback>>,
    #[cfg(feature = "remote")]
    s3_auth_refresh: Option<Arc<S3AuthRefreshCallback>>,
}

pub(crate) fn open_connection_uri(uri: &str, flags: OpenFlags) -> Result<Connection> {
    open_connection_uri_inner(uri, flags, None, UriOpenCallbacks::default())
}

#[cfg(feature = "remote")]
pub(crate) fn open_connection_uri_with_session(
    uri: &str,
    flags: OpenFlags,
    session: UriSessionContext,
) -> Result<Connection> {
    open_connection_uri_inner(uri, flags, Some(session), UriOpenCallbacks::default())
}

#[cfg(feature = "remote")]
/// Open one owned cloud VFS with a credential callback independent of a write session.
pub(crate) fn open_connection_uri_with_auth_refresh<F>(
    uri: &str,
    flags: OpenFlags,
    callback: F,
) -> Result<Connection>
where
    F: Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<String, AuthError>
        + Send
        + Sync
        + 'static,
{
    open_connection_uri_inner(
        uri,
        flags,
        None,
        UriOpenCallbacks {
            auth_refresh: Some(Arc::new(callback)),
            s3_auth_refresh: None,
        },
    )
}

#[cfg(feature = "remote")]
pub(crate) fn open_connection_uri_with_s3_auth_refresh<F>(
    uri: &str,
    flags: OpenFlags,
    callback: F,
) -> Result<Connection>
where
    F: Fn(&str, &str, &str, AuthRefreshReason) -> std::result::Result<S3Credentials, AuthError>
        + Send
        + Sync
        + 'static,
{
    open_connection_uri_inner(
        uri,
        flags,
        None,
        UriOpenCallbacks {
            auth_refresh: None,
            s3_auth_refresh: Some(Arc::new(callback)),
        },
    )
}

fn bootstrap_session_database(
    vfs: &BlockCacheVfs,
    storage: &Storage,
    alias: &str,
    database: &str,
    flags: OpenFlags,
    create: bool,
    block_size: Option<u32>,
    credentials_to_redact: &[String],
) -> Result<()> {
    let spec = AttachSpec::new(storage.clone());
    let bootstrap_spec = spec.clone().alias(alias);
    if let Err(error) = vfs.attach(&bootstrap_spec) {
        let error = normalize_container_not_found(error);
        let missing = matches!(
            &error,
            Error::SqliteFailure(native, _)
                if native.extended_code == crate::ffi::SQLITE_NOTFOUND
        );
        if !create || !missing {
            return Err(sanitize_cloud_error(error, credentials_to_redact));
        }
        let initialization_error = vfs.initialize_container(storage, block_size).err();
        if let Err(attach_error) = vfs.attach(&bootstrap_spec) {
            let error =
                initialization_error.unwrap_or_else(|| normalize_container_not_found(attach_error));
            return Err(sanitize_cloud_error(error, credentials_to_redact));
        }
    }

    let bootstrap = (|| {
        let root = vfs.open(format!("/{alias}"))?;
        let exists = root.query_row(
            "SELECT EXISTS(SELECT 1 FROM bcv_database WHERE container = ?1 AND database = ?2)",
            crate::params![alias, database],
            |row| row.get::<_, bool>(0),
        );
        if let Err((root, error)) = root.close() {
            drop(root);
            return Err(error);
        }
        let exists = exists?;
        if !exists {
            if !create {
                return Err(Error::SqliteFailure(
                    crate::ffi::Error::new(crate::ffi::SQLITE_NOTFOUND),
                    Some("CBS database not found".into()),
                ));
            }
            let path = format!("/{alias}/{database}");
            let empty = vfs.open_with_flags(path, flags)?;
            // Materialize an empty Dolt store without the SQL seed commit.
            // The native helper only accepts NO_SEED handles with no refs or
            // chunks, then registers default main with zero branches.
            // SAFETY: `empty` owns this live SQLite handle; the helper accepts
            // the named main schema and does not retain the handle.
            check(unsafe {
                raw::sqlite3_doltlite_bcvfs_initialize_empty_store(empty.handle(), c"main".as_ptr())
            })?;
            empty.close().map_err(|(_, error)| error)?;
            vfs.upload(alias)?;
        }
        Ok(())
    })();
    let detach = vfs.detach(alias);
    match (bootstrap, detach) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), _) => Err(sanitize_cloud_error(error, credentials_to_redact)),
        (Ok(()), Err(error)) => Err(sanitize_cloud_error(error, credentials_to_redact)),
    }
}

fn open_connection_uri_inner(
    uri: &str,
    flags: OpenFlags,
    session: Option<UriSessionContext>,
    callbacks: UriOpenCallbacks,
) -> Result<Connection> {
    let uri = CloudConnectionUri::parse(uri)?;
    if session.is_some() && uri.local_writes_only {
        return Err(cbs_uri_error(
            "local_writes_only cannot be combined with a cloud write session",
        ));
    }
    let upload_concurrency = effective_upload_concurrency(
        uri.upload_concurrency,
        session
            .as_ref()
            .and_then(|session| session.upload_concurrency),
    )?;
    if let Some(session) = session.as_ref() {
        if session.target_database != uri.database {
            return Err(cbs_uri_error(
                "session scope target database does not match the cloud URI",
            ));
        }
        if !flags.contains(OpenFlags::SQLITE_OPEN_READ_WRITE)
            || flags.contains(OpenFlags::SQLITE_OPEN_READ_ONLY)
        {
            return Err(cbs_uri_error(
                "session-owned cloud URIs require a writable database open",
            ));
        }
    }
    let id = NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed);
    let mut cache_directory = CacheDirectoryGuard::new(create_cache_directory(id)?);

    let (auth_secret, credentials_to_redact) = match &uri.storage {
        CloudStorageUri::Google { access_token, .. } => {
            (access_token.clone(), vec![access_token.clone()])
        }
        CloudStorageUri::S3 {
            auth_secret,
            credentials_to_redact,
            ..
        } => (auth_secret.clone(), credentials_to_redact.clone()),
    };

    #[cfg(feature = "remote")]
    let google_auth_refresh = session
        .as_ref()
        .and_then(|session| session.auth_refresh.as_ref().map(Arc::clone))
        .or(callbacks.auth_refresh);
    #[cfg(feature = "remote")]
    let s3_auth_refresh = session
        .as_ref()
        .and_then(|session| session.s3_auth_refresh.as_ref().map(Arc::clone))
        .or(callbacks.s3_auth_refresh);
    #[cfg(feature = "remote")]
    let write_grant_url = session
        .as_ref()
        .and_then(|session| session.write_grant_url.clone());
    #[cfg(feature = "remote")]
    let auth_refresh: Option<Arc<AuthRefreshCallback>> = match &uri.storage {
        CloudStorageUri::Google { .. } => {
            if s3_auth_refresh.is_some() || write_grant_url.is_some() {
                return Err(cbs_uri_error(
                    "S3 credentials and write grants require an S3 URI",
                ));
            }
            google_auth_refresh
        }
        CloudStorageUri::S3 { .. } => {
            if google_auth_refresh.is_some() {
                return Err(cbs_uri_error(
                    "string credential refresh callbacks require a GCS URI",
                ));
            }
            s3_auth_refresh.map(|callback| {
                Arc::new(
                    move |storage: &str, account: &str, container: &str, reason| {
                        callback(storage, account, container, reason)
                            .map(|credentials| credentials.encode_for_cbs())
                    },
                ) as Arc<AuthRefreshCallback>
            })
        }
    };
    #[cfg(feature = "remote")]
    let upload_progress = session
        .as_ref()
        .and_then(|session| session.upload_progress.as_ref().map(Arc::clone));
    #[cfg(feature = "remote")]
    let storage_failure = session
        .as_ref()
        .map(|session| Arc::clone(&session.storage_failure));
    let name = format!("rusqdoltlite-bcvfs-{}-{id}", std::process::id());
    #[cfg(feature = "remote")]
    let auth_refresh_for_initial = auth_refresh.as_ref().map(Arc::clone);
    let mut builder = BlockCacheVfs::builder(cache_directory.path())?
        .name(&name)?
        .auth_callback(move |storage, account, container| {
            #[cfg(feature = "remote")]
            if let Some(callback) = auth_refresh_for_initial.as_ref() {
                let token = callback(storage, account, container, AuthRefreshReason::Request)
                    .map_err(|_| AuthError("cloud URI credential provider failed".to_owned()))?;
                if !valid_refresh_value(storage, &token) {
                    return Err(AuthError(
                        "cloud URI credential provider returned an invalid token".to_owned(),
                    ));
                }
                return Ok(token);
            }
            Ok(auth_secret.clone())
        });
    if let Some(upload_concurrency) = upload_concurrency {
        builder = builder.config(Config::UploadConcurrency(upload_concurrency));
    }
    if uri.local_writes_only {
        builder = builder.config(Config::LocalWritesOnly(true));
    }
    #[cfg(feature = "remote")]
    if let Some(callback) = auth_refresh {
        builder = builder.auth_refresh_callback(move |storage, account, container, reason| {
            callback(storage, account, container, reason)
        });
    }
    #[cfg(feature = "remote")]
    if let Some(callback) = write_grant_url {
        builder = builder.write_grant_url_callback(callback);
    }
    #[cfg(feature = "remote")]
    if let Some(callback) = upload_progress {
        builder = builder.upload_progress_callback(callback);
    }
    #[cfg(feature = "remote")]
    if let Some(slot) = storage_failure {
        builder = builder.storage_failure_slot(slot);
    }
    let vfs = Arc::new(builder.build()?);

    let container = if uri.prefix.is_empty() {
        uri.bucket.clone()
    } else {
        format!("{}/{}", uri.bucket, uri.prefix)
    };
    let storage = uri.storage_for_container(&container);
    let create = flags.contains(OpenFlags::SQLITE_OPEN_CREATE)
        && !flags.contains(OpenFlags::SQLITE_OPEN_READ_ONLY);

    let (alias, session_attachment, attached) = if let Some(session) = session.as_ref() {
        let mut spec = AttachSpec::new(storage.clone());
        let alias = session_alias(&spec, &session.session_id)?;
        spec.alias = Some(alias.clone());
        bootstrap_session_database(
            &vfs,
            &storage,
            &alias,
            &uri.database,
            flags,
            create,
            uri.block_size,
            &credentials_to_redact,
        )?;
        let attachment = vfs
            .attach_session_scoped_owned(
                &spec,
                session.session_id.as_str(),
                &session.principal,
                &session.target_database,
                &session.operations,
                &session.operation_id,
            )
            .map_err(|error| {
                sanitize_cloud_error(normalize_container_not_found(error), &credentials_to_redact)
            })?;
        (alias, Some(attachment), false)
    } else {
        let alias = format!("cbs_{}_{}", std::process::id(), id);
        if let Err(error) = vfs.attach(&AttachSpec::new(storage.clone()).alias(&alias)) {
            let error = normalize_container_not_found(error);
            let missing = matches!(
                &error,
                Error::SqliteFailure(native, _)
                    if native.extended_code == crate::ffi::SQLITE_NOTFOUND
            );
            if !create || !missing {
                return Err(sanitize_cloud_error(error, &credentials_to_redact));
            }

            let initialization_error = vfs.initialize_container(&storage, uri.block_size).err();
            if let Err(attach_error) = vfs.attach(&AttachSpec::new(storage).alias(&alias)) {
                let error = initialization_error
                    .unwrap_or_else(|| normalize_container_not_found(attach_error));
                return Err(sanitize_cloud_error(error, &credentials_to_redact));
            }
        }
        (alias, None, true)
    };
    let path = format!("/{alias}/{}", uri.database);
    let directory = format!("/{alias}");
    let control = match vfs.open(&directory) {
        Ok(control) => control,
        Err(error) => {
            drop(session_attachment);
            if attached {
                let _ = vfs.detach(&alias);
            }
            return Err(sanitize_cloud_error(error, &credentials_to_redact));
        }
    };
    let database_exists = control.query_row(
        "SELECT EXISTS(SELECT 1 FROM bcv_database WHERE container = ?1 AND database = ?2)",
        crate::params![&alias, &uri.database],
        |row| row.get(0),
    );
    let database_exists: bool = match database_exists {
        Ok(value) => value,
        Err(error) => {
            let _ = control.close();
            drop(session_attachment);
            if attached {
                let _ = vfs.detach(&alias);
            }
            return Err(sanitize_cloud_error(error, &credentials_to_redact));
        }
    };
    if let Err((control, error)) = control.close() {
        drop(control);
        drop(session_attachment);
        if attached {
            let _ = vfs.detach(&alias);
        }
        return Err(sanitize_cloud_error(error, &credentials_to_redact));
    }
    if !database_exists && !create {
        drop(session_attachment);
        if attached {
            let _ = vfs.detach(&alias);
        }
        return Err(Error::SqliteFailure(
            crate::ffi::Error::new(crate::ffi::SQLITE_NOTFOUND),
            Some("CBS database not found".into()),
        ));
    }
    let mut connection = match vfs.open_with_flags(&path, flags) {
        Ok(connection) => connection,
        Err(error) => {
            drop(session_attachment);
            if attached {
                let _ = vfs.detach(&alias);
            }
            return Err(sanitize_cloud_error(error, &credentials_to_redact));
        }
    };
    connection.cbs = Some(ConnectionVfs {
        vfs,
        alias,
        path,
        directory,
        attached,
        session: session_attachment,
        cache_directory: cache_directory.take(),
    });
    Ok(connection)
}

impl CloudConnectionUri {
    /// Parse an existing GCS or S3 BlockCacheVFS URI using the same validation
    /// used by [`Connection::open`](crate::Connection::open).
    ///
    /// Errors are intentionally generic and never include the input URI,
    /// which may contain cloud credentials.
    ///
    /// # Errors
    ///
    /// Returns an error for malformed URIs, invalid paths or credentials,
    /// duplicate query options, or unsupported options.
    pub fn parse(uri: &str) -> Result<Self> {
        let (scheme, rest) = uri
            .split_once("://")
            .ok_or_else(|| cbs_uri_error("expected a gcs:// or s3:// URI"))?;
        if !matches!(scheme, "gcs" | "s3") {
            return Err(cbs_uri_error("expected a gcs:// or s3:// URI"));
        }
        let (location, query) = rest
            .split_once('?')
            .ok_or_else(|| cbs_uri_error("CBS URI query is required"))?;
        if query.contains('#') || location.contains('#') {
            return Err(cbs_uri_error("CBS URI fragments are not supported"));
        }
        let (bucket, prefix) = match location.split_once('/') {
            Some((bucket, prefix)) => (bucket, decode_uri_component(prefix)?),
            None => (location, String::new()),
        };
        if bucket.is_empty()
            || !bucket
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
            || bucket == "."
            || bucket == ".."
        {
            return Err(cbs_uri_error("invalid CBS bucket or object prefix"));
        }
        let prefix = normalize_cloud_prefix(prefix)?;

        let mut options = std::collections::BTreeMap::new();
        for parameter in query.split('&') {
            if parameter.is_empty() {
                continue;
            }
            let (key, value) = parameter.split_once('=').unwrap_or((parameter, ""));
            let key = decode_uri_component(key)?;
            let value = decode_uri_component(value)?;
            if options.insert(key, value).is_some() {
                return Err(cbs_uri_error("duplicate CBS URI option"));
            }
        }

        let vfs = options
            .remove("vfs")
            .ok_or_else(|| cbs_uri_error("CBS URI must select vfs=blockcachevfs"))?;
        if vfs != "blockcachevfs" {
            return Err(cbs_uri_error("CBS URI must select vfs=blockcachevfs"));
        }
        let block_size = options
            .remove("block_size")
            .map(|value| {
                if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return Err(cbs_uri_error("invalid CBS block_size"));
                }
                let block_size = value
                    .parse::<u32>()
                    .map_err(|_| cbs_uri_error("invalid CBS block_size"))?;
                validate_container_block_size(block_size)
                    .map_err(|_| cbs_uri_error("invalid CBS block_size"))?;
                Ok(block_size)
            })
            .transpose()?;
        let storage = if scheme == "gcs" {
            let project = options
                .remove("project")
                .filter(|value| !value.is_empty())
                .ok_or_else(|| cbs_uri_error("GCS URI requires a non-empty project"))?;
            let access_token = options
                .remove("access_token")
                .filter(|value| valid_credential_component(value))
                .ok_or_else(|| cbs_uri_error("GCS URI requires a valid access_token"))?;
            CloudStorageUri::Google {
                project,
                access_token,
            }
        } else {
            let region = options
                .remove("region")
                .filter(|value| valid_s3_region(value))
                .ok_or_else(|| cbs_uri_error("S3 URI requires a valid region"))?;
            let access_id = options
                .remove("access_id")
                .filter(|value| valid_credential_component(value))
                .ok_or_else(|| cbs_uri_error("S3 URI requires a non-empty access_id"))?;
            let secret_access_key = options
                .remove("secret_access_key")
                .filter(|value| valid_credential_component(value))
                .ok_or_else(|| cbs_uri_error("S3 URI requires a non-empty secret_access_key"))?;
            let session_token = options
                .remove("session_token")
                .map(|value| {
                    if valid_credential_component(&value) {
                        Ok(value)
                    } else {
                        Err(cbs_uri_error("invalid S3 session_token"))
                    }
                })
                .transpose()?;
            let credentials = S3Credentials::new(
                access_id.clone(),
                secret_access_key.clone(),
                session_token.clone(),
            )
            .map_err(|_| cbs_uri_error("invalid S3 credentials"))?;
            let auth_secret = match session_token.as_deref() {
                Some(session_token) => {
                    s3_secret_with_session_token(&secret_access_key, session_token)
                        .map_err(|_| cbs_uri_error("invalid S3 credentials"))?
                }
                None => secret_access_key.clone(),
            };
            let mut credentials_to_redact = vec![access_id.clone(), secret_access_key.clone()];
            if let Some(session_token) = session_token {
                credentials_to_redact.push(session_token);
            }
            credentials_to_redact.push(auth_secret.clone());
            CloudStorageUri::S3 {
                region,
                access_id,
                auth_secret,
                credentials_to_redact,
                credentials,
            }
        };
        let database = options
            .remove("database")
            .unwrap_or_else(|| "default.db".to_owned());
        if database.is_empty()
            || database.contains(['/', '\\', '\0', '?', '#'])
            || database == "."
            || database == ".."
        {
            return Err(cbs_uri_error("invalid CBS database name"));
        }
        if database.starts_with('.') && database.ends_with("-lock") {
            return Err(cbs_uri_error(
                "CBS database names matching .<name>-lock are reserved for lock files",
            ));
        }
        let endpoint = options.remove("endpoint");
        if endpoint
            .as_deref()
            .is_some_and(|endpoint| !valid_endpoint(endpoint))
        {
            return Err(cbs_uri_error(
                "CBS endpoint must be an HTTP(S) base URL without credentials, query, or fragment",
            ));
        }
        let upload_concurrency = parse_upload_concurrency(options.remove("upload_concurrency"))?;
        let local_writes_only = match options.remove("local_writes_only").as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            _ => return Err(cbs_uri_error("local_writes_only must be true or false")),
        };
        if !options.is_empty() {
            return Err(cbs_uri_error("unsupported CBS URI option"));
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            prefix,
            database,
            storage,
            endpoint,
            upload_concurrency,
            local_writes_only,
            uri: uri.to_owned(),
            block_size,
        })
    }

    /// Build a validated GCS URI, percent-encoding each URI component.
    ///
    /// `prefix` is the database's bucket object prefix. `endpoint` may be
    /// supplied for an emulator or compatible storage endpoint. The generated
    /// URI contains `access_token`, so handle [`Self::as_str`] as a secret.
    ///
    /// # Errors
    ///
    /// Returns an error if any supplied value violates the same validation
    /// applied when parsing a cloud connection URI.
    ///
    /// # Arguments
    ///
    /// * `bucket` - GCS bucket name.
    /// * `prefix` - Object prefix of the database in that bucket.
    /// * `project` - GCP project used for GCS requests.
    /// * `access_token` - OAuth access token for GCS.
    /// * `database` - Database filename within the object prefix.
    /// * `endpoint` - Optional HTTP(S) endpoint override, usually for a
    ///   compatible emulator.
    pub fn gcs(
        bucket: &str,
        prefix: &str,
        project: &str,
        access_token: &str,
        database: &str,
        endpoint: Option<&str>,
    ) -> Result<Self> {
        let mut uri = format!(
            "gcs://{}/{}?vfs=blockcachevfs&project={}&access_token={}&database={}",
            percent_encode_uri_component(bucket, false),
            percent_encode_uri_component(prefix, true),
            percent_encode_uri_component(project, false),
            percent_encode_uri_component(access_token, false),
            percent_encode_uri_component(database, false),
        );
        if let Some(endpoint) = endpoint {
            uri.push_str("&endpoint=");
            uri.push_str(&percent_encode_uri_component(endpoint, false));
        }
        Self::parse(&uri)
    }

    /// Keep SQLite writes in this VFS's local cache and disable its cloud-write
    /// operations. Missing blocks are still fetched as they are read. A full
    /// cache of dirty blocks returns `SQLITE_FULL`.
    #[must_use]
    pub fn with_local_writes_only(mut self) -> Self {
        if !self.local_writes_only {
            let (location, query) = self
                .uri
                .split_once('?')
                .expect("validated cloud URI should include its query");
            let mut options = Vec::new();
            let mut replaced = false;
            for option in query.split('&') {
                let (key, _) = option.split_once('=').unwrap_or((option, ""));
                if decode_uri_component(key).ok().as_deref() == Some("local_writes_only") {
                    options.push(format!("{key}=true"));
                    replaced = true;
                } else {
                    options.push(option.to_owned());
                }
            }
            if !replaced {
                options.push("local_writes_only=true".to_owned());
            }
            self.uri = format!("{location}?{}", options.join("&"));
            self.local_writes_only = true;
        }
        self
    }

    /// Return the original validated URI, including its credentials.
    ///
    /// Do not log or persist this value in a location accessible to
    /// untrusted users.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.uri
    }

    /// Return the credential-free identity used to compare refreshed URIs.
    #[must_use]
    pub fn identity(&self) -> CloudConnectionIdentity {
        let (provider, storage_scope) = match &self.storage {
            CloudStorageUri::Google { project, .. } => ("gcs", project.clone()),
            CloudStorageUri::S3 { region, .. } => ("s3", region.clone()),
        };
        CloudConnectionIdentity {
            provider,
            storage_scope,
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            database: self.database.clone(),
            endpoint: self.endpoint.clone(),
            upload_concurrency: self.upload_concurrency,
        }
    }

    /// Return the decoded GCS OAuth token, or `None` for an S3 URI.
    ///
    /// Treat the returned value as a secret and avoid including it in logs.
    #[must_use]
    pub fn gcs_access_token(&self) -> Option<&str> {
        match &self.storage {
            CloudStorageUri::Google { access_token, .. } => Some(access_token),
            CloudStorageUri::S3 { .. } => None,
        }
    }

    /// Return the credentials decoded from an S3 URI, or `None` for GCS.
    ///
    /// The returned value is secret material. Its `Debug` representation is
    /// redacted; avoid logging values returned by its accessors.
    #[must_use]
    pub fn s3_credentials(&self) -> Option<S3Credentials> {
        match &self.storage {
            CloudStorageUri::S3 { credentials, .. } => Some(credentials.clone()),
            CloudStorageUri::Google { .. } => None,
        }
    }

    fn storage_for_container(&self, container: &str) -> Storage {
        match (&self.storage, self.endpoint.as_deref()) {
            (CloudStorageUri::Google { project, .. }, Some(endpoint)) => {
                Storage::google_json_with_endpoint(project, container, endpoint)
            }
            (CloudStorageUri::Google { project, .. }, None) => {
                Storage::google_json(project, container)
            }
            (
                CloudStorageUri::S3 {
                    region, access_id, ..
                },
                Some(endpoint),
            ) => Storage::s3_with_endpoint(access_id, container, region, endpoint),
            (
                CloudStorageUri::S3 {
                    region, access_id, ..
                },
                None,
            ) => Storage::s3(access_id, container, region),
        }
    }
}

fn parse_upload_concurrency(value: Option<String>) -> Result<Option<u32>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(cbs_uri_error(
            "upload_concurrency must be a decimal integer between 1 and i32::MAX",
        ));
    }
    let upload_concurrency = value.parse::<u32>().map_err(|_| {
        cbs_uri_error("upload_concurrency must be a decimal integer between 1 and i32::MAX")
    })?;
    validate_upload_concurrency(upload_concurrency)?;
    Ok(Some(upload_concurrency))
}

pub(crate) fn validate_upload_concurrency(upload_concurrency: u32) -> Result<i64> {
    if upload_concurrency == 0 || upload_concurrency > i32::MAX as u32 {
        return Err(cbs_uri_error(
            "upload_concurrency must be between 1 and i32::MAX",
        ));
    }
    Ok(i64::from(upload_concurrency))
}

fn effective_upload_concurrency(
    uri_upload_concurrency: Option<u32>,
    session_upload_concurrency: Option<u32>,
) -> Result<Option<i64>> {
    session_upload_concurrency
        .or(uri_upload_concurrency)
        .map(validate_upload_concurrency)
        .transpose()
}

fn valid_s3_region(region: &str) -> bool {
    !region.is_empty()
        && region
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        && !region.starts_with('-')
        && !region.ends_with('-')
}

fn valid_credential_component(value: &str) -> bool {
    !value.is_empty()
        && !value
            .bytes()
            .any(|byte| byte == 0 || byte.is_ascii_control())
}

fn sanitize_cloud_error(error: Error, credentials: &[String]) -> Error {
    let (code, message) = match error {
        Error::SqliteFailure(code, message) => {
            let fallback = code.to_string();
            (code, message.unwrap_or(fallback))
        }
        error => (
            crate::ffi::Error::new(crate::ffi::SQLITE_ERROR),
            error.to_string(),
        ),
    };
    let mut credentials = credentials
        .iter()
        .filter(|credential| !credential.is_empty())
        .collect::<Vec<_>>();
    credentials
        .sort_unstable_by(|left, right| right.len().cmp(&left.len()).then_with(|| left.cmp(right)));
    credentials.dedup();
    let message = credentials.iter().fold(message, |message, credential| {
        message.replace(credential.as_str(), "[redacted]")
    });
    Error::SqliteFailure(code, Some(message))
}

fn decode_uri_component(value: &str) -> Result<String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < bytes.len() => {
                let hi = hex_digit(bytes[index + 1])?;
                let lo = hex_digit(bytes[index + 2])?;
                decoded.push((hi << 4) | lo);
                index += 3;
            }
            b'%' => return Err(cbs_uri_error("invalid percent escape in CBS URI")),
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| cbs_uri_error("CBS URI contains invalid UTF-8"))
}

fn normalize_cloud_prefix(prefix: String) -> Result<String> {
    let has_trailing_slash = prefix.ends_with('/');
    let prefix_without_trailing_slash = prefix.strip_suffix('/').unwrap_or(&prefix);
    if prefix.starts_with('/')
        || prefix_without_trailing_slash.ends_with('/')
        || prefix_without_trailing_slash
            .bytes()
            .any(|byte| byte == b'\\' || byte == 0 || byte.is_ascii_control())
        || prefix_without_trailing_slash.contains(['?', '#'])
        || (!prefix_without_trailing_slash.is_empty()
            && prefix_without_trailing_slash
                .split('/')
                .any(|component| component.is_empty() || component == "." || component == ".."))
    {
        return Err(cbs_uri_error("invalid CBS bucket or object prefix"));
    }
    Ok(
        if has_trailing_slash && !prefix_without_trailing_slash.is_empty() {
            format!("{prefix_without_trailing_slash}/")
        } else {
            prefix_without_trailing_slash.to_owned()
        },
    )
}

fn percent_encode_uri_component(value: &str, preserve_slashes: bool) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric()
            || matches!(byte, b'-' | b'.' | b'_' | b'~')
            || (preserve_slashes && byte == b'/')
        {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[(byte >> 4) as usize]));
            encoded.push(char::from(HEX[(byte & 0x0f) as usize]));
        }
    }
    encoded
}

fn hex_digit(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(cbs_uri_error("invalid percent escape in CBS URI")),
    }
}

fn cbs_uri_error(message: &str) -> Error {
    Error::SqliteFailure(
        crate::ffi::Error::new(crate::ffi::SQLITE_MISUSE),
        Some(message.into()),
    )
}

fn normalize_container_not_found(error: Error) -> Error {
    match error {
        Error::SqliteFailure(native, _)
            if native.extended_code == 404 || native.code == crate::ffi::ErrorCode::NotFound =>
        {
            Error::SqliteFailure(
                crate::ffi::Error::new(crate::ffi::SQLITE_NOTFOUND),
                Some("CBS container or manifest not found".into()),
            )
        }
        error => error,
    }
}

fn valid_endpoint(endpoint: &str) -> bool {
    if endpoint.contains(['@', '?', '#', '&', '%', '\\'])
        || endpoint
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte.is_ascii_whitespace())
    {
        return false;
    }
    let authority = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"));
    let Some(authority) = authority else {
        return false;
    };
    let authority = authority.split('/').next().unwrap_or_default();
    if authority.is_empty() || authority.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return false;
    }
    if let Some(ipv6) = authority.strip_prefix('[') {
        let Some((address, rest)) = ipv6.split_once(']') else {
            return false;
        };
        if address.parse::<std::net::Ipv6Addr>().is_err() {
            return false;
        }
        rest.is_empty()
            || rest.strip_prefix(':').is_some_and(|port| {
                !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit())
            })
    } else {
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port)) if !host.contains(':') => (host, Some(port)),
            Some(_) => return false,
            None => (authority, None),
        };
        !host.is_empty()
            && host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
            && port.is_none_or(|port| {
                !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit())
            })
    }
}

fn create_cache_directory(id: u64) -> Result<std::path::PathBuf> {
    let temp_dir = std::env::temp_dir();
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| cbs_uri_error("system clock is before the Unix epoch"))?
        .as_nanos();
    for attempt in 0..128_u64 {
        let directory = temp_dir.join(format!(
            "rusqdoltlite-bcvfs-{}-{timestamp}-{}",
            std::process::id(),
            id.wrapping_add(attempt)
        ));
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        match builder.create(&directory) {
            Ok(()) => return Ok(directory),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(_) => return Err(cbs_uri_error("cannot create CBS cache directory")),
        }
    }
    Err(cbs_uri_error(
        "cannot allocate a unique CBS cache directory",
    ))
}

struct CacheDirectoryGuard(Option<std::path::PathBuf>);

impl CacheDirectoryGuard {
    fn new(path: std::path::PathBuf) -> Self {
        Self(Some(path))
    }

    fn path(&self) -> &Path {
        self.0
            .as_deref()
            .expect("CBS cache directory has not been transferred")
    }

    fn take(&mut self) -> std::path::PathBuf {
        self.0
            .take()
            .expect("CBS cache directory has not been transferred")
    }
}

impl Drop for CacheDirectoryGuard {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

impl Connection {
    /// Upload changes made through this CBS-backed connection.
    ///
    /// Local SQLite connections do not have a CBS container and return a
    /// misuse error. Dropping a CBS connection never uploads implicitly.
    pub fn upload(&self) -> Result<()> {
        let cbs = self
            .cbs
            .as_ref()
            .ok_or_else(|| cbs_uri_error("connection is not backed by blockcachevfs"))?;
        cbs.vfs.upload(&cbs.alias)
    }

    /// Return the attached CBS database path for use by an in-process remote server.
    pub fn blockcachevfs_path(&self) -> Option<&str> {
        self.cbs.as_ref().map(|cbs| cbs.path.as_str())
    }

    /// Return the attached CBS directory for use by an in-process remote server.
    pub fn blockcachevfs_directory(&self) -> Option<&str> {
        self.cbs.as_ref().map(|cbs| cbs.directory.as_str())
    }

    /// Return the registered CBS VFS name for use by an in-process remote server.
    pub fn blockcachevfs_name(&self) -> Option<&str> {
        self.cbs.as_ref().map(|cbs| cbs.vfs.name())
    }

    #[cfg(feature = "remote")]
    pub(crate) fn blockcache_session(&self) -> Option<&SessionAttachment> {
        self.cbs.as_ref().and_then(ConnectionVfs::session)
    }
}

struct BcvHandle(*mut raw_util::sqlite3_bcv);

impl Drop for BcvHandle {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe { raw_util::sqlite3_bcv_close(self.0) };
        }
    }
}

fn validate_container_block_size(block_size: u32) -> Result<c_int> {
    if block_size < MIN_CONTAINER_BLOCK_SIZE || !block_size.is_power_of_two() {
        return Err(container_block_size_error());
    }
    c_int::try_from(block_size).map_err(|_| container_block_size_error())
}

fn container_block_size_error() -> Error {
    Error::SqliteFailure(
        crate::ffi::Error::new(crate::ffi::SQLITE_RANGE),
        Some(
            "initialize_container: block size must be a power of two, at least 32768 bytes, and fit in a signed C int".into(),
        ),
    )
}

fn bcv_result(operation: &str, rc: c_int, handle: &BcvHandle) -> Result<()> {
    if rc == crate::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(bcv_error(operation, rc, handle))
    }
}

fn bcv_error(operation: &str, rc: c_int, handle: &BcvHandle) -> Error {
    let detail = if handle.0.is_null() {
        None
    } else {
        unsafe {
            let message = raw_util::sqlite3_bcv_errmsg(handle.0);
            (!message.is_null()).then(|| CStr::from_ptr(message).to_string_lossy().into_owned())
        }
    };
    let message = match detail {
        Some(detail) if !detail.is_empty() => {
            format!("{operation} failed (native/HTTP code {rc}): {detail}")
        }
        _ => format!("{operation} failed (native/HTTP code {rc})"),
    };
    // bcvutil may return HTTP status codes (>= 400), which are not SQLite
    // result codes. Keep the original code in the message and expose a valid
    // SQLite error category to callers.
    let sqlite_code = if rc >= 400 {
        crate::ffi::SQLITE_IOERR
    } else {
        rc
    };
    Error::SqliteFailure(crate::ffi::Error::new(sqlite_code), Some(message))
}

fn cleanup_age_seconds(minimum_age: Duration) -> Result<c_int> {
    let mut rounded_up_seconds = u128::from(minimum_age.as_secs());
    if minimum_age.subsec_nanos() != 0 {
        rounded_up_seconds += 1;
    }
    c_int::try_from(rounded_up_seconds).map_err(|_| {
        Error::SqliteFailure(
            crate::ffi::Error::new(crate::ffi::SQLITE_RANGE),
            Some("cleanup: minimum age exceeds the native seconds limit".into()),
        )
    })
}

fn cstring_path(path: &Path) -> Result<CString> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt as _;
        CString::new(path.as_os_str().as_bytes()).map_err(Error::NulError)
    }
    #[cfg(not(unix))]
    {
        CString::new(path.to_string_lossy().as_bytes()).map_err(Error::NulError)
    }
}

fn result_with_err(rc: c_int, err: &mut *mut c_char) -> Result<()> {
    let message = if (*err).is_null() {
        None
    } else {
        Some(unsafe { CStr::from_ptr(*err).to_string_lossy().into_owned() })
    };
    if !(*err).is_null() {
        unsafe { crate::ffi::sqlite3_free((*err).cast::<c_void>()) };
        *err = ptr::null_mut();
    }
    if rc == crate::ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(Error::SqliteFailure(crate::ffi::Error::new(rc), message))
    }
}

fn destroy_failed(fs: *mut raw::sqlite3_bcvfs, auth: Box<AuthState>, error: Error) -> Error {
    let rc = unsafe { raw::sqlite3_bcvfs_destroy(fs) };
    if rc != crate::ffi::SQLITE_OK {
        // The C object may still call its registered callback if destruction
        // failed; keep the callback context alive for the rest of the process.
        Box::leak(auth);
        return Error::SqliteFailure(crate::ffi::Error::new(rc), None);
    }
    error
}

unsafe extern "C" fn auth_trampoline(
    ctx: *mut c_void,
    storage: *const c_char,
    account: *const c_char,
    container: *const c_char,
    out: *mut *mut c_char,
) -> c_int {
    if out.is_null() || ctx.is_null() {
        return crate::ffi::SQLITE_ERROR;
    }
    // SAFETY: CBS passes a valid writable output pointer to its auth callback.
    unsafe { *out = ptr::null_mut() };
    if storage.is_null() || account.is_null() || container.is_null() {
        return crate::ffi::SQLITE_ERROR;
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
        // SAFETY: CBS retains the registered AuthState until VFS destruction,
        // and its callback contract supplies NUL-terminated input strings.
        let callback = &*(ctx as *const AuthState);
        let storage = CStr::from_ptr(storage).to_str().ok()?;
        let account = CStr::from_ptr(account).to_str().ok()?;
        let container = CStr::from_ptr(container).to_str().ok()?;
        (callback.callback)(storage, account, container).ok()
    }));
    let Some(Some(token)) = result.ok() else {
        return crate::ffi::SQLITE_ERROR;
    };
    if token.as_bytes().contains(&0) {
        return crate::ffi::SQLITE_ERROR;
    }
    let len = match token
        .len()
        .checked_add(1)
        .and_then(|v| c_int::try_from(v).ok())
    {
        Some(len) => len,
        None => return crate::ffi::SQLITE_TOOBIG,
    };
    // SAFETY: the length is positive and within SQLite's signed size range.
    let ptr = unsafe { crate::ffi::sqlite3_malloc(len) }.cast::<u8>();
    if ptr.is_null() {
        return crate::ffi::SQLITE_NOMEM;
    }
    unsafe {
        ptr::copy_nonoverlapping(token.as_ptr(), ptr, token.len());
        *ptr.add(token.len()) = 0;
        *out = ptr.cast();
    }
    crate::ffi::SQLITE_OK
}

#[cfg(feature = "remote")]
unsafe extern "C" fn upload_progress_trampoline(
    ctx: *mut c_void,
    event: c_int,
    blocks: crate::ffi::sqlite3_int64,
    bytes: crate::ffi::sqlite3_int64,
) {
    if ctx.is_null() || blocks < 0 || bytes < 0 {
        return;
    }
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let state = unsafe { &*(ctx as *const AuthState) };
        if let Some(progress) = state.upload_progress.as_ref() {
            progress.report(event, blocks as u64, bytes as u64);
        }
    }));
}

#[cfg(feature = "remote")]
unsafe extern "C" fn storage_failure_trampoline(
    ctx: *mut c_void,
    phase: c_int,
    kind: c_int,
    code: c_int,
) {
    if ctx.is_null() {
        return;
    }
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let state = unsafe { &*(ctx as *const AuthState) };
        let Some(slot) = state.storage_failure.as_ref() else {
            return;
        };
        let Some(failure) = StorageFailure::from_raw(phase, kind, code) else {
            return;
        };
        let mut stored = slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if stored.is_none() {
            *stored = Some(failure);
        }
    }));
}

#[cfg(feature = "remote")]
fn valid_refresh_token(token: &str) -> bool {
    !token.is_empty() && !token.contains(['\r', '\n']) && !token.as_bytes().contains(&0)
}

#[cfg(feature = "remote")]
fn valid_refresh_value(storage: &str, value: &str) -> bool {
    let provider = storage.split('?').next().unwrap_or_default();
    if provider.eq_ignore_ascii_case("s3") {
        let mut parts = value.split('\n');
        let access_key_id = parts.next().unwrap_or_default();
        let secret_access_key = parts.next().unwrap_or_default();
        let session_token = parts.next().unwrap_or_default();
        parts.next().is_none()
            && valid_s3_access_key_id(access_key_id)
            && valid_s3_credential(secret_access_key)
            && (session_token.is_empty() || valid_s3_credential(session_token))
    } else {
        valid_refresh_token(value)
    }
}

#[cfg(feature = "remote")]
unsafe extern "C" fn auth_refresh_trampoline(
    ctx: *mut c_void,
    storage: *const c_char,
    account: *const c_char,
    container: *const c_char,
    reason: c_int,
    out: *mut *mut c_char,
) -> c_int {
    if out.is_null() || ctx.is_null() {
        return crate::ffi::SQLITE_IOERR_AUTH;
    }
    unsafe { *out = ptr::null_mut() };
    if storage.is_null() || account.is_null() || container.is_null() {
        return crate::ffi::SQLITE_IOERR_AUTH;
    }
    let reason = match reason {
        raw::SQLITE_BCV_AUTH_REQUEST => AuthRefreshReason::Request,
        raw::SQLITE_BCV_AUTH_UNAUTHORIZED => AuthRefreshReason::Unauthorized,
        _ => return crate::ffi::SQLITE_IOERR_AUTH,
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let state = unsafe { &*(ctx as *const AuthState) };
        let callback = state.refresh_callback.as_ref()?;
        let storage = unsafe { CStr::from_ptr(storage) }.to_str().ok()?;
        let account = unsafe { CStr::from_ptr(account) }.to_str().ok()?;
        let container = unsafe { CStr::from_ptr(container) }.to_str().ok()?;
        callback(storage, account, container, reason).ok()
    }));
    let Some(Some(token)) = result.ok() else {
        return crate::ffi::SQLITE_IOERR_AUTH;
    };
    let storage_name = unsafe { CStr::from_ptr(storage) }
        .to_str()
        .unwrap_or_default();
    if !valid_refresh_value(storage_name, &token) {
        return crate::ffi::SQLITE_IOERR_AUTH;
    }
    let Some(length) = token
        .len()
        .checked_add(1)
        .and_then(|v| c_int::try_from(v).ok())
    else {
        return crate::ffi::SQLITE_TOOBIG;
    };
    let token_ptr = unsafe { crate::ffi::sqlite3_malloc(length) }.cast::<u8>();
    if token_ptr.is_null() {
        return crate::ffi::SQLITE_NOMEM;
    }
    unsafe {
        ptr::copy_nonoverlapping(token.as_ptr(), token_ptr, token.len());
        *token_ptr.add(token.len()) = 0;
        *out = token_ptr.cast();
    }
    crate::ffi::SQLITE_OK
}

#[cfg(feature = "remote")]
unsafe extern "C" fn write_grant_url_trampoline(ctx: *mut c_void, out: *mut *mut c_char) -> c_int {
    if out.is_null() || ctx.is_null() {
        return crate::ffi::SQLITE_IOERR_AUTH;
    }
    unsafe { *out = ptr::null_mut() };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let state = unsafe { &*(ctx as *const AuthState) };
        state.write_grant_url.as_ref()?.current_url().ok()
    }));
    let Some(Some(url)) = result.ok() else {
        return crate::ffi::SQLITE_IOERR_AUTH;
    };
    if url.len() > 8192 || write_grant_origin(&url).is_none() {
        return crate::ffi::SQLITE_IOERR_AUTH;
    }
    let Some(length) = url
        .len()
        .checked_add(1)
        .and_then(|value| c_int::try_from(value).ok())
    else {
        return crate::ffi::SQLITE_TOOBIG;
    };
    let url_ptr = unsafe { crate::ffi::sqlite3_malloc(length) }.cast::<u8>();
    if url_ptr.is_null() {
        return crate::ffi::SQLITE_NOMEM;
    }
    unsafe {
        ptr::copy_nonoverlapping(url.as_ptr(), url_ptr, url.len());
        *url_ptr.add(url.len()) = 0;
        *out = url_ptr.cast();
    }
    crate::ffi::SQLITE_OK
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn container_block_size_accepts_supported_boundaries() {
        assert_eq!(validate_container_block_size(32 * 1024).unwrap(), 32 * 1024);
        assert_eq!(validate_container_block_size(64 * 1024).unwrap(), 64 * 1024);
        assert_eq!(
            validate_container_block_size(1 << 30).unwrap(),
            1 << 30,
            "the largest representable power-of-two block size should be accepted"
        );
    }

    #[test]
    fn invalid_container_block_sizes_fail_before_opening_management_handle() -> Result<()> {
        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let vfs = BlockCacheVfs::builder(directory.path())?
            .auth_callback(|_, _, _| panic!("invalid sizes must fail before authentication"))
            .init_owned()?;
        let invalid_storage = Storage::new("google\0?api=json", "project", "bucket");

        for block_size in [0, 16 * 1024, 32 * 1024 + 2, 48 * 1024, 1 << 31] {
            let error = vfs
                .initialize_container(&invalid_storage, Some(block_size))
                .expect_err("invalid block size should be rejected");
            assert!(
                matches!(&error, Error::SqliteFailure(native, Some(message))
                    if native.extended_code == crate::ffi::SQLITE_RANGE
                        && message.contains("block size")),
                "invalid block size {block_size} should fail validation before storage handling: {error:?}"
            );
        }

        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn cache_directory_is_private() {
        use std::os::unix::fs::PermissionsExt as _;

        let directory = CacheDirectoryGuard::new(
            create_cache_directory(0).expect("CBS cache directory should be created"),
        );
        let metadata = std::fs::metadata(directory.path()).expect("cache directory metadata");

        assert_eq!(metadata.permissions().mode() & 0o077, 0);
    }

    #[test]
    fn cleanup_age_seconds_rounds_up_and_checks_native_range() {
        assert_eq!(cleanup_age_seconds(Duration::ZERO).unwrap(), 0);
        assert_eq!(
            cleanup_age_seconds(Duration::from_secs(7)).unwrap(),
            7,
            "whole seconds should be preserved"
        );
        assert_eq!(
            cleanup_age_seconds(Duration::from_nanos(1)).unwrap(),
            1,
            "a fractional second must round up"
        );
        assert_eq!(
            cleanup_age_seconds(Duration::from_secs(7) + Duration::from_nanos(1)).unwrap(),
            8,
            "rounding up prevents deleting an object before its requested age"
        );
        assert_eq!(
            cleanup_age_seconds(Duration::from_secs(c_int::MAX as u64)).unwrap(),
            c_int::MAX
        );
        assert!(
            cleanup_age_seconds(Duration::from_secs(c_int::MAX as u64) + Duration::from_nanos(1))
                .is_err()
        );
        assert!(
            cleanup_age_seconds(Duration::from_secs(c_int::MAX as u64) + Duration::from_secs(1))
                .is_err()
        );
        assert!(cleanup_age_seconds(Duration::MAX).is_err());
    }

    #[test]
    fn google_attachment_uses_builtin_provider() {
        let spec = AttachSpec::google("project", "bucket").alias("data");
        assert_eq!(spec.storage, Storage::new("google", "project", "bucket"));
        assert_eq!(spec.alias.as_deref(), Some("data"));

        let local = AttachSpec::google_with_endpoint("project", "bucket", "http://localhost:4443/");
        assert_eq!(
            local.storage.provider,
            "google?endpoint=http://localhost:4443/"
        );
    }

    #[test]
    fn google_json_and_s3_selectors_are_exact() {
        assert_eq!(
            Storage::google_json("project", "bucket/prefix").provider,
            "google?api=json"
        );
        assert_eq!(
            Storage::google_json_with_endpoint("project", "bucket", "http://127.0.0.1:14091/")
                .provider,
            "google?api=json&endpoint=http://127.0.0.1:14091/"
        );

        let s3 = AttachSpec::s3("access", "bucket/prefix", "us-west-2").alias("local");
        assert_eq!(s3.storage.provider, "s3?region=us-west-2");
        assert_eq!(s3.storage.account, "access");
        assert_eq!(s3.storage.container, "bucket/prefix");
        assert_eq!(
            AttachSpec::s3_with_endpoint(
                "access",
                "bucket",
                "us-east-1",
                "http://127.0.0.1:14567/"
            )
            .storage
            .provider,
            "s3?region=us-east-1&endpoint=http://127.0.0.1:14567/"
        );
    }

    #[test]
    fn s3_session_credentials_use_one_unambiguous_separator() {
        assert_eq!(
            s3_secret_with_session_token("secret", "session").expect("valid credentials"),
            "secret\nsession"
        );
        assert!(s3_secret_with_session_token("", "session").is_err());
        assert!(s3_secret_with_session_token("secret", "bad\ntoken").is_err());
    }

    #[test]
    fn session_ids_require_canonical_uuid_text() {
        let valid = SessionId::new("550e8400-e29b-41d4-a716-446655440000")
            .expect("canonical UUID should be accepted");
        assert_eq!(valid.as_str(), "550e8400-e29b-41d4-a716-446655440000");
        let uppercase = SessionId::new("550E8400-E29B-41D4-A716-446655440000")
            .expect("UUID hex case should normalize");
        assert_eq!(uppercase.as_str(), valid.as_str());
        assert!(SessionId::new("").is_err());
        assert!(SessionId::new("00000000-0000-0000-0000-000000000000").is_err());
        assert!(SessionId::new("550e8400e29b41d4a716446655440000").is_err());
        assert!(SessionId::new("550e8400-e29b-41d4-a716-44665544000z").is_err());
        assert!(SessionId::new("550e8400-e29b-41d4-a716-446655440000\0").is_err());
    }

    #[test]
    fn session_operation_ids_require_nonzero_fixed_bytes() {
        let mut operation_id = [0_u8; SESSION_OPERATION_ID_BYTES];
        assert!(SessionOperationId::new(operation_id).is_err());
        assert!(SessionOperationId::new([1_u8; SESSION_OPERATION_ID_BYTES - 1]).is_err());
        operation_id[SESSION_OPERATION_ID_BYTES - 1] = 1;
        let operation_id =
            SessionOperationId::new(operation_id).expect("non-zero operation ID should pass");
        assert_eq!(operation_id.as_bytes()[SESSION_OPERATION_ID_BYTES - 1], 1);
    }

    #[test]
    fn request_operation_ids_are_stable_and_length_framed() {
        let first = SessionOperationId::from_request("PUT", "/repo.db/refs-if", b"body")
            .expect("derive operation ID");
        let retry = SessionOperationId::from_request("PUT", "/repo.db/refs-if", b"body")
            .expect("derive retry operation ID");
        assert_eq!(first, retry);
        assert_ne!(
            first,
            SessionOperationId::from_request("POST", "/repo.db/refs-if", b"body")
                .expect("derive changed-method operation ID")
        );
        assert_ne!(
            SessionOperationId::from_request("ab", "c", b"").expect("derive first framing"),
            SessionOperationId::from_request("a", "bc", b"").expect("derive second framing")
        );
        assert_ne!(SessionOperationId::random(), SessionOperationId::random());
    }

    #[test]
    fn session_operation_status_maps_native_states() {
        assert_eq!(
            SessionOperationStatus::from_native(raw::SQLITE_BCVFS_SESSION_STATUS_NEW)
                .expect("new status"),
            SessionOperationStatus::New
        );
        assert_eq!(
            SessionOperationStatus::from_native(raw::SQLITE_BCVFS_SESSION_STATUS_ACCEPTED)
                .expect("accepted status"),
            SessionOperationStatus::Accepted
        );
        assert_eq!(
            SessionOperationStatus::from_native(raw::SQLITE_BCVFS_SESSION_STATUS_COMMITTED)
                .expect("committed status"),
            SessionOperationStatus::Committed
        );
        assert_eq!(
            SessionOperationStatus::from_native(raw::SQLITE_BCVFS_SESSION_STATUS_CONFLICT)
                .expect("conflict status"),
            SessionOperationStatus::Conflict
        );
        assert!(SessionOperationStatus::from_native(99).is_err());
    }

    #[test]
    fn scoped_attach_preserves_native_validation_error_output() {
        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let directory = CString::new(directory.path().to_str().expect("UTF-8 temp path"))
            .expect("path has no NUL");
        let name = CString::new("scoped-attach-abi").expect("name has no NUL");
        let storage = CString::new("s3?region=us-east-1").expect("storage has no NUL");
        let account = CString::new("account").expect("account has no NUL");
        let container = CString::new("bucket").expect("container has no NUL");
        let alias = CString::new("scoped-attach-abi").expect("alias has no NUL");
        let invalid_session =
            CString::new("not-a-canonical-session-id").expect("session has no NUL");
        let principal = CString::new("principal").expect("principal has no NUL");
        let database = CString::new("main").expect("database has no NUL");
        let operations = CString::new("read,write").expect("operations have no NUL");
        let operation_id = [1_u8; SESSION_OPERATION_ID_BYTES];

        let mut fs = ptr::null_mut();
        let mut create_err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_create(directory.as_ptr(), name.as_ptr(), &mut fs, &mut create_err)
        };
        result_with_err(rc, &mut create_err).expect("create test VFS");

        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_attach_session_scoped(
                fs,
                storage.as_ptr(),
                account.as_ptr(),
                container.as_ptr(),
                alias.as_ptr(),
                invalid_session.as_ptr(),
                principal.as_ptr(),
                database.as_ptr(),
                operations.as_ptr(),
                operation_id.as_ptr(),
                0,
                &mut err,
            )
        };
        assert_eq!(rc, crate::ffi::SQLITE_MISUSE);
        let message = unsafe {
            assert!(
                !err.is_null(),
                "native validation error was lost across the FFI"
            );
            CStr::from_ptr(err).to_string_lossy().into_owned()
        };
        assert!(message.contains("canonical non-nil UUID"), "{message}");
        unsafe {
            crate::ffi::sqlite3_free(err.cast::<c_void>());
            assert_eq!(raw::sqlite3_bcvfs_destroy(fs), crate::ffi::SQLITE_OK);
        }
    }

    #[test]
    fn s3_connection_uri_decodes_credentials_and_prefix() {
        let uri = CloudConnectionUri::parse(
            "s3://bucket/path%2Ftenant%2F?vfs=blockcachevfs&region=us-east-1&access_id=t%65st&secret_access_key=s%2Fecret%2Bkey&session_token=session%2F%2Btoken%3D&endpoint=http://127.0.0.1:4566",
        )
        .expect("valid encoded S3 URI");
        assert_eq!(uri.bucket, "bucket");
        assert_eq!(uri.prefix, "path/tenant/");
        assert_eq!(uri.endpoint.as_deref(), Some("http://127.0.0.1:4566"));
        let CloudStorageUri::S3 {
            region,
            access_id,
            auth_secret,
            ..
        } = uri.storage
        else {
            panic!("S3 URI should select S3 storage");
        };
        assert_eq!(region, "us-east-1");
        assert_eq!(access_id, "test");
        assert_eq!(auth_secret, "s/ecret+key\nsession/+token=");
    }

    #[test]
    fn s3_credentials_are_typed_and_redacted() {
        let credentials = S3Credentials::new("access-id", "secret-key", Some("session".into()))
            .expect("valid S3 credentials");

        assert_eq!(credentials.access_key_id(), "access-id");
        assert_eq!(credentials.secret_access_key(), "secret-key");
        assert_eq!(credentials.session_token(), Some("session"));
        assert_eq!(credentials, credentials.clone());
        let debug = format!("{credentials:?}");
        for secret in ["access-id", "secret-key", "session"] {
            assert!(!debug.contains(secret), "debug leaked {secret}");
        }
        assert!(debug.contains("[redacted]"));

        for invalid in ["", "bad\nvalue", "bad\0value"] {
            assert!(S3Credentials::new(invalid, "secret-key", None).is_err());
            assert!(S3Credentials::new("access-id", invalid, None).is_err());
            assert!(S3Credentials::new("access-id", "secret-key", Some(invalid.into())).is_err());
        }
        assert!(S3Credentials::new("access/id", "secret-key", None).is_err());
    }

    #[cfg(feature = "remote")]
    #[test]
    fn refresh_values_follow_s3_provider_selector_with_parameters() {
        let credentials = "access-id\nsecret-key\nsession-token";
        for selector in [
            "s3",
            "s3?region=us-east-1",
            "s3?region=us-east-1&endpoint=http://127.0.0.1:4566",
        ] {
            assert!(
                valid_refresh_value(selector, credentials),
                "rejected S3 refresh credentials for selector {selector}"
            );
            assert!(
                !valid_refresh_value(selector, "access-id\n"),
                "accepted incomplete S3 refresh credentials for selector {selector}"
            );
        }

        assert!(valid_refresh_value("google", "gcs-bearer-token"));
        assert!(valid_refresh_value(
            "google?endpoint=http://127.0.0.1:4443/",
            "gcs-bearer-token"
        ));
        assert!(!valid_refresh_value(
            "google?endpoint=http://127.0.0.1:4443/",
            "bad\ntoken"
        ));
    }

    #[cfg(feature = "remote")]
    #[test]
    fn write_grant_callback_rotates_path_but_pins_initial_https_origin() {
        let current_url = Arc::new(Mutex::new(
            "https://objects.example/grant/v1?token=initial".to_owned(),
        ));
        let callback_url = Arc::clone(&current_url);
        let state = WriteGrantUrlState::new(
            "https://objects.example/grant/v1?token=initial",
            Arc::new(move || {
                Ok(callback_url
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone())
            }),
        )
        .expect("valid initial grant URL");

        assert_eq!(
            state.current_url().expect("initial URL is returned"),
            "https://objects.example/grant/v1?token=initial"
        );
        *current_url
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            "https://objects.example/grant/v2?token=rotated".to_owned();
        assert_eq!(
            state
                .current_url()
                .expect("rotated URL has the same origin"),
            "https://objects.example/grant/v2?token=rotated"
        );
        *current_url
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            "https://other.example/grant/v3?token=changed-origin".to_owned();
        assert!(state.current_url().is_err());

        for invalid in [
            "http://objects.example/grant",
            "https:///grant",
            "https://user@objects.example/grant",
            "https://objects.example/grant#fragment",
        ] {
            assert!(WriteGrantUrlState::new(invalid, Arc::new(|| Ok(invalid.to_owned()))).is_err());
        }
    }

    #[cfg(feature = "remote")]
    #[test]
    fn write_grant_http_is_limited_to_debug_loopback_origins() {
        for initial_url in [
            "http://localhost:8080/grant",
            "http://127.0.0.1:8080/grant",
            "http://127.255.254.9:8080/grant",
            "http://[::1]:8080/grant",
        ] {
            let current_url = initial_url.to_owned();
            let callback_url = current_url.clone();
            let state =
                WriteGrantUrlState::new(&current_url, Arc::new(move || Ok(callback_url.clone())));
            if cfg!(debug_assertions) {
                assert_eq!(
                    state
                        .expect("should accept HTTP loopback grant URL in debug builds")
                        .current_url()
                        .expect("should return HTTP loopback grant URL in debug builds"),
                    initial_url
                );
            } else {
                assert!(
                    state.is_err(),
                    "accepted HTTP loopback grant URL in release build: {initial_url}"
                );
            }
        }

        for invalid_url in [
            "http://objects.example/grant",
            "http://192.168.1.2:8080/grant",
            "http://127.0.0.1.evil:8080/grant",
            "http://127.0.0.1:invalid/grant",
            "http://127.0.0.1@objects.example/grant",
        ] {
            assert!(
                WriteGrantUrlState::new(invalid_url, Arc::new(|| Ok(invalid_url.to_owned())))
                    .is_err(),
                "accepted non-loopback or malformed HTTP grant URL {invalid_url}"
            );
        }
    }

    #[test]
    fn gcs_uri_constructor_encodes_values_and_tracks_credential_free_identity() {
        for bucket in ["bucket/other", "bucket?other", "bucket#other"] {
            assert!(
                CloudConnectionUri::gcs(bucket, "repo", "project", "token", "default.db", None)
                    .is_err(),
                "accepted invalid bucket {bucket:?}"
            );
        }

        let first = CloudConnectionUri::gcs(
            "bucket",
            "repos/alice/project/.gen/graph_db/",
            "my-project",
            "short/lived+token=",
            "default.db",
            Some("http://127.0.0.1:4443"),
        )
        .expect("build validated GCS URI");
        assert!(
            first
                .as_str()
                .contains("access_token=short%2Flived%2Btoken%3D")
        );
        assert_eq!(first.gcs_access_token(), Some("short/lived+token="));
        assert_eq!(
            CloudConnectionUri::parse(first.as_str())
                .unwrap()
                .identity(),
            first.identity()
        );

        let refreshed = CloudConnectionUri::gcs(
            "bucket",
            "repos/alice/project/.gen/graph_db/",
            "my-project",
            "refreshed-token",
            "default.db",
            Some("http://127.0.0.1:4443"),
        )
        .expect("build refreshed GCS URI");
        assert_eq!(first.identity(), refreshed.identity());

        let changed = [
            CloudConnectionUri::gcs(
                "other-bucket",
                "repos/alice/project/.gen/graph_db/",
                "my-project",
                "token",
                "default.db",
                Some("http://127.0.0.1:4443"),
            ),
            CloudConnectionUri::gcs(
                "bucket",
                "repos/alice/other/.gen/graph_db/",
                "my-project",
                "token",
                "default.db",
                Some("http://127.0.0.1:4443"),
            ),
            CloudConnectionUri::gcs(
                "bucket",
                "repos/alice/project/.gen/graph_db/",
                "other-project",
                "token",
                "default.db",
                Some("http://127.0.0.1:4443"),
            ),
            CloudConnectionUri::gcs(
                "bucket",
                "repos/alice/project/.gen/graph_db/",
                "my-project",
                "token",
                "other.db",
                Some("http://127.0.0.1:4443"),
            ),
            CloudConnectionUri::gcs(
                "bucket",
                "repos/alice/project/.gen/graph_db/",
                "my-project",
                "token",
                "default.db",
                Some("http://127.0.0.1:4444"),
            ),
        ];
        for changed in changed {
            assert_ne!(
                first.identity(),
                changed.expect("build changed GCS URI").identity()
            );
        }

        let changed_upload_concurrency = CloudConnectionUri::parse(
            "gcs://bucket/repos/alice/project/.gen/graph_db/?vfs=blockcachevfs&project=my-project&access_token=token&database=default.db&endpoint=http%3A%2F%2F127.0.0.1%3A4443&upload_concurrency=2",
        )
        .expect("build GCS URI with changed upload concurrency");
        assert_ne!(first.identity(), changed_upload_concurrency.identity());
    }

    #[test]
    fn cloud_connection_uri_debug_redacts_gcs_and_s3_credentials() {
        let gcs = CloudConnectionUri::parse(
            "gcs://bucket/repo?vfs=blockcachevfs&project=project&access_token=gcs-secret-token",
        )
        .expect("parse GCS URI");
        let gcs_debug = format!("{gcs:?}");
        assert!(!gcs_debug.contains("gcs-secret-token"));
        assert!(gcs_debug.contains("[redacted]"));

        let s3 = CloudConnectionUri::parse(
            "s3://bucket/repo?vfs=blockcachevfs&region=us-east-1&access_id=s3-secret-id&secret_access_key=s3-secret-key&session_token=s3-session-token",
        )
        .expect("parse S3 URI");
        let credentials = s3
            .s3_credentials()
            .expect("should return parsed S3 credentials");
        assert_eq!(credentials.access_key_id(), "s3-secret-id");
        assert_eq!(credentials.secret_access_key(), "s3-secret-key");
        assert_eq!(credentials.session_token(), Some("s3-session-token"));
        let s3_debug = format!("{s3:?}");
        for credential in ["s3-secret-id", "s3-secret-key", "s3-session-token"] {
            assert!(!s3_debug.contains(credential), "debug leaked {credential}");
        }
        assert!(s3_debug.contains("[redacted]"));

        let rotated_s3 = CloudConnectionUri::parse(
            "s3://bucket/repo?vfs=blockcachevfs&region=us-east-1&access_id=new-id&secret_access_key=new-key&session_token=new-session",
        )
        .expect("parse rotated S3 URI");
        assert_eq!(s3.identity(), rotated_s3.identity());
        assert_eq!(s3.gcs_access_token(), None);
        assert!(!format!("{:?}", s3.identity()).contains("s3-secret"));
    }

    #[test]
    fn public_cloud_uri_parse_rejects_duplicates_without_leaking_input() {
        let error = CloudConnectionUri::parse(
            "gcs://bucket/repo?vfs=blockcachevfs&project=project&access_token=do-not-leak&access_token=duplicate",
        )
        .expect_err("duplicate options should be rejected");
        assert!(!error.to_string().contains("do-not-leak"));
        assert!(!format!("{error:?}").contains("do-not-leak"));
    }

    #[test]
    fn session_storage_layout_returns_exact_bucket_object_keys() {
        let session =
            SessionId::new("550e8400-e29b-41d4-a716-446655440000").expect("valid session id");
        let layout = SessionStorageLayout::new("repos/alice/repo/.gen/graph_db/", &session)
            .expect("valid graph prefix");
        let base = "repos/alice/repo/.gen/graph_db";
        let session_root = format!("{base}/bcv-session/v1");

        assert_eq!(layout.layout_version, 1);
        assert_eq!(layout.blocks_prefix, format!("{base}/blocks/"));
        assert_eq!(
            layout.attempt_prefix,
            format!("{session_root}/attempt/{}/", session.as_str())
        );
        assert_eq!(
            layout.checkpoint_prefix,
            format!("{session_root}/checkpoint/{}/", session.as_str())
        );
        assert_eq!(
            layout.history_prefix,
            format!("{session_root}/history/{}/", session.as_str())
        );
        assert_eq!(
            layout.head_object,
            format!("{session_root}/head/{}.bcv", session.as_str())
        );
        assert_eq!(layout.manifest_object, format!("{base}/manifest.bcv"));
        assert_eq!(layout.guard_object, format!("{session_root}/guard.bcv"));
    }

    #[test]
    fn session_storage_layout_rejects_ambiguous_or_traversal_prefixes() {
        let session =
            SessionId::new("550e8400-e29b-41d4-a716-446655440000").expect("valid session id");
        for prefix in [
            "/repos/alice/repo",
            "repos//alice/repo",
            "repos/./repo",
            "repos/../repo",
            "../repo",
            "repos\\alice\\repo",
            "repos/?alice",
            "repos/#alice",
            "repos/\0alice",
        ] {
            assert!(
                SessionStorageLayout::new(prefix, &session).is_err(),
                "accepted unsafe prefix {prefix:?}"
            );
        }

        let root = SessionStorageLayout::new("", &session).expect("empty root prefix is valid");
        assert_eq!(root.blocks_prefix, "blocks/");
        assert_eq!(root.manifest_object, "manifest.bcv");
    }

    #[test]
    fn cloud_connection_uris_use_provider_defaults_and_allow_endpoint_overrides() {
        let gcs = CloudConnectionUri::parse(
            "gcs://bucket/repository?vfs=blockcachevfs&project=project&access_token=token",
        )
        .expect("valid GCS URI without endpoint");
        assert!(gcs.endpoint.is_none());
        assert_eq!(gcs.upload_concurrency, None);
        assert_eq!(gcs.block_size, None);
        let gcs_storage = gcs.storage_for_container("bucket/repository");
        assert_eq!(gcs_storage.provider, "google?api=json");
        assert_eq!(gcs_storage.account, "project");

        let s3 = CloudConnectionUri::parse(
            "s3://bucket/repository?vfs=blockcachevfs&region=us-west-2&access_id=access&secret_access_key=secret",
        )
        .expect("valid S3 URI without endpoint");
        assert!(s3.endpoint.is_none());
        assert_eq!(s3.upload_concurrency, None);
        assert_eq!(s3.block_size, None);
        let s3_storage = s3.storage_for_container("bucket/repository");
        assert_eq!(s3_storage.provider, "s3?region=us-west-2");
        assert_eq!(s3_storage.account, "access");

        let gcs_override = CloudConnectionUri::parse(
            "gcs://bucket/repository?vfs=blockcachevfs&project=project&access_token=token&endpoint=http://127.0.0.1:4443",
        )
        .expect("valid GCS URI with endpoint override");
        assert_eq!(
            gcs_override
                .storage_for_container("bucket/repository")
                .provider,
            "google?api=json&endpoint=http://127.0.0.1:4443"
        );

        let s3_override = CloudConnectionUri::parse(
            "s3://bucket/repository?vfs=blockcachevfs&region=us-west-2&access_id=access&secret_access_key=secret&endpoint=http://127.0.0.1:4566",
        )
        .expect("valid S3 URI with endpoint override");
        assert_eq!(
            s3_override
                .storage_for_container("bucket/repository")
                .provider,
            "s3?region=us-west-2&endpoint=http://127.0.0.1:4566"
        );
    }

    #[test]
    fn local_writes_only_uri_option_is_exact_and_builder_replaces_false() {
        let base = "gcs://bucket/repository?vfs=blockcachevfs&project=project&access_token=token";
        let default = CloudConnectionUri::parse(base).expect("valid default GCS URI");
        assert!(!default.local_writes_only);
        let false_override = CloudConnectionUri::parse(&format!("{base}&local_writes_only=false"))
            .expect("valid false option")
            .with_local_writes_only();
        assert!(false_override.local_writes_only);
        assert!(
            CloudConnectionUri::parse(false_override.as_str())
                .expect("builder output remains a valid URI")
                .local_writes_only
        );
        let encoded_false_override =
            CloudConnectionUri::parse(&format!("{base}&%6Cocal_writes_only=false"))
                .expect("valid percent-encoded option")
                .with_local_writes_only();
        assert!(encoded_false_override.local_writes_only);
        assert!(
            CloudConnectionUri::parse(encoded_false_override.as_str())
                .expect("encoded builder output remains a valid URI")
                .local_writes_only
        );

        for value in ["true", "false"] {
            assert_eq!(
                CloudConnectionUri::parse(&format!("{base}&local_writes_only={value}"))
                    .expect("valid local-write mode")
                    .local_writes_only,
                value == "true"
            );
        }
        for value in ["", "1", "TRUE", "yes"] {
            assert!(
                CloudConnectionUri::parse(&format!("{base}&local_writes_only={value}")).is_err(),
                "accepted local_writes_only={value:?}"
            );
        }
        assert!(
            CloudConnectionUri::parse(&format!(
                "{base}&local_writes_only=true&%6Cocal_writes_only=false"
            ))
            .is_err()
        );
    }

    #[test]
    fn upload_concurrency_uri_option_accepts_native_integer_range_for_both_providers() {
        let gcs = CloudConnectionUri::parse(
            "gcs://bucket/repository?vfs=blockcachevfs&project=project&access_token=token&upload_concurrency=1",
        )
        .expect("valid GCS upload_concurrency");
        assert_eq!(gcs.upload_concurrency, Some(1));

        let s3 = CloudConnectionUri::parse(
            "s3://bucket/repository?vfs=blockcachevfs&region=us-west-2&access_id=access&secret_access_key=secret&upload_concurrency=2147483647",
        )
        .expect("valid S3 upload_concurrency");
        assert_eq!(s3.upload_concurrency, Some(i32::MAX as u32));
    }

    #[test]
    fn upload_concurrency_uri_option_rejects_malformed_duplicate_and_out_of_range_values() {
        for value in ["", "0", "-1", "+1", " 1", "1 ", "2147483648", "4294967296"] {
            let uri = format!(
                "gcs://bucket/repository?vfs=blockcachevfs&project=project&access_token=token&upload_concurrency={value}"
            );
            assert!(CloudConnectionUri::parse(&uri).is_err(), "accepted {uri}");
        }

        for query in [
            "upload_concurrency=2&upload_concurrency=3",
            "upload_concurrency=2&%75pload_concurrency=3",
        ] {
            let uri = format!(
                "s3://bucket/repository?vfs=blockcachevfs&region=us-west-2&access_id=access&secret_access_key=secret&{query}"
            );
            assert!(CloudConnectionUri::parse(&uri).is_err(), "accepted {uri}");
        }
    }

    #[test]
    fn cloud_connection_uri_block_size_is_decimal_bytes_for_both_providers() {
        let provider_queries = [
            (
                "gcs",
                "vfs=blockcachevfs&project=project&access_token=gcs-secret",
            ),
            (
                "s3",
                "vfs=blockcachevfs&region=us-east-1&access_id=access&secret_access_key=s3-secret",
            ),
        ];

        for (scheme, query) in provider_queries {
            let base_uri = format!("{scheme}://bucket/repository?{query}");
            assert_eq!(
                CloudConnectionUri::parse(&base_uri)
                    .expect("valid URI without an explicit block size")
                    .block_size,
                None,
                "omitting block_size should use the native default for {scheme}"
            );
            assert_eq!(
                CloudConnectionUri::parse(&format!("{base_uri}&block_size=65536"))
                    .expect("valid URI with an explicit block size")
                    .block_size,
                Some(64 * 1024)
            );

            for invalid in [
                "",
                "0",
                "zero",
                "65536KiB",
                "4294967296",
                "16384",
                "32769",
                "32770",
                "49152",
                "2147483648",
            ] {
                let error = CloudConnectionUri::parse(&format!("{base_uri}&block_size={invalid}"))
                    .err()
                    .expect("invalid block_size must fail during URI parsing");
                assert!(
                    error.to_string().contains("invalid CBS block_size"),
                    "block_size errors should be generic: {error}"
                );
                assert!(!error.to_string().contains("gcs-secret"));
                assert!(!error.to_string().contains("s3-secret"));
            }

            let duplicate = CloudConnectionUri::parse(&format!(
                "{base_uri}&block_size=65536&block_size=131072"
            ))
            .err()
            .expect("duplicate block_size options must be rejected");
            assert!(duplicate.to_string().contains("duplicate CBS URI option"));
        }
    }

    #[test]
    fn explicit_session_upload_concurrency_overrides_uri_and_omission_keeps_native_default() {
        assert_eq!(effective_upload_concurrency(None, None).unwrap(), None);
        assert_eq!(
            effective_upload_concurrency(Some(2), None).unwrap(),
            Some(2)
        );
        assert_eq!(
            effective_upload_concurrency(Some(2), Some(8)).unwrap(),
            Some(8)
        );
        assert!(effective_upload_concurrency(Some(2), Some(0)).is_err());
        assert!(effective_upload_concurrency(Some(2), Some(u32::MAX)).is_err());
    }

    #[test]
    fn s3_connection_uri_rejects_selector_injection() {
        for uri in [
            "s3://bucket/path?vfs=blockcachevfs&region=us-east-1%26evil&access_id=test&secret_access_key=test",
            "s3://bucket/path?vfs=blockcachevfs&region=us-east-1&access_id=test&secret_access_key=test&endpoint=http%3A%2F%2F127.0.0.1%3A4566%26evil",
            "s3://bucket/path?vfs=blockcachevfs&region=us-east-1&access_id=test&secret_access_key=test&endpoint=http%3A%2F%2F127.0.0.1%3A4566%25evil",
            "s3://bucket/path?vfs=blockcachevfs&region=us-east-1&access_id=test&secret_access_key=test&endpoint=http%3A%2F%2F127.0.0.1%3A4566%0A",
            "gcs://bucket/path?vfs=blockcachevfs&project=project&access_token=token&database=%2Edefault.db-lock",
        ] {
            assert!(CloudConnectionUri::parse(uri).is_err(), "accepted {uri}");
        }
    }

    #[test]
    fn session_attachments_derive_distinct_aliases_when_unspecified() {
        let first = SessionId::new("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let second = SessionId::new("550e8400-e29b-41d4-a716-446655440001").unwrap();
        let spec = AttachSpec::new(Storage::new("s3", "account", "bucket"));
        let first_alias = session_alias(&spec, &first).unwrap();
        let second_alias = session_alias(&spec, &second).unwrap();
        assert_ne!(first_alias, second_alias);
        assert!(first_alias.starts_with("session-"));
        assert!(second_alias.starts_with("session-"));

        let explicit = spec.clone().alias("stable");
        assert_eq!(session_alias(&explicit, &first).unwrap(), "stable");

        assert!(session_alias(&spec.clone().alias("bad/name"), &first).is_err());
        assert!(session_alias(&spec.clone().alias(r"bad\\name"), &first).is_err());
        assert!(session_alias(&spec.clone().alias("."), &first).is_err());
        assert!(session_alias(&spec.clone().alias(".."), &first).is_err());
    }

    #[test]
    fn cloud_errors_redact_overlapping_credentials_longest_first() {
        let error = Error::SqliteFailure(
            crate::ffi::Error::new(crate::ffi::SQLITE_IOERR),
            Some("request failed: abc".into()),
        );
        let sanitized = sanitize_cloud_error(error, &["a".into(), "abc".into()]);
        assert!(!sanitized.to_string().contains("abc"));
        assert!(sanitized.to_string().contains("[redacted]"));
    }

    #[test]
    fn s3_rejects_dot_segments_in_configured_prefix() {
        let module = CString::new("s3?endpoint=http://127.0.0.1:14567").unwrap();
        let account = CString::new("access").unwrap();
        let auth = CString::new("secret").unwrap();

        for container in [
            "bucket/.",
            "bucket/..",
            "bucket/tenant/../other",
            "bucket/tenant/../../other",
        ] {
            let container = CString::new(container).unwrap();
            let mut handle = ptr::null_mut();
            let rc = unsafe {
                raw_util::sqlite3_bcv_open(
                    module.as_ptr(),
                    account.as_ptr(),
                    auth.as_ptr(),
                    container.as_ptr(),
                    &mut handle,
                )
            };
            assert_ne!(
                rc,
                crate::ffi::SQLITE_OK,
                "dot-segment prefix {container:?} must not be accepted"
            );
            if !handle.is_null() {
                unsafe { raw_util::sqlite3_bcv_close(handle) };
            }
        }
    }

    #[test]
    fn config_maps_to_cbs_constants() {
        assert_eq!(Config::CacheSize(42).raw(), (raw::SQLITE_BCV_CACHESIZE, 42));
        assert_eq!(
            Config::UploadConcurrency(i64::from(i32::MAX)).raw(),
            (raw::SQLITE_BCV_NREQUEST, i64::from(i32::MAX))
        );
        assert_eq!(
            Config::CurlVerbose(true).raw(),
            (raw::SQLITE_BCV_CURLVERBOSE, 1)
        );
        assert_eq!(
            Config::StageWatermark(75).raw(),
            (raw::SQLITE_BCV_STAGEWATERMARK, 75)
        );
        assert_eq!(
            Config::LocalWritesOnly(true).raw(),
            (raw::SQLITE_BCV_LOCALWRITESONLY, 1)
        );
        assert_eq!(
            Config::LocalWritesOnly(false).raw(),
            (raw::SQLITE_BCV_LOCALWRITESONLY, 0)
        );
    }

    #[test]
    fn upload_concurrency_builder_config_enforces_native_integer_range() -> Result<()> {
        let directory = tempfile::tempdir().expect("temporary CBS directory");

        for value in [1, 10, i64::from(i32::MAX)] {
            let vfs = BlockCacheVfs::builder(directory.path())?
                .name(&format!(
                    "upload-concurrency-valid-{}-{value}",
                    std::process::id()
                ))?
                .config(Config::UploadConcurrency(value))
                .init_owned()?;
            drop(vfs);
        }

        for value in [0, -1, i64::from(i32::MAX) + 1] {
            let result = BlockCacheVfs::builder(directory.path())?
                .name(&format!(
                    "upload-concurrency-invalid-{}-{value}",
                    std::process::id()
                ))?
                .config(Config::UploadConcurrency(value))
                .init_owned();
            assert!(
                matches!(
                    result,
                    Err(Error::SqliteFailure(code, _))
                        if code.extended_code == crate::ffi::SQLITE_MISUSE
                ),
                "native VFS should reject upload concurrency {value}"
            );
        }
        Ok(())
    }

    #[test]
    fn stage_watermark_accepts_one_through_one_hundred_only() -> Result<()> {
        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let directory = CString::new(directory.path().to_str().expect("UTF-8 temp path"))
            .expect("path has no NUL");
        let name = CString::new("stage-watermark-test").expect("name has no NUL");

        let mut fs = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_create(directory.as_ptr(), name.as_ptr(), &mut fs, &mut err)
        };
        result_with_err(rc, &mut err)?;
        assert!(!fs.is_null());

        for value in [1, 90, 100] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_STAGEWATERMARK, value) },
                crate::ffi::SQLITE_OK,
                "watermark {value} should be accepted"
            );
        }
        for value in [0, 101, i64::MAX] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_STAGEWATERMARK, value) },
                crate::ffi::SQLITE_MISUSE,
                "watermark {value} should be rejected"
            );
        }

        assert_eq!(
            unsafe { raw::sqlite3_bcvfs_destroy(fs) },
            crate::ffi::SQLITE_OK
        );
        Ok(())
    }

    #[test]
    fn local_writes_only_native_config_accepts_booleans_only() -> Result<()> {
        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let directory = CString::new(directory.path().to_str().expect("UTF-8 temp path"))
            .expect("path has no NUL");
        let name = CString::new("local-writes-only-test").expect("name has no NUL");

        let mut fs = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc = unsafe {
            raw::sqlite3_bcvfs_create(directory.as_ptr(), name.as_ptr(), &mut fs, &mut err)
        };
        result_with_err(rc, &mut err)?;
        assert!(!fs.is_null());

        for value in [0, 1] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_LOCALWRITESONLY, value) },
                crate::ffi::SQLITE_OK,
                "local-write mode {value} should be accepted"
            );
        }
        for value in [-1, 2, i64::MAX] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_LOCALWRITESONLY, value) },
                crate::ffi::SQLITE_MISUSE,
                "local-write mode {value} should be rejected"
            );
        }

        assert_eq!(
            unsafe { raw::sqlite3_bcvfs_destroy(fs) },
            crate::ffi::SQLITE_OK
        );
        Ok(())
    }

    #[test]
    fn cache_size_validation_rejects_invalid_values_after_block_size_is_known() -> Result<()> {
        const BLOCK_BYTES: i64 = 4 * 1024 * 1024;
        const MANIFEST_VERSION: u32 = 4;
        const NAME_BYTES: u32 = 16;
        const MANIFEST_HEADER_BYTES: usize = 6 * std::mem::size_of::<u32>();
        const DATABASE_HEADER_BYTES: usize = 6 * std::mem::size_of::<u32>() + 128;

        fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
            bytes[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
        }

        // A minimal valid manifest is enough to make bcvfsCacheInit learn the
        // provider block size without contacting a remote backend.  The
        // database has no blocks; this test only exercises configuration.
        let manifest_len = MANIFEST_HEADER_BYTES + DATABASE_HEADER_BYTES;
        let mut manifest = vec![0_u8; manifest_len];
        put_u32(&mut manifest, 0, MANIFEST_VERSION);
        put_u32(&mut manifest, 4, BLOCK_BYTES as u32);
        put_u32(&mut manifest, 8, 1); // one database
        put_u32(&mut manifest, 12, 0); // no delete entries
        put_u32(&mut manifest, 16, NAME_BYTES);
        put_u32(&mut manifest, 20, 1); // largest database id
        let db = MANIFEST_HEADER_BYTES;
        put_u32(&mut manifest, db, 1); // database id
        put_u32(&mut manifest, db + 12, manifest_len as u32);
        let db_name = b"streaming.sqlite";
        manifest[db + 24..db + 24 + db_name.len()].copy_from_slice(db_name);

        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let path = CString::new(directory.path().to_str().expect("UTF-8 temp path"))
            .expect("path has no NUL");
        let name = CString::new(format!("cache-size-boundary-{}", std::process::id()))
            .expect("name has no NUL");
        let mut fs = ptr::null_mut();
        let mut err = ptr::null_mut();
        let rc =
            unsafe { raw::sqlite3_bcvfs_create(path.as_ptr(), name.as_ptr(), &mut fs, &mut err) };
        result_with_err(rc, &mut err)?;
        assert!(!fs.is_null());
        assert_eq!(
            unsafe { raw::sqlite3_bcvfs_destroy(fs) },
            crate::ffi::SQLITE_OK
        );

        let metadata = Connection::open(directory.path().join("blocksdb.bcv"))?;
        metadata.execute(
            "INSERT INTO container(name, storage, user, container, manifest, etag) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            crate::params!["alias", "s3", "account", "bucket/prefix", manifest, "etag"],
        )?;
        drop(metadata);

        fs = ptr::null_mut();
        err = ptr::null_mut();
        let rc =
            unsafe { raw::sqlite3_bcvfs_create(path.as_ptr(), name.as_ptr(), &mut fs, &mut err) };
        result_with_err(rc, &mut err)?;
        assert!(!fs.is_null());

        for value in [0, -1, BLOCK_BYTES - 1, BLOCK_BYTES + 1] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_CACHESIZE, value) },
                crate::ffi::SQLITE_MISUSE,
                "cache size {value} should be rejected"
            );
        }
        for value in [BLOCK_BYTES, 2 * BLOCK_BYTES] {
            assert_eq!(
                unsafe { raw::sqlite3_bcvfs_config(fs, raw::SQLITE_BCV_CACHESIZE, value) },
                crate::ffi::SQLITE_OK,
                "cache size {value} should be accepted"
            );
        }

        assert_eq!(
            unsafe { raw::sqlite3_bcvfs_destroy(fs) },
            crate::ffi::SQLITE_OK
        );
        Ok(())
    }

    #[test]
    fn native_vfs_is_registered_without_cloud_access() -> Result<()> {
        use std::io::{Read as _, Write as _};
        use std::net::TcpListener;
        use std::thread;
        use std::time::Duration;

        let directory = tempfile::tempdir().expect("temporary CBS directory");
        let vfs = BlockCacheVfs::builder(directory.path())?
            .auth_callback(|_, _, _| Ok("test-token".to_owned()))
            .init()?;
        let name = CString::new(vfs.name()).expect("VFS name has no NUL");
        let registered = unsafe { crate::ffi::sqlite3_vfs_find(name.as_ptr()) };
        assert!(!registered.is_null());
        assert!(!vfs.is_daemon());

        let listener = TcpListener::bind("127.0.0.1:0").expect("local HTTP listener");
        let address = listener.local_addr().expect("listener address");
        let server = thread::spawn(move || {
            listener
                .set_nonblocking(true)
                .expect("nonblocking HTTP listener");
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(connection) => break connection,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "CBS attach did not connect to the endpoint within 5 seconds"
                        );
                        thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("CBS manifest request: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            let mut request = Vec::new();
            let mut buffer = [0u8; 1024];
            loop {
                let n = stream.read(&mut buffer).expect("HTTP request");
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buffer[..n]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .expect("HTTP response");
            String::from_utf8_lossy(&request).into_owned()
        });
        let endpoint = format!("http://{address}");
        let error = vfs
            .attach(
                &AttachSpec::google_with_endpoint(
                    "project",
                    "my-bucket/tenants/acme/cbs",
                    endpoint,
                )
                .alias("local"),
            )
            .expect_err("controlled manifest failure");
        let request = server.join().expect("HTTP server thread");
        assert!(
            request.starts_with("GET /my-bucket/tenants/acme/cbs/manifest.bcv"),
            "{request}"
        );
        assert!(
            format!("{error:?}").contains("NotFound") || format!("{error:?}").contains("Unknown")
        );
        Ok(())
    }
}
