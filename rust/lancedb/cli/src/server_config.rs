// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use anyhow::{anyhow, bail, Context, Result};
use clap::Args;
use directories::UserDirs;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};

/// The default profile name used when no profile is specified
pub const DEFAULT_PROFILE: &str = "local";

/// Port assumed for a Flight SQL address that carries neither scheme nor port.
pub const DEFAULT_SQL_PORT: u16 = 10025;

/// Port assumed for a REST address that carries neither scheme nor port.
pub const DEFAULT_HTTP_PORT: u16 = 10024;

/// Seconds to wait for a server to answer when connecting, unless
/// `--connect-timeout` or the profile's `connect_timeout` says otherwise.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;

const DEFAULT_API_KEY: &str = "sk_localtest";
const API_KEY_ENV: &str = "LANCEDB_API_KEY";
const OIDC_ACCESS_TOKEN_ENV: &str = "LANCEDB_OIDC_ACCESS_TOKEN";
const OIDC_ACCESS_TOKEN_FILE_ENV: &str = "LANCEDB_OIDC_ACCESS_TOKEN_FILE";

/// Authentication material selected for a CLI connection.
#[derive(Clone, PartialEq, Eq)]
pub enum Authentication {
    ApiKey(String),
    OidcAccessToken(String),
    OidcAccessTokenFile(PathBuf),
    ManagedOidc(std::sync::Arc<crate::auth::ManagedOidc>),
}

impl std::fmt::Debug for Authentication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApiKey(_) => f.write_str("ApiKey(<redacted>)"),
            Self::OidcAccessToken(_) => f.write_str("OidcAccessToken(<redacted>)"),
            Self::OidcAccessTokenFile(path) => {
                f.debug_tuple("OidcAccessTokenFile").field(path).finish()
            }
            Self::ManagedOidc(session) => f.debug_tuple("ManagedOidc").field(session).finish(),
        }
    }
}

/// Where the connection's credential came from, for error messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CredentialSource {
    ApiKeyFlag,
    OidcAccessTokenFileFlag,
    Env(&'static str),
    ProfileApiKey(String),
    ProfileOidcAccessTokenFile(String),
    ProfileOidcLogin(String),
    /// Nothing was given, so the built-in key was sent.
    Default,
}

impl std::fmt::Display for CredentialSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApiKeyFlag => f.write_str("the API key from --api-key"),
            Self::OidcAccessTokenFileFlag => {
                f.write_str("the token in the file given by --oidc-access-token-file")
            }
            Self::Env(name) => write!(f, "the credential in {name}"),
            Self::ProfileApiKey(profile) => write!(f, "api_key in profile '{profile}'"),
            Self::ProfileOidcAccessTokenFile(profile) => {
                write!(
                    f,
                    "the token file set by oidc_access_token_file in profile '{profile}'"
                )
            }
            Self::ProfileOidcLogin(profile) => {
                write!(f, "the OIDC login saved for profile '{profile}'")
            }
            Self::Default => f.write_str(
                "the built-in default key, because no credential was given; \
                 pass --api-key or set LANCEDB_API_KEY",
            ),
        }
    }
}

/// Transport scheme of a server address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scheme {
    Http,
    Https,
}

impl Scheme {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
        }
    }

    /// Port to use when the address names this scheme but no port.
    fn default_port(&self) -> u16 {
        match self {
            Self::Http => 80,
            Self::Https => 443,
        }
    }
}

impl std::fmt::Display for Scheme {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A server address split into the parts needed to rebuild a connection URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub scheme: Scheme,
    /// Host without IPv6 brackets, as it would appear in a certificate.
    pub host: String,
    pub port: u16,
}

impl Endpoint {
    /// `host:port`, bracketing IPv6 literals.
    pub fn host_port(&self) -> String {
        crate::format_host_port(&self.host, self.port)
    }

    /// Full `scheme://host:port` URL.
    pub fn url(&self) -> String {
        format!("{}://{}", self.scheme, self.host_port())
    }

    pub fn is_tls(&self) -> bool {
        self.scheme == Scheme::Https
    }
}

impl std::fmt::Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.url())
    }
}

/// Parse a user-supplied REST address into scheme, host, and port.
///
/// An explicit `https://` prefix is how a user asks for TLS; without a scheme
/// the address is assumed to be plaintext. `default_port` applies only when the
/// address names neither a scheme nor a port, so `https://host` still resolves
/// to 443 rather than to a LanceDB-specific default.
pub fn parse_endpoint(addr: &str, default_port: u16) -> Result<Endpoint> {
    parse_endpoint_with_schemes(addr, default_port, &["http", "https"])
}

/// Parse a user-supplied Flight SQL address, which additionally accepts the
/// gRPC scheme names. `grpc://` and `grpcs://` are aliases for `http://` and
/// `https://`: gRPC runs over the same HTTP/2 transport, and only the TLS
/// distinction reaches the connection.
pub fn parse_grpc_endpoint(addr: &str, default_port: u16) -> Result<Endpoint> {
    parse_endpoint_with_schemes(addr, default_port, &["http", "https", "grpc", "grpcs"])
}

fn parse_endpoint_with_schemes(
    addr: &str,
    default_port: u16,
    accepted: &[&str],
) -> Result<Endpoint> {
    let addr = addr.trim();

    let (scheme, rest, scheme_was_explicit) = match addr.split_once("://") {
        Some((scheme, rest)) => {
            let scheme = scheme.to_ascii_lowercase();
            if !accepted.contains(&scheme.as_str()) {
                bail!(
                    "Unsupported scheme '{scheme}' in server address '{addr}'; expected one of {}",
                    accepted.join(", ")
                );
            }
            let scheme = match scheme.as_str() {
                "https" | "grpcs" => Scheme::Https,
                _ => Scheme::Http,
            };
            (scheme, rest, true)
        }
        None => (Scheme::Http, addr, false),
    };

    // Drop any path, query, or fragment: only the authority is dialed.
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() {
        bail!("Server address '{addr}' is missing a host");
    }

    let (host, port) = split_host_port(authority, addr)?;
    if host.is_empty() {
        bail!("Server address '{addr}' is missing a host");
    }
    let port = port.unwrap_or(if scheme_was_explicit {
        scheme.default_port()
    } else {
        default_port
    });

    Ok(Endpoint { scheme, host, port })
}

/// Split an authority into host and optional port, accepting bracketed IPv6
/// (`[::1]:10025`) and bare IPv6 literals (`::1`).
fn split_host_port(authority: &str, addr: &str) -> Result<(String, Option<u16>)> {
    let parse_port = |port: &str| -> Result<u16> {
        port.parse::<u16>()
            .with_context(|| format!("Invalid port '{port}' in server address '{addr}'"))
    };

    if let Some(rest) = authority.strip_prefix('[') {
        let (host, rest) = rest
            .split_once(']')
            .ok_or_else(|| anyhow!("Unterminated IPv6 address in server address '{addr}'"))?;
        let port = match rest {
            "" => None,
            _ => Some(parse_port(rest.strip_prefix(':').ok_or_else(|| {
                anyhow!("Expected ':port' after IPv6 address in server address '{addr}'")
            })?)?),
        };
        return Ok((host.to_string(), port));
    }

    // More than one colon means a bare IPv6 literal; a port would require brackets.
    match authority.split_once(':') {
        Some((host, port)) if !port.contains(':') => {
            Ok((host.to_string(), Some(parse_port(port)?)))
        }
        _ => Ok((authority.to_string(), None)),
    }
}

/// Client-side TLS material, shared by every transport the CLI dials.
///
/// The two settings are independent: `ca_cert` decides whether the client
/// trusts the *server's* certificate, while `client_cert`/`client_key` are what
/// the client presents so the *server* can authenticate it (mTLS). A deployment
/// using a private CA for both directions needs both.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TlsOptions {
    /// PEM CA certificate trusted in addition to the platform roots.
    pub ca_cert: Option<String>,
    /// PEM client certificate presented for mTLS.
    pub client_cert: Option<String>,
    /// PKCS#8 PEM private key for `client_cert`.
    pub client_key: Option<String>,
}

impl TlsOptions {
    /// The client certificate and key, read from disk. `None` when no client
    /// identity is configured.
    pub fn read_client_identity(&self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let (Some(cert), Some(key)) = (&self.client_cert, &self.client_key) else {
            return Ok(None);
        };
        let cert_pem = fs::read(cert)
            .with_context(|| format!("Failed to read client certificate '{cert}'"))?;
        let key_pem =
            fs::read(key).with_context(|| format!("Failed to read client key '{key}'"))?;
        Ok(Some((cert_pem, key_pem)))
    }

    /// The CA certificate, read from disk.
    pub fn read_ca_cert(&self) -> Result<Option<Vec<u8>>> {
        let Some(ca_cert) = &self.ca_cert else {
            return Ok(None);
        };
        let pem = fs::read(ca_cert)
            .with_context(|| format!("Failed to read CA certificate '{ca_cert}'"))?;
        Ok(Some(pem))
    }
}

/// Resolved connection settings with guaranteed values.
///
/// This is returned by `ConnectionArgs::resolve()` after applying
/// the precedence rules: CLI/env args > profile > defaults.
#[derive(Debug, Clone)]
pub struct ResolvedConnection {
    pub sql_server_url: String,
    pub http_server_url: String,
    pub database: String,
    pub authentication: Authentication,
    pub azure_storage_account_name: Option<String>,
    pub tls: TlsOptions,
    pub profile_name: String,
    /// How long a server may take to send its first reply when connecting.
    /// It does not limit how long a query or metadata request runs.
    pub connect_timeout: std::time::Duration,
    /// Where `sql_server_url` came from, for error messages.
    pub sql_server_url_source: UrlSource,
    /// Where `http_server_url` came from, for error messages.
    pub http_server_url_source: UrlSource,
    /// The saved profile's REST URL, when `--sql-server-url` pointed at
    /// another host and the REST URL was taken from that host instead.
    pub replaced_profile_http_url: Option<String>,
    /// Where `authentication` came from, for error messages.
    pub credential_source: CredentialSource,
}

/// Where a resolved server URL came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlSource {
    /// Its own command-line flag.
    Flag,
    /// The selected profile, or the built-in `local` profile.
    Profile,
    /// The REST URL, taken from the Flight SQL URL's host because no REST URL
    /// was given that matches it.
    DerivedFromSqlUrl,
    /// The built-in localhost default.
    Default,
}

impl ResolvedConnection {
    /// A notice for stderr when a REST URL saved in the profile was replaced
    /// because `--sql-server-url` points at another host.
    pub fn replaced_url_notice(&self) -> Option<String> {
        let saved = self.replaced_profile_http_url.as_ref()?;
        Some(format!(
            "lancedb: using REST URL {} (the --sql-server-url host) instead of {saved} from profile '{}'; \
             pass --http-server-url to choose",
            self.http_server_url, self.profile_name
        ))
    }

    /// A line telling the user which setting produced the URL for `protocol`
    /// (`"sql"` or `"http"`) and how to change it.
    pub fn url_source_hint(&self, protocol: &str) -> String {
        let (flag, key, source) = match protocol {
            "sql" => (
                "--sql-server-url",
                "sql_server_url",
                self.sql_server_url_source,
            ),
            _ => (
                "--http-server-url",
                "http_server_url",
                self.http_server_url_source,
            ),
        };
        let profile = &self.profile_name;
        match source {
            UrlSource::Flag => format!("lancedb: this URL was set by {flag}"),
            UrlSource::Profile => format!(
                "lancedb: this URL comes from {key} in profile '{profile}'; pass {flag} to override it"
            ),
            UrlSource::DerivedFromSqlUrl => format!(
                "lancedb: this URL uses the host from the Flight SQL URL and port {DEFAULT_HTTP_PORT}; \
                 pass {flag} to use a different one"
            ),
            UrlSource::Default => {
                format!("lancedb: this is the default URL; pass {flag} to use a different one")
            }
        }
    }
}

/// The REST URL implied by a Flight SQL URL: the same host, the matching
/// plaintext or TLS scheme, and the default REST port. A scheme is written
/// only if the SQL URL had one, so `host:port` stays `host:port`.
fn http_url_from_sql_url(sql_url: &str) -> Option<String> {
    let endpoint = parse_grpc_endpoint(sql_url, DEFAULT_SQL_PORT).ok()?;
    let host_port = crate::format_host_port(&endpoint.host, DEFAULT_HTTP_PORT);
    Some(if sql_url.contains("://") {
        format!("{}://{host_port}", endpoint.scheme)
    } else {
        host_port
    })
}

fn url_host(url: &str, default_port: u16) -> Option<String> {
    parse_grpc_endpoint(url, default_port)
        .ok()
        .map(|endpoint| endpoint.host.to_ascii_lowercase())
}

/// Common connection arguments that can be embedded in command structs.
///
/// Use `#[command(flatten)]` to embed these in your command's args struct.
#[derive(Args, Debug, Clone, Default)]
pub struct ConnectionArgs {
    /// Connection profile to use (from ~/.lancedb/config.toml)
    #[arg(short = 'p', long, value_name = "PROFILE")]
    pub profile: Option<String>,

    /// SQL Server URL (Flight SQL endpoint), as host:port or grpc(s)://host:port - overrides profile
    ///
    /// A bare host without a port uses port 10025; grpcs:// or https:// without a
    /// port uses 443, and grpc:// or http:// uses 80. No environment variable sets
    /// this URL.
    #[arg(long, value_name = "URL")]
    pub sql_server_url: Option<String>,

    /// HTTP Server URL, as host:port or http(s)://host:port - overrides profile
    ///
    /// A bare host without a port uses port 10024; https:// without a port uses
    /// 443, and http:// uses 80. When unset, the CLI uses the SQL URL's host on
    /// port 10024. No environment variable sets this URL.
    #[arg(long, value_name = "URL")]
    pub http_server_url: Option<String>,

    /// Database name - overrides profile
    ///
    /// Without this flag or a profile database, the CLI uses your login name
    /// ($USER, or %USERNAME% on Windows), and "default" if neither is set.
    #[arg(short = 'd', long)]
    pub database: Option<String>,

    /// API key - overrides profile and authentication environment variables
    ///
    /// Without explicit credential flags, environment precedence is LANCEDB_API_KEY,
    /// LANCEDB_OIDC_ACCESS_TOKEN, then LANCEDB_OIDC_ACCESS_TOKEN_FILE. Any of these
    /// environment variables overrides the profile's credentials.
    #[arg(long, conflicts_with = "oidc_access_token_file")]
    pub api_key: Option<String>,

    /// File containing an OIDC access token - overrides profile and authentication environment variables
    #[arg(long, value_name = "PATH", conflicts_with = "api_key")]
    pub oidc_access_token_file: Option<String>,

    /// Azure storage account name - overrides profile
    #[arg(long, env = "AZURE_STORAGE_ACCOUNT_NAME")]
    pub azure_storage_account_name: Option<String>,

    /// Path to a PEM CA certificate that signed the server's TLS certificate,
    /// trusted in addition to the platform roots - overrides profile
    #[arg(long, value_name = "PATH", env = "LANCEDB_CA_CERT")]
    pub ca_cert: Option<String>,

    /// Path to a PEM client certificate to present for mTLS; requires
    /// --client-key - overrides profile
    #[arg(long, value_name = "PATH", env = "LANCEDB_CLIENT_CERT")]
    pub client_cert: Option<String>,

    /// Path to the PKCS#8 PEM private key for --client-cert - overrides profile
    #[arg(long, value_name = "PATH", env = "LANCEDB_CLIENT_KEY")]
    pub client_key: Option<String>,

    /// Seconds to wait for each server to answer when connecting [default: 10] - overrides profile
    ///
    /// Applies to the first reply from the Flight SQL server and from the REST
    /// server. It does not limit how long a query or metadata command runs.
    #[arg(long, value_name = "SECONDS", value_parser = clap::value_parser!(u64).range(1..))]
    pub connect_timeout: Option<u64>,
}

/// The database a connection uses when none is configured: the system username.
pub fn default_database_name() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "default".to_string())
}

impl ConnectionArgs {
    /// Resolve connection settings from profile with a custom default database.
    ///
    /// Precedence: CLI/env args > profile > defaults
    pub fn resolve(&self, default_database: Option<&str>) -> Result<ResolvedConnection> {
        let config = Config::load_default()?;
        self.resolve_with_config(&config, default_database)
    }

    /// Resolve SQL only when an endpoint was supplied by a flag or saved
    /// profile. The built-in localhost endpoint requires `--profile local`.
    pub(crate) fn resolve_sql(&self) -> Result<Option<ResolvedConnection>> {
        self.resolve_sql_with_config(&Config::load_default()?)
    }

    fn resolve_sql_with_config(&self, config: &Config) -> Result<Option<ResolvedConnection>> {
        self.check_profile_exists(config)?;
        let profile_name = self
            .profile
            .as_deref()
            .or(config.default_profile.as_deref())
            .unwrap_or(DEFAULT_PROFILE);
        let endpoint = self.sql_server_url.as_deref().or_else(|| {
            config
                .profiles
                .get(profile_name)
                .and_then(|profile| profile.sql_server_url.as_deref())
        });
        if let Some(endpoint) = endpoint {
            if endpoint.trim().is_empty() {
                bail!("Flight SQL endpoint cannot be empty");
            }
        } else if self.profile.as_deref() != Some(DEFAULT_PROFILE) {
            return Ok(None);
        }
        self.resolve_with_config(config, None).map(Some)
    }

    pub(crate) fn resolve_with_config(
        &self,
        config: &Config,
        default_database: Option<&str>,
    ) -> Result<ResolvedConnection> {
        self.check_profile_exists(config)?;
        // Determine the effective profile name
        let profile_name = self
            .profile
            .clone()
            .or_else(|| config.default_profile.clone())
            .unwrap_or_else(|| DEFAULT_PROFILE.to_string());

        let profile = config.get_profile(self.profile.as_deref());
        let (authentication, credential_source) =
            self.resolve_authentication_and_source_with_env(&profile, &profile_name, |name| {
                std::env::var_os(name)
            })?;

        // The built-in `local` profile is not a saved one, so its URLs count as defaults.
        let from_profile = if config.profiles.contains_key(&profile_name) {
            UrlSource::Profile
        } else {
            UrlSource::Default
        };
        let (sql_server_url, sql_server_url_source) =
            match (&self.sql_server_url, &profile.sql_server_url) {
                (Some(url), _) => (url.clone(), UrlSource::Flag),
                (None, Some(url)) => (url.clone(), from_profile),
                (None, None) => ("localhost:10025".to_string(), UrlSource::Default),
            };

        // The REST URL must reach the same server as the Flight SQL URL. A REST
        // URL from the profile is kept unless a SQL flag moves to a host that is
        // neither the profile's SQL host nor its REST host; then, and when none
        // is set, use the SQL URL's host.
        let flag_host = url_host(&sql_server_url, DEFAULT_SQL_PORT);
        let stays_on_profile_hosts = |http_url: &str| {
            flag_host.is_some()
                && (flag_host == url_host(http_url, DEFAULT_HTTP_PORT)
                    || profile
                        .sql_server_url
                        .as_deref()
                        .is_some_and(|url| flag_host == url_host(url, DEFAULT_SQL_PORT)))
        };
        let mut replaced_profile_http_url = None;
        let derived_http_url = || {
            http_url_from_sql_url(&sql_server_url).map(|url| (url, UrlSource::DerivedFromSqlUrl))
        };
        let (http_server_url, http_server_url_source) =
            match (&self.http_server_url, profile.http_server_url) {
                (Some(url), _) => (url.clone(), UrlSource::Flag),
                (None, Some(url))
                    if sql_server_url_source != UrlSource::Flag || stays_on_profile_hosts(&url) =>
                {
                    (url, from_profile)
                }
                (None, Some(url)) => match derived_http_url() {
                    Some(derived) => {
                        if from_profile == UrlSource::Profile {
                            replaced_profile_http_url = Some(url);
                        }
                        derived
                    }
                    None => (url, from_profile),
                },
                (None, None) if sql_server_url_source != UrlSource::Default => derived_http_url()
                    .unwrap_or(("localhost:10024".to_string(), UrlSource::Default)),
                (None, None) => ("localhost:10024".to_string(), UrlSource::Default),
            };

        let database = self
            .database
            .clone()
            .or(profile.database)
            .unwrap_or_else(|| {
                default_database
                    .map(|s| s.to_string())
                    .unwrap_or_else(default_database_name)
            });

        let azure_storage_account_name = self
            .azure_storage_account_name
            .clone()
            .or(profile.azure_storage_account_name);

        // A client certificate is unusable without its key, so resolve the pair
        // together rather than letting one side come from the profile and the
        // other from a flag.
        let (client_cert, client_key) = match (&self.client_cert, &self.client_key) {
            (None, None) => (profile.client_cert, profile.client_key),
            (cert, key) => (cert.clone(), key.clone()),
        };
        if client_cert.is_some() != client_key.is_some() {
            bail!("--client-cert and --client-key must be provided together");
        }

        let tls = TlsOptions {
            ca_cert: self.ca_cert.clone().or(profile.ca_cert),
            client_cert,
            client_key,
        };

        if profile.connect_timeout == Some(0) {
            bail!("connect_timeout in profile '{profile_name}' must be at least 1 second");
        }

        Ok(ResolvedConnection {
            sql_server_url,
            http_server_url,
            database,
            authentication,
            azure_storage_account_name,
            tls,
            profile_name,
            connect_timeout: std::time::Duration::from_secs(
                self.connect_timeout
                    .or(profile.connect_timeout)
                    .unwrap_or(DEFAULT_CONNECT_TIMEOUT_SECS),
            ),
            sql_server_url_source,
            http_server_url_source,
            replaced_profile_http_url,
            credential_source,
        })
    }

    /// A `--profile` that names no saved profile is a mistake, not a request
    /// for defaults. The built-in `local` profile needs no saving.
    fn check_profile_exists(&self, config: &Config) -> Result<()> {
        let Some(name) = self.profile.as_deref() else {
            return Ok(());
        };
        if name == DEFAULT_PROFILE || config.profiles.contains_key(name) {
            return Ok(());
        }
        let mut saved = config.list_profiles();
        saved.sort_unstable();
        if saved.is_empty() {
            bail!("profile '{name}' does not exist; no profiles are saved");
        }
        bail!(
            "profile '{name}' does not exist; saved profiles: {}",
            saved.join(", ")
        )
    }

    #[cfg(test)]
    fn resolve_authentication_with_env(
        &self,
        profile: &Profile,
        profile_name: &str,
        getenv: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Authentication> {
        self.resolve_authentication_and_source_with_env(profile, profile_name, getenv)
            .map(|(authentication, _)| authentication)
    }

    fn resolve_authentication_and_source_with_env(
        &self,
        profile: &Profile,
        profile_name: &str,
        getenv: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<(Authentication, CredentialSource)> {
        if self.api_key.is_some() && self.oidc_access_token_file.is_some() {
            bail!("--api-key and --oidc-access-token-file are mutually exclusive");
        }
        profile.validate_authentication()?;

        if let Some(api_key) = &self.api_key {
            return Ok((
                Authentication::ApiKey(nonempty_secret(api_key, "API key")?),
                CredentialSource::ApiKeyFlag,
            ));
        }
        if let Some(path) = &self.oidc_access_token_file {
            return Ok((
                Authentication::OidcAccessTokenFile(path.into()),
                CredentialSource::OidcAccessTokenFileFlag,
            ));
        }
        if let Some(api_key) = getenv(API_KEY_ENV) {
            return Ok((
                Authentication::ApiKey(nonempty_os_secret(api_key, API_KEY_ENV)?),
                CredentialSource::Env(API_KEY_ENV),
            ));
        }
        if let Some(token) = getenv(OIDC_ACCESS_TOKEN_ENV) {
            return Ok((
                Authentication::OidcAccessToken(nonempty_os_secret(token, OIDC_ACCESS_TOKEN_ENV)?),
                CredentialSource::Env(OIDC_ACCESS_TOKEN_ENV),
            ));
        }
        if let Some(path) = getenv(OIDC_ACCESS_TOKEN_FILE_ENV) {
            let path = path
                .into_string()
                .map_err(|_| anyhow!("{OIDC_ACCESS_TOKEN_FILE_ENV} is not valid UTF-8"))?;
            return Ok((
                Authentication::OidcAccessTokenFile(path.into()),
                CredentialSource::Env(OIDC_ACCESS_TOKEN_FILE_ENV),
            ));
        }
        let profile_source =
            |source: fn(String) -> CredentialSource| source(profile_name.to_string());
        if let Some(api_key) = &profile.api_key {
            return Ok((
                Authentication::ApiKey(nonempty_secret(api_key, "API key")?),
                profile_source(CredentialSource::ProfileApiKey),
            ));
        }
        if let Some(path) = &profile.oidc_access_token_file {
            return Ok((
                Authentication::OidcAccessTokenFile(path.into()),
                profile_source(CredentialSource::ProfileOidcAccessTokenFile),
            ));
        }
        if let Some(oidc) = &profile.oidc {
            return Ok((
                Authentication::ManagedOidc(std::sync::Arc::new(
                    crate::auth::ManagedOidc::for_profile(profile_name, oidc.clone())?,
                )),
                profile_source(CredentialSource::ProfileOidcLogin),
            ));
        }
        Ok((
            Authentication::ApiKey(DEFAULT_API_KEY.to_string()),
            CredentialSource::Default,
        ))
    }
}

fn nonempty_secret(value: &str, description: &str) -> Result<String> {
    if value.is_empty() {
        bail!("{description} cannot be empty");
    }
    Ok(value.to_string())
}

fn nonempty_os_secret(value: std::ffi::OsString, name: &str) -> Result<String> {
    let value = value
        .into_string()
        .map_err(|_| anyhow!("{name} is not valid UTF-8"))?;
    nonempty_secret(&value, name)
}

/// A connection profile for the LanceDB CLI
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Profile {
    /// SQL server URL (Flight SQL endpoint)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sql_server_url: Option<String>,
    /// HTTP server URL (REST endpoint)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_server_url: Option<String>,
    /// API key for authentication
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    /// Path to a file containing an OIDC access token.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oidc_access_token_file: Option<String>,
    /// Managed OAuth authentication using the LanceDB SDK.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub oidc: Option<crate::auth::OidcConfig>,
    /// Default database name
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    /// Azure storage account name for Azure-backed databases
    #[serde(skip_serializing_if = "Option::is_none")]
    pub azure_storage_account_name: Option<String>,
    /// Path to a PEM CA certificate trusted in addition to the platform roots
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<String>,
    /// Path to a PEM client certificate presented for mTLS
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_cert: Option<String>,
    /// Path to the PKCS#8 PEM private key for `client_cert`
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_key: Option<String>,
    /// Seconds to wait for each server to answer when connecting
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connect_timeout: Option<u64>,
}

impl Profile {
    pub(crate) fn validate_authentication(&self) -> Result<()> {
        if self.api_key.is_some() && self.oidc_access_token_file.is_some() {
            bail!("profile cannot specify both api_key and oidc_access_token_file");
        }
        if self.oidc.is_some() && (self.api_key.is_some() || self.oidc_access_token_file.is_some())
        {
            bail!("profile cannot combine oidc with api_key or oidc_access_token_file");
        }
        Ok(())
    }

    /// Create the built-in profile for a local SQL/HTTP deployment.
    pub fn local_default() -> Self {
        Self {
            sql_server_url: Some("localhost:10025".to_string()),
            http_server_url: Some("localhost:10024".to_string()),
            api_key: None,
            oidc_access_token_file: None,
            oidc: None,
            database: None,
            azure_storage_account_name: None,
            ca_cert: None,
            client_cert: None,
            client_key: None,
            connect_timeout: None,
        }
    }
}

/// Configuration file structure for ~/.lancedb/config.toml
#[derive(Debug, Serialize, Deserialize)]
pub struct Config {
    /// Data directory for LanceDB server
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_dir: Option<String>,

    /// Default profile name to use when none is specified
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default_profile: Option<String>,

    /// Named connection profiles
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub profiles: HashMap<String, Profile>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            data_dir: None,
            default_profile: Some(DEFAULT_PROFILE.to_string()),
            profiles: HashMap::new(),
        }
    }
}

fn create_config_directory(path: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder
        .create(path)
        .with_context(|| format!("Failed to create config directory: {:?}", path))
}

/// Copy the keys of a saved config that this version of the CLI doesn't know,
/// such as the settings of a newer version. `known` holds the saved keys it does
/// know, so that a removed profile or setting isn't brought back.
fn keep_unknown_keys(saved: &toml::Table, known: &toml::Table, config: &mut toml::Table) {
    use toml::Value::Table;
    for (key, value) in saved {
        match (value, known.get(key), config.get_mut(key)) {
            (Table(saved), Some(Table(known)), Some(Table(config))) => {
                keep_unknown_keys(saved, known, config);
            }
            (_, None, None) => {
                config.insert(key.clone(), value.clone());
            }
            _ => {}
        }
    }
}

impl Config {
    /// The database a client uses without `--database`: the default profile's, else the username.
    pub fn default_database(&self) -> String {
        self.get_profile(None)
            .database
            .unwrap_or_else(default_database_name)
    }

    /// Get the default config file path (~/.lancedb/config.toml)
    pub fn default_config_path() -> Result<PathBuf> {
        let user_dirs =
            UserDirs::new().ok_or_else(|| anyhow::anyhow!("Could not determine home directory"))?;

        let config_dir = user_dirs.home_dir().join(".lancedb");
        Ok(config_dir.join("config.toml"))
    }

    /// Get the default data directory path (~/.lancedb/databases)
    pub fn default_data_dir() -> Result<String> {
        let user_dirs =
            UserDirs::new().ok_or_else(|| anyhow::anyhow!("Could not determine home directory"))?;

        let data_dir = user_dirs.home_dir().join(".lancedb").join("databases");
        Ok(data_dir.to_string_lossy().to_string())
    }

    /// Load config from the default location, or return default config if not found
    pub fn load_default() -> Result<Self> {
        let config_path = Self::default_config_path()?;

        if !config_path.exists() {
            return Ok(Self::default());
        }

        Self::load_from_path(&config_path)
    }

    /// Load config from the default location, returning None if not found
    pub fn load_default_optional() -> Result<Option<Self>> {
        let config_path = Self::default_config_path()?;

        if !config_path.exists() {
            return Ok(None);
        }

        Self::load_from_path(&config_path).map(Some)
    }

    /// Load config from a specific path
    pub fn load_from_path(path: &Path) -> Result<Self> {
        let (config, unused) = Self::load_from_path_impl(path)?;
        // Warnings go to stderr: stdout carries only results, such as `--format json`.
        let shown_path = display_config_path(path);
        for unused_key in unused {
            eprintln!("warning: ignored unknown configuration key {unused_key} in {shown_path}");
        }
        Ok(config)
    }

    /// Load config and collect unused keys. Parse errors include a location
    /// when available, without source text, values, or the original parser cause.
    pub fn load_from_path_impl(path: &Path) -> Result<(Self, Vec<String>)> {
        let contents = fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {:?}", path))?;

        let mut unused = Vec::new();
        match serde_ignored::deserialize(toml::de::Deserializer::new(&contents), |path| {
            unused.push(path.to_string())
        }) {
            Err(err) => {
                // Both Display and message() can contain credentials. Keep only
                // the numeric location, and never attach the parser as a cause.
                let location = err
                    .span()
                    .and_then(|span| contents.get(..span.start))
                    .map(|prefix| {
                        let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
                        let column = prefix.rsplit('\n').next().unwrap_or("").chars().count() + 1;
                        format!(" at line {line}, column {column}")
                    })
                    .unwrap_or_default();
                bail!(
                    "Failed to parse config file: {path:?}{location}: invalid TOML or configuration value"
                )
            }
            Ok(config) => Ok((config, unused)),
        }
    }

    /// Save config to the default location. On Unix, restrict the app-owned
    /// directory to mode 0700, including when it already exists.
    pub fn save_default(&self) -> Result<()> {
        let config_path = Self::default_config_path()?;
        #[cfg(unix)]
        {
            let parent = config_path.parent().context("Config path has no parent")?;
            create_config_directory(parent)?;
            fs::set_permissions(parent, fs::Permissions::from_mode(0o700))
                .with_context(|| format!("Failed to restrict config directory: {:?}", parent))?;
        }
        self.save_to_path(&config_path)
    }

    /// Atomically replace config at a specific path. On Unix, the new file is
    /// mode 0600, even when replacing a permissive file. Newly created parent
    /// directories are private; existing custom parent directories are unchanged.
    pub fn save_to_path(&self, path: &Path) -> Result<()> {
        let mut table = toml::Table::try_from(self).context("Failed to serialize config")?;
        if let Ok(saved) = fs::read_to_string(path) {
            if let Ok(known) = toml::from_str::<Self>(&saved) {
                let known = toml::Table::try_from(known)?;
                keep_unknown_keys(&toml::from_str(&saved)?, &known, &mut table);
            }
        }
        let contents = toml::to_string_pretty(&table).context("Failed to serialize config")?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        create_config_directory(parent)?;

        // tempfile creates Unix files with mode 0600 from the outset. Set it
        // explicitly before writing secrets so an owner-masking umask also works.
        let mut file = tempfile::NamedTempFile::new_in(parent)
            .with_context(|| format!("Failed to create private config file in {:?}", parent))?;
        #[cfg(unix)]
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .with_context(|| format!("Failed to restrict config file: {:?}", path))?;
        file.write_all(contents.as_bytes())
            .with_context(|| format!("Failed to write config file: {:?}", path))?;
        file.persist(path)
            .map_err(|error| error.error)
            .with_context(|| format!("Failed to replace config file: {:?}", path))?;

        Ok(())
    }

    /// Get a profile by name, falling back to built-in "local" profile
    pub fn get_profile(&self, name: Option<&str>) -> Profile {
        let profile_name = name
            .map(|s| s.to_string())
            .or_else(|| self.default_profile.clone())
            .unwrap_or_else(|| DEFAULT_PROFILE.to_string());

        self.profiles
            .get(&profile_name)
            .cloned()
            .unwrap_or_else(|| {
                if profile_name == DEFAULT_PROFILE {
                    Profile::local_default()
                } else {
                    Profile::default()
                }
            })
    }

    /// Add or update a profile
    pub fn set_profile(&mut self, name: &str, profile: Profile) {
        self.profiles.insert(name.to_string(), profile);
    }

    /// Remove a profile
    pub fn remove_profile(&mut self, name: &str) -> Option<Profile> {
        self.profiles.remove(name)
    }

    /// List all profile names
    pub fn list_profiles(&self) -> Vec<&str> {
        self.profiles.keys().map(|s| s.as_str()).collect()
    }

    /// Set the default profile name
    pub fn set_default_profile(&mut self, name: &str) {
        self.default_profile = Some(name.to_string());
    }
}

/// Show a config path with the home directory as `~`, so diagnostics don't
/// put the user's home directory, and usually login name, in captured output.
fn display_config_path(path: &Path) -> String {
    UserDirs::new()
        .and_then(|dirs| {
            path.strip_prefix(dirs.home_dir())
                .ok()
                .map(|rest| Path::new("~").join(rest))
        })
        .unwrap_or_else(|| path.to_path_buf())
        .to_string_lossy()
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn sql_resolution_does_not_invent_an_endpoint() {
        let args = ConnectionArgs {
            api_key: Some("test-key".into()),
            http_server_url: Some("http://api.example.com".into()),
            ..Default::default()
        };
        let mut config = Config::default();
        assert!(args.resolve_sql_with_config(&config).unwrap().is_none());
        config.set_profile("cloud", Profile::default());
        config.set_default_profile("cloud");
        assert!(args.resolve_sql_with_config(&config).unwrap().is_none());

        let local = ConnectionArgs {
            profile: Some("local".into()),
            ..args
        };
        assert_eq!(
            local
                .resolve_sql_with_config(&config)
                .unwrap()
                .unwrap()
                .sql_server_url,
            "localhost:10025"
        );
    }

    #[test]
    fn sql_resolution_uses_a_saved_endpoint_or_an_explicit_override() {
        let args = ConnectionArgs {
            api_key: Some("test-key".into()),
            ..Default::default()
        };
        let mut config = Config::default();
        config.set_profile(
            "cloud",
            Profile {
                sql_server_url: Some("grpcs://sql.example.com:10025".into()),
                ..Default::default()
            },
        );
        config.set_default_profile("cloud");
        assert_eq!(
            args.resolve_sql_with_config(&config)
                .unwrap()
                .unwrap()
                .sql_server_url,
            "grpcs://sql.example.com:10025"
        );
        let override_args = ConnectionArgs {
            sql_server_url: Some("localhost:12345".into()),
            ..args
        };
        assert_eq!(
            override_args
                .resolve_sql_with_config(&config)
                .unwrap()
                .unwrap()
                .sql_server_url,
            "localhost:12345"
        );
    }

    #[test]
    fn sql_resolution_rejects_an_empty_configured_endpoint() {
        let args = ConnectionArgs {
            sql_server_url: Some(" ".into()),
            ..Default::default()
        };
        let error = args
            .resolve_sql_with_config(&Config::default())
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("Flight SQL endpoint cannot be empty"));
    }

    fn resolve_urls(
        args: &ConnectionArgs,
        config: &Config,
    ) -> (String, UrlSource, String, UrlSource) {
        let conn = args.resolve_with_config(config, None).unwrap();
        (
            conn.sql_server_url,
            conn.sql_server_url_source,
            conn.http_server_url,
            conn.http_server_url_source,
        )
    }

    /// Where each URL comes from, given a saved default profile and the URL
    /// flags.
    #[test]
    fn rest_url_resolution() {
        use UrlSource::*;
        type Urls = (Option<&'static str>, Option<&'static str>);
        struct Case {
            name: &'static str,
            /// The saved default profile's SQL and REST URLs.
            profile: Option<Urls>,
            /// The `--sql-server-url` and `--http-server-url` flags.
            flags: Urls,
            sql: (&'static str, UrlSource),
            http: (&'static str, UrlSource),
        }
        let cases = [
            Case {
                name: "SQL flag alone: REST on the same host",
                profile: None,
                flags: (Some("127.0.0.1:18091"), None),
                sql: ("127.0.0.1:18091", Flag),
                http: ("127.0.0.1:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "SQL flag without a port",
                profile: None,
                flags: (Some("db.example.com"), None),
                sql: ("db.example.com", Flag),
                http: ("db.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "grpc becomes http",
                profile: None,
                flags: (Some("grpc://db.example.com:18091"), None),
                sql: ("grpc://db.example.com:18091", Flag),
                http: ("http://db.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "grpcs becomes https",
                profile: None,
                flags: (Some("grpcs://db.example.com:18091"), None),
                sql: ("grpcs://db.example.com:18091", Flag),
                http: ("https://db.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "https is kept",
                profile: None,
                flags: (Some("https://db.example.com:18091"), None),
                sql: ("https://db.example.com:18091", Flag),
                http: ("https://db.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "IPv6 host",
                profile: None,
                flags: (Some("[fd00::1]:18091"), None),
                sql: ("[fd00::1]:18091", Flag),
                http: ("[fd00::1]:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "built-in local profile: a localhost SQL flag keeps localhost:10024",
                profile: None,
                flags: (Some("localhost:18091"), None),
                sql: ("localhost:18091", Flag),
                http: ("localhost:10024", Default),
            },
            Case {
                name: "SQL flag on the profile's host keeps the profile's REST URL",
                profile: Some((
                    Some("db.example.com:18091"),
                    Some("http://db.example.com:18090"),
                )),
                flags: (Some("DB.example.com:28091"), None),
                sql: ("DB.example.com:28091", Flag),
                http: ("http://db.example.com:18090", Profile),
            },
            Case {
                name: "the profile's own pair is kept on different hosts",
                profile: Some((
                    Some("grpcs://sql.example.com"),
                    Some("https://api.example.com"),
                )),
                flags: (None, None),
                sql: ("grpcs://sql.example.com", Profile),
                http: ("https://api.example.com", Profile),
            },
            Case {
                name: "repeating the profile's SQL URL keeps its separate REST URL",
                profile: Some((
                    Some("grpcs://sql.example.com"),
                    Some("https://api.example.com"),
                )),
                flags: (Some("grpcs://sql.example.com"), None),
                sql: ("grpcs://sql.example.com", Flag),
                http: ("https://api.example.com", Profile),
            },
            Case {
                name: "another port on the profile's SQL host keeps its REST URL",
                profile: Some((
                    Some("grpcs://sql.example.com"),
                    Some("https://api.example.com"),
                )),
                flags: (Some("SQL.example.com:18091"), None),
                sql: ("SQL.example.com:18091", Flag),
                http: ("https://api.example.com", Profile),
            },
            Case {
                name: "SQL flag for another host replaces the profile's REST URL",
                profile: Some((
                    Some("grpcs://sql.example.com"),
                    Some("https://api.example.com"),
                )),
                flags: (Some("other.example.com:18091"), None),
                sql: ("other.example.com:18091", Flag),
                http: ("other.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "profile without a REST URL uses the SQL host",
                profile: Some((Some("grpcs://sql.example.com:443"), None)),
                flags: (None, None),
                sql: ("grpcs://sql.example.com:443", Profile),
                http: ("https://sql.example.com:10024", DerivedFromSqlUrl),
            },
            Case {
                name: "both flags are kept on different hosts",
                profile: None,
                flags: (Some("sql.example.com:18091"), Some("api.example.com:18090")),
                sql: ("sql.example.com:18091", Flag),
                http: ("api.example.com:18090", Flag),
            },
        ];
        for Case {
            name: case,
            profile,
            flags: (sql_flag, http_flag),
            sql,
            http,
        } in cases
        {
            let mut config = Config::default();
            if let Some((sql_server_url, http_server_url)) = profile {
                config.set_profile(
                    "saved",
                    super::Profile {
                        sql_server_url: sql_server_url.map(Into::into),
                        http_server_url: http_server_url.map(Into::into),
                        ..std::default::Default::default()
                    },
                );
                config.set_default_profile("saved");
            }
            let args = ConnectionArgs {
                sql_server_url: sql_flag.map(Into::into),
                http_server_url: http_flag.map(Into::into),
                ..std::default::Default::default()
            };
            assert_eq!(
                resolve_urls(&args, &config),
                (sql.0.to_string(), sql.1, http.0.to_string(), http.1),
                "{case}"
            );
        }
    }

    #[test]
    fn replacing_a_saved_rest_url_is_reported() {
        let mut config = Config::default();
        config.set_profile(
            "cloud",
            Profile {
                sql_server_url: Some("grpcs://sql.example.com".into()),
                http_server_url: Some("https://api.example.com".into()),
                ..Default::default()
            },
        );
        config.set_default_profile("cloud");
        let args = ConnectionArgs {
            sql_server_url: Some("other.example.com:18091".into()),
            ..Default::default()
        };
        let conn = args.resolve_with_config(&config, None).unwrap();
        assert_eq!(
            conn.replaced_profile_http_url.as_deref(),
            Some("https://api.example.com")
        );
        let notice = conn.replaced_url_notice().unwrap();
        assert!(notice.contains("other.example.com:10024"), "{notice}");
        assert!(notice.contains("https://api.example.com"), "{notice}");
        assert!(notice.contains("profile 'cloud'"), "{notice}");
        assert!(notice.contains("--http-server-url"), "{notice}");

        // Filling in a missing REST URL, or replacing the built-in local
        // profile's localhost default, is not reported.
        for (args, config) in [
            (args.clone(), Config::default()),
            (ConnectionArgs::default(), config),
        ] {
            let conn = args.resolve_with_config(&config, None).unwrap();
            assert!(conn.replaced_url_notice().is_none());
        }
    }

    /// Only the REST URL set still means metadata-only: no SQL URL is invented.
    #[test]
    fn http_url_alone_does_not_invent_a_sql_url() {
        let args = ConnectionArgs {
            http_server_url: Some("api.example.com:18090".into()),
            ..Default::default()
        };
        assert!(args
            .resolve_sql_with_config(&Config::default())
            .unwrap()
            .is_none());
    }

    #[test]
    fn an_unknown_profile_is_reported() {
        let mut config = Config::default();
        config.set_profile("prod", Profile::default());
        let args = ConnectionArgs {
            profile: Some("prdo".into()),
            ..Default::default()
        };
        let error = args
            .resolve_with_config(&config, None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("profile 'prdo' does not exist"), "{error}");
        assert!(error.contains("prod"), "{error}");
        let error = args
            .resolve_sql_with_config(&config)
            .unwrap_err()
            .to_string();
        assert!(error.contains("profile 'prdo' does not exist"), "{error}");
        let local = ConnectionArgs {
            profile: Some(DEFAULT_PROFILE.into()),
            ..Default::default()
        };
        assert!(local.resolve_with_config(&Config::default(), None).is_ok());
    }

    #[test]
    fn the_credential_source_is_recorded() {
        let profile = Profile {
            api_key: Some("from-profile".into()),
            ..Default::default()
        };
        let source = |args: &ConnectionArgs, env: Option<&str>| {
            args.resolve_authentication_and_source_with_env(&profile, "prod", |name| {
                (name == API_KEY_ENV).then(|| env.map(Into::into)).flatten()
            })
            .unwrap()
            .1
        };
        let flag = ConnectionArgs {
            api_key: Some("k".into()),
            ..Default::default()
        };
        assert_eq!(source(&flag, Some("e")), CredentialSource::ApiKeyFlag);
        let none = ConnectionArgs::default();
        assert_eq!(source(&none, Some("e")), CredentialSource::Env(API_KEY_ENV));
        assert_eq!(
            source(&none, None),
            CredentialSource::ProfileApiKey("prod".into())
        );
    }

    #[test]
    fn url_source_hint_names_the_flag() {
        let args = ConnectionArgs {
            sql_server_url: Some("127.0.0.1:18091".into()),
            ..Default::default()
        };
        let conn = args.resolve_with_config(&Config::default(), None).unwrap();
        assert!(conn
            .url_source_hint("sql")
            .contains("set by --sql-server-url"));
        let hint = conn.url_source_hint("http");
        assert!(hint.contains("--http-server-url"), "{hint}");
        assert!(hint.contains("host from the Flight SQL URL"), "{hint}");
    }

    #[test]
    fn test_parse_endpoint_defaults_to_plaintext() {
        let endpoint = parse_endpoint("localhost:10024", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(endpoint.scheme, Scheme::Http);
        assert_eq!(endpoint.url(), "http://localhost:10024");
        assert!(!endpoint.is_tls());
    }

    #[test]
    fn test_parse_endpoint_applies_default_port_without_scheme() {
        let endpoint = parse_endpoint("localhost", DEFAULT_SQL_PORT).unwrap();
        assert_eq!(endpoint.url(), "http://localhost:10025");
    }

    #[test]
    fn test_parse_endpoint_preserves_https() {
        let endpoint = parse_endpoint("https://db.example.com:8443", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(endpoint.scheme, Scheme::Https);
        assert_eq!(endpoint.url(), "https://db.example.com:8443");
        assert!(endpoint.is_tls());
    }

    #[test]
    fn test_parse_endpoint_scheme_implies_standard_port() {
        assert_eq!(
            parse_endpoint("https://db.example.com", DEFAULT_HTTP_PORT)
                .unwrap()
                .url(),
            "https://db.example.com:443"
        );
        assert_eq!(
            parse_endpoint("http://db.example.com", DEFAULT_HTTP_PORT)
                .unwrap()
                .url(),
            "http://db.example.com:80"
        );
    }

    #[test]
    fn test_parse_grpc_endpoint_port_defaults() {
        let port = |addr| parse_grpc_endpoint(addr, DEFAULT_SQL_PORT).unwrap().port;
        assert_eq!(port("db.example.com"), DEFAULT_SQL_PORT);
        assert_eq!(port("grpcs://db.example.com"), 443);
        assert_eq!(port("https://db.example.com"), 443);
        assert_eq!(port("grpc://db.example.com"), 80);
        assert_eq!(port("http://db.example.com"), 80);
        assert_eq!(
            parse_endpoint("db.example.com", DEFAULT_HTTP_PORT)
                .unwrap()
                .port,
            DEFAULT_HTTP_PORT
        );
    }

    #[test]
    fn test_parse_endpoint_ignores_trailing_path() {
        let endpoint = parse_endpoint("https://db.example.com:8443/", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(endpoint.url(), "https://db.example.com:8443");
    }

    #[test]
    fn test_parse_endpoint_ipv6() {
        let bracketed = parse_endpoint("https://[fd00::1]:8443", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(bracketed.host, "fd00::1");
        assert_eq!(bracketed.url(), "https://[fd00::1]:8443");

        // A bare IPv6 literal has no port; the default applies.
        let bare = parse_endpoint("::1", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(bare.host, "::1");
        assert_eq!(bare.url(), "http://[::1]:10024");

        let bracketed_no_port = parse_endpoint("[::1]", DEFAULT_HTTP_PORT).unwrap();
        assert_eq!(bracketed_no_port.url(), "http://[::1]:10024");
    }

    #[test]
    fn test_parse_grpc_endpoint_maps_grpc_schemes() {
        // grpc:// is plaintext HTTP/2; grpcs:// is the TLS form.
        assert_eq!(
            parse_grpc_endpoint("grpc://lancedb-query-node:10025", DEFAULT_SQL_PORT)
                .unwrap()
                .url(),
            "http://lancedb-query-node:10025"
        );
        let secure =
            parse_grpc_endpoint("grpcs://sql.example.com:10025", DEFAULT_SQL_PORT).unwrap();
        assert!(secure.is_tls());
        assert_eq!(secure.url(), "https://sql.example.com:10025");
    }

    #[test]
    fn test_parse_endpoint_rejects_invalid_addresses() {
        // gRPC schemes belong to the Flight SQL address only.
        assert!(parse_endpoint("grpc://localhost:10025", DEFAULT_SQL_PORT).is_err());
        assert!(parse_endpoint("ftp://localhost:10025", DEFAULT_SQL_PORT).is_err());
        assert!(parse_grpc_endpoint("ftp://localhost:10025", DEFAULT_SQL_PORT).is_err());
        assert!(parse_endpoint("localhost:notaport", DEFAULT_SQL_PORT).is_err());
        assert!(parse_endpoint("https://", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_endpoint("[::1:10024", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_endpoint(":10024", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_endpoint("https://:443", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_endpoint("[]:10024", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_endpoint("https://[]", DEFAULT_HTTP_PORT).is_err());
        assert!(parse_grpc_endpoint("grpc://:10025", DEFAULT_SQL_PORT).is_err());
        assert!(parse_grpc_endpoint("[]:10025", DEFAULT_SQL_PORT).is_err());
    }

    #[test]
    fn config_parse_errors_do_not_expose_credentials_or_parser_causes() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("config.toml");
        for (contents, secret, location) in [
            (
                "[profiles.cloud]\napi_key = \"sk_test_private\",\n",
                "sk_test_private",
                "line 2, column 28",
            ),
            (
                "[profiles.cloud]\r\napi_key = \"sk_test_prívate\",\r\n",
                "sk_test_prívate",
                "line 2, column 28",
            ),
            (
                "[profiles.cloud.oidc]\nflow = \"sk_test_private\"\n",
                "sk_test_private",
                "line 2, column 8",
            ),
        ] {
            fs::write(&path, contents).unwrap();
            let err = Config::load_from_path_impl(&path).unwrap_err();
            for diagnostic in [
                format!("{err}"),
                format!("{err:#}"),
                format!("{err:?}"),
                format!("{err:#?}"),
            ] {
                assert!(!diagnostic.contains(secret));
                assert!(!diagnostic.contains("api_key ="));
                assert!(diagnostic.contains("Failed to parse config file"));
                assert!(diagnostic.contains("invalid TOML or configuration value"));
                assert!(diagnostic.contains(location), "{diagnostic}");
                assert!(diagnostic.contains("config.toml"));
            }
            assert_eq!(err.chain().count(), 1);
            assert!(err.downcast_ref::<toml::de::Error>().is_none());
        }
    }

    #[test]
    fn test_save_and_load_config() {
        let dir = tempdir().unwrap();
        let config_path = dir.path().join("config.toml");

        let mut config = Config {
            data_dir: Some("/test/data".to_string()),
            ..Config::default()
        };
        config.set_profile(
            "test",
            Profile {
                sql_server_url: Some("http://test.example.com".to_string()),
                http_server_url: Some("http://test.example.com".to_string()),
                api_key: Some("test-key".to_string()),
                database: Some("testdb".to_string()),
                azure_storage_account_name: Some("teststorageacct".to_string()),
                ..Profile::default()
            },
        );

        // Save config
        config.save_to_path(&config_path).unwrap();

        // Load config
        let loaded = Config::load_from_path(&config_path).unwrap();
        assert_eq!(loaded.data_dir, config.data_dir);
        assert!(loaded.profiles.contains_key("test"));
        assert_eq!(
            loaded
                .profiles
                .get("test")
                .unwrap()
                .azure_storage_account_name,
            Some("teststorageacct".to_string())
        );
    }

    #[cfg(unix)]
    #[test]
    fn config_saves_are_private_without_changing_custom_parent_modes() {
        let dir = tempdir().unwrap();
        let parent = dir.path().join("custom");
        let path = parent.join("config.toml");
        let mut config = Config::default();
        config.set_profile(
            "cloud",
            Profile {
                api_key: Some("initial-key".into()),
                ..Profile::default()
            },
        );
        config.save_to_path(&path).unwrap();
        assert_eq!(
            fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        fs::set_permissions(&parent, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        config.profiles.get_mut("cloud").unwrap().api_key = Some("updated-key".into());
        config.save_to_path(&path).unwrap();

        assert_eq!(
            fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
            0o755
        );
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            Config::load_from_path(&path)
                .unwrap()
                .get_profile(Some("cloud"))
                .api_key
                .as_deref(),
            Some("updated-key")
        );
    }

    #[test]
    fn test_config_serialization() {
        let config = Config {
            data_dir: Some("/test/data".to_string()),
            ..Config::default()
        };

        let serialized = toml::to_string_pretty(&config).unwrap();
        println!("Config TOML output:\n{}", serialized);
        assert!(serialized.contains("data_dir = \"/test/data\""));

        let deserialized: Config = toml::from_str(&serialized).unwrap();
        assert_eq!(deserialized.data_dir, config.data_dir);
    }

    #[test]
    fn test_profile_management() {
        let mut config = Config::default();

        // Test default profile (local)
        let profile = config.get_profile(None);
        assert_eq!(profile.sql_server_url, Some("localhost:10025".to_string()));

        // Add a custom profile
        config.set_profile(
            "production",
            Profile {
                sql_server_url: Some("http://sql.example.com".to_string()),
                http_server_url: Some("http://api.example.com".to_string()),
                api_key: Some("prod-key".to_string()),
                database: Some("proddb".to_string()),
                azure_storage_account_name: Some("prodstorageacct".to_string()),
                ..Profile::default()
            },
        );

        // Get custom profile
        let prod_profile = config.get_profile(Some("production"));
        assert_eq!(
            prod_profile.sql_server_url,
            Some("http://sql.example.com".to_string())
        );
        assert_eq!(prod_profile.api_key, Some("prod-key".to_string()));
        assert_eq!(
            prod_profile.azure_storage_account_name,
            Some("prodstorageacct".to_string())
        );

        // Set as default
        config.set_default_profile("production");
        let default_profile = config.get_profile(None);
        assert_eq!(
            default_profile.sql_server_url,
            Some("http://sql.example.com".to_string())
        );

        // List profiles
        let profiles = config.list_profiles();
        assert!(profiles.contains(&"production"));

        // Remove profile
        config.remove_profile("production");
        assert!(!config.profiles.contains_key("production"));
    }

    #[test]
    fn test_backward_compatible_config() {
        // Test that old config format (just data_dir) still loads
        let old_config = r#"data_dir = "/old/data/path""#;
        let config: Config = toml::from_str(old_config).unwrap();
        assert_eq!(config.data_dir, Some("/old/data/path".to_string()));
        assert!(config.profiles.is_empty());
    }

    #[test]
    fn test_full_config_format() {
        let full_config = r#"
data_dir = "/data/lancedb"
default_profile = "dev"

[profiles.dev]
sql_server_url = "http://localhost:8080"
http_server_url = "http://localhost:8081"
database = "devdb"
unknown_config_key = "blah"

[profiles.prod]
sql_server_url = "http://sql.prod.example.com"
http_server_url = "http://api.prod.example.com"
api_key = "secret-key"
database = "proddb"
azure_storage_account_name = "prodstorageacct"
"#;
        let dir = tempdir().unwrap();
        let config_path = dir.path().join("config.toml");
        fs::write(&config_path, full_config).unwrap();
        let (config, unused) = Config::load_from_path_impl(&config_path).unwrap();
        assert_eq!(vec!["profiles.dev.unknown_config_key"], unused);
        assert_eq!(config.data_dir, Some("/data/lancedb".to_string()));
        assert_eq!(config.default_profile, Some("dev".to_string()));
        assert_eq!(config.profiles.len(), 2);

        let dev = config.get_profile(Some("dev"));
        assert_eq!(
            dev.sql_server_url,
            Some("http://localhost:8080".to_string())
        );
        assert_eq!(dev.api_key, None);

        let prod = config.get_profile(Some("prod"));
        assert_eq!(prod.api_key, Some("secret-key".to_string()));
        assert_eq!(
            prod.azure_storage_account_name,
            Some("prodstorageacct".to_string())
        );
    }

    #[test]
    fn authentication_resolution_follows_flag_env_profile_order() {
        let dir = tempdir().unwrap();
        let flag_token = dir.path().join("flag-token");
        let env_token = dir.path().join("env-token");
        fs::write(&flag_token, "flag-oidc\n").unwrap();
        fs::write(&env_token, "env-file-oidc\n").unwrap();

        let profile = Profile {
            api_key: Some("profile-api-key".to_string()),
            ..Profile::default()
        };
        let args = ConnectionArgs {
            api_key: Some("flag-api-key".to_string()),
            ..ConnectionArgs::default()
        };
        let all_env = |name: &str| match name {
            API_KEY_ENV => Some("env-api-key".into()),
            OIDC_ACCESS_TOKEN_ENV => Some("env-oidc".into()),
            OIDC_ACCESS_TOKEN_FILE_ENV => Some(env_token.as_os_str().to_owned()),
            _ => None,
        };
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, all_env)
                .unwrap(),
            Authentication::ApiKey("flag-api-key".to_string())
        );

        let args = ConnectionArgs {
            oidc_access_token_file: Some(flag_token.to_string_lossy().into_owned()),
            ..ConnectionArgs::default()
        };
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, all_env)
                .unwrap(),
            Authentication::OidcAccessTokenFile(flag_token.clone())
        );

        let args = ConnectionArgs::default();
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, all_env)
                .unwrap(),
            Authentication::ApiKey("env-api-key".to_string())
        );
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, |name| match name {
                OIDC_ACCESS_TOKEN_ENV => Some("env-oidc".into()),
                OIDC_ACCESS_TOKEN_FILE_ENV => Some(env_token.as_os_str().to_owned()),
                _ => None,
            })
            .unwrap(),
            Authentication::OidcAccessToken("env-oidc".to_string())
        );
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, |name| match name {
                OIDC_ACCESS_TOKEN_FILE_ENV => Some(env_token.as_os_str().to_owned()),
                _ => None,
            })
            .unwrap(),
            Authentication::OidcAccessTokenFile(env_token.clone())
        );
        assert_eq!(
            args.resolve_authentication_with_env(&profile, DEFAULT_PROFILE, |_| None)
                .unwrap(),
            Authentication::ApiKey("profile-api-key".to_string())
        );
        assert_eq!(
            args.resolve_authentication_with_env(&Profile::default(), DEFAULT_PROFILE, |_| None)
                .unwrap(),
            Authentication::ApiKey(DEFAULT_API_KEY.to_string())
        );
    }

    #[test]
    fn profile_cannot_contain_two_authentication_methods() {
        let profile = Profile {
            api_key: Some("sk_test".to_string()),
            oidc_access_token_file: Some("token-file".to_string()),
            ..Profile::default()
        };
        let err = ConnectionArgs::default()
            .resolve_authentication_with_env(&profile, DEFAULT_PROFILE, |_| None)
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "profile cannot specify both api_key and oidc_access_token_file"
        );
    }
    #[test]
    fn native_oidc_profile_and_credential_overrides() {
        let config: Config = toml::from_str(
            r#"
[profiles.automation.oidc]
flow = "client_credentials"
issuer_url = "https://identity.example.com"
client_id = "automation-client"
scopes = ["lancedb"]
client_secret_file = "/run/secrets/lancedb"
"#,
        )
        .unwrap();
        let profile = config.get_profile(Some("automation"));
        let args = ConnectionArgs::default();
        assert!(matches!(
            args.resolve_authentication_with_env(&profile, "automation", |_| None)
                .unwrap(),
            Authentication::ManagedOidc(_)
        ));
        let oidc = args
            .resolve_authentication_with_env(&profile, "automation", |name| {
                (name == OIDC_ACCESS_TOKEN_ENV).then(|| "external-token".into())
            })
            .unwrap();
        assert_eq!(
            oidc,
            Authentication::OidcAccessToken("external-token".into())
        );
        let key = args
            .resolve_authentication_with_env(&profile, "automation", |name| match name {
                API_KEY_ENV => Some("api-key".into()),
                OIDC_ACCESS_TOKEN_ENV => Some("external-token".into()),
                _ => None,
            })
            .unwrap();
        assert_eq!(key, Authentication::ApiKey("api-key".into()));
        let invalid = Profile {
            api_key: Some("key".into()),
            ..profile
        };
        assert!(args
            .resolve_authentication_with_env(&invalid, "automation", |_| None)
            .is_err());
    }
}
