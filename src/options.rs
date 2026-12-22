//! How to reach NATS: the options, the URLs, the credentials and the connection (rules TN-11, TN-12, TN-14, SEC-1 to
//! SEC-3).
//!
//! The user, password and token are taken out of the URLs before the NATS library sees them, because the library
//! writes URLs to its log. What stays is an [`Address`], which holds no secret.

use std::{
    error::Error,
    fmt,
    io::{self, ErrorKind},
    net::IpAddr,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_nats::{
    Client, ConnectError, ConnectErrorKind, ConnectOptions, Event, ServerAddr, rustls,
};
use tokio::{sync::watch, time::Instant};

/// The port of NATS, used when a URL has none.
const DEFAULT_PORT: u16 = 4222;

/// How many messages a subscription holds before the client drops them (rule TN-10).
pub(crate) const SUBSCRIPTION_CAPACITY: usize = 1024;

/// How often dropped messages are reported at most (rule TN-10).
const DROPPED_WARNING_EVERY: Duration = Duration::from_secs(10);

/// How often failed attempts to connect again are reported at most (rule TN-11).
const RETRY_WARNING_EVERY: Duration = Duration::from_secs(10);

/// The wait before the first attempt to connect again (rule TN-11).
const FIRST_RETRY: Duration = Duration::from_millis(100);

/// The longest wait between two attempts to connect again (rule TN-11).
const LAST_RETRY: Duration = Duration::from_secs(10);

/// How many characters of a text from the server or the library an error or a log line shows (rule SEC-3).
const SHOWN_ERROR_CHARS: usize = 1024;

/// The text of rule TN-X4.
const INVALID_URL: &str =
    "the NATS URL is not valid: it looks like `nats://user:password@host:4222`";

/// How to reach NATS (`NatsOptions`). `&str` and `String` convert into it. `Debug` shows no credentials.
#[derive(Clone)]
pub struct NatsOptions {
    urls: Vec<String>,
    name: Option<String>,
    token: Option<String>,
    credentials_file: Option<PathBuf>,
    root_certificates: Option<PathBuf>,
}

impl NatsOptions {
    /// Uses the server at `url`, `nats://user:password@host:4222`, or `tls://` to require TLS. A user without a
    /// password, `nats://token@host`, is a token.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            urls: vec![url.into()],
            name: None,
            token: None,
            credentials_file: None,
            root_certificates: None,
        }
    }

    /// Adds another server of the cluster, tried when the first is away (`servers`). The credentials of all servers
    /// are those of the first URL that has any; a different pair in another URL is refused.
    pub fn server(mut self, url: impl Into<String>) -> Self {
        self.urls.push(url.into());
        self
    }

    /// Names the connection in the monitoring of the server (`name`).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Signs in with a token (`token`).
    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Signs in with a `.creds` file (`authenticator`). It is read when connecting.
    pub fn credentials_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.credentials_file = Some(path.into());
        self
    }

    /// Trusts the certificate authorities in this PEM file (`tls.ca`). The connection then uses TLS. The authorities
    /// of the system are **not** trusted besides them.
    pub fn root_certificates(mut self, path: impl Into<PathBuf>) -> Self {
        self.root_certificates = Some(path.into());
        self
    }

    /// Names the first server for errors and logs, without credentials.
    pub(crate) fn address(&self) -> String {
        self.urls
            .first()
            .and_then(|url| parse(url).ok())
            .map_or_else(
                || "nats://(invalid URL)".to_owned(),
                |(address, _)| address.to_string(),
            )
    }
}

impl From<&str> for NatsOptions {
    /// Uses the server at this URL.
    fn from(url: &str) -> Self {
        Self::new(url)
    }
}

impl From<String> for NatsOptions {
    /// Uses the server at this URL.
    fn from(url: String) -> Self {
        Self::new(url)
    }
}

impl fmt::Debug for NatsOptions {
    /// Writes the addresses and the settings, never a user, a password or a token (rule SEC-2).
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let servers: Vec<String> = self
            .urls
            .iter()
            .map(|url| {
                parse(url).map_or_else(
                    |_| "(invalid URL)".to_owned(),
                    |(address, _)| address.to_string(),
                )
            })
            .collect();
        formatter
            .debug_struct("NatsOptions")
            .field("servers", &servers)
            .field("name", &self.name)
            .field("token", &self.token.as_ref().map(|_| "***"))
            .field("credentials_file", &self.credentials_file)
            .field("root_certificates", &self.root_certificates)
            .finish()
    }
}

/// Where a server is, without credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Address {
    tls: bool,
    host: String,
    port: u16,
}

impl Address {
    /// Tells whether the host is `localhost`, an address of `127.0.0.0/8` or `::1` (rule SEC-1).
    fn is_loopback(&self) -> bool {
        if self.host.eq_ignore_ascii_case("localhost") {
            return true;
        }
        match self.host.parse::<IpAddr>() {
            Ok(IpAddr::V4(address)) => address.octets().first() == Some(&127),
            Ok(IpAddr::V6(address)) => address.is_loopback(),
            Err(_) => false,
        }
    }
}

impl fmt::Display for Address {
    /// Writes the scheme, the host and the port (rule SEC-2).
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scheme = if self.tls { "tls" } else { "nats" };
        if self.host.contains(':') {
            write!(formatter, "{scheme}://[{}]:{}", self.host, self.port)
        } else {
            write!(formatter, "{scheme}://{}:{}", self.host, self.port)
        }
    }
}

/// The credentials written in a URL, decoded. It has no `Debug`.
#[derive(Clone, PartialEq, Eq)]
struct UserInfo {
    user: String,
    password: Option<String>,
    /// The parts as they were written, which may differ from the decoded ones.
    written: Vec<String>,
}

/// Reads `nats://[user[:password]@]host[:port]` or the same with `tls://`. Returns `Err` for anything else, without
/// a word about the text (rule SEC-2).
fn parse(url: &str) -> Result<(Address, Option<UserInfo>), ()> {
    let (scheme, rest) = url.split_once("://").ok_or(())?;
    let tls = match scheme.to_ascii_lowercase().as_str() {
        "nats" => false,
        "tls" => true,
        _ => return Err(()),
    };
    let authority = rest.strip_suffix('/').unwrap_or(rest);
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((userinfo, hostport)) => (Some(userinfo), hostport),
        None => (None, authority),
    };
    let (host, port) = match hostport.strip_prefix('[') {
        Some(bracketed) => {
            let (host, after) = bracketed.split_once(']').ok_or(())?;
            match after {
                "" => (host, None),
                other => (host, Some(other.strip_prefix(':').ok_or(())?)),
            }
        }
        None => match hostport.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (hostport, None),
        },
    };
    let port = match port {
        None => DEFAULT_PORT,
        Some(port) => port.parse().map_err(|_| ())?,
    };
    let forbidden = |c: char| c.is_whitespace() || c.is_control() || "/?#@[]".contains(c);
    if host.is_empty() || host.contains(forbidden) {
        return Err(());
    }
    let userinfo = match userinfo {
        None => None,
        Some(userinfo) => {
            let (user, password) = match userinfo.split_once(':') {
                Some((user, password)) => (user, Some(password)),
                None => (userinfo, None),
            };
            let written = [Some(user), password]
                .into_iter()
                .flatten()
                .filter(|part| !part.is_empty())
                .map(str::to_owned)
                .collect();
            Some(UserInfo {
                user: decode(user)?,
                password: password.map(decode).transpose()?,
                written,
            })
        }
    };
    let address = Address {
        tls,
        host: host.to_owned(),
        port,
    };
    Ok((address, userinfo))
}

/// Decodes the `%XX` escapes of a part of the user information. Fails when an escape is cut or the result is not
/// UTF-8.
fn decode(text: &str) -> Result<String, ()> {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.bytes();
    while let Some(byte) = rest.next() {
        if byte == b'%' {
            let mut digit = || {
                rest.next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .and_then(|d| u8::try_from(d).ok())
                    .ok_or(())
            };
            let high = digit()?;
            let low = digit()?;
            bytes.push(high.wrapping_mul(16).wrapping_add(low));
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).map_err(|_| ())
}

/// Prepares text that came from a peer for a log message or an error (rule SEC-3): it is cut after `limit`
/// characters, and control characters are escaped.
pub(crate) fn shown(text: &str, limit: usize) -> String {
    let mut characters = text.chars();
    let mut out = String::new();
    for character in characters.by_ref().take(limit) {
        if character.is_control() {
            out.extend(character.escape_default());
        } else {
            out.push(character);
        }
    }
    if characters.next().is_some() {
        out.push_str("...");
    }
    out
}

/// Why a connection cannot be made. Its text holds no secret.
#[derive(Debug, Clone)]
pub(crate) struct Failure {
    kind: ErrorKind,
    text: String,
}

impl Failure {
    /// Describes a failure.
    pub(crate) fn new(kind: ErrorKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            text: text.into(),
        }
    }

    /// Turns the failure into the error of `AppError::Listen` and `ClientError::Connect`.
    pub(crate) fn into_io(self) -> io::Error {
        io::Error::new(self.kind, self.text)
    }
}

/// The secrets of a connection, kept to search texts for them (rule SEC-2). It has no `Debug`.
#[derive(Default)]
struct Secrets(Vec<String>);

impl Secrets {
    /// Prepares a text of the library or the server: hidden when it holds a secret, otherwise cut and escaped.
    fn safe(&self, text: &str) -> String {
        if self.0.iter().any(|secret| text.contains(secret.as_str())) {
            return "(the text is hidden because it holds credentials)".to_owned();
        }
        shown(text, SHOWN_ERROR_CHARS)
    }
}

/// What the library reports about one connection while it is open.
pub(crate) struct Events {
    address: String,
    secrets: Secrets,
    /// Counts the times the connection was lost.
    pub(crate) lost: watch::Sender<u64>,
    /// Set by the first connection: the attempts before it are not delayed.
    connected: AtomicBool,
    /// When the last warning about dropped messages was written.
    warned: Mutex<Option<Instant>>,
    /// When the last warning about a failed attempt to connect again was written.
    retried: Mutex<Option<Instant>>,
}

impl Events {
    /// Logs what happened: a lost connection, why it cannot be made again and that it is back (rule TN-11), an
    /// error of the server (rule TN-12), a dropped message (rule TN-10).
    fn report(&self, event: &Event) {
        match event {
            // Every connection after the first one is a return.
            Event::Connected => {
                if self.connected.swap(true, Ordering::Relaxed) {
                    tracing::info!("the connection to {} is back", self.address);
                }
            }
            // The library reports each failed attempt to connect again this way.
            Event::ClientError(error) => {
                if due(&self.retried, RETRY_WARNING_EVERY) {
                    tracing::warn!(
                        "cannot connect to {} again: {}",
                        self.address,
                        self.secrets.safe(&error.to_string())
                    );
                }
            }
            Event::Disconnected => {
                tracing::warn!(
                    "the connection to {} is lost, connecting again",
                    self.address
                );
                self.lost
                    .send_modify(|count| *count = count.wrapping_add(1));
            }
            // The library drops events too when they pile up, so no count is given.
            Event::SlowConsumer(_) => {
                if due(&self.warned, DROPPED_WARNING_EVERY) {
                    tracing::warn!(
                        "messages of {} are dropped: they arrive faster than they are handled",
                        self.address
                    );
                }
            }
            Event::ServerError(error) => tracing::error!(
                "the NATS server {} reports: {}",
                self.address,
                self.secrets.safe(&error.to_string())
            ),
            _ => {}
        }
    }
}

/// Tells whether a warning that was last written at `last` may be written again, and notes that it is now.
fn due(last: &Mutex<Option<Instant>>, every: Duration) -> bool {
    let mut last = last.lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    let due = last.is_none_or(|last| now.duration_since(last) >= every);
    if due {
        *last = Some(now);
    }
    due
}

/// An open connection.
pub(crate) struct Connection {
    pub(crate) client: Client,
    pub(crate) events: Arc<Events>,
}

impl Connection {
    /// Tells whether the connection is up now.
    pub(crate) fn is_up(&self) -> bool {
        self.client.connection_state() == async_nats::connection::State::Connected
    }
}

/// What is sent to the server to sign in, besides a `.creds` file.
enum Credentials {
    /// Nothing.
    None,
    /// A token.
    Token(String),
    /// A user and a password.
    Password(String, String),
}

/// The options, read and checked, ready to connect with.
pub(crate) struct Settings {
    options: NatsOptions,
    servers: Vec<Address>,
    credentials: Credentials,
    secrets: Vec<String>,
}

impl Settings {
    /// Reads the URLs. Fails with the text of rule TN-X4 when one cannot be read, or two have different credentials.
    pub(crate) fn read(options: &NatsOptions) -> Result<Self, Failure> {
        let invalid = |()| Failure::new(ErrorKind::InvalidInput, INVALID_URL);
        let mut servers = Vec::new();
        let mut found: Option<UserInfo> = None;
        for url in &options.urls {
            let (address, userinfo) = parse(url).map_err(invalid)?;
            servers.push(address);
            match (&found, userinfo) {
                (None, userinfo) => found = userinfo,
                (Some(first), Some(other)) if *first != other => return Err(invalid(())),
                _ => {}
            }
        }
        let mut secrets = Vec::new();
        let mut credentials = Credentials::None;
        if let Some(info) = found {
            secrets.extend(info.written);
            secrets.extend(info.password.clone());
            secrets.push(info.user.clone());
            credentials = match info.password {
                Some(password) => Credentials::Password(info.user, password),
                None => Credentials::Token(info.user),
            };
        }
        if let Some(token) = &options.token {
            secrets.push(token.clone());
            credentials = Credentials::Token(token.clone());
        }
        secrets.retain(|secret| !secret.is_empty());
        Ok(Self {
            options: options.clone(),
            servers,
            credentials,
            secrets,
        })
    }

    /// Logs the warning of rule SEC-1 when a password or a token would cross a network without TLS.
    fn warn_if_plain_password(&self) {
        if matches!(self.credentials, Credentials::None) || self.options.root_certificates.is_some()
        {
            return;
        }
        if let Some(address) = self
            .servers
            .iter()
            .find(|address| !address.tls && !address.is_loopback())
        {
            tracing::warn!(
                "the password for `{address}` is sent unencrypted. Use `tls://` unless the network is private"
            );
        }
    }

    /// Connects once. When it succeeds, the library keeps the connection and connects again for ever (rule TN-11).
    /// Fails when a file cannot be read (rule TN-X5) or no server accepts the connection (rule TN-X6).
    pub(crate) async fn connect(&self) -> Result<Connection, Failure> {
        self.warn_if_plain_password();
        let events = Arc::new(Events {
            address: self.options.address(),
            secrets: Secrets(self.secrets.clone()),
            lost: watch::channel(0).0,
            connected: AtomicBool::new(false),
            warned: Mutex::new(None),
            retried: Mutex::new(None),
        });
        let delays = Arc::clone(&events);
        let reports = Arc::clone(&events);
        let mut options = ConnectOptions::new()
            // Rule TN-7: a request has no time limit of the library.
            .request_timeout(None)
            .subscription_capacity(SUBSCRIPTION_CAPACITY)
            .retain_servers_order()
            .reconnect_delay_callback(move |attempt| {
                if delays.connected.load(Ordering::Relaxed) {
                    retry_delay(attempt)
                } else {
                    Duration::ZERO
                }
            })
            .event_callback(move |event| {
                reports.report(&event);
                std::future::ready(())
            });
        if let Some(name) = &self.options.name {
            options = options.name(name);
        }
        options = match &self.credentials {
            Credentials::None => options,
            Credentials::Token(token) => options.token(token.clone()),
            Credentials::Password(user, password) => {
                options.user_and_password(user.clone(), password.clone())
            }
        };
        if let Some(path) = &self.options.credentials_file {
            let contents = read(path, "credentials").await?;
            options = options.credentials(&contents).map_err(|_| {
                Failure::new(
                    ErrorKind::InvalidData,
                    format!(
                        "cannot read the credentials file `{}`: it holds no user JWT and seed",
                        path.display()
                    ),
                )
            })?;
        }
        if let Some(path) = &self.options.root_certificates {
            // The library reads it at the handshake and would not say which file failed.
            read(path, "certificate").await?;
            options = options.add_root_certificates(path.clone());
        }
        let mut servers = Vec::with_capacity(self.servers.len());
        for address in &self.servers {
            if address.tls {
                options = options.require_tls(true);
            }
            let server: ServerAddr = address
                .to_string()
                .parse()
                .map_err(|_| Failure::new(ErrorKind::InvalidInput, INVALID_URL))?;
            servers.push(server);
        }
        match options.connect(servers).await {
            Ok(client) => Ok(Connection { client, events }),
            Err(error) => Err(describe(&error, &events.secrets)),
        }
    }
}

/// Returns the wait before attempt `attempt`, from 1: 100 ms, doubling up to 10 seconds (rule TN-11).
fn retry_delay(attempt: usize) -> Duration {
    let doublings = u32::try_from(attempt.saturating_sub(1)).unwrap_or(u32::MAX);
    FIRST_RETRY
        .saturating_mul(2_u32.saturating_pow(doublings))
        .min(LAST_RETRY)
}

/// Reads a text file. Fails with the text of rule TN-X5.
async fn read(path: &Path, what: &str) -> Result<String, Failure> {
    let file = path.to_owned();
    let read = tokio::task::spawn_blocking(move || std::fs::read_to_string(file))
        .await
        .map_err(io::Error::other)
        .and_then(|result| result);
    read.map_err(|error| {
        let reason = match error.kind() {
            ErrorKind::NotFound => "not found".to_owned(),
            kind => kind.to_string(),
        };
        Failure::new(
            error.kind(),
            format!("cannot read the {what} file `{}`: {reason}", path.display()),
        )
    })
}

/// Says why the first connection failed (rule TN-X6).
fn describe(error: &ConnectError, secrets: &Secrets) -> Failure {
    match error.kind() {
        ConnectErrorKind::AuthorizationViolation | ConnectErrorKind::Authentication => {
            return Failure::new(
                ErrorKind::PermissionDenied,
                "the server refused the credentials",
            );
        }
        ConnectErrorKind::TimedOut => {
            return Failure::new(ErrorKind::TimedOut, "the server did not answer in time");
        }
        _ => {}
    }
    let mut cause = error.source();
    while let Some(current) = cause {
        if let Some(rustls::Error::InvalidCertificate(_)) = current.downcast_ref() {
            return Failure::new(
                ErrorKind::InvalidData,
                "the certificate of the server is not trusted",
            );
        }
        cause = match current.downcast_ref::<io::Error>() {
            Some(io) if io.kind() == ErrorKind::ConnectionRefused => {
                return Failure::new(ErrorKind::ConnectionRefused, "connection refused");
            }
            // `source` of an `io::Error` skips the error it wraps.
            Some(io) => io.get_ref().map(|inner| inner as &(dyn Error + 'static)),
            None => current.source(),
        };
    }
    Failure::new(ErrorKind::Other, secrets.safe(&error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_log::Captured;

    /// Returns the address a URL names.
    fn address(url: &str) -> String {
        parse(url).unwrap().0.to_string()
    }

    /// TN-X4, SEC-2: URLs of every shape are read and shown without credentials.
    #[test]
    fn urls_are_read_and_shown_without_credentials() {
        assert_eq!(address("nats://nats"), "nats://nats:4222");
        assert_eq!(address("tls://u:s3cret@nats:7000/"), "tls://nats:7000");
        assert_eq!(address("NATS://[::1]:1"), "nats://[::1]:1");
        for url in [
            "",
            "nats:4222",
            "http://nats",
            "nats://",
            "nats://:4222",
            "nats://nats:port",
            "nats://nats:99999",
            "nats://[::1",
            "nats://[::1]x",
            "nats://nats/path",
            "nats://nats?x=1",
            "nats://u:%zz@nats",
            "nats://u:%ff@nats",
            "nats://na ts",
        ] {
            assert!(parse(url).is_err(), "{url}");
        }
        let options = NatsOptions::new("nats://user:s3cret@a")
            .server("nats://s3cret-token@b")
            .server("broken s3cret")
            .token("s3cret");
        let debug = format!("{options:?}");
        assert!(
            !debug.contains("s3cret") && !debug.contains("user"),
            "{debug}"
        );
        assert_eq!(options.address(), "nats://a:4222");
        assert_eq!(NatsOptions::new("s3cret").address(), "nats://(invalid URL)");
    }

    /// The credentials of the first URL that has any are used; a user alone is a token; others must agree.
    #[test]
    fn credentials_of_urls() {
        let settings = |options: NatsOptions| Settings::read(&options);
        let read = settings(NatsOptions::new("nats://me%40x:p%3Ass@h")).unwrap();
        assert!(matches!(
            read.credentials,
            Credentials::Password(user, password) if user == "me@x" && password == "p:ss"
        ));
        let read = settings(NatsOptions::new("nats://h").server("nats://tok@i")).unwrap();
        assert!(matches!(read.credentials, Credentials::Token(token) if token == "tok"));
        assert!(settings(NatsOptions::new("nats://a@h").server("nats://a@i")).is_ok());
        let failure = settings(NatsOptions::new("nats://a@h").server("nats://b@i"))
            .err()
            .unwrap();
        assert_eq!(failure.text, INVALID_URL);
    }

    /// SEC-1: only loopback hosts are private.
    #[test]
    fn loopback_hosts() {
        for (url, loopback) in [
            ("nats://localhost", true),
            ("nats://127.3.0.1", true),
            ("nats://[::1]", true),
            ("nats://128.0.0.1", false),
            ("nats://nats", false),
        ] {
            assert_eq!(parse(url).unwrap().0.is_loopback(), loopback, "{url}");
        }
    }

    /// TN-11: the waits start at 100 ms and double up to 10 seconds.
    #[test]
    fn tn11_retry_delays() {
        let delays: Vec<u128> = [1, 2, 3, 7, 8, 100, usize::MAX]
            .into_iter()
            .map(|attempt| retry_delay(attempt).as_millis())
            .collect();
        assert_eq!(delays, [100, 200, 400, 6400, 10_000, 10_000, 10_000]);
    }

    /// TN-11, SEC-2: a failed attempt is logged at most every 10 seconds, without secrets, and the return once.
    #[tokio::test(start_paused = true)]
    async fn tn11_failed_attempts_are_logged_every_ten_seconds() {
        let (captured, _guard) = Captured::install();
        let events = Events {
            address: "nats://nats:4222".to_owned(),
            secrets: Secrets(vec!["s3cret".to_owned()]),
            lost: watch::channel(0).0,
            connected: AtomicBool::new(false),
            warned: Mutex::new(None),
            retried: Mutex::new(None),
        };
        let failed = |reason: &str| {
            events.report(&Event::ClientError(async_nats::ClientError::Other(
                reason.to_owned(),
            )));
        };
        let lines = |level: tracing::Level| {
            captured
                .events()
                .into_iter()
                .filter(|(found, _)| *found == level)
                .map(|(_, text)| text)
                .collect::<Vec<_>>()
        };
        events.report(&Event::Connected);
        assert!(lines(tracing::Level::INFO).is_empty());
        events.report(&Event::Disconnected);
        failed("authorization violation");
        failed("authorization violation");
        tokio::time::advance(Duration::from_secs(9)).await;
        failed("authorization violation");
        assert_eq!(lines(tracing::Level::WARN).len(), 2);
        assert!(lines(tracing::Level::WARN)[1].contains("authorization violation"));
        tokio::time::advance(Duration::from_secs(1)).await;
        failed("bad s3cret");
        let warnings = lines(tracing::Level::WARN);
        assert_eq!(warnings.len(), 3, "{warnings:?}");
        assert!(warnings[2].contains("the text is hidden"), "{warnings:?}");
        assert!(!warnings[2].contains("s3cret"), "{warnings:?}");
        events.report(&Event::Connected);
        assert_eq!(lines(tracing::Level::INFO).len(), 1);
    }

    /// SEC-2 and SEC-3: a text with a secret is hidden; another is cut and escaped.
    #[test]
    fn unsafe_text_is_hidden() {
        let secrets = Secrets(vec!["s3cret".to_owned()]);
        assert!(
            secrets
                .safe("bad s3cret")
                .starts_with("(the text is hidden")
        );
        assert_eq!(secrets.safe("a\nb"), "a\\nb");
        assert_eq!(
            secrets.safe(&"x".repeat(2000)).chars().count(),
            SHOWN_ERROR_CHARS + 3
        );
    }
}
