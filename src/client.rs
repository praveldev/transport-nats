//! The client side of the NATS transport (`ClientNats`).

use std::{
    io,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_nats::{PublishErrorKind, RequestErrorKind};
use bytes::Bytes;
use pravel::{ClientError, ClientTransport, Pattern, RequestPacket, ResponsePacket, Value};
use tokio::{sync::watch, task::AbortHandle, time::timeout};

use crate::{
    NatsOptions,
    options::{Connection, Failure, Settings, shown},
    server::not_a_subject,
    subject,
};

/// How long `close` waits for what was published to be written (rules TN-13 and CL6).
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// How many characters of a pattern an error shows (rule SEC-3).
const SHOWN_PATTERN_CHARS: usize = 256;

/// A connection that calls share.
struct Link {
    connection: Connection,
    /// Becomes `true` when the client is closed.
    closed: watch::Sender<bool>,
}

/// The result of an attempt to connect, `None` while it runs.
type Attempt = Option<Result<Arc<Link>, Failure>>;

/// Where a client is.
enum State {
    /// No connection.
    Idle,
    /// An attempt runs in a task of its own.
    Connecting {
        number: u64,
        result: watch::Receiver<Attempt>,
        task: AbortHandle,
    },
    /// Connected once; the library keeps the connection from now on.
    Open(Arc<Link>),
}

/// The state of a client and the count of its attempts.
struct Shared {
    state: Mutex<State>,
    attempts: AtomicU64,
}

impl Shared {
    /// Locks the state. It is never held across an `await`.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Sends messages over NATS, compatible with NestJS's `Transport.NATS`.
///
/// Delivery is at most once. A request has no time limit of its own: use `ClientProxy::with_timeout`.
pub struct NatsClient {
    options: NatsOptions,
    next_id: AtomicU64,
    shared: Arc<Shared>,
}

impl NatsClient {
    /// Creates a client for these servers. Connects on first use.
    pub fn new(options: impl Into<NatsOptions>) -> Self {
        Self {
            options: options.into(),
            next_id: AtomicU64::new(0),
            shared: Arc::new(Shared {
                state: Mutex::new(State::Idle),
                attempts: AtomicU64::new(0),
            }),
        }
    }

    /// Returns the connection, starting an attempt when there is none. Callers share an attempt, failure included
    /// (rule CL1). Fails with `Connect` when it cannot be made, and with `Closed` when `close` ends it.
    async fn link(&self) -> Result<Arc<Link>, ClientError> {
        let mut result = {
            let mut state = self.shared.lock();
            match &*state {
                State::Open(link) => return Ok(Arc::clone(link)),
                State::Connecting { result, .. } => result.clone(),
                State::Idle => {
                    let settings = Settings::read(&self.options)
                        .map_err(|failure| ClientError::Connect(failure.into_io()))?;
                    let number = self.shared.attempts.fetch_add(1, Ordering::Relaxed);
                    let (sender, result) = watch::channel(None);
                    let shared = Arc::clone(&self.shared);
                    let task = tokio::spawn(attempt(shared, settings, number, sender));
                    *state = State::Connecting {
                        number,
                        result: result.clone(),
                        task: task.abort_handle(),
                    };
                    result
                }
            }
        };
        let done = result
            .wait_for(Option::is_some)
            .await
            .map_err(|_| ClientError::Closed)?;
        match done.as_ref() {
            Some(Ok(link)) => Ok(Arc::clone(link)),
            Some(Err(failure)) => Err(ClientError::Connect(failure.clone().into_io())),
            None => Err(ClientError::Closed),
        }
    }

    /// Returns the connection when it is up. Fails with `Connect` at once while it is away, so that nothing is
    /// buffered (rule TN-11).
    async fn ready(&self) -> Result<Arc<Link>, ClientError> {
        let link = self.link().await?;
        if link.connection.is_up() {
            return Ok(link);
        }
        Err(ClientError::Connect(io::Error::new(
            io::ErrorKind::NotConnected,
            format!(
                "the connection to {} is lost, connecting again",
                self.options.address()
            ),
        )))
    }
}

/// Connects and publishes the outcome, unless `close` has taken the state meanwhile.
async fn attempt(
    shared: Arc<Shared>,
    settings: Settings,
    number: u64,
    sender: watch::Sender<Attempt>,
) {
    let outcome = settings.connect().await.map(|connection| {
        Arc::new(Link {
            connection,
            closed: watch::channel(false).0,
        })
    });
    let mut state = shared.lock();
    if matches!(&*state, State::Connecting { number: current, .. } if *current == number) {
        *state = match &outcome {
            Ok(link) => State::Open(Arc::clone(link)),
            Err(_) => State::Idle,
        };
        sender.send_replace(Some(outcome));
    }
}

/// Returns the subject of a pattern. Fails with `Encode` when it is none (rules TN-2 and TN-X1), so that a text from
/// a user cannot end a command of the protocol.
fn subject_of(pattern: &Pattern) -> Result<String, ClientError> {
    let route = pattern.route();
    if subject::is_valid(route) {
        Ok(route.to_owned())
    } else {
        Err(ClientError::Encode(not_a_subject(route).into()))
    }
}

/// Writes a packet as the payload of a message.
fn encode(packet: &RequestPacket) -> Result<Bytes, ClientError> {
    packet
        .to_text()
        .map(Bytes::from)
        .map_err(|error| ClientError::Encode(error.into()))
}

/// Reads the answer to a request: the first message ends the call, whatever its `id` (rule TN-7).
fn decode(payload: &[u8]) -> Result<Value, ClientError> {
    if payload.is_empty() {
        return Err(ClientError::Decode("the response is empty".into()));
    }
    let text = std::str::from_utf8(payload).map_err(|error| ClientError::Decode(error.into()))?;
    ResponsePacket::from_text(text)
        .map_err(|error| ClientError::Decode(error.into()))?
        .into_result()
}

impl ClientTransport for NatsClient {
    /// Connects unless it is connected already. Fails when no server can be reached, or the connection is lost.
    async fn connect(&self) -> Result<(), ClientError> {
        self.ready().await.map(|_| ())
    }

    /// Publishes a request with a reply subject of its own and waits for the first message there. Fails with
    /// `Connect` when no service listens (rule TN-8), and with `Closed` when the connection is lost meanwhile.
    async fn send(&self, pattern: Pattern, data: Value) -> Result<Value, ClientError> {
        let subject = subject_of(&pattern)?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = encode(&RequestPacket::request(
            pattern.value().clone(),
            data,
            Value::String(id.to_string()),
        ))?;
        let link = self.ready().await?;
        let mut lost = link.connection.events.lost.subscribe();
        let mut closed = link.closed.subscribe();
        let response = tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => return Err(ClientError::Closed),
            _ = lost.changed() => return Err(ClientError::Closed),
            response = link.connection.client.request(subject, payload) => response,
        };
        match response {
            Ok(message) => decode(&message.payload),
            Err(error) => Err(match error.kind() {
                RequestErrorKind::NoResponders => ClientError::Connect(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no service listens on `{}`",
                        shown(pattern.route(), SHOWN_PATTERN_CHARS)
                    ),
                )),
                RequestErrorKind::TimedOut => ClientError::TimedOut,
                RequestErrorKind::MaxPayloadExceeded | RequestErrorKind::InvalidSubject => {
                    ClientError::Encode(error.into())
                }
                _ => ClientError::Closed,
            }),
        }
    }

    /// Publishes an event. Resolves when the library has taken it; nobody says whether a service listens.
    async fn emit(&self, pattern: Pattern, data: Value) -> Result<(), ClientError> {
        let subject = subject_of(&pattern)?;
        let route = Value::String(pattern.route().to_owned());
        let payload = encode(&RequestPacket::event(route, data))?;
        let link = self.ready().await?;
        link.connection
            .client
            .publish(subject, payload)
            .await
            .map_err(|error| match error.kind() {
                PublishErrorKind::Send => ClientError::Closed,
                _ => ClientError::Encode(error.into()),
            })
    }

    /// Fails pending requests with `Closed`, writes what was published, for 5 seconds at most, and disconnects
    /// (rule CL6). A connection that is lost at that moment is closed by the library once it is back.
    async fn close(&self) {
        let state = std::mem::replace(&mut *self.shared.lock(), State::Idle);
        match state {
            State::Idle => {}
            State::Connecting { task, .. } => task.abort(),
            State::Open(link) => {
                link.closed.send_replace(true);
                if link.connection.is_up()
                    && !matches!(
                        timeout(CLOSE_TIMEOUT, link.connection.client.flush()).await,
                        Ok(Ok(()))
                    )
                {
                    tracing::debug!("not everything was written before the connection closed");
                }
            }
        }
    }
}

impl Drop for NatsClient {
    /// Ends an attempt to connect, so that no task outlives the client.
    fn drop(&mut self) {
        if let State::Connecting { task, .. } = &*self.shared.lock() {
            task.abort();
        }
    }
}
