//! An in-process server of the NATS text protocol, with the rules of `nats-server` that the transport depends on:
//! wildcards, queue groups (one member of a group for each message, whatever subject it subscribed), the status 503
//! when nobody listens, and `max_payload`. A test can also play the other service, through probes.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

/// A message as the fake received or delivered it.
#[derive(Debug, Clone)]
pub(crate) struct Sent {
    /// Where it was published.
    pub(crate) subject: String,
    /// Where an answer goes.
    pub(crate) reply: Option<String>,
    /// The block of headers, `NATS/1.0` line included.
    pub(crate) headers: Option<Vec<u8>>,
    /// The payload.
    pub(crate) payload: Vec<u8>,
}

impl Sent {
    /// Reads the payload as JSON.
    pub(crate) fn json(&self) -> Value {
        serde_json::from_slice(&self.payload).unwrap()
    }
}

/// How the fake behaves.
#[derive(Default)]
pub(crate) struct Options {
    /// The limit announced to clients; 0 means 1 MiB.
    pub(crate) max_payload: usize,
    /// Fields `CONNECT` must have, with these values.
    pub(crate) auth: Option<Value>,
    /// Requires TLS with the certificate of `fixtures`.
    pub(crate) tls: bool,
}

/// Who receives the messages of a subscription.
enum Receiver {
    /// A client: its connection and the `sid` it chose.
    Client { connection: u64, sid: String },
    /// The test.
    Probe(mpsc::UnboundedSender<Sent>),
}

/// One subscription.
struct Subscription {
    subject: String,
    queue: Option<String>,
    receiver: Receiver,
}

/// One client that is connected.
struct Client {
    writer: mpsc::UnboundedSender<Vec<u8>>,
    tasks: Vec<JoinHandle<()>>,
    pongs: u64,
    no_responders: bool,
}

/// Everything the fake knows.
#[derive(Default)]
struct State {
    clients: HashMap<u64, Client>,
    subscriptions: Vec<Subscription>,
    published: Vec<Sent>,
    connects: Vec<Value>,
    next: u64,
    turn: usize,
    away: bool,
}

/// What the accept loop and the connections share.
struct Inner {
    state: Mutex<State>,
    changed: watch::Sender<u64>,
    max_payload: usize,
    auth: Option<Value>,
    tls: Option<TlsAcceptor>,
}

impl Inner {
    /// Locks the state.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes everyone who waits for a change.
    fn changed(&self) {
        self.changed.send_modify(|count| *count += 1);
    }

    /// Records a published message and delivers it: to every plain subscription that matches and to one of each
    /// queue group. When nobody gets a request, its client is told with the status 503.
    fn route(&self, sent: Sent, from: Option<u64>) {
        let mut state = self.lock();
        state.published.push(sent.clone());
        state.turn += 1;
        let turn = state.turn;
        let mut chosen = Vec::new();
        let mut groups: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (index, subscription) in state.subscriptions.iter().enumerate() {
            if covers(&subscription.subject, &sent.subject) {
                match &subscription.queue {
                    Some(queue) => groups.entry(queue).or_default().push(index),
                    None => chosen.push(index),
                }
            }
        }
        chosen.extend(groups.values().map(|members| members[turn % members.len()]));
        for index in &chosen {
            deliver(&state, &state.subscriptions[*index], &sent);
        }
        let told = from.filter(|id| {
            chosen.is_empty() && state.clients.get(id).is_some_and(|c| c.no_responders)
        });
        if let (Some(from), Some(reply)) = (told, &sent.reply) {
            let status = Sent {
                subject: reply.clone(),
                reply: None,
                headers: Some(b"NATS/1.0 503\r\n\r\n".to_vec()),
                payload: Vec::new(),
            };
            for subscription in &state.subscriptions {
                if matches!(&subscription.receiver, Receiver::Client { connection, .. } if *connection == from)
                    && covers(&subscription.subject, reply)
                {
                    deliver(&state, subscription, &status);
                }
            }
        }
        drop(state);
        self.changed();
    }

    /// Forgets a connection and its subscriptions.
    fn forget(&self, id: u64) {
        let mut state = self.lock();
        if let Some(client) = state.clients.remove(&id) {
            client.tasks.iter().for_each(JoinHandle::abort);
        }
        state.subscriptions.retain(|subscription| {
            !matches!(&subscription.receiver, Receiver::Client { connection, .. } if *connection == id)
        });
        drop(state);
        self.changed();
    }
}

/// Tells whether a subscription subject covers a published one. Written apart from the code under test.
fn covers(pattern: &str, subject: &str) -> bool {
    let pattern: Vec<&str> = pattern.split('.').collect();
    let subject: Vec<&str> = subject.split('.').collect();
    let rest = pattern.last() == Some(&">");
    let fixed = pattern.len() - usize::from(rest);
    let long_enough = if rest {
        subject.len() > fixed
    } else {
        subject.len() == fixed
    };
    long_enough
        && pattern[..fixed]
            .iter()
            .zip(&subject)
            .all(|(token, part)| *token == "*" || token == part)
}

/// Writes a message to one subscriber.
fn deliver(state: &State, subscription: &Subscription, sent: &Sent) {
    match &subscription.receiver {
        Receiver::Probe(probe) => {
            let _ = probe.send(sent.clone());
        }
        Receiver::Client { connection, sid } => {
            let Some(client) = state.clients.get(connection) else {
                return;
            };
            let reply = sent
                .reply
                .as_ref()
                .map_or(String::new(), |reply| format!(" {reply}"));
            let mut frame = match &sent.headers {
                Some(headers) => format!(
                    "HMSG {} {sid}{reply} {} {}\r\n",
                    sent.subject,
                    headers.len(),
                    headers.len() + sent.payload.len()
                )
                .into_bytes(),
                None => format!(
                    "MSG {} {sid}{reply} {}\r\n",
                    sent.subject,
                    sent.payload.len()
                )
                .into_bytes(),
            };
            frame.extend(sent.headers.iter().flatten());
            frame.extend(&sent.payload);
            frame.extend(b"\r\n");
            let _ = client.writer.send(frame);
        }
    }
}

/// A NATS server on a port of its own.
pub(crate) struct Fake {
    inner: Arc<Inner>,
    port: u16,
    accept: JoinHandle<()>,
}

impl Drop for Fake {
    /// Closes the server and every connection.
    fn drop(&mut self) {
        self.accept.abort();
        self.drop_connections();
    }
}

/// Returns the path of a file of `fixtures`.
pub(crate) fn fixture(name: &str) -> String {
    format!("{}/fixtures/{name}", env!("CARGO_MANIFEST_DIR"))
}

/// Builds the TLS side of the server.
// rustls deprecates `ring` for lack of post-quantum key exchange; it is the provider of the workspace, and this is
// the server of a test.
#[allow(deprecated)]
fn acceptor() -> TlsAcceptor {
    let certificates = CertificateDer::pem_file_iter(fixture("server.pem"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(fixture("server-key.pem")).unwrap();
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

impl Fake {
    /// Starts a server without credentials and TLS.
    pub(crate) async fn start() -> Self {
        Self::with(Options::default()).await
    }

    /// Starts a server.
    pub(crate) async fn with(options: Options) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let inner = Arc::new(Inner {
            state: Mutex::default(),
            changed: watch::channel(0).0,
            max_payload: match options.max_payload {
                0 => 1024 * 1024,
                bytes => bytes,
            },
            auth: options.auth,
            tls: options.tls.then(acceptor),
        });
        let shared = Arc::clone(&inner);
        let accept = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if !shared.lock().away {
                    tokio::spawn(greet(Arc::clone(&shared), stream));
                }
            }
        });
        Self {
            inner,
            port,
            accept,
        }
    }

    /// Returns the URL of the server.
    pub(crate) fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    /// Returns the URL of the server with user information before the host.
    pub(crate) fn url_as(&self, userinfo: &str) -> String {
        format!("nats://{userinfo}@127.0.0.1:{}", self.port)
    }

    /// Returns the port.
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    /// Waits until the state passes `ready`.
    async fn wait(&self, ready: impl Fn(&State) -> bool) {
        let mut changed = self.inner.changed.subscribe();
        loop {
            changed.mark_unchanged();
            if ready(&self.inner.lock()) {
                return;
            }
            changed.changed().await.unwrap();
        }
    }

    /// Waits until clients hold exactly `count` subscriptions.
    pub(crate) async fn subscribed(&self, count: usize) {
        self.wait(|state| client_subscriptions(state).count() == count)
            .await;
    }

    /// Waits until nobody is connected.
    pub(crate) async fn disconnected(&self) {
        self.wait(|state| state.clients.is_empty()).await;
    }

    /// Waits until `count` messages were published.
    pub(crate) async fn published_count(&self, count: usize) {
        self.wait(|state| state.published.len() >= count).await;
    }

    /// Returns everything that was published.
    pub(crate) fn published(&self) -> Vec<Sent> {
        self.inner.lock().published.clone()
    }

    /// Returns the subjects and queue groups of the clients, sorted.
    pub(crate) fn subscriptions(&self) -> Vec<(String, Option<String>)> {
        let mut list: Vec<_> = client_subscriptions(&self.inner.lock())
            .map(|s| (s.subject.clone(), s.queue.clone()))
            .collect();
        list.sort();
        list
    }

    /// Returns the `CONNECT` of every connection so far.
    pub(crate) fn connects(&self) -> Vec<Value> {
        self.inner.lock().connects.clone()
    }

    /// Pings every client and waits for the answers: what was written to them before has then been read.
    pub(crate) async fn sync(&self) {
        let expected: Vec<(u64, u64)> = {
            let state = self.inner.lock();
            state
                .clients
                .iter()
                .map(|(id, client)| {
                    let _ = client.writer.send(b"PING\r\n".to_vec());
                    (*id, client.pongs + 1)
                })
                .collect()
        };
        self.wait(|state| {
            expected.iter().all(|(id, pongs)| {
                state
                    .clients
                    .get(id)
                    .is_none_or(|client| client.pongs >= *pongs)
            })
        })
        .await;
    }

    /// Subscribes the test itself to a subject.
    pub(crate) fn probe(&self, subject: &str) -> mpsc::UnboundedReceiver<Sent> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.inner.lock().subscriptions.push(Subscription {
            subject: subject.to_owned(),
            queue: None,
            receiver: Receiver::Probe(sender),
        });
        receiver
    }

    /// Publishes a message as another service would.
    pub(crate) fn publish(&self, subject: &str, reply: Option<&str>, payload: &str) {
        self.send(Sent {
            subject: subject.to_owned(),
            reply: reply.map(str::to_owned),
            headers: None,
            payload: payload.as_bytes().to_vec(),
        });
    }

    /// Publishes a message with everything chosen by the test.
    pub(crate) fn send(&self, sent: Sent) {
        self.inner.route(sent, None);
    }

    /// Sends `-ERR` to every client.
    pub(crate) fn error(&self, text: &str) {
        for client in self.inner.lock().clients.values() {
            let _ = client
                .writer
                .send(format!("-ERR '{text}'\r\n").into_bytes());
        }
    }

    /// Cuts every connection.
    pub(crate) fn drop_connections(&self) {
        let ids: Vec<u64> = self.inner.lock().clients.keys().copied().collect();
        ids.into_iter().for_each(|id| self.inner.forget(id));
    }

    /// Cuts every connection and refuses new ones until `come_back`.
    pub(crate) fn go_away(&self) {
        self.inner.lock().away = true;
        self.drop_connections();
    }

    /// Accepts connections again.
    pub(crate) fn come_back(&self) {
        self.inner.lock().away = false;
    }
}

/// Lists the subscriptions that belong to clients.
fn client_subscriptions(state: &State) -> impl Iterator<Item = &Subscription> {
    state
        .subscriptions
        .iter()
        .filter(|s| matches!(s.receiver, Receiver::Client { .. }))
}

/// Sends `INFO`, upgrades to TLS when the server has it, and serves the connection.
async fn greet(inner: Arc<Inner>, mut stream: TcpStream) {
    let info = json!({
        "server_id": "fake", "server_name": "fake", "version": "2.10.0", "proto": 1,
        "host": "127.0.0.1", "port": 4222, "headers": true, "max_payload": inner.max_payload,
        "tls_required": inner.tls.is_some(), "auth_required": inner.auth.is_some(),
        "nonce": "PXoWU7zWAMt75FY", "client_id": 1,
    });
    if stream
        .write_all(format!("INFO {info}\r\n").as_bytes())
        .await
        .is_err()
    {
        return;
    }
    match inner.tls.clone() {
        Some(tls) => {
            if let Ok(stream) = tls.accept(stream).await {
                connection(inner, stream);
            }
        }
        None => connection(inner, stream),
    }
}

/// Starts the reader and the writer of one client.
fn connection(inner: Arc<Inner>, stream: impl AsyncRead + AsyncWrite + Send + 'static) {
    let (read, mut write) = tokio::io::split(stream);
    let (writer, mut queue) = mpsc::unbounded_channel::<Vec<u8>>();
    let mut state = inner.lock();
    state.next += 1;
    let id = state.next;
    let writing = tokio::spawn(async move {
        while let Some(frame) = queue.recv().await {
            if write.write_all(&frame).await.is_err() || write.flush().await.is_err() {
                break;
            }
        }
    });
    let shared = Arc::clone(&inner);
    let reading = tokio::spawn(async move {
        commands(&shared, id, BufReader::new(read)).await;
        shared.forget(id);
    });
    state.clients.insert(
        id,
        Client {
            writer,
            tasks: vec![writing, reading],
            pongs: 0,
            no_responders: false,
        },
    );
}

/// Reads and obeys the commands of one client until it closes.
async fn commands(inner: &Inner, id: u64, mut read: impl AsyncBufReadExt + Unpin) {
    let mut line = String::new();
    loop {
        line.clear();
        if read.read_line(&mut line).await.unwrap_or(0) == 0 {
            return;
        }
        let line = line.trim_end();
        let (command, rest) = line.split_once(' ').unwrap_or((line, ""));
        let args: Vec<&str> = rest.split_whitespace().collect();
        let reply_to = |text: &str| {
            if let Some(client) = inner.lock().clients.get(&id) {
                let _ = client.writer.send(text.as_bytes().to_vec());
            }
        };
        match command {
            "CONNECT" => {
                let connect: Value = serde_json::from_str(rest).unwrap();
                let allowed = inner.auth.as_ref().is_none_or(|auth| {
                    auth.as_object()
                        .unwrap()
                        .iter()
                        .all(|(key, value)| connect.get(key) == Some(value))
                });
                {
                    let mut state = inner.lock();
                    if let Some(client) = state.clients.get_mut(&id) {
                        client.no_responders = connect["no_responders"] == true;
                    }
                    state.connects.push(connect);
                }
                if !allowed {
                    reply_to("-ERR 'Authorization Violation'\r\n");
                    // Lets the writer send the line before the connection is cut.
                    tokio::task::yield_now().await;
                    return;
                }
            }
            "PING" => reply_to("PONG\r\n"),
            "PONG" => {
                if let Some(client) = inner.lock().clients.get_mut(&id) {
                    client.pongs += 1;
                }
            }
            "SUB" => {
                let (subject, queue, sid) = match args.as_slice() {
                    [subject, sid] => (subject, None, sid),
                    [subject, queue, sid] => (subject, Some((*queue).to_owned()), sid),
                    _ => return,
                };
                inner.lock().subscriptions.push(Subscription {
                    subject: (*subject).to_owned(),
                    queue,
                    receiver: Receiver::Client {
                        connection: id,
                        sid: (*sid).to_owned(),
                    },
                });
            }
            "UNSUB" => {
                let gone = args.first().copied().unwrap_or("");
                inner.lock().subscriptions.retain(|s| {
                    !matches!(&s.receiver, Receiver::Client { connection, sid }
                        if *connection == id && sid == gone)
                });
            }
            "PUB" | "HPUB" => {
                let with_headers = command == "HPUB";
                let sizes = if with_headers { 2 } else { 1 };
                let (names, numbers) = args.split_at(args.len() - sizes);
                let total: usize = numbers[sizes - 1].parse().unwrap();
                let mut body = vec![0; total + 2];
                if read.read_exact(&mut body).await.is_err() {
                    return;
                }
                body.truncate(total);
                let headers = with_headers.then(|| {
                    let length: usize = numbers[0].parse().unwrap();
                    body.drain(..length).collect()
                });
                let sent = Sent {
                    subject: names[0].to_owned(),
                    reply: names.get(1).map(|reply| (*reply).to_owned()),
                    headers,
                    payload: body,
                };
                inner.route(sent, Some(id));
            }
            other => panic!("the fake does not know `{other}`"),
        }
        inner.changed();
    }
}
