//! The server side of the NATS transport (`ServerNats`).
//!
//! # Which handler runs
//!
//! Every pattern with a handler is subscribed once, and the router is given the **subscribed** pattern, not the one in
//! the packet. Without a queue group each subscription receives its own copy of a message, so it runs the handlers of
//! its own pattern.
//!
//! With a queue group it is different: a NATS server gives a message to **one** subscription of a group, even when the
//! group has several subjects that match it, such as `orders.*` and `orders.get`. So the one copy runs every handler
//! whose pattern matches the subject.

use std::{io, pin::Pin, sync::Arc, task::Context, task::Poll, time::Duration};

use async_nats::{Client, Message, PublishErrorKind, Subscriber};
use bytes::Bytes;
use futures_util::{
    Stream, StreamExt,
    future::join_all,
    stream::{SelectAll, select_all},
};
use pravel::{
    BoxFuture, HandlerKind, MessageRouter, Pattern, RequestKind, RequestPacket, ResponsePacket,
    RunningServer, Transport, Value,
};
use serde_json::json;
use tokio::{sync::Semaphore, time::timeout};

use crate::{
    NatsContext, NatsOptions,
    options::{Connection, Failure, Settings, shown},
    subject,
};

/// How many messages run at a time unless told otherwise (`maxConcurrentMessages`).
const DEFAULT_MAX_CONCURRENT_MESSAGES: usize = 1000;

/// How long the server waits for its answers to be written before it closes.
const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// How many characters of a subject a log message shows (rule SEC-3).
const SHOWN_SUBJECT_CHARS: usize = 256;

/// What the caller gets when the answer cannot be sent (rule RX2).
const INTERNAL_ERROR: &str = "Internal server error";

/// Receives messages over NATS, compatible with NestJS's `Transport.NATS`.
///
/// Delivery is at most once: a message sent while no instance is connected is lost. JetStream is not used. For work
/// that must not be lost, use `pravel-queue`.
#[derive(Debug)]
pub struct NatsServer {
    options: NatsOptions,
    queue: Option<String>,
    broadcast: Vec<Pattern>,
    max_concurrent_messages: usize,
}

impl NatsServer {
    /// Uses these servers.
    pub fn new(options: impl Into<NatsOptions>) -> Self {
        Self {
            options: options.into(),
            queue: None,
            broadcast: Vec::new(),
            max_concurrent_messages: DEFAULT_MAX_CONCURRENT_MESSAGES,
        }
    }

    /// Shares messages between the instances with the same name: one of them gets each (`queue`). Without it, every
    /// instance gets every message.
    pub fn queue(mut self, group: impl Into<String>) -> Self {
        self.queue = Some(group.into());
        self
    }

    /// Leaves the queue group for one event pattern, so that every instance gets it (`extras.queue`).
    pub fn broadcast(mut self, pattern: impl Into<Pattern>) -> Self {
        self.broadcast.push(pattern.into());
        self
    }

    /// Sets how many messages run at a time (`maxConcurrentMessages`). The default is 1000; 0 counts as 1.
    pub fn max_concurrent_messages(mut self, count: usize) -> Self {
        self.max_concurrent_messages = count;
        self
    }
}

impl Transport for NatsServer {
    /// Names the first server, without credentials.
    fn address(&self) -> Option<String> {
        Some(self.options.address())
    }

    /// Checks the patterns (rules TN-2, TN-4, TN-5), connects, subscribes and returns the future that handles the
    /// messages. Fails when a pattern, a URL or a file cannot be used, or no server accepts the connection.
    async fn listen(
        self,
        router: MessageRouter,
        shutdown: BoxFuture<'static, ()>,
    ) -> io::Result<RunningServer> {
        let table =
            Table::new(&router, self.queue.is_some(), &self.broadcast).map_err(Failure::into_io)?;
        if let Some(group) = &self.queue
            && (group.is_empty() || group.chars().any(|c| c.is_whitespace() || c.is_control()))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the queue group is not valid: it is not empty and has no white space",
            ));
        }
        let settings = Settings::read(&self.options).map_err(Failure::into_io)?;
        let connection = settings.connect().await.map_err(Failure::into_io)?;
        let mut sources = Vec::new();
        for via in table.subscriptions() {
            let Some(route) = table.route(via) else {
                continue;
            };
            let name = route.name.clone();
            let subscriber = match (&self.queue, via) {
                (Some(group), Via::Shared(_)) => connection
                    .client
                    .queue_subscribe(name, group.clone())
                    .await
                    .map_err(io::Error::other)?,
                _ => connection
                    .client
                    .subscribe(name)
                    .await
                    .map_err(io::Error::other)?,
            };
            sources.push(Source { via, subscriber });
        }
        timeout(FLUSH_TIMEOUT, connection.client.flush())
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
            .map_err(io::Error::other)?;
        let address = self.options.address();
        match &self.queue {
            Some(group) => tracing::info!(
                "microservice listening on {address}, queue group {}",
                shown(group, SHOWN_SUBJECT_CHARS)
            ),
            None => tracing::info!("microservice listening on {address}"),
        }
        let dispatch = Arc::new(Dispatch {
            router,
            table,
            client: connection.client.clone(),
        });
        let permits = self
            .max_concurrent_messages
            .clamp(1, Semaphore::MAX_PERMITS.min(u32::MAX as usize));
        Ok(Box::pin(serve(
            connection,
            select_all(sources),
            dispatch,
            permits,
            shutdown,
        )))
    }
}

/// A pattern with handlers.
#[derive(Debug)]
struct Route {
    name: String,
    message: bool,
    event: bool,
    broadcast: bool,
}

/// Which subscription a message came through; the number is that of its route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    /// The only subscription of its pattern, without a queue group.
    Alone(usize),
    /// A subscription of the queue group.
    Shared(usize),
    /// An event subscription outside the queue group (`broadcast`).
    Broadcast(usize),
}

impl Via {
    /// Returns the number of the route.
    fn index(self) -> usize {
        match self {
            Self::Alone(index) | Self::Shared(index) | Self::Broadcast(index) => index,
        }
    }
}

/// The patterns of the application, and what a message runs.
#[derive(Debug)]
struct Table {
    routes: Vec<Route>,
    grouped: bool,
}

impl Table {
    /// Collects the patterns of the router. Fails when one is no subject (rule TN-2), two message patterns can match
    /// one subject (rule TN-5), or a pattern of `broadcast` has no event handler (rule TN-4).
    fn new(router: &MessageRouter, grouped: bool, broadcast: &[Pattern]) -> Result<Self, Failure> {
        let invalid = |text: String| Failure::new(io::ErrorKind::InvalidInput, text);
        let mut routes: Vec<Route> = Vec::new();
        for (pattern, kind) in router.patterns() {
            let name = pattern.route();
            if !subject::is_valid(name) {
                return Err(invalid(not_a_subject(name)));
            }
            let index = match routes.iter().position(|route| route.name == name) {
                Some(index) => index,
                None => {
                    routes.push(Route {
                        name: name.to_owned(),
                        message: false,
                        event: false,
                        broadcast: false,
                    });
                    routes.len().saturating_sub(1)
                }
            };
            if let Some(route) = routes.get_mut(index) {
                match kind {
                    HandlerKind::Event => route.event = true,
                    _ => route.message = true,
                }
            }
        }
        let mut messages = routes.iter().filter(|route| route.message);
        while let Some(first) = messages.next() {
            for second in messages.clone() {
                if let Some(both) = subject::overlap(&first.name, &second.name) {
                    return Err(invalid(format!(
                        "the patterns `{}` and `{}` both answer `{both}`. Make them different, or use one handler",
                        first.name, second.name
                    )));
                }
            }
        }
        for pattern in broadcast {
            match routes
                .iter_mut()
                .find(|route| route.event && route.name == pattern.route())
            {
                Some(route) => route.broadcast = grouped,
                None => {
                    return Err(invalid(format!(
                        "`broadcast(\"{}\")`: there is no event handler for this pattern",
                        shown(pattern.route(), SHOWN_SUBJECT_CHARS)
                    )));
                }
            }
        }
        Ok(Self { routes, grouped })
    }

    /// Lists the subscriptions to make.
    fn subscriptions(&self) -> Vec<Via> {
        let mut list = Vec::new();
        for (index, route) in self.routes.iter().enumerate() {
            if !self.grouped {
                list.push(Via::Alone(index));
                continue;
            }
            if route.message || !route.broadcast {
                list.push(Via::Shared(index));
            }
            if route.broadcast {
                list.push(Via::Broadcast(index));
            }
        }
        list
    }

    /// Returns the route of a subscription.
    fn route(&self, via: Via) -> Option<&Route> {
        self.routes.get(via.index())
    }

    /// Returns the numbers of the routes that match `subject` and pass `filter`.
    fn matching(&self, subject: &str, filter: impl Fn(&Route) -> bool) -> Vec<usize> {
        self.routes
            .iter()
            .enumerate()
            .filter(|(_, route)| filter(route) && subject::matches(&route.name, subject))
            .map(|(index, _)| index)
            .collect()
    }

    /// Returns the route that answers a request, or `None` when it is not answered from this subscription. A route
    /// with an exact subject and without a message handler makes the router answer that there is none; one with a
    /// wildcard stays silent, so that the service which does handle the subject is heard (rule TN-6).
    fn request(&self, via: Via, subject: &str) -> Option<usize> {
        let index = via.index();
        let chosen = match via {
            Via::Alone(_) => {
                let own = self.route(via).is_some_and(|route| route.message);
                let answered = !self.matching(subject, |route| route.message).is_empty();
                (own || !answered).then_some(index)
            }
            Via::Shared(_) => {
                // The group has one copy for all its subscriptions: an exact pattern answers whichever got it.
                let answer = self.matching(subject, |route| route.message);
                let exact = || self.routes.iter().position(|route| route.name == subject);
                Some(answer.first().copied().or_else(exact).unwrap_or(index))
            }
            Via::Broadcast(_) => {
                let shared = self.matching(subject, |route| route.message || !route.broadcast);
                shared.is_empty().then_some(index)
            }
        }?;
        let route = self.routes.get(chosen)?;
        if !route.message && subject::has_wildcard(&route.name) {
            tracing::debug!(
                "a request on `{}` is not answered: `{}` has a wildcard and no message handler",
                shown(subject, SHOWN_SUBJECT_CHARS),
                shown(&route.name, SHOWN_SUBJECT_CHARS)
            );
            return None;
        }
        Some(chosen)
    }

    /// Returns the routes whose event handlers run for an event. A route without one makes the router log that there
    /// is none.
    fn events(&self, via: Via, subject: &str) -> Vec<usize> {
        let index = via.index();
        match via {
            Via::Alone(_) => {
                let own = self.route(via).is_some_and(|route| route.event);
                if own || self.matching(subject, |route| route.event).is_empty() {
                    vec![index]
                } else {
                    Vec::new()
                }
            }
            Via::Shared(_) => {
                let shared = self.matching(subject, |route| route.event && !route.broadcast);
                if !shared.is_empty() {
                    shared
                } else if self.matching(subject, |route| route.event).is_empty() {
                    vec![index]
                } else {
                    Vec::new()
                }
            }
            Via::Broadcast(_) => vec![index],
        }
    }
}

/// Returns the text of rule TN-X1.
pub(crate) fn not_a_subject(pattern: &str) -> String {
    format!(
        "the pattern `{}` is no NATS subject: it has no white space and no empty part, and `>` comes last",
        shown(pattern, SHOWN_SUBJECT_CHARS)
    )
}

/// One subscription as a stream that says where each message came from.
struct Source {
    via: Via,
    subscriber: Subscriber,
}

impl Stream for Source {
    type Item = (Via, Message);

    /// Takes the next message of the subscription.
    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let via = self.via;
        self.subscriber
            .poll_next_unpin(context)
            .map(|message| message.map(|message| (via, message)))
    }
}

/// Stops the server from sending more, keeping what has arrived. A drain needs the connection; without it the
/// subscriptions are removed, which also keeps what has arrived.
async fn stop_receiving(sources: &mut SelectAll<Source>, up: bool) {
    for source in sources.iter_mut() {
        let stopped = if up {
            source.subscriber.drain().await
        } else {
            source.subscriber.unsubscribe().await
        };
        if let Err(error) = stopped {
            tracing::debug!("a subscription cannot be ended: {error}");
        }
    }
    if !up {
        // Removing a subscription here does not wake its stream. Adding the streams again polls each of them.
        let removed = std::mem::replace(sources, SelectAll::new());
        sources.extend(removed);
    }
}

/// Handles messages until `shutdown` resolves, then drains the subscriptions, waits for the handlers and writes their
/// answers (rule TN-13).
async fn serve(
    connection: Connection,
    mut sources: SelectAll<Source>,
    dispatch: Arc<Dispatch>,
    permits: usize,
    mut shutdown: BoxFuture<'static, ()>,
) -> io::Result<()> {
    let slots = Arc::new(Semaphore::new(permits));
    let mut lost = connection.events.lost.subscribe();
    let mut waiting: Option<(Via, Message)> = None;
    let mut stopping = false;
    let mut open = true;
    while open || waiting.is_some() {
        tokio::select! {
            biased;
            () = &mut shutdown, if !stopping => {
                stopping = true;
                lost.mark_unchanged();
                stop_receiving(&mut sources, connection.is_up()).await;
            }
            // A drain waits for the server, which is gone.
            Ok(()) = lost.changed(), if stopping && open => {
                stop_receiving(&mut sources, false).await;
            }
            Ok(slot) = Arc::clone(&slots).acquire_owned(), if waiting.is_some() => {
                if let Some((via, message)) = waiting.take() {
                    let dispatch = Arc::clone(&dispatch);
                    tokio::spawn(async move {
                        let _slot = slot;
                        dispatch.run(via, message).await;
                    });
                }
            }
            next = sources.next(), if open && waiting.is_none() => match next {
                Some(next) => waiting = Some(next),
                None => open = false,
            },
        }
    }
    if !stopping {
        // There was nothing to subscribe to.
        shutdown.await;
    }
    // Every running handler holds a permit, so having all of them means that none runs.
    let all = u32::try_from(permits).unwrap_or(u32::MAX);
    if slots.acquire_many(all).await.is_err() {
        tracing::error!("cannot wait for the running handlers");
    }
    let written = connection.is_up()
        && matches!(
            timeout(FLUSH_TIMEOUT, connection.client.flush()).await,
            Ok(Ok(()))
        );
    if !written {
        tracing::warn!("answers may be lost: they cannot be written before the connection closes");
    }
    Ok(())
}

/// What a message needs to be handled and answered.
struct Dispatch {
    router: MessageRouter,
    table: Table,
    client: Client,
}

impl Dispatch {
    /// Reads the packet of a message and runs its handlers (rules TN-3, TN-6).
    async fn run(&self, via: Via, message: Message) {
        let Message {
            subject,
            reply,
            payload,
            headers,
            status,
            ..
        } = message;
        if status.is_some() {
            return;
        }
        let subject = subject.as_str();
        let Some(packet) = read_packet(subject, &payload) else {
            return;
        };
        let context = NatsContext::new(subject, headers);
        match packet.kind() {
            RequestKind::Event => self.event(via, subject, packet.data, context).await,
            RequestKind::Request => {
                let Some(route) = self
                    .table
                    .request(via, subject)
                    .and_then(|index| self.table.routes.get(index))
                else {
                    return;
                };
                let pattern = Value::String(route.name.clone());
                let result = self.router.request(&pattern, packet.data, context).await;
                match reply {
                    Some(reply) => self.answer(reply, packet.id, result).await,
                    None => tracing::debug!(
                        "a request on `{}` has no reply subject, its answer is dropped",
                        shown(subject, SHOWN_SUBJECT_CHARS)
                    ),
                }
            }
            _ => tracing::warn!(
                "skipping a message on `{}` whose id is neither a number nor a short text",
                shown(subject, SHOWN_SUBJECT_CHARS)
            ),
        }
    }

    /// Runs the event handlers, those of different patterns side by side.
    async fn event(&self, via: Via, subject: &str, data: Value, context: NatsContext) {
        let patterns: Vec<Value> = self
            .table
            .events(via, subject)
            .into_iter()
            .filter_map(|index| self.table.routes.get(index))
            .map(|route| Value::String(route.name.clone()))
            .collect();
        join_all(
            patterns
                .iter()
                .map(|pattern| self.router.event(pattern, data.clone(), context.clone())),
        )
        .await;
    }

    /// Publishes the response on the reply subject. One above the `max_payload` of the server is replaced by the
    /// error of rule RX2 (rule TN-9).
    async fn answer(
        &self,
        reply: async_nats::Subject,
        id: Option<Value>,
        result: Result<Value, Value>,
    ) {
        let packet = match result {
            Ok(response) => ResponsePacket::success(id.clone(), response),
            Err(error) => ResponsePacket::failure(id.clone(), error),
        };
        let sent = match packet.to_text() {
            Ok(text) => match self.client.publish(reply.clone(), Bytes::from(text)).await {
                Err(error) if error.kind() == PublishErrorKind::MaxPayloadExceeded => {
                    Err(error.to_string())
                }
                Err(error) => {
                    tracing::warn!("an answer cannot be sent: {error}");
                    return;
                }
                Ok(()) => Ok(()),
            },
            Err(error) => Err(error.to_string()),
        };
        let Err(reason) = sent else {
            return;
        };
        tracing::error!("the answer cannot be sent, the caller gets an error instead: {reason}");
        let error = json!({ "status": "error", "message": INTERNAL_ERROR });
        match ResponsePacket::failure(id, error).to_text() {
            Ok(text) => {
                if let Err(error) = self.client.publish(reply, Bytes::from(text)).await {
                    tracing::warn!("an answer cannot be sent: {error}");
                }
            }
            Err(error) => tracing::warn!("an answer cannot be written: {error}"),
        }
    }
}

/// Reads the packet of a message (rule TN-3). Returns `None` for what is skipped: text that is not JSON, with a
/// warning, and an answer. JSON without `pattern` and `data` is an event whose data is the whole value.
fn read_packet(subject: &str, payload: &[u8]) -> Option<RequestPacket> {
    let Ok(value) = serde_json::from_slice::<Value>(payload) else {
        tracing::warn!(
            "skipping a message on `{}` that is not JSON",
            shown(subject, SHOWN_SUBJECT_CHARS)
        );
        return None;
    };
    let has = |key: &str| value.get(key).is_some();
    if has("id") && (has("response") || has("err") || has("isDisposed")) {
        return None;
    }
    if !has("pattern") && !has("data") {
        return Some(RequestPacket::event(Value::Null, value));
    }
    // Cannot fail: the value is an object, and every field of a packet takes any value.
    serde_json::from_value(value).ok()
}
