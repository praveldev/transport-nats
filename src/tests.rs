//! The server and the client against the fake of `fake.rs`, and, ignored, against a real server named by `NATS_URL`.
//! Each rule TN-n has a test named after it.

use std::{
    cell::{Cell, RefCell},
    sync::Arc,
    time::Duration,
};

use pravel::{
    AppError, ClientError, ClientProxy, ClientTransport, Controller, ControllerBuilder, Module,
    ModuleBuilder, Pattern, Result, RpcException, ShutdownHandle, Value, create_microservice,
    event_pattern, message_pattern, payload, rpc_context,
};
use serde_json::json;
use tokio::{sync::Semaphore, task::JoinHandle};

use crate::{
    NatsClient, NatsContext, NatsOptions, NatsServer,
    fake::{Fake, Options, Sent, fixture},
    test_log::Captured,
};

thread_local! {
    /// What the handlers of the current test did. Each test runs on one thread, and so do the tasks it spawns.
    static LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// Handlers that wait take a permit from it.
    static GATE: Arc<Semaphore> = Arc::new(Semaphore::new(0));
    /// How many gated handlers run, and the most that ran at once.
    static RUNNING: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// Appends an event to the log of the test.
fn record(event: impl Into<String>) {
    LOG.with_borrow_mut(|log| log.push(event.into()));
}

/// Returns the log, sorted, and clears it.
fn take_log() -> Vec<String> {
    let mut log = LOG.take();
    log.sort();
    log
}

/// Lets `count` waiting handlers go.
fn release(count: usize) {
    GATE.with(|gate| gate.add_permits(count));
}

/// Waits at the gate, counting who waits.
async fn gate() {
    let (now, most) = RUNNING.get();
    RUNNING.set((now + 1, most.max(now + 1)));
    let gate = GATE.with(Arc::clone);
    gate.acquire().await.unwrap().forget();
    let (now, most) = RUNNING.get();
    RUNNING.set((now - 1, most));
}

/// Waits until `done` holds. The limit only turns a hang into a failure.
async fn eventually(mut done: impl FnMut() -> bool) {
    for _ in 0..60_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("the condition never held");
}

/// The service of most tests.
struct Service;

impl Module for Service {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Service {
    type Injectables = ();

    /// Declares seven patterns.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(
                message_pattern("sum")
                    .params((payload().to::<Vec<i64>>(),))
                    .handler(Self::sum),
            )
            .route(message_pattern(json!({"cmd": "sum"})).handler(Self::object))
            .route(
                message_pattern("big")
                    .params((payload().to::<usize>(),))
                    .handler(Self::big),
            )
            .route(
                message_pattern("orders.get")
                    .params((payload(), rpc_context::<NatsContext>()))
                    .handler(Self::get),
            )
            .route(
                event_pattern("orders.*")
                    .params((rpc_context::<NatsContext>(),))
                    .handler(Self::any_order),
            )
            .route(event_pattern("orders.created").handler(Self::created))
            .route(
                event_pattern("gated")
                    .params((payload(),))
                    .handler(Self::gated),
            )
    }
}

impl Service {
    /// Adds numbers.
    async fn sum(self: Arc<Self>, numbers: Vec<i64>) -> Result<i64> {
        record("sum");
        Ok(numbers.iter().sum())
    }

    /// Answers for the object pattern.
    async fn object(self: Arc<Self>) -> Result<i64> {
        Ok(1)
    }

    /// Returns a text of the given size.
    async fn big(self: Arc<Self>, size: usize) -> Result<String> {
        Ok("x".repeat(size))
    }

    /// Returns what it was told, waiting at the gate when asked to.
    async fn get(self: Arc<Self>, data: Value, context: NatsContext) -> Result<Value> {
        record("get");
        match data.as_str() {
            Some("wait") => gate().await,
            Some("fail") => return Err(RpcException::new("no such order").into()),
            _ => {}
        }
        Ok(json!({
            "subject": context.get_subject(),
            "trace": context.get_header("X-Trace"),
            "bad": context.get_header("not a name:\n"),
        }))
    }

    /// Records the subject.
    async fn any_order(self: Arc<Self>, context: NatsContext) -> Result<()> {
        record(format!("any {}", context.get_subject()));
        Ok(())
    }

    /// Records the event.
    async fn created(self: Arc<Self>) -> Result<()> {
        record("created");
        Ok(())
    }

    /// Waits at the gate, then records.
    async fn gated(self: Arc<Self>, data: Value) -> Result<()> {
        gate().await;
        record(format!("done {data}"));
        Ok(())
    }
}

/// How many patterns `Service` has.
const PATTERNS: usize = 7;

/// A service with two message patterns that match one subject.
struct Overlapping;

/// A service with a pattern that is no subject.
struct Spaced;

macro_rules! module_of_two {
    ($name:ident, $first:literal, $second:literal) => {
        impl Module for $name {
            type Imports = ();

            /// Creates the module.
            async fn create((): ()) -> Result<Self> {
                Ok(Self)
            }

            /// Declares the controller.
            fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
                module.controller(self, ());
            }
        }

        impl Controller for $name {
            type Injectables = ();

            /// Declares the two patterns.
            fn routes((): ()) -> ControllerBuilder<Self> {
                ControllerBuilder::new("")
                    .route(message_pattern($first).handler(Self::nothing))
                    .route(message_pattern($second).handler(Self::nothing))
            }
        }

        impl $name {
            /// Does nothing.
            async fn nothing(self: Arc<Self>) -> Result<()> {
                Ok(())
            }
        }
    };
}

module_of_two!(Overlapping, "orders.*", "orders.get");
module_of_two!(Spaced, "get sum", "sum");

/// A service that runs in the background.
struct Running {
    handle: ShutdownHandle,
    task: JoinHandle<std::result::Result<(), AppError>>,
}

impl Running {
    /// Stops the service and waits for it.
    async fn stop(self) {
        self.handle.shutdown();
        self.task.await.unwrap().unwrap();
    }
}

/// Starts a service with a transport.
async fn launch<M: Module>(server: NatsServer) -> Running {
    let service = create_microservice::<M>(server).await.unwrap();
    Running {
        handle: service.shutdown_handle(),
        task: tokio::spawn(service.listen()),
    }
}

/// Starts `Service` on the fake and waits for its subscriptions.
async fn serve(fake: &Fake) -> Running {
    let running = launch::<Service>(NatsServer::new(fake.url())).await;
    fake.subscribed(PATTERNS).await;
    running
}

/// Returns why a service cannot start, with its causes.
async fn start_error<M: Module>(server: NatsServer) -> String {
    let service = create_microservice::<M>(server).await.unwrap();
    let error = service.listen().await.unwrap_err();
    assert!(matches!(error, AppError::Listen { .. }), "{error:?}");
    chain(&error)
}

/// Returns the text of an error and its causes.
fn chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(current) = cause {
        text = format!("{text}: {current}");
        cause = current.source();
    }
    text
}

/// Creates a client of the fake.
fn client(options: impl Into<NatsOptions>) -> ClientProxy<()> {
    ClientProxy::new(NatsClient::new(options))
}

/// Publishes a request to the service as NestJS does and returns the answer.
async fn ask(fake: &Fake, subject: &str, packet: Value) -> Value {
    let inbox = format!("_INBOX.nest.{subject}.{}", fake.published().len());
    let mut answers = fake.probe(&inbox);
    fake.publish(subject, Some(&inbox), &packet.to_string());
    answers.recv().await.unwrap().json()
}

/// Round trips through both sides: a text pattern, an object pattern, an error of the handler and an event.
#[tokio::test]
async fn client_and_server_work_together() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let proxy = client(fake.url());
    assert_eq!(proxy.send::<i64>("sum", [1, 2, 3]).await.unwrap(), 6);
    assert_eq!(
        proxy.send::<i64>(json!({"cmd": "sum"}), ()).await.unwrap(),
        1
    );
    match proxy.send::<Value>("orders.get", "fail").await {
        Err(ClientError::Remote(error)) => assert!(error.to_string().contains("no such order")),
        other => panic!("{other:?}"),
    }
    take_log();
    proxy.emit("orders.created", json!({})).await.unwrap();
    eventually(|| LOG.with_borrow(|log| log.len() == 2)).await;
    assert_eq!(take_log(), ["any orders.created", "created"]);
    proxy.close().await;
    running.stop().await;
    fake.disconnected().await;
}

/// TN-1: at most once. An event sent while no service listens is not delivered later.
#[tokio::test]
async fn tn1_nothing_is_kept_for_later() {
    let fake = Fake::start().await;
    let proxy = client(fake.url());
    proxy.emit("orders.created", json!({})).await.unwrap();
    fake.published_count(1).await;
    let running = serve(&fake).await;
    fake.sync().await;
    assert!(take_log().is_empty());
    running.stop().await;
}

/// TN-2: a pattern that is no subject stops the start, and a client refuses one before it sends anything.
#[tokio::test]
async fn tn2_patterns_are_checked() {
    let fake = Fake::start().await;
    let error = start_error::<Spaced>(NatsServer::new(fake.url())).await;
    assert!(
        error.contains("the pattern `get sum` is no NATS subject"),
        "{error}"
    );
    assert!(fake.connects().is_empty());
    let proxy = client(fake.url());
    for hostile in ["get sum", "a\r\nSUB > 9", "a..b", "a.>.b", ""] {
        let sent = proxy.send::<Value>(hostile, ()).await;
        assert!(matches!(sent, Err(ClientError::Encode(_))), "{hostile:?}");
        let emitted = proxy.emit(hostile, ()).await;
        match emitted {
            Err(ClientError::Encode(error)) => {
                assert!(!error.to_string().contains('\n'), "{error}");
                assert!(error.to_string().contains("`>` comes last"), "{error}");
            }
            other => panic!("{other:?}"),
        }
    }
    assert!(fake.published().is_empty() && fake.connects().is_empty());
}

/// TN-2: a wildcard a user puts into a subject is ordinary text to the server: it does not reach the handler of one
/// exact subject.
#[tokio::test]
async fn tn2_a_published_wildcard_does_not_fan_out() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let proxy = client(fake.url());
    for subject in ["orders.*", "orders.>"] {
        proxy.emit(subject, ()).await.unwrap();
    }
    eventually(|| LOG.with_borrow(|log| log.len() == 2)).await;
    fake.sync().await;
    assert_eq!(take_log(), ["any orders.*", "any orders.>"]);
    let sent = proxy.send::<Value>(">", ()).await;
    assert!(matches!(sent, Err(ClientError::Connect(_))), "{sent:?}");
    running.stop().await;
}

/// TN-3: packets written by hand as NestJS sends them, and the exact keys of the answers.
#[tokio::test]
async fn tn3_packets_of_nestjs() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let answer = ask(
        &fake,
        "sum",
        json!({"pattern": "sum", "data": [1, 2], "id": "x1"}),
    )
    .await;
    assert_eq!(
        answer,
        json!({"id": "x1", "response": 3, "isDisposed": true})
    );
    // The pattern of the packet does not choose the handler: the subscribed one does.
    let answer = ask(
        &fake,
        "sum",
        json!({"pattern": "big", "data": [4], "id": 7}),
    )
    .await;
    assert_eq!(answer, json!({"id": 7, "response": 4, "isDisposed": true}));
    take_log();
    // Plain JSON is an event whose data is the whole value; an answer is skipped.
    fake.publish("gated", None, r#"{"hello":1}"#);
    fake.publish("gated", None, "[2]");
    fake.publish("gated", None, r#"{"pattern":"gated","data":3,"id":null}"#);
    release(3);
    eventually(|| LOG.with_borrow(|log| log.len() == 3)).await;
    assert_eq!(
        take_log(),
        [r#"done 3"#, r#"done [2]"#, r#"done {"hello":1}"#]
    );
    for skipped in [
        r#"{"id":"1","response":1}"#,
        r#"{"id":"1","isDisposed":true}"#,
        r#"{"id":"1","err":"x"}"#,
        "not json s3cret-payload",
        r#"{"pattern":"sum","data":[1],"id":{}}"#,
    ] {
        fake.publish("sum", Some("_INBOX.nobody"), skipped);
    }
    fake.sync().await;
    let answer = ask(&fake, "sum", json!({"data": [], "id": "after"})).await;
    assert_eq!(answer["response"], 0);
    assert_eq!(take_log(), ["sum"]);
    let warnings: Vec<String> = captured
        .events()
        .into_iter()
        .filter(|(level, text)| *level == tracing::Level::WARN && text.contains("skipping"))
        .map(|(_, text)| text)
        .collect();
    assert_eq!(warnings.len(), 2, "{warnings:?}");
    assert!(!warnings.concat().contains("s3cret-payload"));
    running.stop().await;
}

/// TN-3: headers reach the context, also for the handler of a wildcard, and a text that is no header name is `None`.
#[tokio::test]
async fn tn3_the_context_has_the_subject_and_headers() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let mut answers = fake.probe("_INBOX.headers");
    fake.send(Sent {
        subject: "orders.get".to_owned(),
        reply: Some("_INBOX.headers".to_owned()),
        headers: Some(b"NATS/1.0\r\nX-Trace: abc\r\n\r\n".to_vec()),
        payload: br#"{"pattern":"orders.get","data":1,"id":"h"}"#.to_vec(),
    });
    assert_eq!(
        answers.recv().await.unwrap().json()["response"],
        json!({"subject": "orders.get", "trace": "abc", "bad": null})
    );
    running.stop().await;
}

/// TN-3: a sender that asks for its answer on a subject of the service does not start a loop.
#[tokio::test]
async fn tn3_an_answer_to_an_own_subject_is_not_answered_again() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    fake.publish("sum", Some("sum"), r#"{"data":[1],"id":"loop"}"#);
    fake.published_count(2).await;
    fake.sync().await;
    fake.sync().await;
    assert_eq!(fake.published().len(), 2);
    assert_eq!(take_log(), ["sum"]);
    running.stop().await;
}

/// TN-4: two instances of one group share the messages, each handler of a matching pattern running once, and a
/// pattern of `broadcast` runs in both.
#[tokio::test]
async fn tn4_queue_groups_and_broadcast() {
    let fake = Fake::start().await;
    let group = || NatsServer::new(fake.url()).queue("math");
    let first = launch::<Service>(group().broadcast("orders.created")).await;
    let second = launch::<Service>(group().broadcast("orders.created")).await;
    fake.subscribed(2 * PATTERNS).await;
    let grouped = fake
        .subscriptions()
        .into_iter()
        .filter(|(_, queue)| queue.as_deref() == Some("math"))
        .count();
    let outside: Vec<String> = fake
        .subscriptions()
        .into_iter()
        .filter(|(_, queue)| queue.is_none())
        .map(|(subject, _)| subject)
        .collect();
    assert_eq!(grouped, 2 * (PATTERNS - 1));
    assert_eq!(outside, ["orders.created", "orders.created"]);
    // `orders.*` once for the group, the broadcast handler once in each instance. Several turns of the group.
    for _ in 0..4 {
        fake.publish("orders.created", None, "{}");
        eventually(|| LOG.with_borrow(|log| log.len() == 3)).await;
        fake.sync().await;
        assert_eq!(take_log(), ["any orders.created", "created", "created"]);
    }
    // The server of NATS gives a request to one subscription of the group, here `orders.*` or `orders.get`; the
    // message handler answers either way.
    for turn in 0..6 {
        let id = format!("g{turn}");
        let answer = ask(&fake, "orders.get", json!({"data": 1, "id": id})).await;
        assert_eq!(answer["response"]["subject"], "orders.get", "{answer}");
        // And an event of that subject reaches `orders.*` alone.
        fake.publish("orders.get", None, "{}");
        eventually(|| LOG.with_borrow(|log| log.len() == 2)).await;
        fake.sync().await;
        assert_eq!(take_log(), ["any orders.get", "get"]);
    }
    first.stop().await;
    second.stop().await;
}

/// TN-4: without a group every instance gets every message; a `broadcast` then changes nothing.
#[tokio::test]
async fn tn4_without_a_group_every_instance_gets_every_message() {
    let fake = Fake::start().await;
    let first = launch::<Service>(NatsServer::new(fake.url()).broadcast("orders.created")).await;
    let second = serve_next(&fake).await;
    fake.publish("orders.created", None, "{}");
    eventually(|| LOG.with_borrow(|log| log.len() == 4)).await;
    fake.sync().await;
    assert_eq!(
        take_log(),
        [
            "any orders.created",
            "any orders.created",
            "created",
            "created"
        ]
    );
    first.stop().await;
    second.stop().await;
}

/// Starts a second instance of `Service` and waits for both sets of subscriptions.
async fn serve_next(fake: &Fake) -> Running {
    let running = launch::<Service>(NatsServer::new(fake.url())).await;
    fake.subscribed(2 * PATTERNS).await;
    running
}

/// TN-4: a `broadcast` of a pattern without an event handler stops the start, and so does a group with a space.
#[tokio::test]
async fn tn4_start_errors() {
    let fake = Fake::start().await;
    for pattern in ["orders.deleted", "sum"] {
        let server = NatsServer::new(fake.url()).queue("q").broadcast(pattern);
        let error = start_error::<Service>(server).await;
        let wanted =
            format!("`broadcast(\"{pattern}\")`: there is no event handler for this pattern");
        assert!(error.contains(&wanted), "{error}");
    }
    for group in ["", "a b", "a\r\nb"] {
        let error = start_error::<Service>(NatsServer::new(fake.url()).queue(group)).await;
        assert!(error.contains("the queue group is not valid"), "{error}");
    }
}

/// TN-5: two message patterns that match one subject stop the start.
#[tokio::test]
async fn tn5_overlapping_message_patterns() {
    let fake = Fake::start().await;
    let error = start_error::<Overlapping>(NatsServer::new(fake.url())).await;
    for part in [
        "`orders.*`",
        "`orders.get`",
        "both answer `orders.get`. Make them different, or use one handler",
    ] {
        assert!(error.contains(part), "{error}");
    }
    assert!(fake.connects().is_empty());
}

/// TN-6: a request without a reply subject runs and its answer is dropped.
#[tokio::test]
async fn tn6_a_request_without_reply_subject() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    fake.publish("sum", None, r#"{"data":[1],"id":"n"}"#);
    eventually(|| {
        captured.events().iter().any(|(level, text)| {
            *level == tracing::Level::DEBUG && text.contains("no reply subject")
        })
    })
    .await;
    assert_eq!(take_log(), ["sum"]);
    assert_eq!(fake.published().len(), 1);
    running.stop().await;
}

/// TN-6: a request that only the pattern of an event matches gets the error of MP7 when the pattern is an exact
/// subject, unless a message pattern matches too.
#[tokio::test]
async fn tn6_a_request_to_an_event_pattern() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let answer = ask(&fake, "orders.created", json!({"data": 1, "id": "m"})).await;
    assert_eq!(answer, no_handler("m"));
    let before = fake.published().len();
    let answer = ask(&fake, "orders.get", json!({"data": 1, "id": "o"})).await;
    assert!(answer["response"].is_object(), "{answer}");
    fake.sync().await;
    // One request and one answer: the subscription of `orders.*` said nothing.
    assert_eq!(fake.published().len(), before + 2);
    assert_eq!(take_log(), ["get"]);
    running.stop().await;
}

/// Returns the answer of a server that has no message handler for the request `id`.
fn no_handler(id: &str) -> Value {
    json!({
        "id": id,
        "err": "There is no matching message handler defined in the remote service.",
        "isDisposed": true
    })
}

/// TN-6: an event pattern with a wildcard never answers a request, so that the service which handles the subject is
/// the one that the caller hears.
#[tokio::test]
async fn tn6_a_wildcard_without_a_message_handler_never_answers() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let before = fake.published().len();
    fake.publish(
        "orders.deleted",
        Some("_INBOX.other"),
        r#"{"data":1,"id":"w"}"#,
    );
    // Handlers start in the order of arrival: when this answer is here, the request above has been looked at.
    ask(&fake, "sum", json!({"data": [1], "id": "s"})).await;
    fake.sync().await;
    // The two requests and the answer to the second.
    let published = fake.published();
    assert_eq!(published.len(), before + 3, "{published:?}");
    assert!(
        captured.events().iter().any(|(level, text)| {
            *level == tracing::Level::DEBUG && text.contains("is not answered")
        }),
        "{:?}",
        captured.events()
    );
    running.stop().await;
}

/// TN-4, TN-6: with a queue group the one copy of a request reaches any matching subscription. An exact event pattern
/// answers whichever it was, and a wildcard alone never does.
#[tokio::test]
async fn tn6_a_queue_group_and_event_patterns() {
    let fake = Fake::start().await;
    let server = NatsServer::new(fake.url()).queue("math");
    let running = launch::<Service>(server).await;
    fake.subscribed(PATTERNS).await;
    // Several turns of the group: `orders.*` and `orders.created` take them.
    for turn in 0..6 {
        let id = format!("e{turn}");
        let answer = ask(&fake, "orders.created", json!({"data": 1, "id": id})).await;
        assert_eq!(answer, no_handler(&id));
    }
    let before = fake.published().len();
    for _ in 0..3 {
        fake.publish(
            "orders.deleted",
            Some("_INBOX.other"),
            r#"{"data":1,"id":"w"}"#,
        );
    }
    ask(&fake, "sum", json!({"data": [1], "id": "s"})).await;
    fake.sync().await;
    assert_eq!(fake.published().len(), before + 5);
    running.stop().await;
}

/// TN-7: every call has a reply subject of its own under one inbox; the first message ends it, whatever its `id`, and
/// what it means follows the packet.
#[tokio::test]
async fn tn7_requests_of_the_client() {
    let fake = Fake::start().await;
    let mut requests = fake.probe("math.*");
    let proxy = Arc::new(client(fake.url()));
    let mut inboxes = Vec::new();
    for (answer, wanted) in [
        (r#"{"response":1,"id":"other"}"#, "Ok(Number(1))"),
        (r#"{"isDisposed":true}"#, "Ok(Null)"),
        (
            r#"{"err":{"status":"error"},"isDisposed":true,"id":"0"}"#,
            "Err(Remote",
        ),
        ("", "Err(Decode"),
        ("nonsense", "Err(Decode"),
    ] {
        let calling = Arc::clone(&proxy);
        let call = tokio::spawn(async move { calling.send::<Value>("math.sum", [1]).await });
        let request = requests.recv().await.unwrap();
        let packet = request.json();
        assert_eq!(packet["pattern"], "math.sum");
        assert_eq!(packet["data"], json!([1]));
        assert!(packet["id"].is_string(), "{packet}");
        let inbox = request.reply.unwrap();
        fake.publish(&inbox, None, answer);
        let result = format!("{:?}", call.await.unwrap());
        assert!(result.starts_with(wanted), "{answer}: {result}");
        inboxes.push(inbox);
    }
    let prefix = |inbox: &str| inbox.rsplit_once('.').unwrap().0.to_owned();
    assert!(inboxes.iter().all(|i| prefix(i) == prefix(&inboxes[0])));
    inboxes.sort();
    inboxes.dedup();
    assert_eq!(inboxes.len(), 5);
    proxy.emit(json!({"b": 2, "a": 1}), 5).await.unwrap();
    fake.published_count(11).await;
    let event = fake.published().pop().unwrap();
    assert_eq!(event.subject, r#"{"a":1,"b":2}"#);
    assert_eq!(
        event.json(),
        json!({"pattern": r#"{"a":1,"b":2}"#, "data": 5})
    );
    assert_eq!(event.reply, None);
}

/// TN-7: the client has no time limit of its own, however long the answer takes; `with_timeout` sets one.
#[tokio::test]
async fn tn7_no_time_limit() {
    let fake = Fake::start().await;
    let mut requests = fake.probe("slow");
    let proxy = client(fake.url());
    let call = tokio::spawn(async move { proxy.send::<Value>("slow", ()).await });
    let request = requests.recv().await.unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3600)).await;
    tokio::time::resume();
    assert!(!call.is_finished());
    fake.publish(&request.reply.unwrap(), None, r#"{"response":true}"#);
    assert_eq!(call.await.unwrap().unwrap(), json!(true));
    let limited = client(fake.url()).with_timeout(Duration::from_millis(50));
    let late = limited.send::<Value>("slow", ()).await;
    assert!(matches!(late, Err(ClientError::TimedOut)), "{late:?}");
}

/// TN-8: a request nobody listens to fails at once; an event cannot know.
#[tokio::test]
async fn tn8_no_responders() {
    let fake = Fake::start().await;
    let proxy = client(fake.url());
    match proxy.send::<Value>("math.sum", ()).await {
        Err(ClientError::Connect(error)) => {
            assert_eq!(error.to_string(), "no service listens on `math.sum`");
        }
        other => panic!("{other:?}"),
    }
    proxy.emit("math.sum", ()).await.unwrap();
}

/// TN-9: what is above the `max_payload` of the server is `Encode` for a client and the error of RX2 for an answer.
#[tokio::test]
async fn tn9_max_payload() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::with(Options {
        max_payload: 200,
        ..Options::default()
    })
    .await;
    let running = serve(&fake).await;
    let proxy = client(fake.url());
    let large = "x".repeat(300);
    let sent = proxy.send::<Value>("sum", &large).await;
    assert!(matches!(sent, Err(ClientError::Encode(_))), "{sent:?}");
    let emitted = proxy.emit("orders.created", &large).await;
    assert!(
        matches!(emitted, Err(ClientError::Encode(_))),
        "{emitted:?}"
    );
    assert!(fake.published().is_empty());
    match proxy.send::<String>("big", 500).await {
        Err(ClientError::Remote(error)) => {
            assert!(
                error.to_string().contains("Internal server error"),
                "{error}"
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(proxy.send::<String>("big", 3).await.unwrap(), "xxx");
    assert!(
        captured
            .events()
            .iter()
            .any(|(level, text)| *level == tracing::Level::ERROR
                && text.contains("the answer cannot be sent"))
    );
    running.stop().await;
}

/// TN-10: no more handlers run at once than allowed, and 0 counts as 1.
#[tokio::test]
async fn tn10_concurrency_is_limited() {
    for (limit, most) in [(2, 2), (0, 1)] {
        RUNNING.set((0, 0));
        let fake = Fake::start().await;
        let server = NatsServer::new(fake.url()).max_concurrent_messages(limit);
        let running = launch::<Service>(server).await;
        fake.subscribed(PATTERNS).await;
        for number in 0..5 {
            fake.publish("gated", None, &number.to_string());
        }
        fake.sync().await;
        eventually(|| RUNNING.get().0 == most).await;
        release(5);
        eventually(|| LOG.with_borrow(|log| log.len() == 5)).await;
        assert_eq!(RUNNING.get(), (0, most));
        take_log();
        running.stop().await;
    }
}

/// TN-10: a subscription holds 1,024 messages; what comes above is dropped with one warning.
#[tokio::test]
async fn tn10_what_does_not_fit_is_dropped() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let server = NatsServer::new(fake.url()).max_concurrent_messages(1);
    let running = launch::<Service>(server).await;
    fake.subscribed(PATTERNS).await;
    for number in 0..1200 {
        fake.publish("gated", None, &number.to_string());
    }
    fake.sync().await;
    let warnings = || {
        captured
            .events()
            .into_iter()
            .filter(|(_, text)| text.contains("are dropped"))
            .count()
    };
    eventually(|| warnings() == 1).await;
    release(1200);
    running.stop().await;
    let handled = take_log().len();
    assert!((1024..1200).contains(&handled), "{handled}");
    assert_eq!(warnings(), 1);
}

/// TN-11: a lost connection fails pending calls with `Closed`; while it is away calls fail with `Connect` and nothing
/// is buffered; then both sides connect again and subscribe again.
#[tokio::test]
async fn tn11_a_lost_connection() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    let proxy = Arc::new(client(fake.url()));
    let mut pending = Vec::new();
    for _ in 0..20 {
        let calling = Arc::clone(&proxy);
        pending.push(tokio::spawn(async move {
            calling.send::<Value>("orders.get", "wait").await
        }));
    }
    eventually(|| RUNNING.get().0 == 20).await;
    fake.go_away();
    for call in pending {
        let result = call.await.unwrap();
        assert!(matches!(result, Err(ClientError::Closed)), "{result:?}");
    }
    // Both connections know that they are down.
    eventually(|| {
        captured
            .events()
            .iter()
            .filter(|(_, text)| text.contains("is lost, connecting again"))
            .count()
            == 2
    })
    .await;
    for result in [
        proxy.connect().await,
        proxy.emit("orders.created", ()).await,
        proxy.send::<Value>("sum", [1]).await.map(|_| ()),
    ] {
        match result {
            Err(ClientError::Connect(error)) => {
                assert!(error.to_string().contains("is lost"), "{error}");
            }
            other => panic!("{other:?}"),
        }
    }
    release(20);
    take_log();
    fake.come_back();
    // The patterns of the service, and the inbox of the client.
    fake.subscribed(PATTERNS + 1).await;
    for _ in 0..60_000 {
        if proxy.connect().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(proxy.send::<i64>("sum", [2, 2]).await.unwrap(), 4);
    assert!(
        fake.published()
            .iter()
            .all(|sent| sent.subject != "orders.created")
    );
    running.stop().await;
}

/// TN-11: while the connection is away, why the attempts fail is logged once in a while, and so is its return.
#[tokio::test]
async fn tn11_failed_attempts_and_the_return_are_logged() {
    let (captured, _guard) = Captured::install();
    let count = |level: tracing::Level, part: &str| {
        captured
            .events()
            .iter()
            .filter(|(found, text)| *found == level && text.contains(part))
            .count()
    };
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    assert_eq!(count(tracing::Level::INFO, "is back"), 0);
    fake.go_away();
    eventually(|| count(tracing::Level::WARN, "cannot connect to") > 0).await;
    // Several more attempts, after 100, 200 and 400 ms.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(count(tracing::Level::WARN, "cannot connect to"), 1);
    fake.come_back();
    fake.subscribed(PATTERNS).await;
    eventually(|| count(tracing::Level::INFO, "is back") == 1).await;
    running.stop().await;
}

/// TN-12: only a failed first connection ends the start.
#[tokio::test]
async fn tn12_a_failed_first_connection() {
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let url = format!("nats://127.0.0.1:{closed}");
    let error = start_error::<Service>(NatsServer::new(url.as_str())).await;
    assert!(
        error.contains(&url) && error.contains("connection refused"),
        "{error}"
    );
    match client(url).connect().await {
        Err(ClientError::Connect(error)) => assert_eq!(error.to_string(), "connection refused"),
        other => panic!("{other:?}"),
    }
}

/// TN-12: an error of the server during operation is logged at error, and the service goes on.
#[tokio::test]
async fn tn12_errors_of_the_server_are_logged() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    fake.error("Permissions Violation for Subscription to \"sum\"");
    eventually(|| {
        captured.events().iter().any(|(level, text)| {
            *level == tracing::Level::ERROR
                && text.contains("reports")
                && text.contains("Permissions Violation")
        })
    })
    .await;
    let answer = ask(&fake, "sum", json!({"data": [5], "id": "p"})).await;
    assert_eq!(answer["response"], 5);
    running.stop().await;
}

/// TN-13: ten messages that have arrived when the stop comes are all handled and answered, though one runs at a time,
/// and nothing more is taken.
#[tokio::test]
async fn tn13_what_has_arrived_is_handled() {
    let fake = Fake::start().await;
    let server = NatsServer::new(fake.url()).max_concurrent_messages(1);
    let running = launch::<Service>(server).await;
    fake.subscribed(PATTERNS).await;
    let mut answers = fake.probe("_INBOX.drain.*");
    for number in 0..10 {
        let inbox = format!("_INBOX.drain.{number}");
        fake.publish("orders.get", Some(&inbox), r#"{"data":"wait","id":"d"}"#);
        fake.publish("gated", None, &number.to_string());
    }
    fake.sync().await;
    running.handle.shutdown();
    fake.subscribed(0).await;
    assert!(!running.task.is_finished());
    release(30);
    running.task.await.unwrap().unwrap();
    for _ in 0..10 {
        assert!(answers.recv().await.unwrap().json()["response"].is_object());
    }
    let log = take_log();
    assert_eq!(
        log.iter().filter(|line| line.starts_with("done")).count(),
        10
    );
    assert_eq!(log.iter().filter(|line| *line == "get").count(), 10);
    fake.disconnected().await;
}

/// TN-13: a stop while the server of NATS is away still waits for the handlers, and ends.
#[tokio::test]
async fn tn13_stop_while_disconnected() {
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    fake.publish("gated", None, "1");
    eventually(|| RUNNING.get().0 == 1).await;
    fake.go_away();
    let started = tokio::time::Instant::now();
    running.handle.shutdown();
    release(1);
    running.task.await.unwrap().unwrap();
    assert_eq!(take_log(), ["done 1"]);
    // It ended by itself, not at the shutdown timeout of the application (10 seconds).
    assert!(started.elapsed() < Duration::from_secs(9));
}

/// TN-13: the same when the loss of the connection is known before the stop comes.
#[tokio::test]
async fn tn13_stop_after_the_connection_is_known_to_be_lost() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let running = serve(&fake).await;
    fake.go_away();
    eventually(|| {
        captured
            .events()
            .iter()
            .any(|(_, text)| text.contains("is lost, connecting again"))
    })
    .await;
    let started = tokio::time::Instant::now();
    running.stop().await;
    assert!(started.elapsed() < Duration::from_secs(9));
}

/// TN-13, CL6: `close` fails pending calls with `Closed` and disconnects; a later call connects again.
#[tokio::test]
async fn tn13_close_of_a_client() {
    let fake = Fake::start().await;
    let mut requests = fake.probe("slow");
    let transport = Arc::new(NatsClient::new(fake.url()));
    transport.close().await;
    let calling = Arc::clone(&transport);
    let call = tokio::spawn(async move { calling.send(Pattern::from("slow"), Value::Null).await });
    requests.recv().await.unwrap();
    transport.close().await;
    let result = call.await.unwrap();
    assert!(matches!(result, Err(ClientError::Closed)), "{result:?}");
    fake.disconnected().await;
    transport
        .emit(Pattern::from("slow"), Value::Null)
        .await
        .unwrap();
    requests.recv().await.unwrap();
    assert_eq!(fake.connects().len(), 2);
}

/// CL1: calls made while a connection is opening share it.
#[tokio::test]
async fn calls_share_one_attempt() {
    let fake = Fake::start().await;
    let proxy = client(fake.url());
    let (first, second, third) =
        tokio::join!(proxy.connect(), proxy.connect(), proxy.emit("e", ()));
    first.unwrap();
    second.unwrap();
    third.unwrap();
    assert_eq!(fake.connects().len(), 1);
}

/// TN-14: the certificate of the server is checked, for `tls://` and for a server that requires TLS.
#[tokio::test]
async fn tn14_tls() {
    let fake = Fake::with(Options {
        tls: true,
        ..Options::default()
    })
    .await;
    let secure = format!("tls://127.0.0.1:{}", fake.port());
    for url in [secure.clone(), fake.url()] {
        let trusted = NatsOptions::new(url).root_certificates(fixture("ca.pem"));
        client(trusted).connect().await.unwrap();
    }
    for url in [secure, fake.url()] {
        match client(url).connect().await {
            Err(ClientError::Connect(error)) => {
                assert_eq!(
                    error.to_string(),
                    "the certificate of the server is not trusted"
                );
            }
            other => panic!("{other:?}"),
        }
    }
    let plain = Fake::start().await;
    let required = format!("tls://127.0.0.1:{}", plain.port());
    let refused = client(required).connect().await;
    assert!(
        matches!(refused, Err(ClientError::Connect(_))),
        "{refused:?}"
    );
    assert!(plain.connects().is_empty());
}

/// TN-14: a token, a user with password and a name reach the server; the library never gets them in a URL.
#[tokio::test]
async fn tn14_credentials_are_sent() {
    let fake = Fake::start().await;
    for options in [
        NatsOptions::new(fake.url_as("user:p%40ss")).name("math-1"),
        NatsOptions::new(fake.url_as("tok-from-url")),
        NatsOptions::new(fake.url()).token("tok-given"),
    ] {
        client(options).connect().await.unwrap();
    }
    let sent = fake.connects();
    assert_eq!(sent[0]["user"], "user");
    assert_eq!(sent[0]["pass"], "p@ss");
    assert_eq!(sent[0]["name"], "math-1");
    assert_eq!(sent[1]["auth_token"], "tok-from-url");
    assert_eq!(sent[2]["auth_token"], "tok-given");
}

/// TN-14, TN-X5: a `.creds` file signs in, and one that is missing or holds nothing is named in the error.
#[tokio::test]
async fn tn14_credentials_file() {
    let fake = Fake::start().await;
    let file = |name: &str, contents: &str| {
        let path = std::env::temp_dir().join(format!("pravel-{}-{name}", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        path
    };
    // The example seed of the NATS documentation: it protects nothing.
    let creds = file(
        "good.creds",
        "-----BEGIN NATS USER JWT-----\neyJ0.eyJq.c2ln\n------END NATS USER JWT------\n\n\
         -----BEGIN USER NKEY SEED-----\nSUACSSL3UAHUDXKFSNVUZRF5UHPMWZ6BFDTJ7M6USDXIEDNPPQYYYCU3VY\n\
         ------END USER NKEY SEED------\n",
    );
    client(NatsOptions::new(fake.url()).credentials_file(&creds))
        .connect()
        .await
        .unwrap();
    let sent = fake.connects().pop().unwrap();
    assert_eq!(sent["jwt"], "eyJ0.eyJq.c2ln");
    assert!(sent["sig"].is_string());
    let bad = file("bad.creds", "nothing");
    let missing = std::path::PathBuf::from("/nonexistent/nats.creds");
    for (options, wanted) in [
        (
            NatsOptions::new(fake.url()).credentials_file(&missing),
            "cannot read the credentials file `/nonexistent/nats.creds`: not found",
        ),
        (
            NatsOptions::new(fake.url()).credentials_file(&bad),
            "it holds no user JWT and seed",
        ),
        (
            NatsOptions::new(fake.url()).root_certificates(&missing),
            "cannot read the certificate file `/nonexistent/nats.creds`: not found",
        ),
    ] {
        let error = start_error::<Service>(NatsServer::new(options)).await;
        assert!(error.contains(wanted), "{error}");
    }
    std::fs::remove_file(creds).unwrap();
    std::fs::remove_file(bad).unwrap();
}

/// SEC-2: a password in a URL is in no error, log line or `Debug`: after a success, a refusal of the credentials, a
/// refused connection and a URL that cannot be read.
#[tokio::test]
async fn sec2_no_credentials_in_errors_or_logs() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::with(Options {
        auth: Some(json!({"pass": "s3cret"})),
        ..Options::default()
    })
    .await;
    let good = NatsServer::new(fake.url_as("admin-user:s3cret"));
    let mut shown = format!("{good:?}");
    let running = launch::<Service>(good).await;
    fake.subscribed(PATTERNS).await;
    fake.error("Some error that repeats s3cret");
    eventually(|| {
        captured
            .events()
            .iter()
            .any(|(_, text)| text.contains("the text is hidden"))
    })
    .await;
    running.stop().await;
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    for (url, wanted) in [
        (
            fake.url_as("admin-user:wr0ng-s3cret"),
            "the server refused the credentials",
        ),
        (
            format!("nats://admin-user:s3cret@127.0.0.1:{closed}"),
            "connection refused",
        ),
        (
            "nats://admin-user:s3cret@host:port".to_owned(),
            "the NATS URL is not valid: it looks like `nats://user:password@host:4222`",
        ),
    ] {
        let server = NatsServer::new(url.as_str());
        shown.push_str(&format!("{server:?}"));
        let error = start_error::<Service>(server).await;
        assert!(error.contains(wanted), "{error}");
        shown.push_str(&error);
        let called = client(url).connect().await.unwrap_err();
        shown.push_str(&format!("{called:?} {}", chain(&called)));
    }
    // The library logs `Some error that repeats ..` itself; no server repeats a password. It also writes what it
    // sends to sign in at trace level, with the password and the token masked and the user in clear: that one line
    // is beyond this crate.
    let mut logged = String::new();
    let mut library_sign_in = String::new();
    for (level, text) in captured.events() {
        if text.contains("Some error that repeats") {
            continue;
        }
        if level == tracing::Level::TRACE && text.contains("connect_info=ConnectInfo") {
            library_sign_in.push_str(&text);
        } else {
            logged.push_str(&text);
        }
    }
    assert!(!library_sign_in.contains("s3cret"), "{library_sign_in}");
    for secret in ["s3cret", "admin-user"] {
        assert!(!shown.contains(secret), "{shown}");
        assert!(!logged.contains(secret), "{logged}");
    }
}

/// SEC-1: a password that would cross a network without TLS gives one warning; on loopback there is none.
#[tokio::test]
async fn sec1_warning_for_a_plain_password() {
    let (captured, _guard) = Captured::install();
    let warnings = || {
        captured
            .events()
            .into_iter()
            .filter(|(_, text)| text.contains("is sent unencrypted"))
            .collect::<Vec<_>>()
    };
    let fake = Fake::start().await;
    client(fake.url_as("u:s3cret")).connect().await.unwrap();
    assert!(warnings().is_empty());
    let far = client("nats://u:s3cret@nats.invalid:4222").connect().await;
    assert!(far.is_err());
    let found = warnings();
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0].0, tracing::Level::WARN);
    assert!(found[0].1.contains("`nats://nats.invalid:4222`"));
    assert!(!found[0].1.contains("s3cret"));
}

/// TN-15: the start is logged with the address, without credentials, and the queue group.
#[tokio::test]
async fn tn15_the_start_is_logged() {
    let (captured, _guard) = Captured::install();
    let fake = Fake::start().await;
    let server = NatsServer::new(fake.url_as("u:s3cret")).queue("math");
    let running = launch::<Service>(server).await;
    let wanted = format!("microservice listening on {}, queue group math", fake.url());
    eventually(|| {
        captured
            .events()
            .iter()
            .any(|(level, text)| *level == tracing::Level::INFO && *text == wanted)
    })
    .await;
    running.stop().await;
}

/// Returns the URL of the real server of the ignored tests.
fn real_url() -> String {
    std::env::var("NATS_URL").expect("NATS_URL names a NATS server")
}

/// Calls until the service is there: a real server takes a moment to register subscriptions.
async fn first_answer(proxy: &ClientProxy<()>) -> i64 {
    for _ in 0..1000 {
        match proxy.send::<i64>("sum", [1, 2]).await {
            Ok(sum) => return sum,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    }
    panic!("no answer");
}

/// A real server: a round trip, and no responders.
#[tokio::test]
#[ignore = "needs a NATS server at NATS_URL"]
async fn real_round_trip_and_no_responders() {
    let running = launch::<Service>(NatsServer::new(real_url())).await;
    let proxy = client(real_url());
    assert_eq!(first_answer(&proxy).await, 3);
    let nobody = proxy.send::<Value>("pravel.test.nobody", ()).await;
    assert!(matches!(nobody, Err(ClientError::Connect(_))), "{nobody:?}");
    running.stop().await;
}

/// A real server: a group of two, where overlapping subjects run each handler once.
#[tokio::test]
#[ignore = "needs a NATS server at NATS_URL"]
async fn real_queue_group() {
    let group = || NatsServer::new(real_url()).queue("pravel-test");
    let first = launch::<Service>(group()).await;
    let second = launch::<Service>(group()).await;
    let proxy = client(real_url());
    assert_eq!(first_answer(&proxy).await, 3);
    tokio::time::sleep(Duration::from_millis(500)).await;
    take_log();
    for _ in 0..10 {
        proxy.emit("orders.created", ()).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(take_log().len(), 20);
    first.stop().await;
    second.stop().await;
}
