---
name: pravel-transport-nats
description: "NATS microservices for Pravel (Rust), Transport.NATS of @nestjs/microservices. Use for message patterns, events, ClientProxy, queue groups or talking to NestJS services over NATS."
---

# pravel-transport-nats

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel", features = ["microservices"] }
pravel-transport-nats = { git = "https://github.com/praveldev/transport-nats" }
```

Or `pravel add pravel-transport-nats`; then enable the feature `microservices` of `pravel` yourself. The crate has no features.

## Minimal example

```rust,no_run
use std::time::Duration;

use pravel::{ClientProxy, prelude::*};
use pravel_transport_nats::{NatsClient, NatsContext, NatsServer};

/// Handles messages.
#[controller]
impl MathController {
    /// Adds the numbers.
    #[message_pattern("sum")]
    pub async fn sum(#[payload] numbers: Vec<i64>) -> i64 {
        numbers.iter().sum()
    }

    /// Takes the subject, which may be `orders.new`.
    #[event_pattern("orders.*")]
    pub async fn order(#[ctx] context: NatsContext) {
        let _ = context.get_subject();
    }
}

/// The application.
#[module(controllers = [MathController])]
pub struct AppModule;

/// Names the other service.
pub enum Math {}

/// Creates the service and a client, then serves.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let service = Factory::create_microservice::<AppModule>(NatsServer::new("nats://nats:4222").queue("math")).await?;
    let client: ClientProxy<Math> =
        ClientProxy::new(NatsClient::new("nats://nats:4222")).with_timeout(Duration::from_secs(5));
    let _ = client;
    service.listen().await
}
```

## Common tasks

| Task | Code |
|---|---|
| Serve next to HTTP | `app.connect_microservice(NatsServer::new(url).queue("math"))`, then `app.listen(3000)` |
| Apply the global guards, pipes, filters too | `pravel::MicroserviceOptions::new(server).inherit_app_config(true)` |
| Provide a client | `providers = [{ provide: ClientProxy<Math>, use_value: ClientProxy::new(NatsClient::new(url)) }]` |
| Inject it | `fn constructor(math: ClientProxy<Math>);` |
| Request | `self.math.send::<i64>("sum", vec![1, 2, 3]).await?` |
| Event | `self.math.emit("orders.new", order).await?` |
| Fail a request on purpose | `return Err(RpcException::new("no stock").into());` |
| Read a header or the subject | `context.get_header("name")`, `context.get_subject()` |
| Share messages between instances | `NatsServer::queue("group")` |
| Every instance gets one event pattern | `.broadcast("orders.created")` |
| Handlers at a time (default 1000) | `.max_concurrent_messages(n)` |
| Cluster, name | `NatsOptions::new(url).server(url2).name("math")`, passed to `NatsServer::new` or `NatsClient::new` |
| Sign in | user and password in the URL, `.token(..)`, `.credentials_file(path)` |
| Own certificate authority | `.root_certificates(path)` |

## Rules that are easy to get wrong

- Use `tls://` across a network that is not private: with `nats://` a password or token is sent unencrypted.
- `root_certificates` replaces the certificate authorities of the system; it does not add to them.
- At trace level the NATS library logs the user name in clear (password and token are masked).
- Do not build a pattern from unchecked user input; a text that is no subject fails with `ClientError::Encode`.
- Delivery is at most once: a message sent while nobody listens, or during a reconnect, is lost. For work that must not be lost use `pravel-queue`.
- Without `queue(..)`, every instance receives every message.
- A request has no time limit unless the client has `with_timeout`.
- While the connection is lost, calls fail at once with `ClientError::Connect`; nothing is buffered. It reconnects by itself.
- The pattern is the subject: `*` and `>` work. A wildcard pattern with event handlers only never answers a request.
- `emit` must be awaited, and says nothing about whether a service listens.

## Testing

Test handlers without a server, with `pravel-testing` (`features = ["microservices"]`, in `[dev-dependencies]`):

```text
let service = Test::create_testing_module::<AppModule>().compile().await?.start_microservice().await?;
let client: ClientProxy<Math> = service.client();
assert_eq!(client.send::<i64>("sum", vec![1, 2, 3]).await?, 6);
service.close().await?;
```

This runs in process and passes a `TcpContext`, so a handler that takes `NatsContext`, subjects with wildcards and queue groups need a test against a real NATS server.

## Do not

| NestJS habit | Write instead |
|---|---|
| `{ transport: Transport.NATS, options: { servers, queue } }` | `NatsServer::new(url).queue(..)` |
| `ClientsModule.register` with a token | `ClientProxy<Math>` with an empty `enum Math {}` as the name |
| `client.send(..).subscribe()` or `firstValueFrom` | `.await` the call |
| `throw new RpcException(..)` | `return Err(RpcException::new(..).into())` |
| `@Payload()`, `@Ctx()` | `#[payload]`, `#[ctx]` |
| Serializers, record builders, `retryAttempts` | Not there; reconnection is automatic |

Not supported: JetStream, TLS with client certificates, and headers of your own on the client.
