![Pravel NATS: messages between services over NATS](assets/banner.png)

# Pravel Transport for NATS

[![CI](https://github.com/praveldev/transport-nats/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/transport-nats/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-transport-nats` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-transport-nats` is `Transport.NATS` of NestJS. Handlers, `ClientProxy` and patterns are those of the microservices of pravel, which use TCP by default. It was run with NestJS 12.7.4 services in both directions, over NATS 2: requests, errors, events and patterns that are objects. The Rust blocks on this page are doctests that compile and do not connect.

```toml
pravel = { git = "https://github.com/praveldev/pravel", features = ["microservices"] }
pravel-transport-nats = { git = "https://github.com/praveldev/transport-nats" }
```

## A service

NestJS:

```ts
const app = await NestFactory.createMicroservice(AppModule, {
  transport: Transport.NATS, options: { servers: ['nats://nats:4222'], queue: 'math' },
});
```

pravel:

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

/// Creates the service, and a client that calls another one.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let _service = Factory::create_microservice::<AppModule>(NatsServer::new("nats://nats:4222").queue("math")).await?;
    let client: ClientProxy<Math> =
        ClientProxy::new(NatsClient::new("nats://nats:4222")).with_timeout(Duration::from_secs(5));
    let _ = client;
    Ok(())
}
```

Without macros, the handlers are declared in `configure` with `message_pattern` and `event_pattern`. The transport is a plain value:

```rust,no_run
use pravel_transport_nats::{NatsClient, NatsOptions, NatsServer};

/// Builds the values that the factory takes.
fn main() {
    let options = NatsOptions::new("tls://nats:4222").server("tls://nats-2:4222").name("math");
    let _server = NatsServer::new(options).queue("math").broadcast("orders.created");
    let _client = NatsClient::new("nats://nats:4222");
}
```

## Options

- The URL is `nats://..`, or `tls://` to require TLS; `server(..)` adds members of a cluster.
- The pattern is the subject: `*` and `>` work.
- `max_concurrent_messages(..)` is 1000 unless you set it.
- `queue(..)`, `broadcast(pattern)`, `name`, `token`, `credentials_file` and `root_certificates` are the other options.
- `NatsContext::get_subject` and `get_header` read a message.

**`root_certificates` replaces the certificate authorities of the system**, it does not add to them. **At trace level the NATS library logs the user name** in clear; the password and the token are masked.

## Delivery

Messages are delivered **at most once**: a message sent while nobody listens, or during a reconnect, is lost. Instances with one `queue` name share the messages. A request has no time limit of its own: use `with_timeout`. For work that must not be lost, use a [queue](https://github.com/praveldev/queue).

With wildcard subjects, a pattern that has event handlers only never answers a request. So a service that only listens cannot disturb the one that answers.

## Differences from NestJS

- There are no serializers, deserializers, record builders or `retryAttempts`: a lost connection is made again by itself.
- The client sends no headers of your own.

## Not supported yet

JetStream and TLS with client certificates.

## For AI assistants

[skills/pravel-transport-nats](skills/pravel-transport-nats/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-transport-nats` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
