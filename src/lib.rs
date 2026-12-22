//! Messages over NATS for pravel, compatible with `Transport.NATS` of NestJS.
//!
//! [`NatsServer`] is a transport of a microservice and [`NatsClient`] the transport of a `ClientProxy`. Handlers are
//! declared with `message_pattern` and `event_pattern`, or their attributes, as for TCP. The pattern of a handler is
//! the subject, so `orders.*` and `orders.>` work as they do in NATS.
//!
//! ```ignore
//! let service = Factory::create_microservice::<AppModule>(NatsServer::new("nats://nats:4222").queue("math")).await?;
//! let math = ClientProxy::<Math>::new(NatsClient::new("nats://nats:4222")).with_timeout(Duration::from_secs(5));
//! ```
//!
//! Delivery is at most once, as with NestJS: JetStream is not used. No type of the NATS library is public.

mod client;
mod context;
#[cfg(test)]
mod fake;
mod options;
mod server;
mod subject;
#[cfg(test)]
mod test_log;
#[cfg(test)]
mod tests;

pub use client::NatsClient;
pub use context::NatsContext;
pub use options::NatsOptions;
pub use server::NatsServer;

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-transport-nats/SKILL.md")]
pub struct SkillDoctests;
