//! What a handler learns about a message received over NATS (`NatsContext`).

use std::{str::FromStr, sync::Arc};

use async_nats::{HeaderMap, HeaderName};

/// Describes a message received over NATS (`NatsContext`). A handler takes it with `rpc_context::<NatsContext>()`, or
/// `#[ctx]`.
#[derive(Debug, Clone)]
pub struct NatsContext {
    subject: Arc<str>,
    headers: Option<Arc<HeaderMap>>,
}

impl NatsContext {
    /// Describes a message sent to `subject` with `headers`.
    pub(crate) fn new(subject: &str, headers: Option<HeaderMap>) -> Self {
        Self {
            subject: Arc::from(subject),
            headers: headers.map(Arc::new),
        }
    }

    /// Returns the subject the message was sent to (`getSubject`), also for a handler of `orders.*`.
    pub fn get_subject(&self) -> &str {
        &self.subject
    }

    /// Returns the first value of a header (`getHeaders`). `None` when there is none, or the name cannot be one.
    pub fn get_header(&self, name: &str) -> Option<&str> {
        // The library panics on a text that is no header name, so it is checked first.
        let name = HeaderName::from_str(name).ok()?;
        self.headers.as_ref()?.get(name).map(|value| value.as_str())
    }
}
