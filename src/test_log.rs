//! A subscriber that keeps the events of one test, so that a test can look at what was logged.
//!
//! The subscriber is installed once for the whole process and writes into a sink of the current thread, if there is one.
//! A subscriber of each test would be cheaper to write, but `tracing` caches whether a call site is enabled, and a call
//! site that was first reached by a thread without a subscriber stays disabled for the scoped subscribers that follow.

use std::{
    cell::RefCell,
    fmt::{self, Write},
    sync::{Arc, Mutex, Once, PoisonError},
};

use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

thread_local! {
    /// Where the events of the current thread go, while a test captures them.
    static SINK: RefCell<Option<Captured>> = const { RefCell::new(None) };
}

/// Makes the subscriber the global one, once.
static INSTALLED: Once = Once::new();

/// The events logged by the current thread while a test runs, as a level and the message with its fields.
#[derive(Clone, Default)]
pub(crate) struct Captured(Arc<Mutex<Vec<(Level, String)>>>);

/// Stops capturing when dropped.
pub(crate) struct Capturing;

impl Captured {
    /// Starts capturing the events of the current thread until the returned guard is dropped.
    pub(crate) fn install() -> (Self, Capturing) {
        INSTALLED.call_once(|| {
            // Fails only when another global subscriber exists, and then there is nothing to capture with.
            let _ = tracing::subscriber::set_global_default(Router);
        });
        let captured = Self::default();
        SINK.with_borrow_mut(|sink| *sink = Some(captured.clone()));
        (captured, Capturing)
    }

    /// Returns the events so far.
    pub(crate) fn events(&self) -> Vec<(Level, String)> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Drop for Capturing {
    /// Removes the sink of the thread.
    fn drop(&mut self) {
        SINK.with_borrow_mut(|sink| *sink = None);
    }
}

/// Writes the fields of an event as text.
struct Text(String);

impl Visit for Text {
    /// Appends the message as it is and every other field as `name=value`.
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = if field.name() == "message" {
            write!(self.0, "{value:?}")
        } else {
            write!(self.0, " {}={value:?}", field.name())
        };
    }
}

/// The global subscriber: hands every event to the sink of its thread.
struct Router;

impl Subscriber for Router {
    /// Accepts every event.
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    /// Gives every span the same id: spans are not looked at.
    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    /// Ignores recorded values of spans.
    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    /// Ignores the relations between spans.
    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    /// Keeps the event when the current thread captures.
    fn event(&self, event: &Event<'_>) {
        SINK.with_borrow(|sink| {
            let Some(captured) = sink else {
                return;
            };
            let mut text = Text(String::new());
            event.record(&mut text);
            captured
                .0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((*event.metadata().level(), text.0));
        });
    }

    /// Ignores entering a span.
    fn enter(&self, _span: &span::Id) {}

    /// Ignores leaving a span.
    fn exit(&self, _span: &span::Id) {}
}
