//! Live tail: streaming of admitted spans.
//!
//! Subscribers register a filter; the OTLP insert route -- the single
//! admission path -- publishes each accepted batch to the hub once storage
//! has taken it. Fan-out is in-memory only: nothing touches the extension,
//! and a subscriber's row shape is exactly the dashboard query surface's
//! (`otlp::tail_row`), so a live span and a searched span read alike.
//!
//! Filtering happens here rather than at the subscriber. A tail with no
//! filter on a busy service is the whole span firehose, and making each
//! client discard what it did not want would spend that bandwidth to reach
//! the same result.
//!
//! Slow consumers never backpressure ingest: the ingest handler hands each
//! admitted batch to the hub's own fan-out thread, which builds rows and runs
//! the subscribers' filters off the request path (#268, as logs #239). Every
//! buffer is bounded: the fan-out queue and each subscriber's channel by bytes
//! as well as count, and the hub by a subscriber cap. What does not fit is
//! dropped and counted, the standard tail contract. Serialization happens
//! once per span per batch, and only when at least one subscriber exists --
//! an idle hub costs one atomic load per publish call.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use serde::Deserialize;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::otlp::{self, Span};

/// Spans buffered per subscriber before drops begin. Sized for bursts, not
/// for durable delivery -- tail is a live view, the store is the record.
pub(crate) const SUBSCRIBER_BUFFER: usize = 1_024;

/// Bytes of lines buffered per subscriber before drops begin. A line larger
/// than this is still delivered to an empty buffer.
pub(crate) const SUBSCRIBER_BUFFER_BYTES: usize = 2 << 20;

/// Concurrent tail streams; one more is refused with 503.
pub(crate) const MAX_SUBSCRIBERS: usize = 128;

/// Bytes of admitted batches waiting for the fan-out thread before whole
/// batches are dropped. A batch larger than this still goes to an empty
/// queue.
const FANOUT_QUEUE_BYTES: usize = 64 << 20;

/// Batches waiting for the fan-out thread, whatever their size.
const FANOUT_QUEUE_BATCHES: usize = 256;

/// Subtract `bytes` from a buffer charge, stopping at zero.
fn release_bytes(charge: &AtomicUsize, bytes: usize) {
    let mut current = charge.load(Ordering::Relaxed);
    while let Err(actual) = charge.compare_exchange_weak(
        current,
        current.saturating_sub(bytes),
        Ordering::Relaxed,
        Ordering::Relaxed,
    ) {
        current = actual;
    }
}

struct FanoutBatch {
    spans: Vec<Span>,
    bytes: usize,
}

/// The live-matchable subset of the dashboard's search parameters. Time
/// bounds and paging are deliberately absent: a live stream is already
/// bounded by now, and there is no page to skip to.
///
/// `service`, `kind` and `status` match exactly, as their SQL counterparts
/// do. `name` reproduces `query::dashboard_name_matches` -- a case-insensitive
/// substring of the span name or of any string-valued attribute -- so the
/// same filter text selects the same spans live as it does in a search.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct SpanFilter {
    pub service: Option<String>,
    pub name: Option<String>,
    pub kind: Option<String>,
    pub status: Option<String>,
    /// Span attributes that must all be present with these exact values.
    /// Distinct from `name`, which searches attribute values as substrings:
    /// this selects a specific attribute by key, which is what pinning a
    /// stream to one host needs.
    pub attributes: BTreeMap<String, String>,
}

impl SpanFilter {
    pub(crate) fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    fn matches(&self, row: &Value) -> bool {
        let field = |key: &str| row.get(key).and_then(Value::as_str).unwrap_or_default();

        if let Some(service) = &self.service {
            if field("service") != service {
                return false;
            }
        }
        if let Some(kind) = &self.kind {
            if field("kind") != kind {
                return false;
            }
        }
        if let Some(status) = &self.status {
            if field("status") != status {
                return false;
            }
        }
        if !self.attributes.is_empty() {
            let actual = row.get("attributes").and_then(Value::as_object);
            for (key, expected) in &self.attributes {
                let matched = actual
                    .and_then(|attributes| attributes.get(key))
                    .is_some_and(|value| &scalar_text(value) == expected);
                if !matched {
                    return false;
                }
            }
        }
        if let Some(pattern) = &self.name {
            let pattern = pattern.to_lowercase();
            let name_matches = field("name").to_lowercase().contains(&pattern);
            let attribute_matches = || {
                row.get("attributes")
                    .and_then(Value::as_object)
                    .is_some_and(|attributes| {
                        attributes.values().any(|value| {
                            value
                                .as_str()
                                .is_some_and(|value| value.to_lowercase().contains(&pattern))
                        })
                    })
            };
            if !name_matches && !attribute_matches() {
                return false;
            }
        }
        true
    }
}

/// Tail query parameters, named as the dashboard search names them so one
/// filter can be moved between a search and a live tail unchanged.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
pub(crate) struct TailParams {
    pub name: Option<String>,
    pub service: Option<String>,
    pub kind: Option<String>,
    pub status: Option<String>,
    /// A JSON object of attribute keys to required values, e.g.
    /// `{"host.name":"srv1"}`. One parameter rather than a repeated one
    /// because attribute keys are dotted and arbitrary, and inventing a
    /// prefix convention for them invites collisions with real parameters.
    pub attributes: Option<String>,
}

impl TailParams {
    /// Rejects a kind or status outside the enumerated set. A tail that
    /// quietly accepted `kind=srever` would stream nothing and look exactly
    /// like a system with no matching spans.
    pub(crate) fn into_filter(self) -> Result<SpanFilter, String> {
        let nonempty = |value: Option<String>| value.filter(|value| !value.is_empty());

        let kind = nonempty(self.kind);
        if kind.as_deref().is_some_and(|value| {
            !matches!(
                value,
                "internal" | "server" | "client" | "producer" | "consumer"
            )
        }) {
            return Err("invalid dashboard span kind".into());
        }
        let status = nonempty(self.status);
        if status
            .as_deref()
            .is_some_and(|value| !matches!(value, "unset" | "ok" | "error"))
        {
            return Err("invalid dashboard span status".into());
        }
        let attributes = match nonempty(self.attributes) {
            None => BTreeMap::new(),
            Some(text) => parse_attributes(&text)?,
        };

        Ok(SpanFilter {
            service: nonempty(self.service),
            name: nonempty(self.name),
            kind,
            status,
            attributes,
        })
    }
}

/// Attribute values are compared as text. A string compares as itself;
/// numbers and booleans compare as they render, so `{"http.status_code":"500"}`
/// selects the span whether the exporter sent 500 or "500". Containers have no
/// sensible scalar form and match nothing.
fn scalar_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Number(_) | Value::Bool(_) => value.to_string(),
        _ => String::new(),
    }
}

/// Rejected rather than ignored: a filter that silently did nothing would
/// stream every span while appearing to be pinned to one host.
fn parse_attributes(text: &str) -> Result<BTreeMap<String, String>, String> {
    let parsed: Value = serde_json::from_str(text)
        .map_err(|_| "attributes must be a JSON object of string values".to_owned())?;
    let Some(object) = parsed.as_object() else {
        return Err("attributes must be a JSON object of string values".into());
    };
    object
        .iter()
        .map(|(key, value)| match value {
            Value::String(text) => Ok((key.clone(), text.clone())),
            Value::Number(_) | Value::Bool(_) => Ok((key.clone(), value.to_string())),
            _ => Err(format!(
                "attribute {key} must be a string, number or boolean"
            )),
        })
        .collect()
}

pub(crate) struct TailHub {
    subscribers: Mutex<Vec<Subscriber>>,
    active: AtomicUsize,
    next_id: AtomicU64,
    sent: AtomicU64,
    dropped: AtomicU64,
    /// Set at shutdown: every stream has ended and none may start.
    closed: AtomicBool,
    /// The fan-out thread's queue; taken at close, which ends the thread.
    fanout: Mutex<Option<std_mpsc::SyncSender<FanoutBatch>>>,
    fanout_bytes: AtomicUsize,
}

struct Subscriber {
    id: u64,
    filter: Option<SpanFilter>,
    sender: mpsc::Sender<String>,
    buffered: Arc<AtomicUsize>,
}

pub(crate) struct TailSubscription {
    pub(crate) receiver: mpsc::Receiver<String>,
    buffered: Arc<AtomicUsize>,
    id: u64,
    hub: Arc<TailHub>,
}

impl TailSubscription {
    /// The next line, releasing its bytes from the subscriber's budget.
    /// Ends at once when the hub closes: lines still buffered are dropped
    /// rather than written into a client that may never read them, so
    /// shutdown does not wait on it (#283).
    pub(crate) fn poll_line(&mut self, cx: &mut Context<'_>) -> Poll<Option<String>> {
        if self.hub.closed.load(Ordering::Relaxed) {
            return Poll::Ready(None);
        }
        let line = self.receiver.poll_recv(cx);
        if let Poll::Ready(Some(line)) = &line {
            // Heartbeats are not charged, so never go below zero.
            release_bytes(&self.buffered, line.len());
        }
        line
    }
}

impl Drop for TailSubscription {
    fn drop(&mut self) {
        self.hub.unsubscribe(self.id);
    }
}

impl TailHub {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new_cyclic(|hub: &Weak<Self>| {
            let (sender, receiver) = std_mpsc::sync_channel::<FanoutBatch>(FANOUT_QUEUE_BATCHES);
            let hub = hub.clone();
            // The thread holds the hub weakly: it ends when the hub (and
            // with it the queue's sender) is dropped, or at close.
            let fanout = std::thread::Builder::new()
                .name("timeless-traces-tail".into())
                .spawn(move || {
                    while let Ok(batch) = receiver.recv() {
                        let Some(hub) = hub.upgrade() else {
                            break;
                        };
                        hub.fanout_bytes.fetch_sub(batch.bytes, Ordering::Relaxed);
                        hub.deliver(&batch.spans);
                    }
                })
                .ok()
                .map(|_| sender);
            Self {
                subscribers: Mutex::new(Vec::new()),
                active: AtomicUsize::new(0),
                next_id: AtomicU64::new(1),
                sent: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
                closed: AtomicBool::new(false),
                fanout: Mutex::new(fanout),
                fanout_bytes: AtomicUsize::new(0),
            }
        })
    }

    /// End every tail stream and refuse new ones, so graceful shutdown is
    /// not held to its deadline by an endless stream (which then skipped
    /// the final flush; logs #224).
    pub(crate) fn close(&self) {
        let mut subscribers = self.subscribers.lock().expect("tail hub lock");
        self.closed.store(true, Ordering::Relaxed);
        subscribers.clear();
        self.active.store(0, Ordering::Relaxed);
        drop(subscribers);
        self.fanout.lock().expect("tail fan-out lock").take();
    }

    /// A new stream, or `None` when [`MAX_SUBSCRIBERS`] are already open.
    pub(crate) fn subscribe(
        self: &Arc<Self>,
        filter: Option<SpanFilter>,
    ) -> Option<TailSubscription> {
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_BUFFER);
        let buffered = Arc::new(AtomicUsize::new(0));
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut subscribers = self.subscribers.lock().expect("tail hub lock");
        if self.closed.load(Ordering::Relaxed) {
            // Shutting down: the stream ends at once.
            drop(sender);
        } else if subscribers.len() >= MAX_SUBSCRIBERS {
            return None;
        } else {
            subscribers.push(Subscriber {
                id,
                filter,
                sender,
                buffered: Arc::clone(&buffered),
            });
        }
        self.active.store(subscribers.len(), Ordering::Relaxed);
        drop(subscribers);
        Some(TailSubscription {
            receiver,
            buffered,
            id,
            hub: Arc::clone(self),
        })
    }

    fn unsubscribe(&self, id: u64) {
        let mut subscribers = self.subscribers.lock().expect("tail hub lock");
        subscribers.retain(|subscriber| subscriber.id != id);
        self.active.store(subscribers.len(), Ordering::Relaxed);
    }

    /// A weak handle on a live subscriber's sender, for per-connection
    /// heartbeats: it must not keep the stream open after close().
    pub(crate) fn heartbeat_sender(&self, id: u64) -> Option<mpsc::WeakSender<String>> {
        let subscribers = self.subscribers.lock().expect("tail hub lock");
        subscribers
            .iter()
            .find(|subscriber| subscriber.id == id)
            .map(|subscriber| subscriber.sender.downgrade())
    }

    pub(crate) fn subscription_id(subscription: &TailSubscription) -> u64 {
        subscription.id
    }

    pub(crate) fn stats(&self) -> (u64, u64, u64) {
        (
            self.active.load(Ordering::Relaxed) as u64,
            self.sent.load(Ordering::Relaxed),
            self.dropped.load(Ordering::Relaxed),
        )
    }

    /// Queue an admitted batch for the fan-out thread, without blocking: a
    /// batch that does not fit the queue is dropped (each span counted once
    /// as dropped). The spans are copied only when a subscriber exists.
    pub(crate) fn publish(&self, spans: &[Span]) {
        if self.active.load(Ordering::Relaxed) == 0 || spans.is_empty() {
            return;
        }
        let bytes = spans.iter().map(otlp::encoded_span_bytes).sum::<usize>();
        let count = spans.len() as u64;
        let queued = self.fanout_bytes.fetch_add(bytes, Ordering::Relaxed);
        let fits = queued.saturating_add(bytes) <= FANOUT_QUEUE_BYTES || queued == 0;
        let sent = fits
            && self
                .fanout
                .lock()
                .expect("tail fan-out lock")
                .as_ref()
                .is_some_and(|fanout| {
                    fanout
                        .try_send(FanoutBatch {
                            spans: spans.to_vec(),
                            bytes,
                        })
                        .is_ok()
                });
        if !sent {
            release_bytes(&self.fanout_bytes, bytes);
            self.dropped.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Deliver a batch to the matching subscribers, on the fan-out thread.
    /// Rows serialize lazily: the JSON line for a span is built at most once
    /// per batch regardless of subscriber count.
    fn deliver(&self, spans: &[Span]) {
        let subscribers = self.subscribers.lock().expect("tail hub lock");
        if subscribers.is_empty() {
            return;
        }
        for span in spans {
            let Some(row) = otlp::tail_row(span) else {
                continue;
            };
            let mut line: Option<String> = None;
            for subscriber in subscribers.iter() {
                let matched = match &subscriber.filter {
                    None => true,
                    Some(filter) => filter.matches(&row),
                };
                if !matched {
                    continue;
                }
                let line = line.get_or_insert_with(|| {
                    let mut text = row.to_string();
                    text.push('\n');
                    text
                });
                let buffered = subscriber.buffered.load(Ordering::Relaxed);
                let fits =
                    buffered == 0 || buffered.saturating_add(line.len()) <= SUBSCRIBER_BUFFER_BYTES;
                // Count before sending, so a reader that has the line also
                // sees it counted; undo if the send fails.
                let delivered = fits && {
                    subscriber.buffered.fetch_add(line.len(), Ordering::Relaxed);
                    self.sent.fetch_add(1, Ordering::Relaxed);
                    let sent = subscriber.sender.try_send(line.clone()).is_ok();
                    if !sent {
                        release_bytes(&subscriber.buffered, line.len());
                        self.sent.fetch_sub(1, Ordering::Relaxed);
                    }
                    sent
                };
                if !delivered {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row() -> Value {
        json!({
            "name": "GET /orders",
            "service": "checkout",
            "kind": "server",
            "status": "error",
            "attributes": {"http.route": "/orders", "http.status_code": 500},
        })
    }

    #[test]
    fn an_empty_filter_matches_everything() {
        let filter = SpanFilter::default();
        assert!(filter.is_empty());
        assert!(filter.matches(&row()));
    }

    #[test]
    fn service_kind_and_status_match_exactly() {
        let matching = SpanFilter {
            service: Some("checkout".into()),
            kind: Some("server".into()),
            status: Some("error".into()),
            ..SpanFilter::default()
        };
        assert!(matching.matches(&row()));

        // Exact, as the SQL counterpart is: a prefix is a different service.
        let prefix = SpanFilter {
            service: Some("check".into()),
            ..SpanFilter::default()
        };
        assert!(!prefix.matches(&row()));

        let other_kind = SpanFilter {
            kind: Some("client".into()),
            ..SpanFilter::default()
        };
        assert!(!other_kind.matches(&row()));
    }

    #[test]
    fn every_filter_must_match() {
        // Right service, wrong status: AND, not OR.
        let filter = SpanFilter {
            service: Some("checkout".into()),
            status: Some("ok".into()),
            ..SpanFilter::default()
        };
        assert!(!filter.matches(&row()));
    }

    #[test]
    fn name_matches_a_case_insensitive_substring() {
        for pattern in ["orders", "ORDERS", "GET /orders"] {
            let filter = SpanFilter {
                name: Some(pattern.into()),
                ..SpanFilter::default()
            };
            assert!(filter.matches(&row()), "{pattern} should match");
        }

        let filter = SpanFilter {
            name: Some("payments".into()),
            ..SpanFilter::default()
        };
        assert!(!filter.matches(&row()));
    }

    #[test]
    fn name_also_searches_string_valued_attributes() {
        // Mirrors query::dashboard_name_matches, so the same text selects the
        // same spans live as it does in a search.
        let filter = SpanFilter {
            name: Some("/orders".into()),
            ..SpanFilter::default()
        };
        assert!(filter.matches(&row()));

        // Non-string attributes are not stringified and searched: matching
        // "500" against http.status_code would also match a duration or an ID.
        let filter = SpanFilter {
            name: Some("500".into()),
            ..SpanFilter::default()
        };
        assert!(!filter.matches(&row()));
    }

    #[test]
    fn a_row_missing_the_filtered_field_does_not_match() {
        let filter = SpanFilter {
            service: Some("checkout".into()),
            ..SpanFilter::default()
        };
        assert!(!filter.matches(&json!({"name": "orphan"})));
    }

    #[test]
    fn attributes_match_a_specific_key_exactly() {
        let filter = TailParams {
            attributes: Some(r#"{"http.route":"/orders"}"#.into()),
            ..TailParams::default()
        }
        .into_filter()
        .unwrap();
        assert!(!filter.is_empty());
        assert!(filter.matches(&row()));

        // Keyed and exact, unlike `name`, which searches attribute values as
        // substrings: this is what pinning a stream to one host needs.
        let partial = TailParams {
            attributes: Some(r#"{"http.route":"/order"}"#.into()),
            ..TailParams::default()
        }
        .into_filter()
        .unwrap();
        assert!(!partial.matches(&row()));

        let wrong_key = TailParams {
            attributes: Some(r#"{"http.path":"/orders"}"#.into()),
            ..TailParams::default()
        }
        .into_filter()
        .unwrap();
        assert!(!wrong_key.matches(&row()));
    }

    #[test]
    fn every_named_attribute_must_match() {
        let filter = TailParams {
            attributes: Some(r#"{"http.route":"/orders","http.status_code":"404"}"#.into()),
            ..TailParams::default()
        }
        .into_filter()
        .unwrap();
        assert!(!filter.matches(&row()));
    }

    #[test]
    fn attribute_values_compare_as_text_whatever_the_exporter_sent() {
        // http.status_code is a JSON number on the row; a filter is text.
        let filter = TailParams {
            attributes: Some(r#"{"http.status_code":"500"}"#.into()),
            ..TailParams::default()
        }
        .into_filter()
        .unwrap();
        assert!(filter.matches(&row()));
    }

    #[test]
    fn malformed_attributes_are_rejected_rather_than_ignored() {
        // Ignoring them would stream every span while appearing pinned.
        for bad in [r#"not json"#, r#"["a"]"#, r#"{"k":{"nested":1}}"#] {
            let params = TailParams {
                attributes: Some(bad.into()),
                ..TailParams::default()
            };
            assert!(params.into_filter().is_err(), "{bad} should be rejected");
        }
    }

    #[test]
    fn params_reject_a_kind_or_status_outside_the_enumerated_set() {
        let bad_kind = TailParams {
            kind: Some("srever".into()),
            ..TailParams::default()
        };
        assert!(bad_kind.into_filter().is_err());

        let bad_status = TailParams {
            status: Some("failed".into()),
            ..TailParams::default()
        };
        assert!(bad_status.into_filter().is_err());
    }

    #[test]
    fn params_treat_blank_values_as_absent() {
        // A cleared field in a UI submits as empty, and means "no filter" --
        // not "match the empty string", which would match nothing at all.
        let params = TailParams {
            service: Some(String::new()),
            name: Some(String::new()),
            kind: Some(String::new()),
            status: Some(String::new()),
            attributes: Some(String::new()),
        };
        assert!(params.into_filter().unwrap().is_empty());
    }

    #[test]
    fn params_carry_every_field_through() {
        let filter = TailParams {
            name: Some("orders".into()),
            service: Some("checkout".into()),
            kind: Some("server".into()),
            status: Some("error".into()),
            attributes: Some(r#"{"http.route":"/orders"}"#.into()),
        }
        .into_filter()
        .unwrap();

        assert!(!filter.is_empty());
        assert!(filter.matches(&row()));
    }

    /// Closing the hub ends every stream, even one with a heartbeat, and a
    /// stream opened afterwards ends at once.
    /// Closing ends a stream at once, its buffered lines dropped, so a
    /// client that stopped reading cannot hold shutdown (#283).
    #[tokio::test]
    async fn close_drops_buffered_lines() {
        let hub = TailHub::new();
        let mut open = hub.subscribe(None).unwrap();
        let sender = hub
            .heartbeat_sender(TailHub::subscription_id(&open))
            .expect("live subscriber")
            .upgrade()
            .unwrap();
        sender.try_send("buffered\n".into()).unwrap();
        drop(sender);
        hub.close();
        assert_eq!(std::future::poll_fn(|cx| open.poll_line(cx)).await, None);
    }

    #[tokio::test]
    async fn close_ends_every_stream() {
        let hub = TailHub::new();
        let mut open = hub.subscribe(None).unwrap();
        let heartbeat = hub
            .heartbeat_sender(TailHub::subscription_id(&open))
            .expect("live subscriber");
        hub.close();
        assert!(heartbeat.upgrade().is_none());
        assert_eq!(open.receiver.recv().await, None);
        let mut late = hub.subscribe(None).unwrap();
        assert_eq!(late.receiver.recv().await, None);
        assert_eq!(hub.stats().0, 0);
    }

    /// `count` spans whose name is `name_bytes` long.
    fn spans(count: usize, name_bytes: usize) -> Vec<Span> {
        let name = "n".repeat(name_bytes);
        let spans = (1..=count)
            .map(|number| {
                json!({
                    "traceId": format!("{number:032x}"),
                    "spanId": format!("{number:016x}"),
                    "name": name,
                    "startTimeUnixNano": "100",
                    "endTimeUnixNano": "200"
                })
            })
            .collect::<Vec<_>>();
        let body = json!({"resourceSpans": [{"scopeSpans": [{"spans": spans}]}]});
        otlp::parse_json(body.to_string().as_bytes()).unwrap()
    }

    async fn next_line(subscription: &mut TailSubscription) -> Option<String> {
        std::future::poll_fn(|cx| subscription.poll_line(cx)).await
    }

    /// Wait for the fan-out thread to account for `total` spans.
    async fn settle(hub: &TailHub, total: u64) {
        for _ in 0..500 {
            let (_, sent, dropped) = hub.stats();
            if sent + dropped >= total {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("fan-out did not finish: {:?}", hub.stats());
    }

    /// Subscribers are capped, each stream's buffer is bounded by bytes, and
    /// delivery happens off the publishing thread (#268).
    #[tokio::test]
    async fn subscribers_are_capped_and_buffers_bounded_by_bytes() {
        let hub = TailHub::new();
        let mut streams: Vec<_> = (0..MAX_SUBSCRIBERS)
            .map(|_| hub.subscribe(None).expect("under the cap"))
            .collect();
        assert!(hub.subscribe(None).is_none(), "one past the cap is refused");
        streams.truncate(1);
        assert_eq!(hub.stats().0, 1);
        let mut stream = streams.pop().unwrap();

        // 40 spans of about 100 KiB each: about 4 MiB, twice the budget.
        hub.publish(&spans(40, 100 << 10));
        settle(&hub, 40).await;
        let (_, sent, dropped) = hub.stats();
        assert!(sent > 0 && dropped > 0, "sent {sent} dropped {dropped}");
        let mut bytes = 0;
        for _ in 0..sent {
            bytes += next_line(&mut stream).await.unwrap().len();
        }
        assert!(bytes <= SUBSCRIBER_BUFFER_BYTES, "{bytes}");

        // Draining released the budget: the next batch is delivered.
        hub.publish(&spans(2, 10));
        settle(&hub, 42).await;
        assert_eq!(hub.stats().1, sent + 2);
        assert!(next_line(&mut stream)
            .await
            .unwrap()
            .contains("\"name\":\"nnnnnnnnnn\""));

        // A span larger than the whole budget still reaches an empty buffer.
        next_line(&mut stream).await.unwrap();
        hub.publish(&spans(1, SUBSCRIBER_BUFFER_BYTES + 1));
        settle(&hub, 43).await;
        assert_eq!(hub.stats().1, sent + 3);
    }
}
