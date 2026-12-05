//! Live tail: VictoriaLogs-compatible streaming of admitted log entries.
//!
//! Subscribers register a compiled LogsQL predicate; `Storage::ingest` — the
//! single admission choke point every insert route funnels through —
//! publishes each admitted batch to the hub. Fan-out is in-memory only:
//! nothing touches the extension, and a subscriber's row shape is exactly
//! the query surface's (`response_row`): metadata fields at the top level
//! plus `_time`, `_msg`, and `level`.
//!
//! Slow consumers never backpressure ingest: the writer hands each applied
//! batch to the hub's own fan-out thread, which decodes rows and runs the
//! subscribers' filters, so a costly filter never slows ingest (#239). Every
//! buffer is bounded: the fan-out queue and each subscriber's channel by
//! bytes as well as count, and the hub by a subscriber cap. What does not
//! fit is dropped and counted, the standard tail contract. Serialization
//! happens once per entry per batch, and only when at least one subscriber
//! exists — an idle hub costs one atomic load per ingest call.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use serde_json::{Map, Value};
use tokio::sync::mpsc;

use crate::pipeline::format_timestamp;
use crate::storage::LogEntry;
use crate::{LogPredicate, TimestampUnit};

/// Entries buffered per subscriber before drops begin. Sized for bursts, not
/// for durable delivery — tail is a live view, the store is the record.
pub(crate) const SUBSCRIBER_BUFFER: usize = 1_024;

/// Bytes of lines buffered per subscriber before drops begin. A line larger
/// than this is still delivered to an empty buffer.
pub(crate) const SUBSCRIBER_BUFFER_BYTES: usize = 2 << 20;

/// Concurrent tail streams; one more is refused with 503.
pub(crate) const MAX_SUBSCRIBERS: usize = 128;

/// Bytes of applied batches waiting for the fan-out thread before whole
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
    entries: Vec<LogEntry>,
    bytes: usize,
    timestamp_unit: TimestampUnit,
}

static NEVER_CANCELLED: AtomicBool = AtomicBool::new(false);

pub(crate) struct TailHub {
    subscribers: Mutex<Vec<Subscriber>>,
    active: AtomicUsize,
    next_id: AtomicU64,
    sent: AtomicU64,
    dropped: AtomicU64,
    /// Set at shutdown: every stream has ended and none may start (#224).
    closed: AtomicBool,
    /// The fan-out thread's queue; taken at close, which ends the thread.
    fanout: Mutex<Option<std_mpsc::SyncSender<FanoutBatch>>>,
    fanout_bytes: AtomicUsize,
}

struct Subscriber {
    id: u64,
    predicate: Option<LogPredicate>,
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
                .name("timeless-logs-tail".into())
                .spawn(move || {
                    while let Ok(batch) = receiver.recv() {
                        let Some(hub) = hub.upgrade() else {
                            break;
                        };
                        hub.fanout_bytes.fetch_sub(batch.bytes, Ordering::Relaxed);
                        hub.deliver(&batch.entries, batch.timestamp_unit);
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

    /// End every tail stream and refuse new ones. A tail stream never ends
    /// on its own, and graceful shutdown waits for every connection: one
    /// open tail held shutdown to its deadline, which then skipped the
    /// final flush (#224). Dropping each subscriber's sender lets its
    /// stream deliver what is queued and finish.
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
        predicate: Option<LogPredicate>,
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
                predicate,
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
    /// heartbeats: it must not keep the stream open once the hub drops the
    /// subscriber (at shutdown).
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

    /// Queue an applied batch for the fan-out thread, without blocking: a
    /// batch that does not fit the queue is dropped (each entry counted
    /// once as dropped).
    pub(crate) fn publish(&self, entries: Vec<LogEntry>, timestamp_unit: TimestampUnit) {
        if self.active.load(Ordering::Relaxed) == 0 || entries.is_empty() {
            return;
        }
        let bytes = entries
            .iter()
            .map(crate::storage::queued_entry_bytes)
            .sum::<usize>();
        let count = entries.len() as u64;
        let queued = self.fanout_bytes.fetch_add(bytes, Ordering::Relaxed);
        let sent = queued.saturating_add(bytes) <= FANOUT_QUEUE_BYTES || queued == 0;
        let sent = sent
            && self
                .fanout
                .lock()
                .expect("tail fan-out lock")
                .as_ref()
                .is_some_and(|fanout| {
                    fanout
                        .try_send(FanoutBatch {
                            entries,
                            bytes,
                            timestamp_unit,
                        })
                        .is_ok()
                });
        if !sent {
            self.fanout_bytes.fetch_sub(bytes, Ordering::Relaxed);
            self.dropped.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Deliver a batch to the matching subscribers, on the fan-out thread.
    /// Rows serialize lazily: the JSON line for an entry is built at most
    /// once per batch regardless of subscriber count.
    fn deliver(&self, entries: &[LogEntry], timestamp_unit: TimestampUnit) {
        let subscribers = self.subscribers.lock().expect("tail hub lock");
        if subscribers.is_empty() {
            return;
        }
        for entry in entries {
            let Some(row) = tail_row(entry, timestamp_unit) else {
                continue;
            };
            let mut line: Option<String> = None;
            for subscriber in subscribers.iter() {
                let matched = match &subscriber.predicate {
                    None => true,
                    Some(predicate) => crate::pipeline::predicate_matches(
                        predicate,
                        &row,
                        timestamp_unit,
                        &NEVER_CANCELLED,
                    )
                    .unwrap_or(false),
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

/// The query surface's row shape (`pipeline::response_row`), built from an
/// ingest-side entry. Metadata that fails to decode yields no row rather
/// than a malformed one — the entry itself is still stored normally.
fn tail_row(entry: &LogEntry, timestamp_unit: TimestampUnit) -> Option<Value> {
    let metadata: Map<String, Value> = serde_json::from_str(&entry.metadata_json).ok()?;
    let mut object = metadata;
    object.insert(
        "_time".into(),
        Value::String(format_timestamp(entry.ts, timestamp_unit).ok()?),
    );
    object.insert("_msg".into(), Value::String(entry.message.clone()));
    object.insert("level".into(), Value::String(entry.severity.clone()));
    Some(Value::Object(object))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Closing the hub ends every stream, even one with a heartbeat, and a
    /// stream opened afterwards ends at once (#224).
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

    fn entry(message: &str) -> LogEntry {
        LogEntry {
            ts: 1,
            level: 1,
            severity: "info".into(),
            message: message.into(),
            metadata_json: "{}".into(),
        }
    }

    async fn next_line(subscription: &mut TailSubscription) -> Option<String> {
        std::future::poll_fn(|cx| subscription.poll_line(cx)).await
    }

    /// Subscribers are capped, buffers are bounded by bytes, and delivery
    /// happens off the publishing thread (#239).
    #[tokio::test]
    async fn subscribers_are_capped_and_buffers_bounded_by_bytes() {
        let hub = TailHub::new();
        let mut streams: Vec<_> = (0..MAX_SUBSCRIBERS)
            .map(|_| hub.subscribe(None).expect("under the cap"))
            .collect();
        assert!(hub.subscribe(None).is_none());
        streams.truncate(1);
        assert!(hub.subscribe(None).is_some());
        let mut stream = streams.pop().unwrap();

        // Two ~1.5 MiB lines: the first fits the empty buffer, the second
        // would pass the byte bound and is dropped.
        let big = "x".repeat(1_500_000);
        hub.publish(vec![entry(&big), entry(&big)], TimestampUnit::Microseconds);
        // Let the fan-out thread finish the batch before reading anything.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while hub.stats().1 + hub.stats().2 < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("delivered off-thread");
        let line = tokio::time::timeout(std::time::Duration::from_secs(5), next_line(&mut stream))
            .await
            .expect("delivered off-thread")
            .unwrap();
        assert!(line.len() > 1_500_000);
        assert_eq!(stream.buffered.load(Ordering::Relaxed), 0);
        let (_, sent, dropped) = hub.stats();
        assert_eq!((sent, dropped), (1, 1));

        // Once drained, the next line fits again.
        hub.publish(vec![entry("small")], TimestampUnit::Microseconds);
        let line = tokio::time::timeout(std::time::Duration::from_secs(5), next_line(&mut stream))
            .await
            .unwrap()
            .unwrap();
        assert!(line.contains("small"));
    }
}
