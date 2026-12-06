//! timeless-core: the metrics storage engine, extracted from timeless_metrics'
//! tms_engine NIF crate (the rustler layer stayed behind; this is the pure
//! engine: series registry, partition buffers, pco chunk codec, persistence,
//! queries, and the Prometheus text parser).
//!
//! Origin: tms_engine/src/lib.rs lines 1-2443 (extracted 2026-07-22).
//! The Elixir repo's crate is intentionally untouched; rewiring it to depend
//! on this crate is a later, post-publication step.

// These public tuple-shaped query contracts and explicit kernel parameters are
// established storage-waist APIs. Changing them just to shorten their Rust
// type spelling would be a compatibility change, not a lint cleanup.
#![allow(clippy::type_complexity, clippy::too_many_arguments)]

pub mod blocks;
#[doc(hidden)]
pub mod chunk_codec;
mod engine;
mod prom_text;
pub mod rollup;
pub mod spans;
pub mod store;
pub mod waist;

pub use blocks::{
    canonical_severity, level_from_name, level_name, BlockEngine, BlockEngineConfig, BlockLoc,
    BlockMeta, BlockStore, EncodedBlock, LogEntry, LogProjection, LogQuery,
    LogQueryExecutionReport, LogQueryOrder, LogQueryStream, MemBlockStore,
};
pub use engine::*;
pub use rollup::{
    decode_rollup_payload, encode_rollup_payload, parse_ladder, rollup_buckets, RollupBucket,
    RollupTier, ENC_ROLLUP_V1,
};
pub use spans::{
    build_span_attribute_blooms, encode_span_attribute_indexes, kind_from_name, kind_name,
    parse_span_attribute_indexes, span_attribute_bloom_checksum, status_from_name, status_name,
    validate_span_attribute_bloom, EncodedSpanBlock, MemSpanStore, SpanAttributeBloom,
    SpanAttributeFilter, SpanAttributeIndex, SpanAttributeScope, SpanBlockEngine, SpanBlockStore,
    SpanColumnMask, SpanDecodeProfile, SpanDurationBounds, SpanEngineConfig, SpanEntry, SpanQuery,
    SpanQueryOrder, SpanQueryStream, TraceBucketStat, MAX_SPAN_ATTRIBUTE_INDEXES,
    SPAN_ATTRIBUTE_BLOOM_BYTES, SPAN_ATTRIBUTE_BLOOM_HASHES, SPAN_ATTRIBUTE_BLOOM_VERSION,
};
pub use store::{
    ChunkBytes, ChunkIdentity, ChunkLoc, ChunkMeta, ChunkStore, EncodedChunk, EncodedRollupChunk,
    MemFault, MemStore, ResolvedSeries, RollupLateMark, SeriesSpan, StoredChunk, StoredRollupChunk,
    StoredSeries,
};

pub const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");
