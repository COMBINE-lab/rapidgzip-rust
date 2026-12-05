//! Parallel decoding of gzip, zlib, and raw DEFLATE.
//!
//! `rapidgzip-core` decodes single-member and concatenated gzip, BGZF, zlib,
//! and raw DEFLATE. It follows rapidgzip's marker/window algorithm for parallel
//! decoding and uses zlib-rs as its inflate backend. Encoding is outside this
//! crate's current scope. Index construction, persistence, and decoded-output
//! seeking are available through explicit opt-in APIs.
//!
//! # Formats
//!
//! Strict [`Format::Gzip`] is the default. [`DecoderBuilder::format`] selects
//! zlib or raw DEFLATE explicitly; [`DecoderBuilder::auto_detect_format`]
//! recognizes gzip or zlib without consuming their prefix. Raw DEFLATE has no
//! identifying header and is never guessed.
//!
//! Gzip checks every member's CRC32 and ISIZE. Zlib validates CMF/FLG, enforces
//! its declared history window, and checks Adler-32. Raw DEFLATE has no
//! checksum, so success establishes structural validity and exact source
//! consumption. [`DecoderBuilder::expected_uncompressed_size`] can require an
//! exact decoded size for any format.
//!
//! # Output interfaces
//!
//! - [`Decoder::decode`] is the lower-overhead push interface, and
//!   [`Decoder::decode_path`] adds automatic regular/non-regular path routing.
//!   Both write on the calling thread, so [`std::io::Write`] need not be [`Send`].
//! - [`Decoder::reader`] and [`Decoder::open`] return an owned [`DecoderReader`]
//!   implementing [`std::io::Read`] + [`Send`]. This is suitable for parsers
//!   that take `Box<dyn Read + Send>`, including `paraseq`.
//! - [`Decoder::decode_stream`] and [`Decoder::stream_reader`] are the same two
//!   interfaces for non-seekable input; see below.
//!
//! # Example
//!
//! ```no_run
//! use rapidgzip_core::Decoder;
//! use std::io;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let decoder = Decoder::builder().decoder_threads(8).build()?;
//! let mut reader = decoder.open("reads.fastq.gz")?;
//! let control = reader.handle();
//! control.set_worker_limit(4)?;
//! io::copy(&mut reader, &mut io::sink())?;
//! let report = reader.finish()?;
//! assert!(report.member_count >= 1);
//! # Ok(())
//! # }
//! ```
//!
//! # Verification and errors
//!
//! Reaching reader EOF or receiving a successful [`DecodeReport`] means the
//! complete compressed input passed every check carried by its selected
//! container. Dropping a [`DecoderReader`] before EOF cancels the unread work;
//! call [`DecoderReader::finish`] when decoded bytes are no longer needed but
//! complete validation is.
//!
//! Decoding can emit a verified prefix before discovering later corruption or
//! an I/O failure. Previously written or read bytes are not rolled back.
//!
//! # Input and concurrency
//!
//! Compressed input implements [`ReadAt`], allowing bounded worker tasks to use
//! positional reads without a shared cursor. Implementations are supplied for
//! files on Unix and Windows, in-memory byte storage, [`std::sync::Arc`], and
//! [`Box`]. The source length and contents must remain stable during decoding.
//!
//! # Non-seekable input
//!
//! [`Decoder::decode_stream`] and [`Decoder::stream_reader`] accept any
//! [`std::io::Read`], so standard input, a FIFO, a process substitution, or a
//! socket can be decoded. [`Decoder::open`] routes non-regular paths accepted by
//! [`std::fs::File::open`], such as FIFOs and character devices, to the same
//! sequential engine.
//!
//! Validation is identical: such a source runs the same sequential zlib-rs
//! path that the parallel paths use as their authoritative fallback, sharing
//! framing, trailer checks, trailing-data detection, and output bounds. It is
//! not decoded in parallel, because every parallel path needs positional reads.
//! Telemetry retains the builder's configured worker budget while
//! reporting an effective target of one and zero spawned decoder/auxiliary
//! threads. Nothing is spooled: input memory is one
//! [`DecoderBuilder::input_page_size`] window. [`DecoderReader`] advances the
//! streaming inflater synchronously from [`std::io::Read::read`], so dropping it
//! immediately drops the source and cannot strand a thread blocked on input.
//!
//! # Worker budgets and runtime control
//!
//! [`DecoderBuilder::decoder_threads`] sets immutable per-operation headroom;
//! it is neither an eager thread count nor a promise that every input will use
//! that width. Parallel paths grow an elastic worker population from an
//! affinity-, budget-, and workload-aware bootstrap, probe wider settings only
//! when enough independent work exists, and prefer a narrower setting when its
//! measured throughput is effectively tied. Sequential and short inputs can
//! therefore use much less than the configured maximum.
//!
//! A cloned [`DecoderHandle`] remains usable after a [`DecoderReader`] moves
//! into another component. Its controls have deliberately different meanings:
//!
//! - [`DecoderHandle::set_worker_limit`] changes a hard per-operation ceiling;
//! - [`DecoderHandle::request_workers`] supplies a persistent growth floor
//!   beneath that ceiling; and
//! - when configured, [`DecoderPool::set_worker_limit`] changes the aggregate
//!   execution ceiling shared by attached operations.
//!
//! Ignoring temporary consumer backpressure, the per-operation target is
//! conceptually:
//!
//! ```text
//! min(worker_limit, max(adaptive_target, requested_workers))
//! ```
//!
//! Available tasks and an optional shared-pool grant can reduce actual
//! concurrency further. Excess workers finish their current task and retire;
//! sustained reader backpressure also reduces local admission automatically.
//! [`DecoderStats`] separates configured headroom, application policy, the
//! adaptive target, pool-limited admission, executing tasks, and live threads.
//! Its snapshots are instantaneous rather than high-water measurements.
//!
//! # Shared decode budgets
//!
//! [`DecoderPool`] is an opt-in process-wide execution budget for applications
//! decoding several files at once. Clone one pool into each reusable
//! [`DecoderBuilder::decoder_pool`] configuration. Stable max-min spawn
//! allowances follow attached decoders' declared demand, while CPU-intensive
//! tasks acquire a fair global slot and release it before a bounded output
//! handoff would block. Completion releases reservations, and explicit demand
//! or pool-limit changes redistribute them immediately. Without a pool, the
//! existing private elastic-worker behavior is unchanged.
//!
//! ```no_run
//! use rapidgzip_core::{Decoder, DecoderPool};
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let pool = DecoderPool::builder().workers(16).build()?;
//! let decoder = Decoder::builder()
//!     .decoder_threads(16)
//!     .decoder_pool(pool.clone())
//!     .build()?;
//! let reader = decoder.open("reads.fastq.gz")?;
//! let control = reader.handle();
//! control.request_workers(8)?;
//! pool.set_worker_limit(12)?;
//! # drop(reader);
//! # Ok(())
//! # }
//! ```
//!
//! [`DecoderHandle::request_workers`] sets a persistent growth floor distinct
//! from the hard ceiling set by [`DecoderHandle::set_worker_limit`].
//! [`DecoderStats::desired_workers`] exposes demand before pool contention and
//! [`DecoderStats::pool_limited`] identifies shared-budget pressure. Algorithm
//! admission uses immutable configured capacity; a low live throttle therefore
//! cannot permanently latch an otherwise suitable input to sequential decode.
//!
//! # Structural analysis
//!
//! [`Decoder::analyze`] and [`Decoder::analyze_stream`] verify the complete
//! input while returning an [`Analysis`] of container streams, DEFLATE blocks,
//! dynamic Huffman alphabets, symbol composition, and predecessor-window use.
//! [`AnalyzeOptions`] bounds retained streams, blocks, optional gzip metadata,
//! and individual back-references. Exact aggregate reference statistics remain
//! available when detail retention is disabled or exhausted. The causal walk
//! is single-threaded and keeps only one 32 KiB decoded history window.
//!
//! # Random access
//!
//! [`Decoder::decode_with_index`] and [`Decoder::reader_with_index`] collect a
//! [`DeflateIndex`] only when requested, leaving [`DecodeReport`] small and
//! [`Copy`]. The streaming counterparts collect a coarser member-boundary index
//! while reading a forward-only source. The native format represents every
//! supported container; GZIDX, htslib BGZF `.gzi`, and gztool are gzip-family
//! formats and reject incompatible export.
//!
//! [`Decoder::decode_from_index`] and [`Decoder::reader_from_index`] reuse an
//! existing index for strict parallel full-stream decoding. Every worker must
//! reach the next checkpoint's exact compressed bit and decompressed byte
//! offsets; invalid or source-mismatched indexes never trigger an ordinary
//! fallback. The reader remains [`std::io::Read`] + [`Send`] and exposes the
//! usual runtime worker controls. Concatenated and empty gzip members and BGZF
//! `.gzi` indexes are supported without weakening whole-stream verification.
//!
//! [`IndexedReader`] implements [`std::io::Read`] + [`std::io::Seek`] over a
//! stable [`ReadAt`] source. Framing-start checkpoints permit complete gzip or
//! zlib verification; an interior checkpoint cannot authenticate bytes skipped
//! earlier because indexes do not store prefix checksum state. Raw DEFLATE has
//! no checksum to authenticate.
//!
//! # Line counting and seeking
//!
//! [`DecoderBuilder::count_lines`] optionally counts newline bytes on final
//! ordered output. The scalar result is returned in
//! [`DecodeReport::line_count`], so [`DecodeReport`] remains [`Copy`]. When the
//! same operation explicitly builds an index, each retained checkpoint and the
//! index total receive exact line metadata. [`IndexedReader::seek_to_line`]
//! then seeks to a zero-based line without scanning from the source origin.
//! Counting is disabled by default.
//!
//! # Optional `sirocco` inflate backend
//!
//! `zlib-rs` is the default inflate backend (MSRV Rust 1.88). Enabling the
//! opt-in `sirocco` Cargo feature (requires Rust 1.89+) uses the pure-Rust
//! `sirocco` decoder on unseeded inflate paths: sequential decoding without
//! index collection (gzip, raw DEFLATE, and 15-bit zlib), parallel BGZF
//! workers, and parallel dense independent-member workers. `libz-rs-sys`
//! remains in place for seeded tails, indexed decoding, `< 15`-bit zlib
//! windows, marker-admission `Z_BLOCK` probing, and CRC32/Adler-32 checksums.
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(missing_docs)]

mod analyze;
mod backend;
mod config;
mod crc32;
mod error;
mod format;
mod gzip;
mod indexed;
mod indexed_parallel;
mod inflate;
mod line;
mod pool;
mod read_at;
mod reader;
mod runtime;
mod zlib;

pub mod index;
pub mod parallel;

pub use analyze::{
    AlphabetShape, Analysis, AnalyzeOptions, Backreference, BlockAnalysis, BlockType,
    GzipHeaderFields, StreamAnalysis, StreamFooter, StreamHeader, ZlibHeaderFields,
};
pub use config::{ConfigError, Decoder, DecoderBuilder};
pub use error::{
    AnalysisCounter, AnalysisErrorKind, AnalysisResource, DecodeError, DecodeReport,
    DeflateErrorKind, GzipErrorKind, IndexDecodeError, IndexedDecodeReport, IndexingError,
    ZlibErrorKind,
};
pub use format::Format;
pub use index::{
    Checkpoint, CheckpointKind, DeflateIndex, IndexError, IndexKind, IndexOptions,
    IndexReadOptions, StoredWindow, WindowMap, WindowStorage,
};
pub use indexed::{IndexedReader, IndexedReaderError};
pub use pool::{DecoderPool, DecoderPoolConfigError, DecoderPoolLimitError, DecoderPoolStats};
pub use read_at::ReadAt;
pub use reader::{DecoderReader, IndexingDecoderReader};
pub use runtime::{
    DecoderHandle, DecoderPath, DecoderPressure, DecoderStats, WorkerLimitError, WorkerRequestError,
};
