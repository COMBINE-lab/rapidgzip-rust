use crate::config::Config;
use crate::crc32::Crc32;
use crate::format::{self, FormatSelection};
use crate::gzip::{
    InputCursor, MemberHeader, SliceCursor, SourceCursor, StreamCursor, parse_member_header,
};
use crate::index::{
    Checkpoint, CheckpointKind, IndexCollector, IndexKind, IndexOptions, WINDOW_SIZE,
};
use crate::inflate::RawInflater;
use crate::line::count_newlines;
use crate::parallel::adaptive::AdaptiveWorkers;
use crate::parallel::admission::{
    WorkSample, effective_parallelism, screen_admits_marker, should_probe,
};
use crate::parallel::deflate::{
    ChunkOutput, Error as NativeError, FastTables, ResolvedParts,
    decode_to_estimated_boundary_unknown_reusing, find_next_structural_candidate,
};
use crate::parallel::{Symbol, Window};
use crate::runtime::{DecoderPath, ReusableTaskSlot, RuntimeState};
use crate::zlib::{self, Adler32};
use crate::{
    DecodeError, DecodeReport, DeflateErrorKind, Format, GzipErrorKind, IndexedDecodeReport,
    IndexingError, ReadAt, ZlibErrorKind,
};
use crossbeam_deque::{Injector, Steal};
use libz_rs_sys as z;
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError, TrySendError};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) trait Output {
    fn emit(&mut self, chunk: Vec<u8>) -> Result<(), DecodeError>;

    fn emit_reusable(&mut self, chunk: Vec<u8>) -> Result<Vec<u8>, DecodeError> {
        self.emit(chunk)?;
        Ok(Vec::new())
    }

    #[cfg(feature = "sirocco")]
    fn emit_slice(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        self.emit(bytes.to_vec())
    }
}

/// Decode-local state for optional newline counting.
///
/// Bytes reach this state only after marker resolution and in final output
/// order. The same state is used by the push adapters and the pull-driven
/// streaming reader so every public decode surface has identical semantics.
pub(crate) struct LineCounter {
    enabled: bool,
    emitted_bytes: u64,
    line_count: u64,
}

impl LineCounter {
    pub(crate) const fn new(enabled: bool) -> Self {
        Self {
            enabled,
            emitted_bytes: 0,
            line_count: 0,
        }
    }

    /// Returns the newline count preceding the next output byte.
    pub(crate) const fn line_count(&self) -> u64 {
        self.line_count
    }

    /// Records one final, ordered run of decoded output.
    pub(crate) fn note_output(&mut self, bytes: &[u8], collector: Option<&IndexCollector>) {
        if !self.enabled {
            return;
        }
        let newlines = collector
            .and_then(|collector| collector.note_output(self.emitted_bytes, self.line_count, bytes))
            .unwrap_or_else(|| count_newlines(bytes));
        self.emitted_bytes = self.emitted_bytes.saturating_add(bytes.len() as u64);
        self.line_count = self.line_count.saturating_add(newlines);
    }

    /// Attaches the count to a successful terminal report.
    pub(crate) fn finish_report(&self, mut report: DecodeReport) -> DecodeReport {
        if self.enabled {
            debug_assert_eq!(self.emitted_bytes, report.decompressed_bytes);
            report.line_count = Some(self.line_count);
        }
        report
    }
}

/// Counts final ordered bytes before forwarding them to another output.
struct LineCountingOutput<'a, O> {
    inner: &'a mut O,
    counter: LineCounter,
    collector: Option<&'a IndexCollector>,
}

impl<'a, O> LineCountingOutput<'a, O> {
    const fn new(inner: &'a mut O, enabled: bool, collector: Option<&'a IndexCollector>) -> Self {
        Self {
            inner,
            counter: LineCounter::new(enabled),
            collector,
        }
    }

    fn finish_report(self, report: DecodeReport) -> DecodeReport {
        self.counter.finish_report(report)
    }
}

impl<O: Output> Output for LineCountingOutput<'_, O> {
    fn emit(&mut self, chunk: Vec<u8>) -> Result<(), DecodeError> {
        self.counter.note_output(&chunk, self.collector);
        self.inner.emit(chunk)
    }

    fn emit_reusable(&mut self, chunk: Vec<u8>) -> Result<Vec<u8>, DecodeError> {
        self.counter.note_output(&chunk, self.collector);
        self.inner.emit_reusable(chunk)
    }

    #[cfg(feature = "sirocco")]
    fn emit_slice(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        self.counter.note_output(bytes, self.collector);
        self.inner.emit_slice(bytes)
    }
}

pub(crate) struct DirectOutput<'a, W> {
    writer: &'a mut W,
}

impl<'a, W> DirectOutput<'a, W> {
    pub(crate) const fn new(writer: &'a mut W) -> Self {
        Self { writer }
    }
}

impl<W: Write> Output for DirectOutput<'_, W> {
    fn emit(&mut self, chunk: Vec<u8>) -> Result<(), DecodeError> {
        self.writer
            .write_all(&chunk)
            .map_err(DecodeError::output_io)
    }

    fn emit_reusable(&mut self, mut chunk: Vec<u8>) -> Result<Vec<u8>, DecodeError> {
        self.writer
            .write_all(&chunk)
            .map_err(DecodeError::output_io)?;
        chunk.clear();
        Ok(chunk)
    }

    #[cfg(feature = "sirocco")]
    fn emit_slice(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        self.writer.write_all(bytes).map_err(DecodeError::output_io)
    }
}

pub(crate) fn resolve_cursor_format<C: InputCursor>(
    cursor: &mut C,
    selection: FormatSelection,
) -> Result<Format, DecodeError> {
    match selection {
        FormatSelection::Explicit(format) => Ok(format),
        FormatSelection::Auto => cursor
            .peek_two()?
            .and_then(format::detect)
            .ok_or(DecodeError::UnrecognizedFormat),
    }
}

fn read_zlib_header<C: InputCursor>(cursor: &mut C) -> Result<(u64, u8), DecodeError> {
    let offset = cursor.position();
    let mut bytes = [0_u8; 2];
    for byte in &mut bytes {
        let Some(&value) = cursor.available()?.first() else {
            return Err(DecodeError::InvalidZlib {
                offset,
                reason: ZlibErrorKind::Truncated,
            });
        };
        cursor.advance(1);
        *byte = value;
    }
    Ok((offset, zlib::parse_header(bytes, offset)?))
}

/// Performs complete fail-fast framing validation for a positional source.
pub(crate) fn validate_initial_source<R: ReadAt + ?Sized>(
    source: &R,
    config: &Config,
) -> Result<(), DecodeError> {
    let mut cursor = SourceCursor::new(source, config.input_page_size)?;
    match resolve_cursor_format(&mut cursor, config.format)? {
        Format::Gzip => parse_member_header(&mut cursor, true).map(|_| ()),
        Format::Zlib => read_zlib_header(&mut cursor).map(|_| ()),
        Format::RawDeflate => Ok(()),
    }
}

/// Performs best-effort fail-fast validation without consuming a stream.
pub(crate) fn validate_initial_stream<R: Read>(
    cursor: &mut StreamCursor<R>,
    config: &Config,
) -> Result<(), DecodeError> {
    // One source read preserves the constructor's best-effort contract. The
    // authoritative decoder later handles short reads until it has two bytes.
    cursor.available()?;
    let ended = cursor.stream_ended();
    let prefix = cursor.buffered();
    let format = match config.format {
        FormatSelection::Explicit(Format::RawDeflate) => return Ok(()),
        FormatSelection::Explicit(format) => format,
        FormatSelection::Auto if prefix.len() >= 2 => {
            format::detect([prefix[0], prefix[1]]).ok_or(DecodeError::UnrecognizedFormat)?
        }
        FormatSelection::Auto if ended => return Err(DecodeError::UnrecognizedFormat),
        FormatSelection::Auto => return Ok(()),
    };

    match format {
        Format::RawDeflate => Ok(()),
        Format::Zlib if prefix.len() >= 2 => {
            zlib::parse_header([prefix[0], prefix[1]], 0).map(|_| ())
        }
        Format::Zlib if ended => Err(DecodeError::InvalidZlib {
            offset: 0,
            reason: ZlibErrorKind::Truncated,
        }),
        Format::Zlib => Ok(()),
        Format::Gzip => {
            let mut buffered = SliceCursor::new(prefix);
            match parse_member_header(&mut buffered, true) {
                Ok(_) => Ok(()),
                Err(DecodeError::InvalidGzip {
                    reason: GzipErrorKind::Truncated | GzipErrorKind::UnterminatedHeaderField,
                    ..
                }) if !ended => Ok(()),
                Err(error) => Err(error),
            }
        }
    }
}

fn resolve_source_format<R: ReadAt + ?Sized>(
    source: &R,
    config: &Config,
) -> Result<Format, DecodeError> {
    let mut cursor = SourceCursor::new(source, config.input_page_size.min(256))?;
    resolve_cursor_format(&mut cursor, config.format)
}

pub(crate) fn decode_source<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let mut counted = LineCountingOutput::new(output, config.count_lines, None);
    let report = decode_source_inner(source, config, cancelled, &mut counted, runtime, None)?;
    Ok(counted.finish_report(report))
}

pub(crate) fn decode_source_with_index<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
    options: IndexOptions,
) -> Result<IndexedDecodeReport, IndexingError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let collector = IndexCollector::new(options, config.count_lines);
    let mut counted = LineCountingOutput::new(output, config.count_lines, Some(collector.as_ref()));
    let report = decode_source_inner(
        source,
        config,
        cancelled,
        &mut counted,
        runtime,
        Some(&collector),
    )?;
    let report = counted.finish_report(report);
    let index = collector.finish(
        report.compressed_bytes,
        report.decompressed_bytes,
        report.line_count,
    )?;
    Ok(IndexedDecodeReport {
        decode: report,
        index,
    })
}

fn decode_source_inner<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
    collector: Option<&Arc<IndexCollector>>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let format = resolve_source_format(source, config)?;
    if format != Format::Gzip {
        if let Some(collector) = collector {
            collector.set_kind(match format {
                Format::Zlib => IndexKind::Zlib,
                Format::RawDeflate => IndexKind::RawDeflate,
                Format::Gzip => IndexKind::Gzip,
            });
        }
        if config.decoder_threads > 1 {
            return decode_estimated(
                source,
                config,
                cancelled,
                output,
                runtime,
                collector,
                EstimatedDecode {
                    compressed_chunk_size: config.compressed_chunk_size,
                    format,
                },
            );
        }
        runtime.set_path(DecoderPath::Sequential);
        runtime.set_adaptive_target(1);
        return decode_source_sequential(source, config, cancelled, output, runtime, collector);
    }
    // BGZF block starts are normally tens of KiB apart and only their short
    // headers are needed for indexing. A small page avoids reading the
    // complete compressed payload before decoding.
    let bgzf_index = {
        let _busy = runtime.begin_pool_task();
        index_bgzf(source, config.input_page_size.min(256))?
    };
    if let Some(index) = bgzf_index {
        if let Some(collector) = collector {
            collector.set_kind(IndexKind::Bgzf);
        }
        if index.len() > 1 {
            runtime.set_path(DecoderPath::Bgzf);
            if let Some(collector) = collector {
                offer_bgzf_checkpoints(source, &index, collector)?;
            }
            return decode_bgzf_parallel(source, config, cancelled, output, &index, runtime);
        }
    }
    if config.decoder_threads > 1 {
        let stored_index = {
            let _busy = runtime.begin_pool_task();
            index_stored_stream(source, config.input_page_size.min(256))?
        };
        if let Some(index) = stored_index
            && index.tasks.len() > 1
        {
            runtime.set_path(DecoderPath::Stored);
            if let Some(collector) = collector {
                offer_stored_checkpoints(&index, collector);
            }
            return decode_stored_parallel(source, config, cancelled, output, &index, runtime);
        }
        if let Some(index) = index_independent_members(source, config, runtime)? {
            runtime.set_path(DecoderPath::DenseMembers);
            return decode_independent_members(
                source, config, cancelled, output, &index, runtime, collector,
            );
        }
        let grid_size = adjusted_compressed_chunk_size(source, config)?;
        return decode_estimated(
            source,
            config,
            cancelled,
            output,
            runtime,
            collector,
            EstimatedDecode {
                compressed_chunk_size: grid_size,
                format: Format::Gzip,
            },
        );
    }
    runtime.set_path(DecoderPath::Sequential);
    runtime.set_adaptive_target(1);
    decode_source_sequential(source, config, cancelled, output, runtime, collector)
}

fn adjusted_compressed_chunk_size<R: ReadAt + ?Sized>(
    _source: &R,
    config: &Config,
) -> Result<usize, DecodeError> {
    Ok(config.compressed_chunk_size)
}

#[derive(Clone, Copy)]
struct StoredMember {
    expected_crc: u32,
    expected_size: u32,
}

#[derive(Clone, Copy)]
struct StoredCheckpoint {
    compressed_offset_in_bits: u64,
    uncompressed_offset_in_bytes: u64,
    kind: CheckpointKind,
}

#[derive(Clone)]
struct StoredTask {
    member: usize,
    ranges: Vec<CompressedRange>,
    decoded_size: usize,
    last_in_member: bool,
}

struct StoredIndex {
    members: Vec<StoredMember>,
    tasks: Vec<StoredTask>,
    checkpoints: Vec<StoredCheckpoint>,
    compressed_size: u64,
}

fn index_stored_stream<R: ReadAt + ?Sized>(
    source: &R,
    page_size: usize,
) -> Result<Option<StoredIndex>, DecodeError> {
    let mut cursor = SourceCursor::new(source, page_size)?;
    let mut members = Vec::new();
    let mut tasks = Vec::new();
    let mut checkpoints = Vec::new();
    let mut total_decoded = 0_u64;

    while !cursor.at_end() {
        let member_number = members.len() as u64;
        let header = parse_member_header(&mut cursor, members.is_empty())?;
        let mut member_ranges = Vec::new();
        let mut decoded_size = 0_u32;
        let mut block_start = header.deflate_start;
        let mut first_block = true;
        loop {
            cursor.seek(block_start)?;
            let block_header = cursor.read_exact::<5>(block_start)?;
            let final_block = block_header[0] & 1 != 0;
            let block_type = (block_header[0] >> 1) & 0b11;
            if block_type != 0 {
                return Ok(None);
            }
            let length = u16::from_le_bytes([block_header[1], block_header[2]]);
            let complement = u16::from_le_bytes([block_header[3], block_header[4]]);
            if length != !complement {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: block_start.saturating_mul(8),
                    reason: DeflateErrorKind::InvalidData,
                });
            }
            let data_start = block_start + 5;
            let data_end = data_start.saturating_add(u64::from(length));
            if data_end > cursor.length() {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: block_start.saturating_mul(8),
                    reason: DeflateErrorKind::Truncated,
                });
            }
            checkpoints.push(StoredCheckpoint {
                compressed_offset_in_bits: block_start.saturating_mul(8),
                uncompressed_offset_in_bytes: total_decoded.saturating_add(u64::from(decoded_size)),
                kind: if first_block {
                    CheckpointKind::GzipMemberDeflate {
                        header_offset_in_bytes: header.start,
                    }
                } else {
                    CheckpointKind::DeflateBlock
                },
            });
            member_ranges.push(CompressedRange {
                start: data_start,
                end: data_end,
            });
            decoded_size = decoded_size.wrapping_add(u32::from(length));
            first_block = false;
            block_start = data_end;
            if final_block {
                break;
            }
        }

        cursor.seek(block_start)?;
        let footer = cursor.read_exact::<8>(block_start)?;
        let expected_crc = u32::from_le_bytes(footer[..4].try_into().expect("four bytes"));
        let expected_size = u32::from_le_bytes(footer[4..].try_into().expect("four bytes"));
        if expected_size != decoded_size {
            return Err(DecodeError::SizeMismatch {
                member: member_number,
                expected: expected_size,
                actual_mod32: decoded_size,
            });
        }
        let member = members.len();
        members.push(StoredMember {
            expected_crc,
            expected_size,
        });
        total_decoded = total_decoded.saturating_add(u64::from(decoded_size));

        let mut task_ranges = Vec::new();
        let mut task_size: usize = 0;
        for range in member_ranges {
            let range_size =
                usize::try_from(range.end - range.start).expect("a stored block length fits usize");
            if !task_ranges.is_empty() && task_size.saturating_add(range_size) > 4 * 1024 * 1024 {
                tasks.push(StoredTask {
                    member,
                    ranges: std::mem::take(&mut task_ranges),
                    decoded_size: task_size,
                    last_in_member: false,
                });
                task_size = 0;
            }
            task_ranges.push(range);
            task_size += range_size;
        }
        tasks.push(StoredTask {
            member,
            ranges: task_ranges,
            decoded_size: task_size,
            last_in_member: true,
        });
    }

    Ok(Some(StoredIndex {
        members,
        tasks,
        checkpoints,
        compressed_size: cursor.position(),
    }))
}

fn offer_stored_checkpoints(index: &StoredIndex, collector: &IndexCollector) {
    for point in &index.checkpoints {
        collector.offer(
            Checkpoint {
                compressed_offset_in_bits: point.compressed_offset_in_bits,
                uncompressed_offset_in_bytes: point.uncompressed_offset_in_bytes,
                kind: point.kind,
                line_offset: None,
            },
            &[],
        );
    }
}

struct StoredResult {
    index: usize,
    result: Result<Vec<u8>, DecodeError>,
}

struct StopGuard<'a>(&'a AtomicBool);

impl Drop for StopGuard<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

struct SignalledStopGuard<'a> {
    stopped: &'a AtomicBool,
    work_signal: &'a Condvar,
    runtime: &'a RuntimeState,
}

impl Drop for SignalledStopGuard<'_> {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Relaxed);
        self.work_signal.notify_all();
        self.runtime.notify_limit_waiters();
    }
}

fn send_stored_result(
    sender: &mpsc::SyncSender<StoredResult>,
    stopped: &AtomicBool,
    mut result: StoredResult,
) {
    loop {
        if stopped.load(Ordering::Relaxed) {
            return;
        }
        match sender.try_send(result) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => return,
            Err(TrySendError::Full(returned)) => {
                result = returned;
                thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_stored_worker<'scope, 'env: 'scope, R>(
    scope: &'scope thread::Scope<'scope, 'env>,
    worker_index: usize,
    source: &'env R,
    cancelled: &'env AtomicBool,
    index: &'env StoredIndex,
    queue: Arc<Injector<usize>>,
    stopped: Arc<AtomicBool>,
    available_tasks: Arc<AtomicUsize>,
    sender: mpsc::SyncSender<StoredResult>,
    adaptive_workers: Arc<AdaptiveWorkers>,
    exited_sender: mpsc::Sender<usize>,
) where
    R: ReadAt + ?Sized + 'env,
{
    scope.spawn(move || {
        let _registration = adaptive_workers.runtime.register_worker();
        loop {
            if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                break;
            }
            if !adaptive_workers.worker_enabled(worker_index) {
                if adaptive_workers.wait_until_enabled_or_retire(worker_index, &stopped) {
                    continue;
                }
                break;
            }
            let task_index = 'take_task: loop {
                match queue.steal() {
                    Steal::Success(task_index) => {
                        let remaining = available_tasks
                            .fetch_sub(1, Ordering::AcqRel)
                            .saturating_sub(1);
                        adaptive_workers.runtime.set_queued_tasks(remaining);
                        break 'take_task Some(task_index);
                    }
                    Steal::Retry => std::hint::spin_loop(),
                    Steal::Empty => {
                        if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                            let _ = exited_sender.send(worker_index);
                            return;
                        }
                        thread::park_timeout(Duration::from_millis(1));
                        if !adaptive_workers.worker_enabled(worker_index) {
                            break 'take_task None;
                        }
                    }
                }
            };
            let Some(task_index) = task_index else {
                continue;
            };
            let generation = adaptive_workers.start_work();
            let task = &index.tasks[task_index];
            let result = {
                let _busy = adaptive_workers.runtime.begin_task();
                (|| {
                    let mut decoded = Vec::with_capacity(task.decoded_size);
                    for range in &task.ranges {
                        let length = usize::try_from(range.end - range.start)
                            .expect("stored block length fits usize");
                        decoded.extend_from_slice(&read_range(source, range.start, length)?);
                    }
                    Ok(decoded)
                })()
            };
            let decoded_bytes = result.as_ref().map_or(0, Vec::len);
            adaptive_workers.observe_work(generation, decoded_bytes);
            send_stored_result(
                &sender,
                &stopped,
                StoredResult {
                    index: task_index,
                    result,
                },
            );
        }
        let _ = exited_sender.send(worker_index);
    });
}

fn decode_stored_parallel<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    index: &StoredIndex,
    runtime: &Arc<RuntimeState>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let worker_count = config.decoder_threads.min(index.tasks.len());
    let machine_parallelism = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let adaptive_workers = Arc::new(AdaptiveWorkers::new(
        worker_count,
        machine_parallelism,
        config.decoded_chunk_size.saturating_mul(4),
        index.tasks.len(),
        Arc::clone(runtime),
    ));
    let worker_pool_count = adaptive_workers.worker_pool_limit().min(worker_count);
    let task_queue = Arc::new(Injector::new());
    let stopped = Arc::new(AtomicBool::new(false));
    let available_tasks = Arc::new(AtomicUsize::new(0));
    let task_window = config
        .in_flight_chunks
        .max(config.decoder_threads)
        .min(index.tasks.len());
    for task_index in 0..task_window {
        task_queue.push(task_index);
    }
    available_tasks.store(task_window, Ordering::Relaxed);
    runtime.set_queued_tasks(task_window);
    let (sender, receiver) = mpsc::sync_channel::<StoredResult>(task_window);
    let mut next_to_schedule = task_window;
    let mut next_to_emit = 0;
    let mut reordered = BTreeMap::new();
    let mut total_output = 0_u64;
    let mut accounting = MemberAccounting::new();

    let scoped_result = thread::scope(|scope| -> Result<(), DecodeError> {
        let _stop_on_exit = StopGuard(&stopped);
        let sender_template = sender;
        let (exited_sender, exited_receiver) = mpsc::channel();
        let mut live_workers = vec![false; worker_pool_count];

        while next_to_emit < index.tasks.len() {
            while let Ok(worker_index) = exited_receiver.try_recv() {
                live_workers[worker_index] = false;
            }
            let spawn_target = adaptive_workers.current_limit().min(worker_pool_count);
            for (worker_index, is_live) in live_workers.iter_mut().enumerate().take(spawn_target) {
                if *is_live {
                    continue;
                }
                spawn_stored_worker(
                    scope,
                    worker_index,
                    source,
                    cancelled,
                    index,
                    Arc::clone(&task_queue),
                    Arc::clone(&stopped),
                    Arc::clone(&available_tasks),
                    sender_template.clone(),
                    Arc::clone(&adaptive_workers),
                    exited_sender.clone(),
                );
                *is_live = true;
            }
            if cancelled.load(Ordering::Relaxed) {
                stopped.store(true, Ordering::Relaxed);
                return Err(DecodeError::Cancelled);
            }
            let result = match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(result) => result,
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    stopped.store(true, Ordering::Relaxed);
                    return Err(DecodeError::WorkerPanicked);
                }
            };
            reordered.insert(result.index, result.result);
            while let Some(result) = reordered.remove(&next_to_emit) {
                let task = &index.tasks[next_to_emit];
                let decoded = result?;
                emit_accounted(
                    decoded,
                    config,
                    output,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?;
                if task.last_in_member {
                    let member = index.members[task.member];
                    let (actual_crc, actual_size) = accounting
                        .gzip_values()
                        .expect("stored path uses gzip accounting");
                    if actual_crc != member.expected_crc {
                        stopped.store(true, Ordering::Relaxed);
                        return Err(DecodeError::ChecksumMismatch {
                            member: task.member as u64,
                            expected: member.expected_crc,
                            actual: actual_crc,
                        });
                    }
                    if actual_size != member.expected_size {
                        stopped.store(true, Ordering::Relaxed);
                        return Err(DecodeError::SizeMismatch {
                            member: task.member as u64,
                            expected: member.expected_size,
                            actual_mod32: actual_size,
                        });
                    }
                    accounting = MemberAccounting::new();
                    runtime.set_member_count(task.member as u64 + 1);
                }
                next_to_emit += 1;
                if next_to_schedule < index.tasks.len() {
                    // A worker may steal immediately after `push`, so publish
                    // the matching count first to keep its decrement valid.
                    available_tasks.fetch_add(1, Ordering::Release);
                    task_queue.push(next_to_schedule);
                    next_to_schedule += 1;
                }
            }
        }
        stopped.store(true, Ordering::Relaxed);
        Ok(())
    });
    stopped.store(true, Ordering::Relaxed);
    scoped_result?;

    let final_length = source
        .len()
        .map_err(|error| DecodeError::input_io(index.compressed_size, error))?;
    if final_length != index.compressed_size {
        return Err(DecodeError::input_io(
            index.compressed_size,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "compressed source length changed during decoding",
            ),
        ));
    }

    config.verify_expected_output(total_output)?;
    Ok(DecodeReport {
        compressed_bytes: index.compressed_size,
        decompressed_bytes: total_output,
        member_count: index.members.len() as u64,
        decoder_threads: config.decoder_threads,
        format: Format::Gzip,
        line_count: None,
    })
}

fn decode_source_sequential<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
    collector: Option<&Arc<IndexCollector>>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let mut cursor = SourceCursor::new(source, config.input_page_size)?;
    decode_members_sequential(
        &mut cursor,
        config,
        cancelled,
        output,
        0,
        0,
        config.decoder_threads,
        runtime,
        collector,
    )
}

/// Decodes a complete gzip stream from a non-seekable source.
///
/// Non-seekable input can only be read forward once, which rules out every
/// index-first path in [`decode_source`]. It therefore always runs the
/// sequential path, which needs nothing but forward reads and is already the
/// authoritative decoder the parallel paths fall back to. Framing, footer
/// verification, trailing-garbage detection, and the output limit are the same
/// code as for a positional source; only the cursor differs.
///
/// The cursor is supplied by the caller so push decoding can own it locally and
/// pull decoding can retain it inside the resumable sequential state machine.
pub(crate) fn decode_stream<R, O>(
    cursor: &mut StreamCursor<R>,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
) -> Result<DecodeReport, DecodeError>
where
    R: Read,
    O: Output,
{
    runtime.set_path(DecoderPath::Sequential);
    runtime.set_adaptive_target(1);
    let mut counted = LineCountingOutput::new(output, config.count_lines, None);
    let report = decode_members_sequential(
        cursor,
        config,
        cancelled,
        &mut counted,
        0,
        0,
        config.decoder_threads,
        runtime,
        None,
    )?;
    Ok(counted.finish_report(report))
}

/// Decodes a forward-only selected stream while collecting a seek index.
pub(crate) fn decode_stream_with_index<R, O>(
    cursor: &mut StreamCursor<R>,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
    options: IndexOptions,
) -> Result<IndexedDecodeReport, IndexingError>
where
    R: Read,
    O: Output,
{
    runtime.set_path(DecoderPath::Sequential);
    runtime.set_adaptive_target(1);
    let collector = IndexCollector::new(options, config.count_lines);
    let mut counted = LineCountingOutput::new(output, config.count_lines, Some(collector.as_ref()));
    let report = decode_members_sequential(
        cursor,
        config,
        cancelled,
        &mut counted,
        0,
        0,
        config.decoder_threads,
        runtime,
        Some(&collector),
    )?;
    let report = counted.finish_report(report);
    let index = collector.finish(
        report.compressed_bytes,
        report.decompressed_bytes,
        report.line_count,
    )?;
    Ok(IndexedDecodeReport {
        decode: report,
        index,
    })
}

/// One increment of a sequential decode.
///
/// The pull reader and the push decoder use the same resumable engine. Keeping
/// the state transition below the output adapter ensures that format
/// resolution, framing, checksums, DEFLATE errors, and output bounds cannot
/// diverge between the two public streaming APIs.
pub(crate) enum SequentialItem {
    Chunk(Vec<u8>),
    Finished(DecodeReport),
}

enum StreamChecksum {
    Crc32(Crc32),
    Adler32(Adler32),
    None,
}

impl StreamChecksum {
    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Crc32(checksum) => checksum.update(bytes),
            Self::Adler32(checksum) => checksum.update(bytes),
            Self::None => {}
        }
    }
}

#[cfg(feature = "sirocco")]
fn sirocco_error_kind(error: sirocco::inflate::Error) -> DeflateErrorKind {
    match error {
        sirocco::inflate::Error::Truncated => DeflateErrorKind::Truncated,
        _ => DeflateErrorKind::InvalidData,
    }
}

#[cfg(feature = "sirocco")]
struct SiroccoStream {
    decoder: Box<sirocco::inflate::Decoder>,
    buf: Vec<u8>,
    full: bool,
}

#[cfg(feature = "sirocco")]
impl SiroccoStream {
    const MAX_STEP: usize = 256 * 1024;

    fn new(chunk_size: usize) -> Self {
        let step = chunk_size.clamp(1, Self::MAX_STEP);
        let len = WINDOW_SIZE
            .saturating_add(step)
            .max(sirocco::inflate::MIN_BUFFER_LEN);
        Self {
            decoder: Box::new(sirocco::inflate::Decoder::new(sirocco::Format::Deflate)),
            buf: vec![0_u8; len],
            full: false,
        }
    }

    fn reset(&mut self) {
        self.decoder.reset();
        self.full = false;
    }
}

enum SequentialInflater {
    Zlib(RawInflater),
    #[cfg(feature = "sirocco")]
    Sirocco(SiroccoStream),
}

impl SequentialInflater {
    fn as_zlib_mut(&mut self) -> &mut RawInflater {
        match self {
            Self::Zlib(inflater) => inflater,
            #[cfg(feature = "sirocco")]
            Self::Sirocco(_) => unreachable!("expected zlib inflater"),
        }
    }

    fn as_zlib(&self) -> &RawInflater {
        match self {
            Self::Zlib(inflater) => inflater,
            #[cfg(feature = "sirocco")]
            Self::Sirocco(_) => unreachable!("expected zlib inflater"),
        }
    }
}

struct SequentialStream {
    deflate_start: u64,
    inflater: SequentialInflater,
    checksum: StreamChecksum,
    output_size: u32,
    index_history: Option<Vec<u8>>,
}

fn update_index_history(history: &mut Vec<u8>, decoded: &[u8]) {
    if decoded.len() >= WINDOW_SIZE {
        history.clear();
        history.extend_from_slice(&decoded[decoded.len() - WINDOW_SIZE..]);
        return;
    }
    let overflow = history
        .len()
        .saturating_add(decoded.len())
        .saturating_sub(WINDOW_SIZE);
    if overflow != 0 {
        history.drain(..overflow);
    }
    history.extend_from_slice(decoded);
}

enum SequentialState {
    Resolve,
    GzipHeader,
    ZlibHeader,
    RawDeflateStart,
    Inflating(SequentialStream),
    FinishStream {
        checksum: StreamChecksum,
        output_size: u32,
    },
    Failed(DecodeError),
    Finished(DecodeReport),
}

/// Resumable form of the authoritative sequential decoder.
///
/// Unlike the parallel reader coordinator, this value owns no thread. A
/// non-seekable source is read only when [`SequentialDecoder::next_chunk`] is
/// called, so dropping the public reader also drops a blocked-capable source
/// immediately instead of detaching a coordinator that may never wake up.
pub(crate) struct SequentialDecoder<C> {
    cursor: C,
    config: Config,
    total_output: u64,
    member_count: u64,
    decoder_threads: usize,
    runtime: Arc<RuntimeState>,
    collector: Option<Arc<IndexCollector>>,
    format: Option<Format>,
    state: SequentialState,
    #[cfg(feature = "sirocco")]
    sirocco_scratch: Option<SiroccoStream>,
}

// SAFETY:
// - `SequentialDecoder` exclusively owns its inflater and cursor, and every
//   mutation requires `&mut self`, so decoding cannot occur concurrently.
// - zlib-rs inflate state is not attached to the initializing thread.
// - this state machine clears borrowed `next_in` and `next_out` pointers after
//   every inflate call, before it can yield or be moved between threads.
// - `C: Send` proves the only remaining externally supplied state can move.
unsafe impl<C: Send> Send for SequentialDecoder<C> {}

impl<C: InputCursor> SequentialDecoder<C> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        cursor: C,
        config: &Config,
        total_output: u64,
        member_count: u64,
        decoder_threads: usize,
        runtime: &Arc<RuntimeState>,
        collector: Option<&Arc<IndexCollector>>,
    ) -> Self {
        runtime.set_path(DecoderPath::Sequential);
        runtime.set_adaptive_target(1);
        Self {
            cursor,
            config: config.clone(),
            total_output,
            member_count,
            decoder_threads,
            runtime: Arc::clone(runtime),
            collector: collector.cloned(),
            format: None,
            state: SequentialState::Resolve,
            #[cfg(feature = "sirocco")]
            sirocco_scratch: None,
        }
    }

    fn take_inflater(&mut self, window_bits: u8) -> Result<SequentialInflater, DecodeError> {
        #[cfg(feature = "sirocco")]
        if self.collector.is_none() && window_bits == 15 {
            let mut stream = self
                .sirocco_scratch
                .take()
                .unwrap_or_else(|| SiroccoStream::new(self.config.decoded_chunk_size));
            stream.reset();
            return Ok(SequentialInflater::Sirocco(stream));
        }
        Ok(SequentialInflater::Zlib(RawInflater::new_with_window_bits(
            window_bits,
        )?))
    }

    fn finish_report(&mut self, format: Format) -> Result<DecodeReport, DecodeError> {
        self.config.verify_expected_output(self.total_output)?;
        self.cursor.verify_source_unchanged()?;
        let report = DecodeReport {
            compressed_bytes: self.cursor.position(),
            decompressed_bytes: self.total_output,
            member_count: self.member_count,
            decoder_threads: self.decoder_threads,
            format,
            line_count: None,
        };
        self.state = SequentialState::Finished(report);
        Ok(report)
    }

    fn step_zlib_inflating(
        &mut self,
        mut stream: SequentialStream,
        decoded: &mut Vec<u8>,
    ) -> Result<(), DecodeError> {
        let inflater = stream.inflater.as_zlib_mut();
        let (input_pointer, input_length) = {
            let input = self.cursor.available()?;
            if input.is_empty() {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: self.cursor.position().saturating_mul(8),
                    reason: DeflateErrorKind::Truncated,
                });
            }
            (input.as_ptr(), input.len().min(u32::MAX as usize))
        };
        if decoded.capacity() < self.config.decoded_chunk_size {
            decoded.reserve_exact(self.config.decoded_chunk_size - decoded.capacity());
        }

        inflater.stream.next_in = input_pointer;
        inflater.stream.avail_in = input_length as u32;
        inflater.stream.next_out = decoded.spare_capacity_mut().as_mut_ptr().cast::<u8>();
        inflater.stream.avail_out = decoded.capacity() as u32;
        let input_before = inflater.stream.avail_in;
        let output_before = inflater.stream.avail_out;

        // SAFETY:
        // - `inflater.stream` is initialized and uniquely borrowed.
        // - `next_in/avail_in` describe the cursor's stable current window.
        // - `next_out/avail_out` describe the uniquely owned spare
        //   capacity of `decoded`; the returned count is checked below.
        let status = unsafe {
            z::inflate(
                &mut inflater.stream,
                if self.collector.is_some() {
                    z::Z_BLOCK
                } else {
                    z::Z_NO_FLUSH
                },
            )
        };

        let consumed =
            usize::try_from(input_before - inflater.stream.avail_in).expect("zlib uInt fits usize");
        let produced = usize::try_from(output_before - inflater.stream.avail_out)
            .expect("zlib uInt fits usize");
        let data_type = inflater.stream.data_type;
        // Do not retain borrowed pointers while the resumable
        // inflater is idle or moved to another thread.
        inflater.stream.next_in = std::ptr::null();
        inflater.stream.avail_in = 0;
        inflater.stream.next_out = std::ptr::null_mut();
        inflater.stream.avail_out = 0;
        self.cursor.advance(consumed);
        // SAFETY: zlib can reduce `avail_out` only after initializing
        // those bytes, so exactly the first `produced` bytes are live.
        unsafe { decoded.set_len(produced) };

        if !decoded.is_empty() {
            self.total_output = self
                .config
                .checked_output_total(self.total_output, decoded.len())?;
            stream.output_size = stream.output_size.wrapping_add(decoded.len() as u32);
            stream.checksum.update(decoded);
            if let Some(history) = stream.index_history.as_mut() {
                update_index_history(history, decoded);
            }
        }

        if status != z::Z_STREAM_END
            && data_type & 0x80 != 0
            && data_type & 0x40 == 0
            && let (Some(collector), Some(history)) =
                (&self.collector, stream.index_history.as_ref())
            && history.len() == WINDOW_SIZE
        {
            let unused_bits = u64::try_from(data_type & 0x3f)
                .expect("the low six data_type bits are non-negative");
            let boundary = self
                .cursor
                .position()
                .saturating_mul(8)
                .saturating_sub(unused_bits);
            collector.offer(
                Checkpoint {
                    compressed_offset_in_bits: boundary,
                    uncompressed_offset_in_bytes: self.total_output,
                    kind: CheckpointKind::DeflateBlock,
                    line_offset: None,
                },
                history,
            );
        }

        let reached_stream_end =
            status == z::Z_STREAM_END || (self.collector.is_some() && data_type & 0xc0 == 0xc0);
        let transition = match status {
            _ if reached_stream_end => Ok(SequentialState::FinishStream {
                checksum: stream.checksum,
                output_size: stream.output_size,
            }),
            z::Z_OK => {
                if consumed == 0 && produced == 0 {
                    Err(DecodeError::InvalidDeflate {
                        bit_offset: self.cursor.position().saturating_mul(8),
                        reason: DeflateErrorKind::Stalled,
                    })
                } else {
                    Ok(SequentialState::Inflating(stream))
                }
            }
            z::Z_BUF_ERROR if consumed > 0 || produced > 0 => {
                Ok(SequentialState::Inflating(stream))
            }
            z::Z_BUF_ERROR => Err(DecodeError::InvalidDeflate {
                bit_offset: self.cursor.position().saturating_mul(8),
                reason: DeflateErrorKind::Truncated,
            }),
            z::Z_NEED_DICT => Err(DecodeError::InvalidDeflate {
                bit_offset: stream.deflate_start.saturating_mul(8),
                reason: DeflateErrorKind::UnexpectedDictionary,
            }),
            z::Z_DATA_ERROR => {
                let _diagnostic = stream.inflater.as_zlib().message();
                Err(DecodeError::InvalidDeflate {
                    bit_offset: self.cursor.position().saturating_mul(8),
                    reason: DeflateErrorKind::InvalidData,
                })
            }
            other => Err(DecodeError::InvalidDeflate {
                bit_offset: self.cursor.position().saturating_mul(8),
                reason: DeflateErrorKind::BackendStatus(other),
            }),
        };

        match transition {
            Ok(next) => self.state = next,
            Err(error) if !decoded.is_empty() => {
                self.state = SequentialState::Failed(error);
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    #[cfg(feature = "sirocco")]
    fn step_sirocco_inflating(
        &mut self,
        mut stream: SequentialStream,
        mut on_output: impl FnMut(&[u8]) -> Result<(), DecodeError>,
    ) -> Result<bool, DecodeError> {
        let SequentialInflater::Sirocco(mut sirocco) = stream.inflater else {
            unreachable!("step_sirocco_inflating called with non-sirocco inflater");
        };
        if sirocco.full {
            sirocco.decoder.make_room(&mut sirocco.buf);
            sirocco.full = false;
        }
        let input = self.cursor.available()?;
        let end_of_input = input.is_empty();
        let progress = sirocco
            .decoder
            .decompress(input, &mut sirocco.buf, end_of_input)
            .map_err(|error| DecodeError::InvalidDeflate {
                bit_offset: self.cursor.position().saturating_mul(8),
                reason: sirocco_error_kind(error),
            })?;
        let consumed = progress.consumed;
        let done = progress.done;
        let full = progress.full;
        let produced = progress.output.len();
        self.cursor.advance(consumed);

        if produced != 0 {
            self.total_output = self
                .config
                .checked_output_total(self.total_output, produced)?;
            stream.output_size = stream.output_size.wrapping_add(produced as u32);
            stream.checksum.update(progress.output);
            on_output(progress.output)?;
        }

        sirocco.full = full;
        if done {
            self.sirocco_scratch = Some(sirocco);
            self.state = SequentialState::FinishStream {
                checksum: stream.checksum,
                output_size: stream.output_size,
            };
        } else if consumed == 0 && produced == 0 && !full {
            return Err(DecodeError::InvalidDeflate {
                bit_offset: self.cursor.position().saturating_mul(8),
                reason: if end_of_input {
                    DeflateErrorKind::Truncated
                } else {
                    DeflateErrorKind::Stalled
                },
            });
        } else {
            stream.inflater = SequentialInflater::Sirocco(sirocco);
            self.state = SequentialState::Inflating(stream);
        }
        Ok(produced != 0)
    }

    fn step_non_inflating(
        &mut self,
        state: SequentialState,
    ) -> Result<Option<DecodeReport>, DecodeError> {
        match state {
            SequentialState::Resolve => {
                let format = resolve_cursor_format(&mut self.cursor, self.config.format)?;
                self.format = Some(format);
                if let Some(collector) = &self.collector {
                    collector.set_kind(match format {
                        Format::Gzip => IndexKind::Gzip,
                        Format::Zlib => IndexKind::Zlib,
                        Format::RawDeflate => IndexKind::RawDeflate,
                    });
                }
                self.state = match format {
                    Format::Gzip => SequentialState::GzipHeader,
                    Format::Zlib => SequentialState::ZlibHeader,
                    Format::RawDeflate => SequentialState::RawDeflateStart,
                };
            }
            SequentialState::GzipHeader => {
                if self.cursor.is_at_end()? {
                    if self.member_count == 0 {
                        return Err(DecodeError::InvalidGzip {
                            offset: 0,
                            reason: GzipErrorKind::BadMagic,
                        });
                    }
                    return Ok(Some(self.finish_report(Format::Gzip)?));
                }

                let header = parse_member_header(&mut self.cursor, self.member_count == 0)?;
                debug_assert!(header.start <= header.deflate_start);
                debug_assert_eq!(header.deflate_start, self.cursor.position());
                let _observed_bgzf_size = header.bgzf_block_size;
                if let Some(collector) = &self.collector {
                    collector.offer(
                        Checkpoint {
                            compressed_offset_in_bits: header.deflate_start.saturating_mul(8),
                            uncompressed_offset_in_bytes: self.total_output,
                            kind: CheckpointKind::GzipMemberDeflate {
                                header_offset_in_bytes: header.start,
                            },
                            line_offset: None,
                        },
                        &[],
                    );
                }
                let inflater = self.take_inflater(15)?;
                self.state = SequentialState::Inflating(SequentialStream {
                    deflate_start: header.deflate_start,
                    inflater,
                    checksum: StreamChecksum::Crc32(Crc32::new()),
                    output_size: 0,
                    index_history: self.collector.as_ref().map(|_| Vec::new()),
                });
            }
            SequentialState::ZlibHeader => {
                let header_offset = self.cursor.position();
                let (_, window_bits) = read_zlib_header(&mut self.cursor)?;
                if let Some(collector) = &self.collector {
                    collector.offer(
                        Checkpoint {
                            compressed_offset_in_bits: header_offset.saturating_mul(8),
                            uncompressed_offset_in_bytes: self.total_output,
                            kind: CheckpointKind::ZlibHeader,
                            line_offset: None,
                        },
                        &[],
                    );
                }
                let deflate_start = self.cursor.position();
                let inflater = self.take_inflater(window_bits)?;
                self.state = SequentialState::Inflating(SequentialStream {
                    deflate_start,
                    inflater,
                    checksum: StreamChecksum::Adler32(Adler32::new()),
                    output_size: 0,
                    index_history: self.collector.as_ref().map(|_| Vec::new()),
                });
            }
            SequentialState::RawDeflateStart => {
                let deflate_start = self.cursor.position();
                if let Some(collector) = &self.collector {
                    collector.offer(
                        Checkpoint {
                            compressed_offset_in_bits: deflate_start.saturating_mul(8),
                            uncompressed_offset_in_bytes: self.total_output,
                            kind: CheckpointKind::RawDeflateStart,
                            line_offset: None,
                        },
                        &[],
                    );
                }
                let inflater = self.take_inflater(15)?;
                self.state = SequentialState::Inflating(SequentialStream {
                    deflate_start,
                    inflater,
                    checksum: StreamChecksum::None,
                    output_size: 0,
                    index_history: self.collector.as_ref().map(|_| Vec::new()),
                });
            }
            SequentialState::FinishStream {
                checksum,
                output_size,
            } => match (
                self.format.expect("format resolved before inflation"),
                checksum,
            ) {
                (Format::Gzip, StreamChecksum::Crc32(crc)) => {
                    let footer_offset = self.cursor.position();
                    let footer = self.cursor.read_exact::<8>(footer_offset)?;
                    let expected_crc =
                        u32::from_le_bytes(footer[0..4].try_into().expect("four bytes"));
                    let expected_size =
                        u32::from_le_bytes(footer[4..8].try_into().expect("four bytes"));
                    let actual_crc = crc.finish();
                    if expected_crc != actual_crc {
                        return Err(DecodeError::ChecksumMismatch {
                            member: self.member_count,
                            expected: expected_crc,
                            actual: actual_crc,
                        });
                    }
                    if expected_size != output_size {
                        return Err(DecodeError::SizeMismatch {
                            member: self.member_count,
                            expected: expected_size,
                            actual_mod32: output_size,
                        });
                    }
                    self.member_count += 1;
                    self.runtime.set_member_count(self.member_count);
                    self.state = SequentialState::GzipHeader;
                }
                (Format::Zlib, StreamChecksum::Adler32(checksum)) => {
                    let trailer_offset = self.cursor.position();
                    let mut trailer = [0_u8; 4];
                    for byte in &mut trailer {
                        let Some(&value) = self.cursor.available()?.first() else {
                            return Err(DecodeError::InvalidZlib {
                                offset: trailer_offset,
                                reason: ZlibErrorKind::Truncated,
                            });
                        };
                        self.cursor.advance(1);
                        *byte = value;
                    }
                    let expected = u32::from_be_bytes(trailer);
                    let actual = checksum.finish();
                    if expected != actual {
                        return Err(DecodeError::InvalidZlib {
                            offset: trailer_offset,
                            reason: ZlibErrorKind::ChecksumMismatch { expected, actual },
                        });
                    }
                    if !self.cursor.is_at_end()? {
                        return Err(DecodeError::InvalidZlib {
                            offset: self.cursor.position(),
                            reason: ZlibErrorKind::TrailingGarbage,
                        });
                    }
                    self.member_count = 1;
                    self.runtime.set_member_count(1);
                    return Ok(Some(self.finish_report(Format::Zlib)?));
                }
                (Format::RawDeflate, StreamChecksum::None) => {
                    if !self.cursor.is_at_end()? {
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: self.cursor.position().saturating_mul(8),
                            reason: DeflateErrorKind::TrailingGarbage,
                        });
                    }
                    self.member_count = 1;
                    self.runtime.set_member_count(1);
                    return Ok(Some(self.finish_report(Format::RawDeflate)?));
                }
                _ => unreachable!("checksum policy matches the selected format"),
            },
            SequentialState::Failed(error) => return Err(error),
            SequentialState::Finished(report) => {
                self.state = SequentialState::Finished(report);
                return Ok(Some(report));
            }
            SequentialState::Inflating(_) => {
                unreachable!("step_non_inflating does not handle Inflating");
            }
        }
        Ok(None)
    }

    /// Advances until one decoded chunk or the verified terminal report exists.
    ///
    /// `decoded` is a cleared allocation returned by the output adapter. Its
    /// capacity is reused when possible to avoid an allocation per chunk.
    pub(crate) fn next_chunk(
        &mut self,
        cancelled: &AtomicBool,
        mut decoded: Vec<u8>,
    ) -> Result<SequentialItem, DecodeError> {
        decoded.clear();
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }

            let state = std::mem::replace(&mut self.state, SequentialState::Resolve);
            match state {
                SequentialState::Inflating(stream) => match stream.inflater {
                    SequentialInflater::Zlib(_) => {
                        self.step_zlib_inflating(stream, &mut decoded)?;
                        if !decoded.is_empty() {
                            return Ok(SequentialItem::Chunk(decoded));
                        }
                    }
                    #[cfg(feature = "sirocco")]
                    SequentialInflater::Sirocco(_) => {
                        let produced = self.step_sirocco_inflating(stream, |slice| {
                            decoded.extend_from_slice(slice);
                            Ok(())
                        })?;
                        if produced {
                            return Ok(SequentialItem::Chunk(decoded));
                        }
                    }
                },
                other => {
                    if let Some(report) = self.step_non_inflating(other)? {
                        return Ok(SequentialItem::Finished(report));
                    }
                }
            }
        }
    }

    #[cfg(feature = "sirocco")]
    fn decode_direct<O: Output>(
        &mut self,
        cancelled: &AtomicBool,
        output: &mut O,
    ) -> Result<DecodeReport, DecodeError> {
        let runtime = Arc::clone(&self.runtime);
        let mut reusable = Vec::new();
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }

            let state = std::mem::replace(&mut self.state, SequentialState::Resolve);
            match state {
                SequentialState::Inflating(stream) => match stream.inflater {
                    SequentialInflater::Zlib(_) => {
                        reusable.clear();
                        {
                            let _busy = runtime.begin_pool_task();
                            self.step_zlib_inflating(stream, &mut reusable)?;
                        }
                        if !reusable.is_empty() {
                            reusable = output.emit_reusable(reusable)?;
                        }
                    }
                    SequentialInflater::Sirocco(_) => {
                        let mut busy = Some(runtime.begin_pool_task());
                        self.step_sirocco_inflating(stream, |slice| {
                            busy.take();
                            output.emit_slice(slice)
                        })?;
                    }
                },
                other => {
                    let report = {
                        let _busy = runtime.begin_pool_task();
                        self.step_non_inflating(other)?
                    };
                    if let Some(report) = report {
                        return Ok(report);
                    }
                }
            }
        }
    }
}

/// Decodes complete members beginning at a known member boundary.
///
/// The independent-member path uses this as a correctness fallback if a byte
/// sequence inside DEFLATE happened to look like a gzip header. Previously
/// emitted members remain valid, so resuming from the first uncommitted task
/// avoids both duplicate output and trusting the speculative candidate index.
///
/// The cursor is supplied by the caller, already positioned at the boundary to
/// resume from, so this drives both positional and non-seekable input.
#[allow(clippy::too_many_arguments)]
fn decode_members_sequential<C, O>(
    cursor: C,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    total_output: u64,
    member_count: u64,
    decoder_threads: usize,
    runtime: &Arc<RuntimeState>,
    collector: Option<&Arc<IndexCollector>>,
) -> Result<DecodeReport, DecodeError>
where
    C: InputCursor,
    O: Output,
{
    let mut decoder = SequentialDecoder::new(
        cursor,
        config,
        total_output,
        member_count,
        decoder_threads,
        runtime,
        collector,
    );
    #[cfg(feature = "sirocco")]
    {
        decoder.decode_direct(cancelled, output)
    }
    #[cfg(not(feature = "sirocco"))]
    {
        let mut reusable = Vec::with_capacity(config.decoded_chunk_size);
        loop {
            let item = {
                let _busy = runtime.begin_pool_task();
                decoder.next_chunk(cancelled, reusable)?
            };
            match item {
                SequentialItem::Chunk(chunk) => reusable = output.emit_reusable(chunk)?,
                SequentialItem::Finished(report) => return Ok(report),
            }
        }
    }
}

const INDEPENDENT_MEMBER_SCAN_BYTES: usize = 4 * 1024 * 1024;
const INDEPENDENT_MEMBER_PROBE_BYTES: u64 = 8 * 1024 * 1024;
const INDEPENDENT_MEMBER_MIN_CANDIDATES: usize = 4;
// Four amortizes result-channel and coordinator work on tiny members without
// making a worker task so large that it starves peers or retains large output.
const INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES: usize = 4;

fn find_gzip_magic(bytes: &[u8], candidate_limit: usize, candidates: &mut Vec<usize>) {
    candidates.clear();
    let candidate_limit = candidate_limit.min(bytes.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        // SAFETY: runtime detection proves AVX2 is available. The helper
        // bounds every unaligned load against `candidate_limit`, which the
        // caller has already bounded by `bytes.len()`.
        unsafe { find_gzip_magic_avx2(bytes, candidate_limit, candidates) };
        return;
    }
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("neon") {
        // SAFETY: runtime detection proves NEON is available. The helper
        // bounds every 16-byte load against the input slice and stores only
        // into a live local lane array.
        unsafe { find_gzip_magic_neon(bytes, candidate_limit, candidates) };
        return;
    }
    find_gzip_magic_scalar(bytes, candidate_limit, candidates);
}

fn find_gzip_magic_scalar(bytes: &[u8], candidate_limit: usize, candidates: &mut Vec<usize>) {
    for (relative, &byte) in bytes.iter().take(candidate_limit).enumerate() {
        if byte == 0x1F {
            candidates.push(relative);
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn find_gzip_magic_avx2(bytes: &[u8], candidate_limit: usize, candidates: &mut Vec<usize>) {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_movemask_epi8, _mm256_set1_epi8,
    };

    let needle = _mm256_set1_epi8(0x1F);
    let mut offset = 0_usize;
    while offset.saturating_add(32) <= candidate_limit {
        // SAFETY: `offset + 32 <= candidate_limit <= bytes.len()`, and the
        // unaligned intrinsic imposes no alignment requirement.
        let input = unsafe { _mm256_loadu_si256(bytes.as_ptr().add(offset).cast::<__m256i>()) };
        let mut mask = _mm256_movemask_epi8(_mm256_cmpeq_epi8(input, needle)) as u32;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            candidates.push(offset + lane);
            mask &= mask - 1;
        }
        offset += 32;
    }
    for (relative, &byte) in bytes.iter().enumerate().take(candidate_limit).skip(offset) {
        if byte == 0x1F {
            candidates.push(relative);
        }
    }
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn find_gzip_magic_neon(bytes: &[u8], candidate_limit: usize, candidates: &mut Vec<usize>) {
    use std::arch::aarch64::{vceqq_u8, vdupq_n_u8, vld1q_u8, vst1q_u8};

    let needle = vdupq_n_u8(0x1F);
    let mut offset = 0_usize;
    let mut lanes = [0_u8; 16];
    while offset.saturating_add(16) <= candidate_limit {
        // SAFETY: `offset + 16 <= candidate_limit <= bytes.len()`.
        let input = unsafe { vld1q_u8(bytes.as_ptr().add(offset)) };
        let matches = vceqq_u8(input, needle);
        // SAFETY: `lanes` is a live, writable 16-byte array.
        unsafe { vst1q_u8(lanes.as_mut_ptr(), matches) };
        for (lane, &matched) in lanes.iter().enumerate() {
            if matched != 0 {
                candidates.push(offset + lane);
            }
        }
        offset += 16;
    }
    for (relative, &byte) in bytes.iter().enumerate().take(candidate_limit).skip(offset) {
        if byte == 0x1F {
            candidates.push(relative);
        }
    }
}

struct IndependentMemberIndex {
    headers: Vec<MemberHeader>,
    scan_start: u64,
    compressed_size: u64,
    average_probe_spacing: u64,
}

/// A bounded group of neighboring header candidates assigned to one worker.
///
/// Candidates are not trusted merely because they share a task. The worker
/// still inflates and authenticates each one separately and only combines
/// output when the preceding member's verified end is exactly the following
/// candidate's start.
struct IndependentMemberTask {
    headers: [MemberHeader; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
    header_count: usize,
}

impl IndependentMemberTask {
    fn new() -> Self {
        Self {
            headers: [MemberHeader {
                start: 0,
                deflate_start: 0,
                bgzf_block_size: None,
            }; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
            header_count: 0,
        }
    }

    fn push(&mut self, header: MemberHeader) {
        debug_assert!(self.header_count < self.headers.len());
        self.headers[self.header_count] = header;
        self.header_count += 1;
    }

    fn headers(&self) -> &[MemberHeader] {
        &self.headers[..self.header_count]
    }
}

struct IndependentMemberTaskBuilder {
    task: IndependentMemberTask,
    target_compressed_span: u64,
    maximum_candidates: usize,
}

impl IndependentMemberTaskBuilder {
    fn new(target_compressed_span: usize, maximum_candidates: usize) -> Self {
        Self {
            task: IndependentMemberTask::new(),
            target_compressed_span: target_compressed_span as u64,
            maximum_candidates: maximum_candidates.clamp(1, INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES),
        }
    }

    fn push(&mut self, header: MemberHeader) -> Option<IndependentMemberTask> {
        let should_flush = self.task.headers().first().is_some_and(|first| {
            self.task.header_count >= self.maximum_candidates
                || header.start.saturating_sub(first.start) >= self.target_compressed_span
        });
        let completed = should_flush.then(|| self.take());
        self.task.push(header);
        completed
    }

    fn finish(mut self) -> Option<IndependentMemberTask> {
        (self.task.header_count != 0).then(|| self.take())
    }

    fn take(&mut self) -> IndependentMemberTask {
        std::mem::replace(&mut self.task, IndependentMemberTask::new())
    }
}

fn batch_independent_headers(
    headers: &[MemberHeader],
    target_compressed_span: usize,
    maximum_candidates: usize,
) -> Vec<IndependentMemberTask> {
    let mut builder = IndependentMemberTaskBuilder::new(target_compressed_span, maximum_candidates);
    let mut tasks = Vec::new();
    for &header in headers {
        if let Some(task) = builder.push(header) {
            tasks.push(task);
        }
    }
    if let Some(task) = builder.finish() {
        tasks.push(task);
    }
    tasks
}

fn independent_member_task_span(
    probe_bytes: u64,
    configured_span: usize,
    worker_count: usize,
) -> usize {
    // Seed at least two task waves from the prefix probe. The configured grid
    // remains the upper bound, while the floor avoids bookkeeping-sized tasks
    // on machines with very large affinity masks.
    let desired_initial_tasks = worker_count.saturating_mul(2).max(1) as u64;
    let parallel_span = probe_bytes.div_ceil(desired_initial_tasks);
    configured_span
        .min(usize::try_from(parallel_span).unwrap_or(configured_span))
        .max(32 * 1024)
}

fn independent_member_task_candidate_limit(
    average_probe_spacing: u64,
    configured_span: usize,
) -> usize {
    // Result collation helps only when member bookkeeping dominates inflate.
    // Preserve one-result-per-member scheduling unless the probe finds at
    // least 256 members per configured compressed work interval.
    if average_probe_spacing <= (configured_span / 256) as u64 {
        INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES
    } else {
        1
    }
}

fn scan_independent_headers<R, F>(
    source: &R,
    page_size: usize,
    mut scan_start: u64,
    scan_end: u64,
    stopped: Option<&AtomicBool>,
    runtime: &RuntimeState,
    mut found: F,
) -> Result<(), DecodeError>
where
    R: ReadAt + ?Sized,
    F: FnMut(MemberHeader),
{
    let mut header_cursor = SourceCursor::new(source, page_size.min(256))?;
    let compressed_size = header_cursor.length();
    let mut scan = Vec::new();
    let mut candidates = Vec::new();

    while scan_start < scan_end {
        if stopped.is_some_and(|stopped| stopped.load(Ordering::Relaxed)) {
            return Ok(());
        }
        // Nine bytes of forward overlap let the common ten-byte header be
        // parsed directly even when it straddles scan pages, without copying
        // a carry buffer.
        let unique_remaining = usize::try_from(scan_end - scan_start).unwrap_or(usize::MAX);
        let unique_length = unique_remaining.min(INDEPENDENT_MEMBER_SCAN_BYTES);
        let source_remaining =
            usize::try_from(compressed_size.saturating_sub(scan_start)).unwrap_or(usize::MAX);
        let read_length = source_remaining.min(unique_length.saturating_add(9));
        {
            let _busy = runtime.begin_pool_task();
            read_range_reuse(source, scan_start, read_length, &mut scan)?;
            let candidate_limit = unique_length.min(scan.len().saturating_sub(9));
            find_gzip_magic(&scan, candidate_limit, &mut candidates);
        }
        for &relative in &candidates {
            if scan[relative + 1] != 0x8B
                || scan[relative + 2] != 8
                || scan[relative + 3] & 0xE0 != 0
            {
                continue;
            }
            let candidate = scan_start.saturating_add(relative as u64);
            if candidate == 0 {
                continue;
            }
            if scan[relative + 3] == 0 {
                // Most producer-generated members have no optional fields.
                // Their remaining six fixed header bytes are metadata and
                // require no validation, so avoid one positional read and
                // parser call per member.
                found(MemberHeader {
                    start: candidate,
                    deflate_start: candidate.saturating_add(10),
                    bgzf_block_size: None,
                });
            } else {
                header_cursor.seek(candidate)?;
                match parse_member_header(&mut header_cursor, false) {
                    Ok(header) => found(header),
                    Err(error @ DecodeError::Io { .. }) => return Err(error),
                    Err(_) => {}
                }
            }
        }
        scan_start = scan_start.saturating_add(unique_length as u64);
    }
    Ok(())
}

/// Finds plausible gzip headers without treating them as authoritative.
///
/// A candidate becomes trusted only when a worker starting there reaches
/// `Z_STREAM_END`, verifies the following trailer, and the coordinator was
/// already expecting that exact start from the preceding verified member.
/// Failed or skipped candidates cannot alter output; decoding resumes
/// sequentially at the first uncommitted real member boundary when necessary.
/// This is required because gzip magic bytes are legal inside DEFLATE data.
fn index_independent_members<R: ReadAt + ?Sized>(
    source: &R,
    config: &Config,
    runtime: &RuntimeState,
) -> Result<Option<IndependentMemberIndex>, DecodeError> {
    let mut header_cursor = SourceCursor::new(source, config.input_page_size.min(256))?;
    if header_cursor.at_end() {
        return Ok(None);
    }
    let first_header = parse_member_header(&mut header_cursor, true)?;
    let compressed_size = header_cursor.length();
    let mut headers = vec![first_header];
    let probe_end = compressed_size.min(INDEPENDENT_MEMBER_PROBE_BYTES);
    scan_independent_headers(
        source,
        config.input_page_size,
        0,
        probe_end,
        None,
        runtime,
        |header| headers.push(header),
    )?;

    // Avoid a full-file scan on ordinary large members. A dense prefix is
    // sufficient evidence that exact gzip members expose finer parallel work
    // than the regular compressed grid. Remaining candidates are discovered
    // concurrently with decoding so a large reader can begin producing data.
    let average_probe_spacing = probe_end / headers.len() as u64;
    if headers.len() < INDEPENDENT_MEMBER_MIN_CANDIDATES
        || average_probe_spacing > config.compressed_chunk_size.saturating_mul(4) as u64
    {
        return Ok(None);
    }

    headers.sort_unstable_by_key(|header| header.start);
    headers.dedup_by_key(|header| header.start);
    if headers.len() < INDEPENDENT_MEMBER_MIN_CANDIDATES {
        return Ok(None);
    }

    Ok(Some(IndependentMemberIndex {
        headers,
        scan_start: probe_end,
        compressed_size,
        average_probe_spacing,
    }))
}

#[cfg(feature = "sirocco")]
struct IndependentInflater(SiroccoStream);

#[cfg(not(feature = "sirocco"))]
struct IndependentInflater(RawInflater);

impl IndependentInflater {
    fn new(output_step: usize) -> Result<Self, DecodeError> {
        #[cfg(feature = "sirocco")]
        {
            Ok(Self(SiroccoStream::new(output_step)))
        }
        #[cfg(not(feature = "sirocco"))]
        {
            let _ = output_step;
            Ok(Self(RawInflater::new()?))
        }
    }
}

fn verify_independent_member_footer<R: ReadAt + ?Sized>(
    source: &R,
    member_number: u64,
    footer_offset: u64,
    member_output: &[u8],
    compressed: &mut Vec<u8>,
) -> Result<u64, DecodeError> {
    let actual_crc = {
        let mut crc = Crc32::new();
        crc.update(member_output);
        crc.finish()
    };
    read_range_reuse(source, footer_offset, 8, compressed)?;
    let expected_crc = u32::from_le_bytes(compressed[0..4].try_into().expect("four bytes"));
    let expected_size = u32::from_le_bytes(compressed[4..8].try_into().expect("four bytes"));
    if actual_crc != expected_crc {
        return Err(DecodeError::ChecksumMismatch {
            member: member_number,
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    let actual_size = member_output.len() as u32;
    if actual_size != expected_size {
        return Err(DecodeError::SizeMismatch {
            member: member_number,
            expected: expected_size,
            actual_mod32: actual_size,
        });
    }
    Ok(footer_offset.saturating_add(8))
}

#[allow(clippy::too_many_arguments)]
fn inflate_independent_member_into<R: ReadAt + ?Sized>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    member_number: u64,
    header: MemberHeader,
    compressed_size: u64,
    inflater: &mut IndependentInflater,
    compressed: &mut Vec<u8>,
    decoded: &mut Vec<u8>,
) -> Result<u64, DecodeError> {
    let mut input_offset = header.deflate_start;
    let member_output_start = decoded.len();
    let maximum_member_output = config.decoded_chunk_size.max(16 * 1024 * 1024);
    let input_step = config.input_page_size.clamp(32 * 1024, 64 * 1024);

    #[cfg(feature = "sirocco")]
    {
        let sirocco = &mut inflater.0;
        sirocco.reset();
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }
            if input_offset >= compressed_size {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: input_offset.saturating_mul(8),
                    reason: DeflateErrorKind::Truncated,
                });
            }
            let input_length = usize::try_from(compressed_size - input_offset)
                .unwrap_or(usize::MAX)
                .min(input_step);
            read_range_reuse(source, input_offset, input_length, compressed)?;
            let is_last_chunk =
                input_offset.saturating_add(compressed.len() as u64) >= compressed_size;

            let mut relative_input = 0_usize;
            while relative_input < compressed.len() || sirocco.full {
                let member_output = decoded.len() - member_output_start;
                if member_output >= maximum_member_output {
                    return Err(DecodeError::OutputLimitExceeded {
                        limit: maximum_member_output as u64,
                    });
                }
                if sirocco.full {
                    sirocco.decoder.make_room(&mut sirocco.buf);
                    sirocco.full = false;
                }
                let progress = sirocco
                    .decoder
                    .decompress(
                        &compressed[relative_input..],
                        &mut sirocco.buf,
                        is_last_chunk,
                    )
                    .map_err(|error| DecodeError::InvalidDeflate {
                        bit_offset: input_offset.saturating_mul(8),
                        reason: sirocco_error_kind(error),
                    })?;
                let consumed = progress.consumed;
                let done = progress.done;
                let full = progress.full;
                let produced = progress.output.len();
                relative_input += consumed;
                input_offset = input_offset.saturating_add(consumed as u64);
                if member_output.saturating_add(produced) > maximum_member_output {
                    return Err(DecodeError::OutputLimitExceeded {
                        limit: maximum_member_output as u64,
                    });
                }
                if produced != 0 {
                    decoded.extend_from_slice(progress.output);
                }
                sirocco.full = full;
                if done {
                    return verify_independent_member_footer(
                        source,
                        member_number,
                        input_offset,
                        &decoded[member_output_start..],
                        compressed,
                    );
                }
                if consumed == 0 && produced == 0 && !full {
                    return Err(DecodeError::InvalidDeflate {
                        bit_offset: input_offset.saturating_mul(8),
                        reason: if is_last_chunk {
                            DeflateErrorKind::Truncated
                        } else {
                            DeflateErrorKind::Stalled
                        },
                    });
                }
            }
        }
    }

    #[cfg(not(feature = "sirocco"))]
    {
        let output_step = config.decoded_chunk_size.clamp(32 * 1024, 256 * 1024);
        let inflater = &mut inflater.0;
        inflater.reset(header.deflate_start.saturating_mul(8))?;

        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }
            if input_offset >= compressed_size {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: input_offset.saturating_mul(8),
                    reason: DeflateErrorKind::Truncated,
                });
            }
            let input_length = usize::try_from(compressed_size - input_offset)
                .unwrap_or(usize::MAX)
                .min(input_step);
            read_range_reuse(source, input_offset, input_length, compressed)?;

            let mut relative_input = 0_usize;
            while relative_input < compressed.len() {
                let member_output = decoded.len() - member_output_start;
                if member_output >= maximum_member_output {
                    return Err(DecodeError::OutputLimitExceeded {
                        limit: maximum_member_output as u64,
                    });
                }
                let wanted_output = output_step.min(maximum_member_output - member_output);
                decoded.reserve(wanted_output);
                let output_start = decoded.len();
                let spare_output = decoded.capacity() - output_start;
                let input = &compressed[relative_input..];
                let input_length = input.len().min(u32::MAX as usize);
                let output_length = spare_output
                    .min(maximum_member_output - member_output)
                    .min(u32::MAX as usize);
                inflater.stream.next_in = input.as_ptr();
                inflater.stream.avail_in = input_length as u32;
                inflater.stream.next_out = decoded.spare_capacity_mut().as_mut_ptr().cast::<u8>();
                inflater.stream.avail_out = output_length as u32;
                let input_before = inflater.stream.avail_in;
                let output_before = inflater.stream.avail_out;

                // SAFETY:
                // - the reset inflater is uniquely borrowed for this call;
                // - `next_in` covers an immutable slice that remains live and
                //   unmoved until `inflate` returns;
                // - `next_out` covers only uniquely owned spare `Vec` capacity;
                // - the initialized byte count is derived from zlib's reduction
                //   of `avail_out` before extending the vector length below.
                let status = unsafe { z::inflate(&mut inflater.stream, z::Z_NO_FLUSH) };
                let consumed = usize::try_from(input_before - inflater.stream.avail_in)
                    .expect("zlib uInt fits usize");
                let produced = usize::try_from(output_before - inflater.stream.avail_out)
                    .expect("zlib uInt fits usize");
                relative_input += consumed;
                input_offset = input_offset.saturating_add(consumed as u64);
                // SAFETY: zlib initialized exactly `produced` bytes in the spare
                // capacity supplied above, and cannot report more than that
                // capacity through `avail_out`.
                unsafe { decoded.set_len(output_start + produced) };

                match status {
                    z::Z_STREAM_END => {
                        return verify_independent_member_footer(
                            source,
                            member_number,
                            input_offset,
                            &decoded[member_output_start..],
                            compressed,
                        );
                    }
                    z::Z_OK => {
                        if consumed == 0 && produced == 0 {
                            return Err(DecodeError::InvalidDeflate {
                                bit_offset: input_offset.saturating_mul(8),
                                reason: DeflateErrorKind::Stalled,
                            });
                        }
                    }
                    z::Z_BUF_ERROR if consumed > 0 || produced > 0 => {}
                    z::Z_BUF_ERROR => {
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: input_offset.saturating_mul(8),
                            reason: DeflateErrorKind::Truncated,
                        });
                    }
                    z::Z_NEED_DICT => {
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: header.deflate_start.saturating_mul(8),
                            reason: DeflateErrorKind::UnexpectedDictionary,
                        });
                    }
                    z::Z_DATA_ERROR => {
                        let _diagnostic = inflater.message();
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: input_offset.saturating_mul(8),
                            reason: DeflateErrorKind::InvalidData,
                        });
                    }
                    other => {
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: input_offset.saturating_mul(8),
                            reason: DeflateErrorKind::BackendStatus(other),
                        });
                    }
                }
            }
        }
    }
}

/// One or more separately authenticated, exactly adjacent gzip members.
struct DecodedIndependentMembers {
    start: u64,
    end: u64,
    bytes: Vec<u8>,
    member_headers: [MemberHeader; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
    member_sizes: [usize; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
    member_count: usize,
}

impl DecodedIndependentMembers {
    fn push_member(&mut self, header: MemberHeader, size: usize) {
        debug_assert!(self.member_count < self.member_sizes.len());
        self.member_headers[self.member_count] = header;
        self.member_sizes[self.member_count] = size;
        self.member_count += 1;
    }

    fn member_count(&self) -> usize {
        self.member_count
    }

    fn member_size(&self, index: usize) -> usize {
        self.member_sizes[index]
    }

    fn member_header(&self, index: usize) -> MemberHeader {
        self.member_headers[index]
    }

    fn member_sizes(&self) -> impl Iterator<Item = usize> + '_ {
        self.member_sizes[..self.member_count].iter().copied()
    }
}

struct IndependentResult {
    start: u64,
    candidate_count: usize,
    result: Result<DecodedIndependentMembers, DecodeError>,
}

struct PendingIndependentRun {
    decoded: DecodedIndependentMembers,
}

fn send_independent_result(
    sender: &mpsc::SyncSender<IndependentResult>,
    stopped: &AtomicBool,
    mut result: IndependentResult,
    task_slot: &mut ReusableTaskSlot<'_>,
) -> bool {
    loop {
        if stopped.load(Ordering::Relaxed) {
            task_slot.release();
            return false;
        }
        match sender.try_send(result) {
            Ok(()) => return true,
            Err(TrySendError::Disconnected(_)) => {
                task_slot.release();
                return false;
            }
            Err(TrySendError::Full(returned)) => {
                task_slot.release();
                result = returned;
                thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}

fn send_finished_independent_run(
    active: &mut Option<PendingIndependentRun>,
    sender: &mpsc::SyncSender<IndependentResult>,
    stopped: &AtomicBool,
    task_slot: &mut ReusableTaskSlot<'_>,
) -> bool {
    let Some(run) = active.take() else {
        return true;
    };
    let candidate_count = run.decoded.member_count();
    send_independent_result(
        sender,
        stopped,
        IndependentResult {
            start: run.decoded.start,
            candidate_count,
            result: Ok(run.decoded),
        },
        task_slot,
    )
}

#[allow(clippy::too_many_arguments)]
fn decode_independent_task<R: ReadAt + ?Sized>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    stopped: &AtomicBool,
    compressed_size: u64,
    task: IndependentMemberTask,
    inflater: &mut IndependentInflater,
    compressed: &mut Vec<u8>,
    sender: &mpsc::SyncSender<IndependentResult>,
    task_slot: &mut ReusableTaskSlot<'_>,
) -> Option<usize> {
    let target_result_size = config
        .decoded_chunk_size
        .min(config.compressed_chunk_size / 2);
    let maximum_collatable_member_size = (target_result_size / 4).max(32 * 1024);
    let mut active = None::<PendingIndependentRun>;
    let mut decoded_bytes = 0_usize;

    for &header in task.headers() {
        if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
            return None;
        }

        if active
            .as_ref()
            .is_some_and(|run| run.decoded.end != header.start)
            && !send_finished_independent_run(&mut active, sender, stopped, task_slot)
        {
            return None;
        }

        let run = active.get_or_insert_with(|| PendingIndependentRun {
            decoded: DecodedIndependentMembers {
                start: header.start,
                end: header.start,
                bytes: Vec::new(),
                member_headers: [MemberHeader {
                    start: 0,
                    deflate_start: 0,
                    bgzf_block_size: None,
                }; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
                member_sizes: [0; INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES],
                member_count: 0,
            },
        });
        let member_output_start = run.decoded.bytes.len();
        task_slot.begin();
        let result = inflate_independent_member_into(
            source,
            config,
            cancelled,
            0,
            header,
            compressed_size,
            inflater,
            compressed,
            &mut run.decoded.bytes,
        );
        task_slot.end();
        match result {
            Ok(end) => {
                let member_size = run.decoded.bytes.len() - member_output_start;
                decoded_bytes = decoded_bytes.saturating_add(member_size);
                run.decoded.end = end;
                run.decoded.push_member(header, member_size);
                if (member_size > maximum_collatable_member_size
                    || run.decoded.bytes.len() >= target_result_size)
                    && !send_finished_independent_run(&mut active, sender, stopped, task_slot)
                {
                    return None;
                }
            }
            Err(error) => {
                run.decoded.bytes.truncate(member_output_start);
                if run.decoded.member_count() == 0 {
                    active = None;
                } else if !send_finished_independent_run(&mut active, sender, stopped, task_slot) {
                    return None;
                }
                if !send_independent_result(
                    sender,
                    stopped,
                    IndependentResult {
                        start: header.start,
                        candidate_count: 1,
                        result: Err(error),
                    },
                    task_slot,
                ) {
                    return None;
                }
            }
        }
    }

    send_finished_independent_run(&mut active, sender, stopped, task_slot).then_some(decoded_bytes)
}

#[allow(clippy::too_many_arguments)]
fn spawn_independent_worker<'scope, 'env: 'scope, R>(
    scope: &'scope thread::Scope<'scope, 'env>,
    worker_index: usize,
    source: &'env R,
    config: &'env Config,
    cancelled: &'env AtomicBool,
    compressed_size: u64,
    queue: Arc<Injector<IndependentMemberTask>>,
    stopped: Arc<AtomicBool>,
    available_tasks: Arc<AtomicUsize>,
    work_signal: Arc<(Mutex<()>, Condvar)>,
    sender: mpsc::SyncSender<IndependentResult>,
    adaptive_workers: Arc<AdaptiveWorkers>,
    exited_sender: mpsc::Sender<usize>,
) where
    R: ReadAt + ?Sized + 'env,
{
    scope.spawn(move || {
        let _registration = adaptive_workers.runtime.register_worker();
        let mut task_slot = adaptive_workers.runtime.reusable_task_slot();
        let mut inflater = None;
        let mut compressed = Vec::new();
        loop {
            if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                task_slot.release();
                break;
            }
            if !adaptive_workers.worker_enabled(worker_index) {
                task_slot.release();
                if adaptive_workers.wait_until_enabled_or_retire(worker_index, &stopped) {
                    continue;
                }
                break;
            }
            let task = 'take_task: loop {
                match queue.steal() {
                    Steal::Success(task) => {
                        let remaining = available_tasks
                            .fetch_sub(1, Ordering::AcqRel)
                            .saturating_sub(1);
                        adaptive_workers.runtime.set_queued_tasks(remaining);
                        break 'take_task Some(task);
                    }
                    Steal::Retry => std::hint::spin_loop(),
                    Steal::Empty => {
                        task_slot.release();
                        if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                            let _ = exited_sender.send(worker_index);
                            return;
                        }
                        if !adaptive_workers.worker_enabled(worker_index) {
                            break 'take_task None;
                        }
                        let (lock, signal) = &*work_signal;
                        let guard = lock.lock().expect("member work mutex poisoned");
                        let _ = signal
                            .wait_timeout_while(guard, Duration::from_millis(1), |_| {
                                available_tasks.load(Ordering::Acquire) == 0
                                    && adaptive_workers.worker_enabled(worker_index)
                                    && !stopped.load(Ordering::Relaxed)
                                    && !cancelled.load(Ordering::Relaxed)
                            })
                            .expect("member work mutex poisoned");
                    }
                }
            };
            let Some(task) = task else {
                continue;
            };
            let generation = adaptive_workers.start_work();
            if inflater.is_none() {
                let output_step = config.decoded_chunk_size.clamp(32 * 1024, 256 * 1024);
                match IndependentInflater::new(output_step) {
                    Ok(new_inflater) => inflater = Some(new_inflater),
                    Err(error) => {
                        let candidate_count = task.headers().len();
                        let start = task
                            .headers()
                            .first()
                            .expect("independent tasks are never empty")
                            .start;
                        if !send_independent_result(
                            &sender,
                            &stopped,
                            IndependentResult {
                                start,
                                candidate_count,
                                result: Err(error),
                            },
                            &mut task_slot,
                        ) {
                            let _ = exited_sender.send(worker_index);
                            return;
                        }
                        continue;
                    }
                }
            }
            let Some(decoded_bytes) = decode_independent_task(
                source,
                config,
                cancelled,
                &stopped,
                compressed_size,
                task,
                inflater
                    .as_mut()
                    .expect("the inflater was initialized immediately above"),
                &mut compressed,
                &sender,
                &mut task_slot,
            ) else {
                let _ = exited_sender.send(worker_index);
                return;
            };
            if adaptive_workers.observe_work(generation, decoded_bytes) {
                work_signal.1.notify_all();
            }
        }
        let _ = exited_sender.send(worker_index);
    });
}

enum IndependentOutcome {
    Complete,
    SequentialFallback { offset: u64 },
}

fn decode_independent_members<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    index: &IndependentMemberIndex,
    runtime: &Arc<RuntimeState>,
    collector: Option<&Arc<IndexCollector>>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let worker_count = config.decoder_threads;
    let task_compressed_span =
        independent_member_task_span(index.scan_start, config.compressed_chunk_size, worker_count);
    let task_candidate_limit = independent_member_task_candidate_limit(
        index.average_probe_spacing,
        config.compressed_chunk_size,
    );
    let initial_tasks =
        batch_independent_headers(&index.headers, task_compressed_span, task_candidate_limit);
    let estimated_candidates = usize::try_from(
        index
            .compressed_size
            .div_ceil(index.average_probe_spacing.max(1)),
    )
    .unwrap_or(usize::MAX)
    .max(index.headers.len());
    let estimated_work_items = estimated_candidates.div_ceil(task_candidate_limit.max(1));
    let machine_parallelism = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let adaptive_workers = Arc::new(AdaptiveWorkers::new(
        worker_count,
        machine_parallelism,
        config.decoded_chunk_size.saturating_mul(4),
        estimated_work_items,
        Arc::clone(runtime),
    ));
    let worker_pool_count = adaptive_workers.worker_pool_limit().min(worker_count);
    let queue = Arc::new(Injector::<IndependentMemberTask>::new());
    let stopped = Arc::new(AtomicBool::new(false));
    let available_tasks = Arc::new(AtomicUsize::new(initial_tasks.len()));
    let unresolved_candidates = Arc::new(AtomicUsize::new(index.headers.len()));
    let pending_candidates = Arc::new(AtomicUsize::new(index.headers.len()));
    let scanner_done = Arc::new(AtomicBool::new(index.scan_start >= index.compressed_size));
    let scanner_error = Arc::new(Mutex::new(None::<DecodeError>));
    let work_signal = Arc::new((Mutex::new(()), Condvar::new()));
    let scan_signal = Arc::new((Mutex::new(()), Condvar::new()));
    let pending_limit = config.in_flight_chunks.max(worker_count).max(1);
    let scan_ahead_limit = pending_limit.saturating_mul(16);
    for task in initial_tasks {
        queue.push(task);
    }
    runtime.set_queued_tasks(available_tasks.load(Ordering::Relaxed));
    let (sender, receiver) = mpsc::sync_channel::<IndependentResult>(pending_limit);
    let mut reordered = BTreeMap::new();
    let mut total_output = 0_u64;
    let mut member_count = 0_u64;
    let mut expected_start = 0_u64;

    let outcome = thread::scope(|scope| -> Result<IndependentOutcome, DecodeError> {
        let _stop_on_exit = SignalledStopGuard {
            stopped: &stopped,
            work_signal: &work_signal.1,
            runtime,
        };
        let sender_template = sender;
        let (exited_sender, exited_receiver) = mpsc::channel();
        let mut live_workers = vec![false; worker_pool_count];
        if index.scan_start < index.compressed_size {
            let queue = Arc::clone(&queue);
            let scanner_stopped = Arc::clone(&stopped);
            let available_tasks = Arc::clone(&available_tasks);
            let unresolved_candidates = Arc::clone(&unresolved_candidates);
            let pending_candidates = Arc::clone(&pending_candidates);
            let scanner_done = Arc::clone(&scanner_done);
            let scanner_error = Arc::clone(&scanner_error);
            let work_signal = Arc::clone(&work_signal);
            let scan_signal = Arc::clone(&scan_signal);
            let scanner_runtime = Arc::clone(runtime);
            scope.spawn(move || {
                let _registration =
                    scanner_runtime.register_auxiliary(crate::runtime::AuxiliaryKind::Scanner);
                let enqueue = |task: IndependentMemberTask| {
                    let candidate_count = task.headers().len();
                    while unresolved_candidates.load(Ordering::Acquire) != 0
                        && unresolved_candidates
                            .load(Ordering::Acquire)
                            .saturating_add(candidate_count)
                            > scan_ahead_limit
                        && !scanner_stopped.load(Ordering::Relaxed)
                    {
                        let (lock, signal) = &*scan_signal;
                        let guard = lock.lock().expect("member scan mutex poisoned");
                        let _ = signal
                            .wait_timeout_while(guard, Duration::from_millis(1), |_| {
                                let unresolved = unresolved_candidates.load(Ordering::Acquire);
                                unresolved != 0
                                    && unresolved.saturating_add(candidate_count) > scan_ahead_limit
                                    && !scanner_stopped.load(Ordering::Relaxed)
                            })
                            .expect("member scan mutex poisoned");
                    }
                    if scanner_stopped.load(Ordering::Relaxed) {
                        return;
                    }
                    unresolved_candidates.fetch_add(candidate_count, Ordering::AcqRel);
                    pending_candidates.fetch_add(candidate_count, Ordering::AcqRel);
                    let _guard = work_signal.0.lock().expect("member work mutex poisoned");
                    // Keep the availability count ahead of queue visibility;
                    // workers decrement only after a successful steal.
                    let queued = available_tasks.fetch_add(1, Ordering::Release) + 1;
                    queue.push(task);
                    scanner_runtime.set_queued_tasks(queued);
                    work_signal.1.notify_one();
                };
                let mut builder =
                    IndependentMemberTaskBuilder::new(task_compressed_span, task_candidate_limit);
                let result = scan_independent_headers(
                    source,
                    config.input_page_size,
                    index.scan_start,
                    index.compressed_size,
                    Some(&scanner_stopped),
                    &scanner_runtime,
                    |header| {
                        if let Some(task) = builder.push(header) {
                            enqueue(task);
                        }
                    },
                );
                match result {
                    Ok(()) => {
                        if let Some(task) = builder.finish() {
                            enqueue(task);
                        }
                    }
                    Err(error) => {
                        *scanner_error.lock().expect("member scanner mutex poisoned") = Some(error);
                    }
                }
                scanner_done.store(true, Ordering::Release);
                work_signal.1.notify_all();
            });
        }

        while expected_start < index.compressed_size {
            while let Ok(worker_index) = exited_receiver.try_recv() {
                live_workers[worker_index] = false;
            }
            let spawn_target = adaptive_workers.current_limit().min(worker_pool_count);
            for (worker_index, is_live) in live_workers.iter_mut().enumerate().take(spawn_target) {
                if *is_live {
                    continue;
                }
                spawn_independent_worker(
                    scope,
                    worker_index,
                    source,
                    config,
                    cancelled,
                    index.compressed_size,
                    Arc::clone(&queue),
                    Arc::clone(&stopped),
                    Arc::clone(&available_tasks),
                    Arc::clone(&work_signal),
                    sender_template.clone(),
                    Arc::clone(&adaptive_workers),
                    exited_sender.clone(),
                );
                *is_live = true;
            }
            runtime.set_queued_tasks(available_tasks.load(Ordering::Relaxed));
            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }
            let result = match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(result) => {
                    pending_candidates.fetch_sub(result.candidate_count, Ordering::AcqRel);
                    result
                }
                Err(RecvTimeoutError::Timeout) => {
                    if scanner_done.load(Ordering::Acquire) {
                        if let Some(error) = scanner_error
                            .lock()
                            .expect("member scanner mutex poisoned")
                            .take()
                        {
                            return Err(error);
                        }
                        if pending_candidates.load(Ordering::Acquire) == 0 {
                            stopped.store(true, Ordering::Relaxed);
                            return Ok(IndependentOutcome::SequentialFallback {
                                offset: expected_start,
                            });
                        }
                    }
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => return Err(DecodeError::WorkerPanicked),
            };
            if result.start < expected_start {
                unresolved_candidates.fetch_sub(result.candidate_count, Ordering::AcqRel);
                scan_signal.1.notify_one();
                continue;
            }
            if let Some(replaced) = reordered.insert(result.start, result) {
                unresolved_candidates.fetch_sub(replaced.candidate_count, Ordering::AcqRel);
            }

            while let Some(result) = reordered.remove(&expected_start) {
                let result_candidate_count = result.candidate_count;
                let mut decoded = match result.result {
                    Ok(decoded) => decoded,
                    Err(_) => {
                        stopped.store(true, Ordering::Relaxed);
                        return Ok(IndependentOutcome::SequentialFallback {
                            offset: expected_start,
                        });
                    }
                };
                let decoded_size = decoded
                    .member_sizes()
                    .try_fold(0_usize, |total, size| total.checked_add(size));
                if decoded.start != expected_start
                    || decoded.end <= expected_start
                    || decoded.end > index.compressed_size
                    || decoded.member_count() == 0
                    || decoded_size != Some(decoded.bytes.len())
                {
                    stopped.store(true, Ordering::Relaxed);
                    return Ok(IndependentOutcome::SequentialFallback {
                        offset: expected_start,
                    });
                }
                debug_assert_eq!(result_candidate_count, decoded.member_count());
                let mut accepted_bytes = 0_usize;
                for member_index in 0..decoded.member_count() {
                    let member_size = decoded.member_size(member_index);
                    let next_total = match config.checked_output_total(total_output, member_size) {
                        Ok(total) => total,
                        Err(error) => {
                            if accepted_bytes != 0 {
                                decoded.bytes.truncate(accepted_bytes);
                                output.emit(decoded.bytes)?;
                            }
                            return Err(error);
                        }
                    };
                    if let Some(collector) = collector {
                        let header = decoded.member_header(member_index);
                        collector.offer(
                            Checkpoint {
                                compressed_offset_in_bits: header.deflate_start.saturating_mul(8),
                                uncompressed_offset_in_bytes: total_output,
                                kind: CheckpointKind::GzipMemberDeflate {
                                    header_offset_in_bytes: header.start,
                                },
                                line_offset: None,
                            },
                            &[],
                        );
                    }
                    total_output = next_total;
                    member_count += 1;
                    runtime.set_member_count(member_count);
                    accepted_bytes += member_size;
                }
                unresolved_candidates.fetch_sub(result_candidate_count, Ordering::AcqRel);
                expected_start = decoded.end;
                if !decoded.bytes.is_empty() {
                    output.emit(decoded.bytes)?;
                }
                let mut removed_candidates = 0_usize;
                reordered.retain(|start, result| {
                    let keep = *start >= expected_start;
                    if !keep {
                        removed_candidates =
                            removed_candidates.saturating_add(result.candidate_count);
                    }
                    keep
                });
                if removed_candidates != 0 {
                    unresolved_candidates.fetch_sub(removed_candidates, Ordering::AcqRel);
                }
                scan_signal.1.notify_one();
            }
        }
        stopped.store(true, Ordering::Relaxed);
        Ok(IndependentOutcome::Complete)
    })?;
    stopped.store(true, Ordering::Relaxed);

    if let IndependentOutcome::SequentialFallback { offset } = outcome {
        let mut cursor = SourceCursor::new(source, config.input_page_size)?;
        cursor.seek(offset)?;
        return decode_members_sequential(
            &mut cursor,
            config,
            cancelled,
            output,
            total_output,
            member_count,
            config.decoder_threads,
            runtime,
            collector,
        );
    }

    let final_length = source
        .len()
        .map_err(|error| DecodeError::input_io(index.compressed_size, error))?;
    if final_length != index.compressed_size {
        return Err(DecodeError::input_io(
            index.compressed_size,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "compressed source length changed during decoding",
            ),
        ));
    }

    config.verify_expected_output(total_output)?;
    Ok(DecodeReport {
        compressed_bytes: index.compressed_size,
        decompressed_bytes: total_output,
        member_count,
        decoder_threads: config.decoder_threads,
        format: Format::Gzip,
        line_count: None,
    })
}

/// Offers one fully framed, independently decodable checkpoint per non-empty
/// BGZF block. The block footer supplies its exact decompressed contribution;
/// final index publication still waits for the parallel decoder to verify all
/// block CRC32 and ISIZE values.
fn offer_bgzf_checkpoints<R: ReadAt + ?Sized>(
    source: &R,
    ranges: &[BgzfRange],
    collector: &IndexCollector,
) -> Result<(), DecodeError> {
    let mut uncompressed = 0_u64;
    let mut footer = Vec::new();
    for range in ranges {
        let isize_offset = range.end.checked_sub(4).ok_or(DecodeError::InvalidGzip {
            offset: range.start,
            reason: GzipErrorKind::Truncated,
        })?;
        read_range_reuse(source, isize_offset, 4, &mut footer)?;
        let block_size = u32::from_le_bytes(footer[..4].try_into().expect("four bytes"));
        if block_size != 0 {
            collector.offer(
                Checkpoint {
                    compressed_offset_in_bits: range.deflate_start.saturating_mul(8),
                    uncompressed_offset_in_bytes: uncompressed,
                    kind: CheckpointKind::GzipMemberDeflate {
                        header_offset_in_bytes: range.start,
                    },
                    line_offset: None,
                },
                &[],
            );
        }
        uncompressed = uncompressed.saturating_add(u64::from(block_size));
    }
    Ok(())
}

fn read_range<R: ReadAt + ?Sized>(
    source: &R,
    offset: u64,
    length: usize,
) -> Result<Vec<u8>, DecodeError> {
    let mut bytes = Vec::new();
    read_range_reuse(source, offset, length, &mut bytes)?;
    Ok(bytes)
}

fn read_range_reuse<R: ReadAt + ?Sized>(
    source: &R,
    offset: u64,
    length: usize,
    bytes: &mut Vec<u8>,
) -> Result<(), DecodeError> {
    bytes.resize(length, 0);
    let mut filled = 0;
    while filled < length {
        let absolute = offset.saturating_add(filled as u64);
        let read = source
            .read_at(absolute, &mut bytes[filled..])
            .map_err(|error| DecodeError::input_io(absolute, error))?;
        if read == 0 {
            return Err(DecodeError::input_io(
                absolute,
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "positional source ended before its snapshotted length",
                ),
            ));
        }
        filled += read;
    }
    Ok(())
}

enum MemberAccounting {
    Gzip { crc: Crc32, size: u32 },
    Zlib(Adler32),
    Raw,
}

impl MemberAccounting {
    const fn new() -> Self {
        Self::Gzip {
            crc: Crc32::new(),
            size: 0,
        }
    }

    const fn zlib() -> Self {
        Self::Zlib(Adler32::new())
    }

    const fn raw() -> Self {
        Self::Raw
    }

    fn update(&mut self, bytes: &[u8]) {
        match self {
            Self::Gzip { crc, size } => {
                crc.update(bytes);
                *size = size.wrapping_add(bytes.len() as u32);
            }
            Self::Zlib(checksum) => checksum.update(bytes),
            Self::Raw => {}
        }
    }

    fn gzip_values(&self) -> Option<(u32, u32)> {
        match self {
            Self::Gzip { crc, size } => Some((crc.finish(), *size)),
            Self::Zlib(_) | Self::Raw => None,
        }
    }

    fn adler32(&self) -> Option<u32> {
        match self {
            Self::Zlib(checksum) => Some(checksum.finish()),
            Self::Gzip { .. } | Self::Raw => None,
        }
    }
}

fn emit_accounted<O: Output>(
    decoded: Vec<u8>,
    config: &Config,
    output: &mut O,
    accounting: &mut MemberAccounting,
    total_output: &mut u64,
    runtime: &RuntimeState,
) -> Result<(), DecodeError> {
    let next_total = config.checked_output_total(*total_output, decoded.len())?;
    *total_output = next_total;
    {
        let _busy = runtime.begin_pool_task();
        accounting.update(&decoded);
    }
    if !decoded.is_empty() {
        output.emit(decoded)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn inflate_from_block<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    start_bit: u64,
    window: &Window,
    window_bits: u8,
    accounting: &mut MemberAccounting,
    total_output: &mut u64,
    runtime: &RuntimeState,
) -> Result<u64, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let mut cursor = SourceCursor::new(source, config.input_page_size)?;
    let byte_offset = start_bit / 8;
    cursor.seek(byte_offset)?;
    let mut inflater = RawInflater::new_with_window_bits(window_bits)?;
    let skipped_bits = (start_bit % 8) as u8;
    if skipped_bits != 0 {
        let byte = cursor.read_exact::<1>(byte_offset)?[0];
        let remaining_bits = 8 - skipped_bits;
        inflater.prime(remaining_bits, byte >> skipped_bits, start_bit)?;
    }
    let allowed = 1_usize << window_bits;
    let dictionary = &window.as_slice()[window.as_slice().len().saturating_sub(allowed)..];
    inflater.set_dictionary_bytes(dictionary, start_bit)?;

    loop {
        if cancelled.load(Ordering::Relaxed) {
            return Err(DecodeError::Cancelled);
        }
        if cursor.at_end() {
            return Err(DecodeError::InvalidDeflate {
                bit_offset: cursor.position().saturating_mul(8),
                reason: DeflateErrorKind::Truncated,
            });
        }
        let (input_pointer, input_length) = {
            let input = cursor.available()?;
            (input.as_ptr(), input.len().min(u32::MAX as usize))
        };
        let mut decoded = vec![0_u8; config.decoded_chunk_size];
        inflater.stream.next_in = input_pointer;
        inflater.stream.avail_in = input_length as u32;
        inflater.stream.next_out = decoded.as_mut_ptr();
        inflater.stream.avail_out = decoded.len() as u32;
        let input_before = inflater.stream.avail_in;
        let output_before = inflater.stream.avail_out;

        let status = {
            let _busy = runtime.begin_pool_task();
            // SAFETY: identical pointer and lifetime argument to the main raw
            // inflate loop above; this stream additionally has valid primed
            // bits and a copied dictionary.
            unsafe { z::inflate(&mut inflater.stream, z::Z_NO_FLUSH) }
        };
        let consumed =
            usize::try_from(input_before - inflater.stream.avail_in).expect("zlib uInt fits usize");
        let produced = usize::try_from(output_before - inflater.stream.avail_out)
            .expect("zlib uInt fits usize");
        cursor.advance(consumed);
        decoded.truncate(produced);
        if !decoded.is_empty() {
            emit_accounted(decoded, config, output, accounting, total_output, runtime)?;
        }
        match status {
            z::Z_STREAM_END => {
                let unused_bits = u64::try_from(inflater.stream.data_type & 0x3f)
                    .expect("the low six data_type bits are non-negative");
                let end_bit = cursor
                    .position()
                    .saturating_mul(8)
                    .saturating_sub(unused_bits);
                return Ok(end_bit.div_ceil(8));
            }
            z::Z_OK if consumed != 0 || produced != 0 => {}
            z::Z_BUF_ERROR if consumed != 0 || produced != 0 => {}
            z::Z_DATA_ERROR => {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: cursor.position().saturating_mul(8),
                    reason: DeflateErrorKind::InvalidData,
                });
            }
            z::Z_NEED_DICT => {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: start_bit,
                    reason: DeflateErrorKind::UnexpectedDictionary,
                });
            }
            z::Z_OK | z::Z_BUF_ERROR => {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: cursor.position().saturating_mul(8),
                    reason: DeflateErrorKind::Stalled,
                });
            }
            other => {
                return Err(DecodeError::InvalidDeflate {
                    bit_offset: cursor.position().saturating_mul(8),
                    reason: DeflateErrorKind::BackendStatus(other),
                });
            }
        }
    }
}

struct EstimatedTask {
    search_start_bit: u64,
    search_end_bit: u64,
    estimated_stop_bit: u64,
    read_end_bit: u64,
    exact_start: bool,
}

struct NativeResult {
    index: usize,
    result: Result<crate::parallel::deflate::Chunk, NativeError>,
}

/// Coordinator-owned native results that have arrived ahead of output order.
///
/// Decode and marker-resolution work share one worker pool but publish through
/// separate bounded channels. A coordinator waiting for resolution must keep
/// draining this inbox so every worker cannot become blocked publishing native
/// work. The scheduler bounds the number of queued and in-flight decode tasks;
/// moving their completed results here therefore preserves the existing memory
/// bound without making either result channel unbounded.
struct NativeResultInbox {
    receiver: mpsc::Receiver<NativeResult>,
    pending: BTreeMap<usize, Result<crate::parallel::deflate::Chunk, NativeError>>,
}

impl NativeResultInbox {
    fn new(receiver: mpsc::Receiver<NativeResult>) -> Self {
        Self {
            receiver,
            pending: BTreeMap::new(),
        }
    }

    fn retain_from(&mut self, next_index: usize) {
        self.pending.retain(|index, _| *index >= next_index);
    }

    #[inline]
    fn offer(&mut self, result: NativeResult, next_index: usize) {
        if result.index >= next_index {
            self.pending.insert(result.index, result.result);
        }
    }

    /// Moves every currently available native result out of the bounded
    /// worker channel, discarding results made stale by a member transition.
    fn drain_available(&mut self, next_index: usize) {
        while let Ok(result) = self.receiver.try_recv() {
            self.offer(result, next_index);
        }
    }

    /// Receives one native result in task-index order.
    #[inline]
    fn receive(
        &mut self,
        next_index: usize,
        cancelled: &AtomicBool,
    ) -> Result<Result<crate::parallel::deflate::Chunk, NativeError>, DecodeError> {
        loop {
            if let Some(result) = self.pending.remove(&next_index) {
                return Ok(result);
            }
            match self.receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(result) => self.offer(result, next_index),
                Err(RecvTimeoutError::Timeout) => {
                    if cancelled.load(Ordering::Relaxed) {
                        return Err(DecodeError::Cancelled);
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(DecodeError::WorkerPanicked);
                }
            }
        }
    }

    #[cfg(test)]
    fn pending_indices(&self) -> Vec<usize> {
        self.pending.keys().copied().collect()
    }
}

struct ResolveTask {
    sequence: usize,
    predecessor: Window,
    output: ChunkOutput,
}

struct ResolveResult {
    sequence: usize,
    result: Result<ResolvedParts, crate::parallel::MarkerError>,
}

fn send_native_result(
    sender: &mpsc::SyncSender<NativeResult>,
    stopped: &AtomicBool,
    mut result: NativeResult,
) {
    loop {
        if stopped.load(Ordering::Relaxed) {
            return;
        }
        match sender.try_send(result) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => return,
            Err(TrySendError::Full(returned)) => {
                result = returned;
                thread::park_timeout(Duration::from_micros(25));
            }
        }
    }
}

fn send_resolve_result(
    sender: &mpsc::SyncSender<ResolveResult>,
    stopped: &AtomicBool,
    mut result: ResolveResult,
) {
    loop {
        if stopped.load(Ordering::Relaxed) {
            return;
        }
        match sender.try_send(result) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => return,
            Err(TrySendError::Full(returned)) => {
                result = returned;
                thread::park_timeout(Duration::from_micros(25));
            }
        }
    }
}

struct SymbolBufferPool {
    buffers: Mutex<Vec<Vec<Symbol>>>,
    max_entries: usize,
}

impl SymbolBufferPool {
    const MIN_CAPACITY: usize = 16 * 1024;
    const MAX_CAPACITY: usize = 8 * 1024 * 1024;

    fn new(max_entries: usize) -> Self {
        Self {
            buffers: Mutex::new(Vec::with_capacity(max_entries)),
            max_entries,
        }
    }

    fn take(&self) -> Vec<Symbol> {
        self.buffers
            .lock()
            .expect("symbol buffer pool mutex poisoned")
            .pop()
            .unwrap_or_default()
    }

    fn put(&self, mut buffer: Vec<Symbol>) {
        let cap = buffer.capacity();
        if !(Self::MIN_CAPACITY..=Self::MAX_CAPACITY).contains(&cap) {
            return;
        }
        buffer.clear();
        let mut buffers = self
            .buffers
            .lock()
            .expect("symbol buffer pool mutex poisoned");
        if buffers.len() < self.max_entries {
            buffers.push(buffer);
        }
    }
}

struct WorkerScratch {
    compressed: Vec<u8>,
    tables: Box<FastTables>,
    inflater: Option<RawInflater>,
}

impl WorkerScratch {
    fn new() -> Self {
        Self {
            compressed: Vec::new(),
            tables: Box::new(FastTables::new()),
            inflater: None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_estimated_worker<'scope, 'env: 'scope, R>(
    scope: &'scope thread::Scope<'scope, 'env>,
    worker_index: usize,
    source: &'env R,
    tasks: &'env [EstimatedTask],
    maximum_output: usize,
    window_bits: u8,
    queue: Arc<Injector<usize>>,
    resolve_queue: Arc<Injector<ResolveTask>>,
    sender: mpsc::SyncSender<NativeResult>,
    resolve_sender: mpsc::SyncSender<ResolveResult>,
    stopped: Arc<AtomicBool>,
    available_decode_tasks: Arc<AtomicUsize>,
    available_resolve_tasks: Arc<AtomicUsize>,
    work_signal: Arc<(Mutex<()>, Condvar)>,
    adaptive_workers: Arc<AdaptiveWorkers>,
    symbol_pool: Arc<SymbolBufferPool>,
    exited_sender: mpsc::Sender<usize>,
) where
    R: ReadAt + ?Sized + 'env,
{
    scope.spawn(move || {
        let _registration = adaptive_workers.runtime.register_worker();
        let mut scratch = WorkerScratch::new();
        let mut resolve_lut = None;
        loop {
            if stopped.load(Ordering::Relaxed) {
                break;
            }
            if !adaptive_workers.worker_enabled(worker_index) {
                if adaptive_workers.wait_until_enabled_or_retire(worker_index, &stopped) {
                    continue;
                }
                break;
            }
            match resolve_queue.steal() {
                Steal::Success(task) => {
                    available_resolve_tasks.fetch_sub(1, Ordering::AcqRel);
                    let result = {
                        let _busy = adaptive_workers.runtime.begin_task();
                        task.output
                            .resolve_parts_reusing(&task.predecessor, &mut resolve_lut)
                            .map(|(parts, symbols)| {
                                symbol_pool.put(symbols);
                                parts
                            })
                    };
                    send_resolve_result(
                        &resolve_sender,
                        &stopped,
                        ResolveResult {
                            sequence: task.sequence,
                            result,
                        },
                    );
                    continue;
                }
                Steal::Retry => {
                    std::hint::spin_loop();
                    continue;
                }
                Steal::Empty => {}
            }
            match queue.steal() {
                Steal::Success(index) => {
                    available_decode_tasks.fetch_sub(1, Ordering::AcqRel);
                    let generation = adaptive_workers.start_work();
                    let result = {
                        let _busy = adaptive_workers.runtime.begin_task();
                        let marked = if tasks[index].exact_start {
                            Vec::new()
                        } else {
                            symbol_pool.take()
                        };
                        match run_estimated_task(
                            source,
                            &tasks[index],
                            maximum_output,
                            window_bits,
                            &mut scratch,
                            marked,
                        ) {
                            Ok(chunk) => Ok(chunk),
                            Err((err, recycled)) => {
                                symbol_pool.put(recycled);
                                Err(err)
                            }
                        }
                    };
                    let decoded_bytes = result.as_ref().map_or(0, |chunk| chunk.output.len());
                    if adaptive_workers.observe_work(generation, decoded_bytes) {
                        work_signal.1.notify_all();
                    }
                    send_native_result(&sender, &stopped, NativeResult { index, result });
                    continue;
                }
                Steal::Retry => {
                    std::hint::spin_loop();
                    continue;
                }
                Steal::Empty => {}
            }
            let (lock, signal) = &*work_signal;
            let guard = lock.lock().expect("estimated work mutex poisoned");
            let _ = signal
                .wait_timeout_while(guard, Duration::from_millis(1), |_| {
                    (available_decode_tasks.load(Ordering::Acquire) == 0
                        && available_resolve_tasks.load(Ordering::Acquire) == 0
                        || !adaptive_workers.worker_enabled(worker_index))
                        && !stopped.load(Ordering::Relaxed)
                })
                .expect("estimated work mutex poisoned");
        }
        let _ = exited_sender.send(worker_index);
    });
}

struct BackendTail {
    output: Vec<u8>,
    end_bit: usize,
    reached_stream_end: bool,
}

/// Largest discontinuity that the ordered coordinator will bridge exactly.
///
/// Parallel encoders such as pigz can place a tiny empty stored or fixed block
/// between two otherwise adjacent dynamic blocks when they perform a sync
/// flush. Structural search deliberately starts only at dynamic blocks, so it
/// can skip that flush block. Keeping this limit small prevents an unrelated
/// false-positive candidate from turning a substantial part of the stream
/// into ordered coordinator work.
const MAX_EXACT_GAP_BITS: usize = 64 * 8;

/// Extra compressed input exposed to zlib-rs past an exact gap boundary.
///
/// Optimized DEFLATE implementations may read several bytes ahead even when
/// `Z_BLOCK` stops at the requested boundary. This is only input visibility;
/// [`inflate_tail`] still requires the decoded end bit to match exactly.
const EXACT_GAP_LOOKAHEAD_BYTES: u64 = 64;

#[allow(clippy::too_many_arguments)]
fn inflate_tail(
    bytes: &[u8],
    start_bit: usize,
    stop_bit: usize,
    window: &Window,
    maximum_output: usize,
    exact_stop: bool,
    window_bits: u8,
    inflater_slot: &mut Option<RawInflater>,
) -> Result<BackendTail, NativeError> {
    inflate_tail_with_capacity(
        bytes,
        start_bit,
        stop_bit,
        window,
        maximum_output,
        exact_stop,
        window_bits,
        2 * 1024 * 1024,
        inflater_slot,
    )
}

#[allow(clippy::too_many_arguments)]
fn inflate_tail_with_capacity(
    bytes: &[u8],
    start_bit: usize,
    stop_bit: usize,
    window: &Window,
    maximum_output: usize,
    exact_stop: bool,
    window_bits: u8,
    initial_output_capacity: usize,
    inflater_slot: &mut Option<RawInflater>,
) -> Result<BackendTail, NativeError> {
    let inflater = match inflater_slot.as_mut() {
        Some(existing) => {
            existing
                .reset_with_window_bits(window_bits, start_bit as u64)
                .map_err(|_| NativeError::InvalidSymbol)?;
            existing
        }
        None => inflater_slot.insert(
            RawInflater::new_with_window_bits(window_bits)
                .map_err(|_| NativeError::InvalidSymbol)?,
        ),
    };
    let byte_offset = start_bit / 8;
    let skipped_bits = (start_bit % 8) as u8;
    let mut input_position = byte_offset;
    if skipped_bits != 0 {
        let byte = *bytes.get(byte_offset).ok_or(NativeError::UnexpectedEof)?;
        inflater
            .prime(8 - skipped_bits, byte >> skipped_bits, start_bit as u64)
            .map_err(|_| NativeError::InvalidSymbol)?;
        input_position += 1;
    }
    let allowed = 1_usize << window_bits;
    let dictionary = &window.as_slice()[window.as_slice().len().saturating_sub(allowed)..];
    inflater
        .set_dictionary_bytes(dictionary, start_bit as u64)
        .map_err(|_| NativeError::InvalidDistance)?;

    // Normal grid tasks reserve 2 MiB to avoid growth and copying. Short exact
    // bridges request less because their usual output is empty, while the
    // output-limit path below still permits a highly compressed gap to grow.
    let mut output = Vec::with_capacity(initial_output_capacity.min(maximum_output));
    loop {
        let input = bytes
            .get(input_position..)
            .ok_or(NativeError::UnexpectedEof)?;
        if input.is_empty() {
            return Err(NativeError::UnexpectedEof);
        }
        let input_length = input.len().min(u32::MAX as usize);
        let remaining = maximum_output.saturating_sub(output.len());
        let reserve = remaining.clamp(1, 256 * 1024);
        output.reserve(reserve);
        let old_output_length = output.len();
        let spare = output.spare_capacity_mut();
        let output_length = spare.len().min(u32::MAX as usize);
        inflater.stream.next_in = input.as_ptr();
        inflater.stream.avail_in = input_length as u32;
        inflater.stream.next_out = spare.as_mut_ptr().cast::<u8>();
        inflater.stream.avail_out = output_length as u32;
        let input_before = inflater.stream.avail_in;
        let output_before = inflater.stream.avail_out;

        // SAFETY: `inflater` owns an initialized stream. The input and output
        // slices remain live and immovable for this call, and their lengths
        // exactly match the `avail_*` fields.
        let status = unsafe { z::inflate(&mut inflater.stream, z::Z_BLOCK) };
        let consumed =
            usize::try_from(input_before - inflater.stream.avail_in).expect("zlib uInt fits usize");
        let produced = usize::try_from(output_before - inflater.stream.avail_out)
            .expect("zlib uInt fits usize");
        input_position += consumed;
        if old_output_length
            .checked_add(produced)
            .is_none_or(|size| size > maximum_output)
        {
            return Err(NativeError::OutputLimit);
        }
        // SAFETY: zlib reported exactly `produced` bytes written through
        // `next_out`. The pointer covered the vector's spare capacity and the
        // output-limit check also proves the new length cannot overflow.
        unsafe {
            output.set_len(old_output_length + produced);
        }

        // zlib exposes the number of bits currently buffered but not consumed
        // in the low six data_type bits. Optimized inflaters may read several
        // bytes ahead, so masking only the low three bits can place a gzip
        // footer multiple bytes too late.
        let unused_bits = usize::try_from(inflater.stream.data_type & 0x3F)
            .expect("the low six data_type bits are non-negative");
        let position = input_position.saturating_mul(8).saturating_sub(unused_bits);
        if status == z::Z_STREAM_END {
            return Ok(BackendTail {
                output,
                end_bit: position.div_ceil(8).saturating_mul(8),
                reached_stream_end: true,
            });
        }
        if status != z::Z_OK && status != z::Z_BUF_ERROR {
            return Err(NativeError::InvalidSymbol);
        }
        if inflater.stream.data_type & 0x80 != 0 {
            // zlib's Z_BLOCK contract sets bit 6 after decoding an end-of-block
            // code for a BFINAL block, even though this call can still return
            // Z_OK rather than Z_STREAM_END. There is no following block to
            // resume from; DEFLATE instead pads the stream to the next byte.
            if inflater.stream.data_type & 0x40 != 0 {
                return Ok(BackendTail {
                    output,
                    end_bit: position.div_ceil(8).saturating_mul(8),
                    reached_stream_end: true,
                });
            }
            match position.cmp(&stop_bit) {
                std::cmp::Ordering::Equal => {
                    return Ok(BackendTail {
                        output,
                        end_bit: position,
                        reached_stream_end: false,
                    });
                }
                std::cmp::Ordering::Greater if !exact_stop => {
                    return Ok(BackendTail {
                        output,
                        end_bit: position,
                        reached_stream_end: false,
                    });
                }
                std::cmp::Ordering::Greater => return Err(NativeError::BoundaryMismatch),
                std::cmp::Ordering::Less => {}
            }
        }
        if consumed == 0 && produced == 0 {
            return Err(NativeError::UnexpectedEof);
        }
    }
}

/// Exact-decodes a small forward gap between ordered speculative chunks.
///
/// Success proves that `stop_bit` is an actual DEFLATE block boundary and
/// returns all bytes produced by the intervening block(s). The caller must use
/// the returned clean chunk before resolving the speculative chunk at
/// `stop_bit`, so history and checksum accounting remain in stream order.
#[cold]
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn bridge_exact_gap<R: ReadAt + ?Sized>(
    source: &R,
    start_bit: usize,
    stop_bit: usize,
    predecessor: &Window,
    maximum_output: usize,
    window_bits: u8,
    compressed: &mut Vec<u8>,
    inflater_slot: &mut Option<RawInflater>,
) -> Result<Option<crate::parallel::deflate::Chunk>, NativeError> {
    let Some(gap_bits) = stop_bit.checked_sub(start_bit) else {
        return Ok(None);
    };
    if gap_bits == 0 || gap_bits > MAX_EXACT_GAP_BITS {
        return Ok(None);
    }

    let byte_start = start_bit / 8;
    let byte_stop = stop_bit.div_ceil(8);
    let source_length = source.len().map_err(|_| NativeError::UnexpectedEof)?;
    let read_end = u64::try_from(byte_stop)
        .map_err(|_| NativeError::UnexpectedEof)?
        .saturating_add(EXACT_GAP_LOOKAHEAD_BYTES)
        .min(source_length);
    let byte_start_u64 = u64::try_from(byte_start).map_err(|_| NativeError::UnexpectedEof)?;
    let read_length = usize::try_from(read_end.saturating_sub(byte_start_u64))
        .map_err(|_| NativeError::UnexpectedEof)?;
    if read_length == 0 {
        return Ok(None);
    }
    read_range_reuse(source, byte_start_u64, read_length, compressed)
        .map_err(|_| NativeError::UnexpectedEof)?;

    let base_bit = byte_start
        .checked_mul(8)
        .ok_or(NativeError::UnexpectedEof)?;
    let local_start = start_bit
        .checked_sub(base_bit)
        .ok_or(NativeError::UnexpectedEof)?;
    let local_stop = stop_bit
        .checked_sub(base_bit)
        .ok_or(NativeError::UnexpectedEof)?;
    let tail = inflate_tail_with_capacity(
        compressed,
        local_start,
        local_stop,
        predecessor,
        maximum_output,
        true,
        window_bits,
        4 * 1024,
        inflater_slot,
    )?;
    if tail.reached_stream_end || tail.end_bit != local_stop {
        return Ok(None);
    }

    Ok(Some(crate::parallel::deflate::Chunk {
        start_bit,
        end_bit: stop_bit,
        output: ChunkOutput::from_clean(tail.output),
        reached_stream_end: false,
        backend_continuation: None,
    }))
}

fn run_estimated_task<R: ReadAt + ?Sized>(
    source: &R,
    task: &EstimatedTask,
    maximum_output: usize,
    window_bits: u8,
    scratch: &mut WorkerScratch,
    mut marked: Vec<Symbol>,
) -> Result<crate::parallel::deflate::Chunk, (NativeError, Vec<Symbol>)> {
    let byte_start = task.search_start_bit / 8;
    let byte_end = task.read_end_bit.div_ceil(8);
    let length = match usize::try_from(byte_end.saturating_sub(byte_start)) {
        Ok(length) => length,
        Err(_) => return Err((NativeError::UnexpectedEof, marked)),
    };
    if read_range_reuse(source, byte_start, length, &mut scratch.compressed).is_err() {
        return Err((NativeError::UnexpectedEof, marked));
    }
    let bytes = &scratch.compressed;
    let Some(base_bit) = byte_start.checked_mul(8) else {
        return Err((NativeError::UnexpectedEof, marked));
    };
    let Ok(base_bit_usize) = usize::try_from(base_bit) else {
        return Err((NativeError::UnexpectedEof, marked));
    };
    let Ok(local_search_start) = usize::try_from(task.search_start_bit.saturating_sub(base_bit))
    else {
        return Err((NativeError::UnexpectedEof, marked));
    };
    let Ok(local_search_end) = usize::try_from(task.search_end_bit.saturating_sub(base_bit)) else {
        return Err((NativeError::UnexpectedEof, marked));
    };
    let Ok(local_stop) = usize::try_from(task.estimated_stop_bit.saturating_sub(base_bit)) else {
        return Err((NativeError::UnexpectedEof, marked));
    };
    if task.exact_start {
        let tail = match inflate_tail(
            bytes,
            local_search_start,
            local_stop,
            &Window::empty(),
            maximum_output,
            false,
            window_bits,
            &mut scratch.inflater,
        ) {
            Ok(tail) => tail,
            Err(err) => return Err((err, marked)),
        };
        let Ok(start_bit) = usize::try_from(task.search_start_bit) else {
            return Err((NativeError::UnexpectedEof, marked));
        };
        let Some(end_bit) = tail.end_bit.checked_add(base_bit_usize) else {
            return Err((NativeError::UnexpectedEof, marked));
        };
        let chunk = crate::parallel::deflate::Chunk {
            start_bit,
            end_bit,
            output: crate::parallel::deflate::ChunkOutput::from_clean(tail.output),
            reached_stream_end: tail.reached_stream_end,
            backend_continuation: None,
        };
        return Ok(chunk);
    }
    let mut search_bit = local_search_start;

    loop {
        let Some(local_start) = find_next_structural_candidate(bytes, search_bit, local_search_end)
        else {
            return Err((NativeError::UnexpectedEof, marked));
        };
        let mut chunk = match decode_to_estimated_boundary_unknown_reusing(
            bytes,
            local_start,
            local_stop,
            maximum_output,
            1_usize << window_bits,
            marked,
            &mut scratch.tables,
        ) {
            Ok(chunk) => chunk,
            Err((_, recycled)) => {
                marked = recycled;
                search_bit = local_start.saturating_add(1);
                continue;
            }
        };
        if let Some(window) = chunk.backend_continuation.take() {
            let remaining = maximum_output.saturating_sub(chunk.output.len());
            match inflate_tail(
                bytes,
                chunk.end_bit,
                local_stop,
                &window,
                remaining,
                false,
                window_bits,
                &mut scratch.inflater,
            ) {
                Ok(tail) => {
                    chunk.output.append_clean(tail.output);
                    chunk.end_bit = tail.end_bit;
                    chunk.reached_stream_end = tail.reached_stream_end;
                }
                Err(_) => {
                    marked = Vec::new();
                    search_bit = local_start.saturating_add(1);
                    continue;
                }
            }
        }
        chunk.start_bit += base_bit_usize;
        chunk.end_bit += base_bit_usize;
        return Ok(chunk);
    }
}

struct PreparedNativeChunk {
    task: ResolveTask,
    next_window: Window,
    end_bit: u64,
    reached_stream_end: bool,
    decoded_size: usize,
}

fn prepare_native_chunk(
    chunk: crate::parallel::deflate::Chunk,
    sequence: usize,
    predecessor: &Window,
    bit_offset: u64,
) -> Result<PreparedNativeChunk, DecodeError> {
    let decoded_size = chunk.output.len();
    let next_window =
        chunk
            .output
            .window_after(predecessor)
            .map_err(|_| DecodeError::InvalidDeflate {
                bit_offset,
                reason: DeflateErrorKind::InvalidData,
            })?;
    Ok(PreparedNativeChunk {
        task: ResolveTask {
            sequence,
            predecessor: predecessor.clone(),
            output: chunk.output,
        },
        next_window,
        end_bit: chunk.end_bit as u64,
        reached_stream_end: chunk.reached_stream_end,
        decoded_size,
    })
}

fn emit_resolved_parts<O: Output>(
    parts: ResolvedParts,
    config: &Config,
    output: &mut O,
    accounting: &mut MemberAccounting,
    total_output: &mut u64,
    runtime: &RuntimeState,
) -> Result<(), DecodeError> {
    let (marked, clean, backend_tail) = parts;
    emit_accounted(marked, config, output, accounting, total_output, runtime)?;
    emit_accounted(clean, config, output, accounting, total_output, runtime)?;
    emit_accounted(
        backend_tail,
        config,
        output,
        accounting,
        total_output,
        runtime,
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn wait_for_resolved(
    resolve_receiver: &mpsc::Receiver<ResolveResult>,
    resolve_pending: &mut BTreeMap<usize, Result<ResolvedParts, crate::parallel::MarkerError>>,
    native_results: &mut NativeResultInbox,
    next_native_index: usize,
    next_sequence: usize,
    cancelled: &AtomicBool,
    bit_offset: u64,
) -> Result<ResolvedParts, DecodeError> {
    let result = loop {
        if let Some(result) = resolve_pending.remove(&next_sequence) {
            break result;
        }

        // Preserve the original immediate-result fast path. Native draining
        // is needed only when the required resolution is not already waiting.
        match resolve_receiver.try_recv() {
            Ok(result) if result.sequence < next_sequence => continue,
            Ok(result) if result.sequence == next_sequence => break result.result,
            Ok(result) => {
                resolve_pending.insert(result.sequence, result.result);
                continue;
            }
            Err(TryRecvError::Disconnected) => return Err(DecodeError::WorkerPanicked),
            Err(TryRecvError::Empty) => {}
        }

        // A resolution worker cannot run if every shared worker is blocked on
        // the bounded native-result channel. Drain that channel before each
        // short resolution wait to break the circular dependency. The short
        // interval also bounds the race in which native results arrive after
        // the drain but before this receive begins.
        native_results.drain_available(next_native_index);
        match resolve_receiver.recv_timeout(Duration::from_millis(1)) {
            Ok(result) if result.sequence < next_sequence => {}
            Ok(result) => {
                resolve_pending.insert(result.sequence, result.result);
            }
            Err(RecvTimeoutError::Timeout) => {
                if cancelled.load(Ordering::Relaxed) {
                    return Err(DecodeError::Cancelled);
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(DecodeError::WorkerPanicked);
            }
        }
    };
    result.map_err(|_| DecodeError::InvalidDeflate {
        bit_offset,
        reason: DeflateErrorKind::InvalidData,
    })
}

#[allow(clippy::too_many_arguments)]
fn enqueue_native_resolution(
    chunk: crate::parallel::deflate::Chunk,
    config: &Config,
    collector: Option<&Arc<IndexCollector>>,
    current_bit: &mut u64,
    window: &mut Window,
    prepared_total: &mut u64,
    next_sequence: &mut usize,
    outstanding: &mut usize,
    queue: &Injector<ResolveTask>,
    available_resolve_tasks: &AtomicUsize,
    work_signal: &(Mutex<()>, Condvar),
) -> Result<bool, DecodeError> {
    if window.as_slice().len() == WINDOW_SIZE
        && let Some(collector) = collector
    {
        collector.offer(
            Checkpoint {
                compressed_offset_in_bits: *current_bit,
                uncompressed_offset_in_bytes: *prepared_total,
                kind: CheckpointKind::DeflateBlock,
                line_offset: None,
            },
            window.as_slice(),
        );
    }
    let prepared = prepare_native_chunk(chunk, *next_sequence, window, *current_bit)?;
    let next_total = config.checked_output_total(*prepared_total, prepared.decoded_size)?;

    let reached_stream_end = prepared.reached_stream_end;
    *prepared_total = next_total;
    *current_bit = prepared.end_bit;
    *window = prepared.next_window;
    *next_sequence += 1;
    *outstanding += 1;
    let (lock, signal) = work_signal;
    let _guard = lock.lock().expect("estimated work mutex poisoned");
    // A successful steal decrements this count, so increment before the task
    // becomes visible in the injector.
    available_resolve_tasks.fetch_add(1, Ordering::Release);
    queue.push(prepared.task);
    signal.notify_all();
    Ok(reached_stream_end)
}

#[allow(clippy::too_many_arguments)]
fn drain_native_resolutions<O: Output>(
    resolve_receiver: &mpsc::Receiver<ResolveResult>,
    resolve_pending: &mut BTreeMap<usize, Result<ResolvedParts, crate::parallel::MarkerError>>,
    native_results: &mut NativeResultInbox,
    next_native_index: usize,
    next_sequence: &mut usize,
    outstanding: &mut usize,
    cancelled: &AtomicBool,
    bit_offset: u64,
    config: &Config,
    output: &mut O,
    accounting: &mut MemberAccounting,
    total_output: &mut u64,
    runtime: &RuntimeState,
) -> Result<(), DecodeError> {
    while *outstanding != 0 {
        let parts = wait_for_resolved(
            resolve_receiver,
            resolve_pending,
            native_results,
            next_native_index,
            *next_sequence,
            cancelled,
            bit_offset,
        )?;
        emit_resolved_parts(parts, config, output, accounting, total_output, runtime)?;
        *next_sequence += 1;
        *outstanding -= 1;
    }
    Ok(())
}

fn validate_footer<R: ReadAt + ?Sized>(
    cursor: &mut SourceCursor<'_, R>,
    footer_offset: u64,
    member: u64,
    accounting: &MemberAccounting,
) -> Result<u64, DecodeError> {
    const MAX_BACKEND_READ_AHEAD: u64 = 16;
    let (actual_crc, actual_size) = accounting
        .gzip_values()
        .expect("gzip footer validation requires gzip accounting");
    let mut reported_footer = None;
    let mut first_error = None;

    for read_ahead in 0..=MAX_BACKEND_READ_AHEAD {
        let candidate = footer_offset.saturating_sub(read_ahead);
        if candidate.saturating_add(8) > cursor.length() {
            continue;
        }
        if let Err(error) = cursor.seek(candidate) {
            first_error.get_or_insert(error);
            continue;
        }
        let footer = match cursor.read_exact::<8>(candidate) {
            Ok(footer) => footer,
            Err(error) => {
                first_error.get_or_insert(error);
                continue;
            }
        };
        let expected_crc = u32::from_le_bytes(footer[..4].try_into().expect("four bytes"));
        let expected_size = u32::from_le_bytes(footer[4..].try_into().expect("four bytes"));
        if read_ahead == 0 {
            reported_footer = Some((expected_crc, expected_size));
        }
        if expected_crc == actual_crc && expected_size == actual_size {
            return Ok(candidate);
        }
    }

    let Some((expected_crc, expected_size)) = reported_footer else {
        return Err(first_error.unwrap_or(DecodeError::InvalidGzip {
            offset: footer_offset,
            reason: GzipErrorKind::Truncated,
        }));
    };
    if expected_crc != actual_crc {
        return Err(DecodeError::ChecksumMismatch {
            member,
            expected: expected_crc,
            actual: actual_crc,
        });
    }
    if expected_size != actual_size {
        return Err(DecodeError::SizeMismatch {
            member,
            expected: expected_size,
            actual_mod32: actual_size,
        });
    }
    unreachable!("a matching footer would have returned from the search")
}

#[derive(Clone, Copy)]
struct EstimatedDecode {
    compressed_chunk_size: usize,
    format: Format,
}

enum MarkerAdmission {
    Unprobed,
    Sequential,
    MarkerWindow,
}

struct AdmissionWave {
    decoded_bytes: usize,
    elapsed: Duration,
}

/// Runs and resolves one concurrent wave exactly as the marker pipeline would.
#[allow(clippy::too_many_arguments)]
fn run_admission_wave<R: ReadAt + ?Sized>(
    source: &R,
    tasks: &[EstimatedTask],
    maximum_output: usize,
    window_bits: u8,
    mut predecessor: Window,
    mut previous_end: usize,
    cancelled: &AtomicBool,
    runtime: &Arc<RuntimeState>,
) -> Result<Option<AdmissionWave>, DecodeError> {
    let execution_limit = runtime.application_worker_limit().max(1);
    let results = thread::scope(|scope| -> Result<Vec<_>, DecodeError> {
        let mut results = Vec::with_capacity(tasks.len());
        // Admission asks whether the configured width would be useful, but it
        // must not violate a lower live throttle while answering. Execute the
        // screen in bounded waves and measure each task only after it acquires
        // any shared-pool slot. The maximum per-task service time remains the
        // conservative prospective-width input to the admission model.
        for batch in tasks.chunks(execution_limit) {
            let mut workers = Vec::with_capacity(batch.len());
            for task in batch {
                let worker_runtime = Arc::clone(runtime);
                workers.push(scope.spawn(move || {
                    let _registration = worker_runtime.register_worker();
                    let _busy = worker_runtime.begin_task();
                    let mut scratch = WorkerScratch::new();
                    let task_started = Instant::now();
                    let result = run_estimated_task(
                        source,
                        task,
                        maximum_output,
                        window_bits,
                        &mut scratch,
                        Vec::new(),
                    )
                    .map_err(|(err, _)| err);
                    (result, task_started.elapsed())
                }));
            }
            for worker in workers {
                results.push(worker.join().map_err(|_| DecodeError::WorkerPanicked)?);
            }
        }
        Ok(results)
    })?;
    if cancelled.load(Ordering::Relaxed) {
        return Err(DecodeError::Cancelled);
    }

    let mut decoded_bytes = 0_usize;
    let mut resolution_work = Duration::ZERO;
    let mut ordered_window_work = Duration::ZERO;
    let mut exact_bridge_work = Duration::ZERO;
    let mut decode_elapsed = Duration::ZERO;
    let mut bridge_compressed = Vec::new();
    let mut bridge_inflater = None;
    for (result, task_elapsed) in results {
        let _busy = runtime.begin_pool_task();
        decode_elapsed = decode_elapsed.max(task_elapsed);
        let Ok(chunk) = result else {
            return Ok(None);
        };
        if chunk.start_bit != previous_end {
            let bridge_started = Instant::now();
            let Ok(Some(bridge)) = bridge_exact_gap(
                source,
                previous_end,
                chunk.start_bit,
                &predecessor,
                maximum_output,
                window_bits,
                &mut bridge_compressed,
                &mut bridge_inflater,
            ) else {
                return Ok(None);
            };
            exact_bridge_work = exact_bridge_work.saturating_add(bridge_started.elapsed());
            decoded_bytes = decoded_bytes.saturating_add(bridge.output.len());
            let window_started = Instant::now();
            let Ok(next_window) = bridge.output.window_after(&predecessor) else {
                return Ok(None);
            };
            ordered_window_work = ordered_window_work.saturating_add(window_started.elapsed());
            predecessor = next_window;
            previous_end = bridge.end_bit;
        }
        debug_assert_eq!(chunk.start_bit, previous_end);
        decoded_bytes = decoded_bytes.saturating_add(chunk.output.len());
        let resolution_started = Instant::now();
        if chunk
            .output
            .measure_marker_resolution(&predecessor)
            .is_err()
        {
            return Ok(None);
        }
        resolution_work = resolution_work.saturating_add(resolution_started.elapsed());
        let window_started = Instant::now();
        let Ok(next_window) = chunk.output.window_after(&predecessor) else {
            return Ok(None);
        };
        ordered_window_work = ordered_window_work.saturating_add(window_started.elapsed());
        predecessor = next_window;
        previous_end = chunk.end_bit;
    }

    // Full marker buffers are resolved by the worker pool in production. Only
    // predecessor-window propagation is ordered on the coordinator.
    let parallel_resolution = resolution_work.div_f64(tasks.len().max(1) as f64);
    Ok(Some(AdmissionWave {
        decoded_bytes,
        elapsed: decode_elapsed
            .saturating_add(exact_bridge_work)
            .saturating_add(ordered_window_work)
            .saturating_add(parallel_resolution),
    }))
}

/// Measures a bounded exact prefix and one short marker-worker wave.
///
/// The samples are deliberately not concurrent with one another: otherwise
/// speculative CPU and memory pressure would depress the exact zlib-rs sample
/// even when the sequential path would run uncontended. The deliberately small
/// screen is discarded before either terminal decoder starts.
fn probe_marker_admission<R: ReadAt + ?Sized>(
    source: &R,
    screen_tasks: &[EstimatedTask],
    maximum_output: usize,
    window_bits: u8,
    effective_workers: usize,
    cancelled: &AtomicBool,
    runtime: &Arc<RuntimeState>,
) -> Result<MarkerAdmission, DecodeError> {
    if effective_workers < 2 || screen_tasks.len() <= effective_workers {
        return Ok(MarkerAdmission::Unprobed);
    }
    if cancelled.load(Ordering::Relaxed) {
        return Err(DecodeError::Cancelled);
    }

    const EXACT_SCREEN_SAMPLES: usize = 3;
    let mut scratch = WorkerScratch::new();
    let (exact_result, first_exact_elapsed) = {
        let _busy = runtime.begin_task();
        let exact_started = Instant::now();
        let result = run_estimated_task(
            source,
            &screen_tasks[0],
            maximum_output,
            window_bits,
            &mut scratch,
            Vec::new(),
        )
        .map_err(|(err, _)| err);
        (result, exact_started.elapsed())
    };

    if cancelled.load(Ordering::Relaxed) {
        return Err(DecodeError::Cancelled);
    }

    let Ok(exact) = exact_result else {
        return Ok(MarkerAdmission::Unprobed);
    };
    if exact.start_bit as u64 != screen_tasks[0].search_start_bit {
        return Ok(MarkerAdmission::Unprobed);
    }
    if exact.reached_stream_end {
        return Ok(MarkerAdmission::Sequential);
    }
    let exact_bytes = exact.output.len();
    let Ok(predecessor) = exact.output.window_after(&Window::empty()) else {
        return Ok(MarkerAdmission::Unprobed);
    };
    let mut exact_elapsed_samples = [first_exact_elapsed; EXACT_SCREEN_SAMPLES];
    for elapsed in exact_elapsed_samples.iter_mut().skip(1) {
        let (repeated, repeated_elapsed) = {
            let _busy = runtime.begin_task();
            let started = Instant::now();
            let result = run_estimated_task(
                source,
                &screen_tasks[0],
                maximum_output,
                window_bits,
                &mut scratch,
                Vec::new(),
            )
            .map_err(|(err, _)| err);
            (result, started.elapsed())
        };
        *elapsed = repeated_elapsed;
        let Ok(repeated) = repeated else {
            return Ok(MarkerAdmission::Sequential);
        };
        if repeated.start_bit as u64 != screen_tasks[0].search_start_bit
            || repeated.end_bit != exact.end_bit
            || repeated.output.len() != exact_bytes
        {
            return Ok(MarkerAdmission::Sequential);
        }
    }
    exact_elapsed_samples.sort_unstable();
    // A scheduling interruption can only make exact decoding look slower and
    // create a costly false-positive. The best of three hot samples is a
    // conservative service-time baseline for this admission screen.
    let exact_elapsed = exact_elapsed_samples[0];

    runtime.set_adaptive_target(effective_workers);
    let Some(screen) = run_admission_wave(
        source,
        &screen_tasks[1..=effective_workers],
        maximum_output,
        window_bits,
        predecessor,
        exact.end_bit,
        cancelled,
        runtime,
    )?
    else {
        return Ok(MarkerAdmission::Sequential);
    };

    let exact_sample = WorkSample::new(exact_bytes, exact_elapsed);
    let screen_sample = WorkSample::new(screen.decoded_bytes, screen.elapsed);
    if !screen_admits_marker(effective_workers, exact_sample, screen_sample) {
        return Ok(MarkerAdmission::Sequential);
    }
    Ok(MarkerAdmission::MarkerWindow)
}

fn decode_estimated<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    runtime: &Arc<RuntimeState>,
    collector: Option<&Arc<IndexCollector>>,
    options: EstimatedDecode,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let EstimatedDecode {
        compressed_chunk_size,
        format,
    } = options;
    const SEARCH_BYTES: u64 = 512 * 1024;
    const LOOKAHEAD_BYTES: u64 = 512 * 1024;
    // This cursor touches only gzip headers and footers. Large pages would
    // copy compressed payload that the positional workers read independently.
    let mut frame_cursor = SourceCursor::new(source, config.input_page_size.min(256))?;
    if frame_cursor.at_end() {
        return Ok(DecodeReport {
            compressed_bytes: 0,
            decompressed_bytes: 0,
            member_count: 0,
            decoder_threads: config.decoder_threads,
            format,
            line_count: None,
        });
    }

    let (first_deflate_bit, window_bits, initial_checkpoint) = match format {
        Format::Gzip => {
            let header = parse_member_header(&mut frame_cursor, true)?;
            (
                header.deflate_start.saturating_mul(8),
                15,
                Checkpoint {
                    compressed_offset_in_bits: header.deflate_start.saturating_mul(8),
                    uncompressed_offset_in_bytes: 0,
                    kind: CheckpointKind::GzipMemberDeflate {
                        header_offset_in_bytes: header.start,
                    },
                    line_offset: None,
                },
            )
        }
        Format::Zlib => {
            let header_offset = frame_cursor.position();
            let (_, window_bits) = read_zlib_header(&mut frame_cursor)?;
            (
                frame_cursor.position().saturating_mul(8),
                window_bits,
                Checkpoint {
                    compressed_offset_in_bits: header_offset.saturating_mul(8),
                    uncompressed_offset_in_bytes: 0,
                    kind: CheckpointKind::ZlibHeader,
                    line_offset: None,
                },
            )
        }
        Format::RawDeflate => (
            0,
            15,
            Checkpoint {
                compressed_offset_in_bits: 0,
                uncompressed_offset_in_bytes: 0,
                kind: CheckpointKind::RawDeflateStart,
                line_offset: None,
            },
        ),
    };
    let length_bits = frame_cursor.length().saturating_mul(8);
    let compressed_payload_bytes = length_bits.saturating_sub(first_deflate_bit).div_ceil(8);
    let spacing_bits = (compressed_chunk_size as u64).saturating_mul(8);
    let nominal_task_count = usize::try_from(
        length_bits
            .saturating_sub(first_deflate_bit)
            .div_ceil(spacing_bits),
    )
    .unwrap_or(usize::MAX)
    .max(1);
    let machine_parallelism = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let admission_budget = runtime.admission_worker_budget();
    let effective_workers = effective_parallelism(
        admission_budget,
        admission_budget,
        machine_parallelism,
        nominal_task_count,
    );
    if !should_probe(
        effective_workers,
        nominal_task_count,
        compressed_payload_bytes,
    ) {
        runtime.set_path(DecoderPath::Sequential);
        runtime.set_adaptive_target(1);
        return decode_source_sequential(source, config, cancelled, output, runtime, collector);
    }

    // The screen is intentionally smaller than the steady-state grid so
    // either terminal decoder discards little classification work.
    const SCREEN_TASK_BYTES: u64 = 128 * 1024;
    let screen_spacing_bits = spacing_bits.min(SCREEN_TASK_BYTES.saturating_mul(8));
    let make_task = |estimated_start: u64, estimated_stop: u64, exact_start: bool| EstimatedTask {
        search_start_bit: estimated_start,
        search_end_bit: if exact_start {
            estimated_start
        } else {
            estimated_start
                .saturating_add(SEARCH_BYTES.saturating_mul(8))
                .min(estimated_stop)
                .min(length_bits)
        },
        estimated_stop_bit: estimated_stop,
        read_end_bit: estimated_stop
            .saturating_add(LOOKAHEAD_BYTES.saturating_mul(8))
            .min(length_bits),
        exact_start,
    };
    let tasks: Vec<_> = (0..nominal_task_count)
        .map(|index| {
            let estimated_start =
                first_deflate_bit.saturating_add((index as u64).saturating_mul(spacing_bits));
            make_task(
                estimated_start,
                estimated_start.saturating_add(spacing_bits),
                index == 0,
            )
        })
        .collect();
    let screen_task_count = effective_workers.saturating_add(1);
    let screen_tasks: Vec<_> = (0..screen_task_count)
        .map(|index| {
            let estimated_start = first_deflate_bit
                .saturating_add((index as u64).saturating_mul(screen_spacing_bits));
            make_task(
                estimated_start,
                estimated_start.saturating_add(screen_spacing_bits),
                index == 0,
            )
        })
        .collect();
    let maximum_output = config
        .decoded_chunk_size
        .max(compressed_chunk_size.saturating_mul(20));
    runtime.set_path(DecoderPath::MarkerAdmission);
    let admission = probe_marker_admission(
        source,
        &screen_tasks,
        maximum_output,
        window_bits,
        effective_workers,
        cancelled,
        runtime,
    )?;
    match admission {
        MarkerAdmission::Unprobed => {
            runtime.set_path(DecoderPath::Sequential);
            runtime.set_adaptive_target(1);
            return decode_source_sequential(source, config, cancelled, output, runtime, collector);
        }
        MarkerAdmission::Sequential => {
            runtime.set_path(DecoderPath::Sequential);
            runtime.set_adaptive_target(1);
            return decode_source_sequential(source, config, cancelled, output, runtime, collector);
        }
        MarkerAdmission::MarkerWindow => {}
    }
    runtime.set_path(DecoderPath::MarkerWindow);
    if let Some(collector) = collector {
        collector.offer(initial_checkpoint, &[]);
    }

    let task_queue = Arc::new(Injector::new());
    let resolve_queue = Arc::new(Injector::<ResolveTask>::new());
    let stopped = Arc::new(AtomicBool::new(false));
    let available_decode_tasks = Arc::new(AtomicUsize::new(0));
    let available_resolve_tasks = Arc::new(AtomicUsize::new(0));
    let work_signal = Arc::new((Mutex::new(()), Condvar::new()));
    let worker_count = config.decoder_threads.min(tasks.len());
    let adaptive_workers = Arc::new(AdaptiveWorkers::new(
        worker_count,
        machine_parallelism,
        config.decoded_chunk_size,
        tasks.len(),
        Arc::clone(runtime),
    ));
    let worker_pool_count = adaptive_workers.worker_pool_limit().min(worker_count);
    // Decode and marker-resolution tasks share this worker pool. Both result
    // channels use the bounded scheduling horizon; resolution waits drain the
    // native inbox so its backpressure cannot keep every worker from servicing
    // the higher-priority resolution queue.
    let pipeline_capacity = config
        .in_flight_chunks
        .max(worker_pool_count)
        .min(tasks.len());
    let symbol_pool = Arc::new(SymbolBufferPool::new(pipeline_capacity));
    // Publish prospective work before consulting the pool-distributed spawn
    // allowance. Otherwise a newly attached decoder has no runnable grant yet
    // and would seed only one task even when the shared pool is idle.
    runtime.set_queued_tasks(pipeline_capacity);
    let initial_task_window = adaptive_workers.current_limit().min(pipeline_capacity);
    for index in 0..initial_task_window {
        task_queue.push(index);
    }
    available_decode_tasks.store(initial_task_window, Ordering::Release);
    runtime.set_queued_tasks(initial_task_window);
    let (sender, receiver) = mpsc::sync_channel::<NativeResult>(pipeline_capacity);
    let (resolve_sender, resolve_receiver) = mpsc::sync_channel::<ResolveResult>(pipeline_capacity);

    let mut member_count = 0_u64;
    let mut total_output = 0_u64;
    let mut current_bit = first_deflate_bit;
    let mut next_to_schedule = initial_task_window;
    let mut next_to_emit = 0_usize;
    let mut native_results = NativeResultInbox::new(receiver);
    let mut prepared_total_output = 0_u64;
    let mut next_resolve_sequence = 0_usize;
    let mut next_resolve_to_emit = 0_usize;
    let mut outstanding_resolves = 0_usize;
    let mut resolve_pending = BTreeMap::new();

    let scoped_result = thread::scope(|scope| -> Result<(), DecodeError> {
        let _stop_on_exit = SignalledStopGuard {
            stopped: &stopped,
            work_signal: &work_signal.1,
            runtime,
        };
        let sender_template = sender;
        let resolve_sender_template = resolve_sender;
        let (exited_sender, exited_receiver) = mpsc::channel();
        let mut live_workers = vec![false; worker_pool_count];

        let mut window = Window::empty();
        let mut accounting = match format {
            Format::Gzip => MemberAccounting::new(),
            Format::Zlib => MemberAccounting::zlib(),
            Format::RawDeflate => MemberAccounting::raw(),
        };
        let mut footer_offset = None;
        let mut bridge_scratch = WorkerScratch::new();

        'decode: loop {
            while let Ok(worker_index) = exited_receiver.try_recv() {
                live_workers[worker_index] = false;
            }
            runtime.set_queued_tasks(
                available_decode_tasks
                    .load(Ordering::Relaxed)
                    .saturating_add(available_resolve_tasks.load(Ordering::Relaxed)),
            );
            let spawn_target = adaptive_workers.current_limit().min(worker_pool_count);
            for (worker_index, is_live) in live_workers.iter_mut().enumerate().take(spawn_target) {
                if *is_live {
                    continue;
                }
                spawn_estimated_worker(
                    scope,
                    worker_index,
                    source,
                    &tasks,
                    maximum_output,
                    window_bits,
                    Arc::clone(&task_queue),
                    Arc::clone(&resolve_queue),
                    sender_template.clone(),
                    resolve_sender_template.clone(),
                    Arc::clone(&stopped),
                    Arc::clone(&available_decode_tasks),
                    Arc::clone(&available_resolve_tasks),
                    Arc::clone(&work_signal),
                    Arc::clone(&adaptive_workers),
                    Arc::clone(&symbol_pool),
                    exited_sender.clone(),
                );
                *is_live = true;
            }

            if let Some(offset) = footer_offset.take() {
                drain_native_resolutions(
                    &resolve_receiver,
                    &mut resolve_pending,
                    &mut native_results,
                    next_to_emit,
                    &mut next_resolve_to_emit,
                    &mut outstanding_resolves,
                    cancelled,
                    current_bit,
                    config,
                    output,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?;
                if format == Format::Zlib {
                    frame_cursor.seek(offset)?;
                    let trailer =
                        frame_cursor
                            .read_exact::<4>(offset)
                            .map_err(|error| match error {
                                DecodeError::InvalidGzip { .. } => DecodeError::InvalidZlib {
                                    offset,
                                    reason: ZlibErrorKind::Truncated,
                                },
                                other => other,
                            })?;
                    let expected = u32::from_be_bytes(trailer);
                    let actual = accounting
                        .adler32()
                        .expect("zlib path uses Adler-32 accounting");
                    if expected != actual {
                        return Err(DecodeError::InvalidZlib {
                            offset,
                            reason: ZlibErrorKind::ChecksumMismatch { expected, actual },
                        });
                    }
                    if frame_cursor.position() != frame_cursor.length() {
                        return Err(DecodeError::InvalidZlib {
                            offset: frame_cursor.position(),
                            reason: ZlibErrorKind::TrailingGarbage,
                        });
                    }
                    member_count = 1;
                    runtime.set_member_count(1);
                    break 'decode;
                }
                if format == Format::RawDeflate {
                    frame_cursor.seek(offset)?;
                    if frame_cursor.position() != frame_cursor.length() {
                        return Err(DecodeError::InvalidDeflate {
                            bit_offset: frame_cursor.position().saturating_mul(8),
                            reason: DeflateErrorKind::TrailingGarbage,
                        });
                    }
                    member_count = 1;
                    runtime.set_member_count(1);
                    break 'decode;
                }
                let actual_footer =
                    validate_footer(&mut frame_cursor, offset, member_count, &accounting)?;
                member_count += 1;
                runtime.set_member_count(member_count);
                if actual_footer.saturating_add(8) == frame_cursor.length() {
                    break 'decode;
                }

                let header = parse_member_header(&mut frame_cursor, false)?;
                if let Some(collector) = collector {
                    collector.offer(
                        Checkpoint {
                            compressed_offset_in_bits: header.deflate_start.saturating_mul(8),
                            uncompressed_offset_in_bytes: total_output,
                            kind: CheckpointKind::GzipMemberDeflate {
                                header_offset_in_bytes: header.start,
                            },
                            line_offset: None,
                        },
                        &[],
                    );
                }
                current_bit = header.deflate_start.saturating_mul(8);
                window = Window::empty();
                accounting = MemberAccounting::new();

                // Use the first file-wide grid point strictly after this
                // member header. The exact bridge chunk ends at the same
                // independently discovered boundary where that regular task
                // begins. Workers can therefore keep useful later-member
                // tasks in flight while framing and history reset here.
                let target_index =
                    tasks.partition_point(|task| task.search_start_bit <= current_bit);
                if target_index >= tasks.len() {
                    footer_offset = Some(inflate_from_block(
                        source,
                        config,
                        cancelled,
                        output,
                        current_bit,
                        &window,
                        window_bits,
                        &mut accounting,
                        &mut total_output,
                        runtime,
                    )?);
                    prepared_total_output = total_output;
                    continue 'decode;
                }

                native_results.retain_from(target_index);
                next_to_emit = target_index;
                if next_to_schedule < target_index {
                    next_to_schedule = target_index;
                }
                let task_window = adaptive_workers.current_limit().min(pipeline_capacity);
                let schedule_end = target_index.saturating_add(task_window).min(tasks.len());
                if next_to_schedule < schedule_end {
                    let (lock, signal) = &*work_signal;
                    let _guard = lock.lock().expect("estimated work mutex poisoned");
                    while next_to_schedule < schedule_end {
                        // Publish the count before queue visibility so a fast
                        // worker cannot decrement zero.
                        available_decode_tasks.fetch_add(1, Ordering::Release);
                        task_queue.push(next_to_schedule);
                        next_to_schedule += 1;
                    }
                    signal.notify_all();
                }

                let bridge_stop = tasks[target_index].search_start_bit;
                let bridge = EstimatedTask {
                    search_start_bit: current_bit,
                    search_end_bit: current_bit,
                    estimated_stop_bit: bridge_stop,
                    read_end_bit: bridge_stop
                        .saturating_add(LOOKAHEAD_BYTES.saturating_mul(8))
                        .min(length_bits),
                    exact_start: true,
                };
                let bridge_result = {
                    let _busy = runtime.begin_pool_task();
                    run_estimated_task(
                        source,
                        &bridge,
                        maximum_output,
                        window_bits,
                        &mut bridge_scratch,
                        Vec::new(),
                    )
                    .map_err(|(err, _)| err)
                };
                match bridge_result {
                    Ok(chunk) if chunk.start_bit as u64 == current_bit => {
                        let reached_stream_end = enqueue_native_resolution(
                            chunk,
                            config,
                            collector,
                            &mut current_bit,
                            &mut window,
                            &mut prepared_total_output,
                            &mut next_resolve_sequence,
                            &mut outstanding_resolves,
                            &resolve_queue,
                            &available_resolve_tasks,
                            &work_signal,
                        )?;
                        let resolve_window =
                            adaptive_workers.current_limit().min(pipeline_capacity);
                        if outstanding_resolves >= resolve_window {
                            let parts = wait_for_resolved(
                                &resolve_receiver,
                                &mut resolve_pending,
                                &mut native_results,
                                next_to_emit,
                                next_resolve_to_emit,
                                cancelled,
                                current_bit,
                            )?;
                            emit_resolved_parts(
                                parts,
                                config,
                                output,
                                &mut accounting,
                                &mut total_output,
                                runtime,
                            )?;
                            next_resolve_to_emit += 1;
                            outstanding_resolves -= 1;
                        }
                        if reached_stream_end {
                            footer_offset = Some(current_bit / 8);
                        }
                    }
                    Ok(_) | Err(_) => {
                        footer_offset = Some(inflate_from_block(
                            source,
                            config,
                            cancelled,
                            output,
                            current_bit,
                            &window,
                            window_bits,
                            &mut accounting,
                            &mut total_output,
                            runtime,
                        )?);
                        prepared_total_output = total_output;
                    }
                }
                continue 'decode;
            }

            if cancelled.load(Ordering::Relaxed) {
                return Err(DecodeError::Cancelled);
            }
            let result = native_results.receive(next_to_emit, cancelled)?;

            let mut gap_bridge = None;
            let chunk = match result {
                Ok(chunk) if chunk.start_bit as u64 == current_bit => Some(chunk),
                Ok(chunk) => {
                    gap_bridge = usize::try_from(current_bit).ok().and_then(|start_bit| {
                        let _busy = runtime.begin_pool_task();
                        bridge_exact_gap(
                            source,
                            start_bit,
                            chunk.start_bit,
                            &window,
                            maximum_output,
                            window_bits,
                            &mut bridge_scratch.compressed,
                            &mut bridge_scratch.inflater,
                        )
                        .ok()
                        .flatten()
                    });
                    gap_bridge.as_ref().map(|_| chunk)
                }
                Err(_) => None,
            };
            let Some(chunk) = chunk else {
                drain_native_resolutions(
                    &resolve_receiver,
                    &mut resolve_pending,
                    &mut native_results,
                    next_to_emit,
                    &mut next_resolve_to_emit,
                    &mut outstanding_resolves,
                    cancelled,
                    current_bit,
                    config,
                    output,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?;
                footer_offset = Some(inflate_from_block(
                    source,
                    config,
                    cancelled,
                    output,
                    current_bit,
                    &window,
                    window_bits,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?);
                prepared_total_output = total_output;
                continue 'decode;
            };

            if let Some(bridge) = gap_bridge {
                let reached_stream_end = enqueue_native_resolution(
                    bridge,
                    config,
                    collector,
                    &mut current_bit,
                    &mut window,
                    &mut prepared_total_output,
                    &mut next_resolve_sequence,
                    &mut outstanding_resolves,
                    &resolve_queue,
                    &available_resolve_tasks,
                    &work_signal,
                )?;
                debug_assert!(
                    !reached_stream_end,
                    "gap bridges cannot end a DEFLATE stream"
                );
                debug_assert_eq!(chunk.start_bit as u64, current_bit);
                let resolve_window = adaptive_workers.current_limit().min(pipeline_capacity);
                if outstanding_resolves >= resolve_window {
                    let parts = wait_for_resolved(
                        &resolve_receiver,
                        &mut resolve_pending,
                        &mut native_results,
                        next_to_emit,
                        next_resolve_to_emit,
                        cancelled,
                        current_bit,
                    )?;
                    emit_resolved_parts(
                        parts,
                        config,
                        output,
                        &mut accounting,
                        &mut total_output,
                        runtime,
                    )?;
                    next_resolve_to_emit += 1;
                    outstanding_resolves -= 1;
                }
            }

            let reached_stream_end = enqueue_native_resolution(
                chunk,
                config,
                collector,
                &mut current_bit,
                &mut window,
                &mut prepared_total_output,
                &mut next_resolve_sequence,
                &mut outstanding_resolves,
                &resolve_queue,
                &available_resolve_tasks,
                &work_signal,
            )?;
            let resolve_window = adaptive_workers.current_limit().min(pipeline_capacity);
            if outstanding_resolves >= resolve_window {
                let parts = wait_for_resolved(
                    &resolve_receiver,
                    &mut resolve_pending,
                    &mut native_results,
                    next_to_emit,
                    next_resolve_to_emit,
                    cancelled,
                    current_bit,
                )?;
                emit_resolved_parts(
                    parts,
                    config,
                    output,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?;
                next_resolve_to_emit += 1;
                outstanding_resolves -= 1;
            }
            next_to_emit += 1;
            let task_window = adaptive_workers.current_limit().min(pipeline_capacity);
            let schedule_end = next_to_emit.saturating_add(task_window).min(tasks.len());
            if next_to_schedule < schedule_end {
                let (lock, signal) = &*work_signal;
                let _guard = lock.lock().expect("estimated work mutex poisoned");
                while next_to_schedule < schedule_end {
                    // Publish the count before queue visibility so a fast
                    // worker cannot decrement zero.
                    available_decode_tasks.fetch_add(1, Ordering::Release);
                    task_queue.push(next_to_schedule);
                    next_to_schedule += 1;
                }
                signal.notify_all();
            }
            if reached_stream_end {
                footer_offset = Some(current_bit / 8);
            } else if next_to_emit >= tasks.len() {
                drain_native_resolutions(
                    &resolve_receiver,
                    &mut resolve_pending,
                    &mut native_results,
                    next_to_emit,
                    &mut next_resolve_to_emit,
                    &mut outstanding_resolves,
                    cancelled,
                    current_bit,
                    config,
                    output,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?;
                footer_offset = Some(inflate_from_block(
                    source,
                    config,
                    cancelled,
                    output,
                    current_bit,
                    &window,
                    window_bits,
                    &mut accounting,
                    &mut total_output,
                    runtime,
                )?);
                prepared_total_output = total_output;
            }
        }

        stopped.store(true, Ordering::Relaxed);
        work_signal.1.notify_all();
        Ok(())
    });
    stopped.store(true, Ordering::Relaxed);
    work_signal.1.notify_all();
    scoped_result?;

    let final_length = source
        .len()
        .map_err(|error| DecodeError::input_io(frame_cursor.position(), error))?;
    if final_length != frame_cursor.length() {
        return Err(DecodeError::input_io(
            frame_cursor.position(),
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "compressed source length changed during decoding",
            ),
        ));
    }
    config.verify_expected_output(total_output)?;
    Ok(DecodeReport {
        compressed_bytes: frame_cursor.position(),
        decompressed_bytes: total_output,
        member_count,
        decoder_threads: config.decoder_threads,
        format,
        line_count: None,
    })
}

#[derive(Clone, Copy, Debug)]
struct CompressedRange {
    start: u64,
    end: u64,
}

#[derive(Clone, Copy, Debug)]
struct BgzfRange {
    start: u64,
    deflate_start: u64,
    end: u64,
}

fn index_bgzf<R: ReadAt + ?Sized>(
    source: &R,
    page_size: usize,
) -> Result<Option<Vec<BgzfRange>>, DecodeError> {
    let mut cursor = SourceCursor::new(source, page_size)?;
    if cursor.at_end() {
        return Ok(None);
    }
    let first = parse_member_header(&mut cursor, true)?;
    let Some(first_size) = first.bgzf_block_size else {
        return Ok(None);
    };

    let mut ranges = Vec::new();
    let mut header = first;
    let mut block_size = first_size;
    loop {
        let end = header.start.checked_add(u64::from(block_size) + 1).ok_or(
            DecodeError::InvalidGzip {
                offset: header.start,
                reason: GzipErrorKind::Truncated,
            },
        )?;
        if end > cursor.length() || end < header.deflate_start.saturating_add(8) {
            return Ok(None);
        }
        ranges.push(BgzfRange {
            start: header.start,
            deflate_start: header.deflate_start,
            end,
        });
        if end == cursor.length() {
            break;
        }
        cursor.seek(end)?;
        header = match parse_member_header(&mut cursor, false) {
            Ok(header) => header,
            Err(DecodeError::InvalidGzip { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        let Some(next_size) = header.bgzf_block_size else {
            return Ok(None);
        };
        block_size = next_size;
    }
    Ok(Some(ranges))
}

struct BgzfResult {
    index: usize,
    result: Result<Vec<u8>, DecodeError>,
}

#[cfg(feature = "sirocco")]
struct BgzfInflater {
    decoder: Box<sirocco::inflate::Decoder>,
    scratch: Vec<u8>,
}

#[cfg(not(feature = "sirocco"))]
struct BgzfInflater(RawInflater);

impl BgzfInflater {
    fn new() -> Result<Self, DecodeError> {
        #[cfg(feature = "sirocco")]
        {
            Ok(Self {
                decoder: Box::new(sirocco::inflate::Decoder::new(sirocco::Format::Deflate)),
                scratch: vec![0_u8; 64 * 1024 + 1],
            })
        }
        #[cfg(not(feature = "sirocco"))]
        {
            Ok(Self(RawInflater::new()?))
        }
    }
}

fn decode_bgzf_block_into<R: ReadAt + ?Sized>(
    source: &R,
    range: BgzfRange,
    member: u64,
    compressed: &mut Vec<u8>,
    output: &mut Vec<u8>,
    inflater: &mut BgzfInflater,
) -> Result<(), DecodeError> {
    const MAX_BGZF_OUTPUT: usize = 64 * 1024;
    let compressed_length =
        usize::try_from(range.end.saturating_sub(range.start)).map_err(|_| {
            DecodeError::InvalidGzip {
                offset: range.start,
                reason: GzipErrorKind::Truncated,
            }
        })?;
    read_range_reuse(source, range.start, compressed_length, compressed)?;
    let local_deflate =
        usize::try_from(range.deflate_start.saturating_sub(range.start)).map_err(|_| {
            DecodeError::InvalidGzip {
                offset: range.start,
                reason: GzipErrorKind::Truncated,
            }
        })?;
    let footer_start = compressed_length
        .checked_sub(8)
        .ok_or(DecodeError::InvalidGzip {
            offset: range.start,
            reason: GzipErrorKind::Truncated,
        })?;
    let payload = compressed
        .get(local_deflate..footer_start)
        .ok_or(DecodeError::InvalidGzip {
            offset: range.start,
            reason: GzipErrorKind::Truncated,
        })?;
    let footer = &compressed[footer_start..];
    let expected_crc = u32::from_le_bytes(footer[..4].try_into().expect("four bytes"));
    let expected_size = u32::from_le_bytes(footer[4..].try_into().expect("four bytes"));
    let decoded_length = usize::try_from(expected_size).map_err(|_| DecodeError::InvalidGzip {
        offset: range.start,
        reason: GzipErrorKind::Truncated,
    })?;
    if decoded_length > MAX_BGZF_OUTPUT {
        return Err(DecodeError::InvalidGzip {
            offset: range.start,
            reason: GzipErrorKind::Truncated,
        });
    }

    let writable = decoded_length.saturating_add(1);
    #[cfg(feature = "sirocco")]
    {
        inflater.decoder.reset();
        let progress = inflater
            .decoder
            .decompress(payload, &mut inflater.scratch[..writable], true)
            .map_err(|error| DecodeError::InvalidDeflate {
                bit_offset: range.deflate_start.saturating_mul(8),
                reason: sirocco_error_kind(error),
            })?;
        if !progress.done
            || progress.consumed != payload.len()
            || progress.output.len() != decoded_length
        {
            return Err(DecodeError::InvalidDeflate {
                bit_offset: range.deflate_start.saturating_mul(8),
                reason: DeflateErrorKind::InvalidData,
            });
        }
        let mut crc = Crc32::new();
        crc.update(progress.output);
        let actual_crc = crc.finish();
        if actual_crc != expected_crc {
            return Err(DecodeError::ChecksumMismatch {
                member,
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        output.extend_from_slice(progress.output);
        Ok(())
    }

    #[cfg(not(feature = "sirocco"))]
    {
        let inflater = &mut inflater.0;
        inflater.reset(range.deflate_start.saturating_mul(8))?;
        let old_length = output.len();
        output.reserve(writable);
        let spare = output.spare_capacity_mut();
        inflater.stream.next_in = payload.as_ptr();
        inflater.stream.avail_in = payload.len() as u32;
        inflater.stream.next_out = spare.as_mut_ptr().cast::<u8>();
        inflater.stream.avail_out = writable as u32;
        let input_before = inflater.stream.avail_in;
        let output_before = inflater.stream.avail_out;

        // SAFETY: `payload` remains live for the call and fits BGZF's 64 KiB
        // compressed-block bound. `output.reserve` provided at least `writable`
        // bytes of valid uninitialized spare capacity, exactly matching
        // `avail_out`; zlib writes them before Rust observes them.
        let status = unsafe { z::inflate(&mut inflater.stream, z::Z_FINISH) };
        let consumed =
            usize::try_from(input_before - inflater.stream.avail_in).expect("zlib uInt fits usize");
        let produced = usize::try_from(output_before - inflater.stream.avail_out)
            .expect("zlib uInt fits usize");
        if status != z::Z_STREAM_END || consumed != payload.len() || produced != decoded_length {
            return Err(DecodeError::InvalidDeflate {
                bit_offset: range.deflate_start.saturating_mul(8),
                reason: if status == z::Z_DATA_ERROR {
                    DeflateErrorKind::InvalidData
                } else {
                    DeflateErrorKind::BackendStatus(status)
                },
            });
        }
        // SAFETY: zlib reported `produced` bytes written through `next_out`, and
        // that pointer covered `writable` bytes in this vector's spare capacity.
        unsafe {
            output.set_len(old_length + produced);
        }
        let mut crc = Crc32::new();
        crc.update(&output[old_length..]);
        let actual_crc = crc.finish();
        if actual_crc != expected_crc {
            return Err(DecodeError::ChecksumMismatch {
                member,
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        Ok(())
    }
}

fn send_bgzf_result(
    sender: &mpsc::SyncSender<BgzfResult>,
    stopped: &AtomicBool,
    mut result: BgzfResult,
    task_slot: &mut ReusableTaskSlot<'_>,
) {
    loop {
        if stopped.load(Ordering::Relaxed) {
            task_slot.release();
            return;
        }
        match sender.try_send(result) {
            Ok(()) => return,
            Err(TrySendError::Disconnected(_)) => {
                task_slot.release();
                return;
            }
            Err(TrySendError::Full(returned)) => {
                task_slot.release();
                result = returned;
                thread::park_timeout(Duration::from_millis(1));
            }
        }
    }
}

const BGZF_BLOCKS_PER_TASK: usize = 8;
const SHARED_POOL_BGZF_TASK_PREFETCH: usize = 2;

#[allow(clippy::too_many_arguments)]
fn spawn_bgzf_worker<'scope, 'env: 'scope, R>(
    scope: &'scope thread::Scope<'scope, 'env>,
    worker_index: usize,
    source: &'env R,
    cancelled: &'env AtomicBool,
    ranges: &'env [BgzfRange],
    blocks_per_task: usize,
    queue: Arc<Injector<usize>>,
    stopped: Arc<AtomicBool>,
    available_tasks: Arc<AtomicUsize>,
    work_signal: Arc<(Mutex<()>, Condvar)>,
    sender: mpsc::SyncSender<BgzfResult>,
    adaptive_workers: Arc<AdaptiveWorkers>,
    exited_sender: mpsc::Sender<usize>,
) where
    R: ReadAt + ?Sized + 'env,
{
    scope.spawn(move || {
        let _registration = adaptive_workers.runtime.register_worker();
        let mut task_slot = adaptive_workers.runtime.reusable_task_slot();
        let mut compressed = Vec::new();
        let mut inflater = None;
        loop {
            if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                break;
            }
            if !adaptive_workers.worker_enabled(worker_index) {
                task_slot.release();
                if adaptive_workers.wait_until_enabled_or_retire(worker_index, &stopped) {
                    continue;
                }
                break;
            }
            let task_index = 'take_task: loop {
                match queue.steal() {
                    Steal::Success(index) => {
                        let remaining = available_tasks
                            .fetch_sub(1, Ordering::AcqRel)
                            .saturating_sub(1);
                        adaptive_workers.runtime.set_queued_tasks(remaining);
                        break 'take_task Some(index);
                    }
                    Steal::Retry => std::hint::spin_loop(),
                    Steal::Empty => {
                        task_slot.release();
                        if stopped.load(Ordering::Relaxed) || cancelled.load(Ordering::Relaxed) {
                            let _ = exited_sender.send(worker_index);
                            return;
                        }
                        if !adaptive_workers.worker_enabled(worker_index) {
                            break 'take_task None;
                        }
                        let (lock, signal) = &*work_signal;
                        let guard = lock.lock().expect("BGZF work mutex poisoned");
                        let _ = signal
                            .wait_timeout_while(guard, Duration::from_millis(1), |_| {
                                available_tasks.load(Ordering::Acquire) == 0
                                    && adaptive_workers.worker_enabled(worker_index)
                                    && !stopped.load(Ordering::Relaxed)
                                    && !cancelled.load(Ordering::Relaxed)
                            })
                            .expect("BGZF work mutex poisoned");
                    }
                }
            };
            let Some(task_index) = task_index else {
                continue;
            };
            let generation = adaptive_workers.start_work();
            let first_block = task_index * blocks_per_task;
            let past_last_block = (first_block + blocks_per_task).min(ranges.len());
            let mut decoded =
                Vec::with_capacity((past_last_block - first_block).saturating_mul(64 * 1024));
            task_slot.begin();
            let result = (|| {
                if inflater.is_none() {
                    inflater = Some(BgzfInflater::new()?);
                }
                let inflater = inflater
                    .as_mut()
                    .expect("the inflater was initialized immediately above");
                for (range_index, &range) in ranges
                    .iter()
                    .enumerate()
                    .take(past_last_block)
                    .skip(first_block)
                {
                    if cancelled.load(Ordering::Relaxed) {
                        return Err(DecodeError::Cancelled);
                    }
                    decode_bgzf_block_into(
                        source,
                        range,
                        range_index as u64,
                        &mut compressed,
                        &mut decoded,
                        inflater,
                    )?;
                }
                Ok(decoded)
            })();
            task_slot.end();
            let decoded_bytes = result.as_ref().map_or(0, Vec::len);
            adaptive_workers.observe_work(generation, decoded_bytes);
            send_bgzf_result(
                &sender,
                &stopped,
                BgzfResult {
                    index: task_index,
                    result,
                },
                &mut task_slot,
            );
        }
        let _ = exited_sender.send(worker_index);
    });
}

fn decode_bgzf_parallel<R, O>(
    source: &R,
    config: &Config,
    cancelled: &AtomicBool,
    output: &mut O,
    ranges: &[BgzfRange],
    runtime: &Arc<RuntimeState>,
) -> Result<DecodeReport, DecodeError>
where
    R: ReadAt + ?Sized,
    O: Output,
{
    let blocks_per_task = BGZF_BLOCKS_PER_TASK;
    let task_count = ranges.len().div_ceil(blocks_per_task);
    let worker_count = config.decoder_threads.min(task_count);
    let machine_parallelism = thread::available_parallelism().map_or(1, std::num::NonZero::get);
    let adaptive_workers = Arc::new(AdaptiveWorkers::new(
        worker_count,
        machine_parallelism,
        8 * 64 * 1024 * 16,
        task_count,
        Arc::clone(runtime),
    ));
    let worker_pool_count = adaptive_workers.worker_pool_limit().min(worker_count);
    let task_queue = Arc::new(Injector::new());
    let stopped = Arc::new(AtomicBool::new(false));
    let available_tasks = Arc::new(AtomicUsize::new(0));
    let work_signal = Arc::new((Mutex::new(()), Condvar::new()));
    runtime.set_queued_tasks(task_count);
    let pending_limit = config.in_flight_chunks.max(worker_pool_count);
    let task_window = if runtime.uses_shared_pool() {
        adaptive_workers
            .current_limit()
            .saturating_mul(SHARED_POOL_BGZF_TASK_PREFETCH)
            .min(task_count)
    } else {
        adaptive_workers.current_limit().min(task_count)
    };
    for index in 0..task_window {
        task_queue.push(index);
    }
    available_tasks.store(task_window, Ordering::Release);
    runtime.set_queued_tasks(task_window);
    let (sender, receiver) = mpsc::sync_channel::<BgzfResult>(pending_limit);
    let mut next_to_schedule = task_window;
    let mut next_to_emit = 0;
    let mut running = task_window;
    let mut reordered = BTreeMap::new();
    let mut total_output = 0_u64;

    let scoped_result = thread::scope(|scope| -> Result<(), DecodeError> {
        let _stop_on_exit = SignalledStopGuard {
            stopped: &stopped,
            work_signal: &work_signal.1,
            runtime,
        };
        let sender_template = sender;
        let (exited_sender, exited_receiver) = mpsc::channel();
        let mut live_workers = vec![false; worker_pool_count];

        while next_to_emit < task_count {
            while let Ok(worker_index) = exited_receiver.try_recv() {
                live_workers[worker_index] = false;
            }
            let spawn_target = adaptive_workers.current_limit().min(worker_pool_count);
            for (worker_index, is_live) in live_workers.iter_mut().enumerate().take(spawn_target) {
                if *is_live {
                    continue;
                }
                spawn_bgzf_worker(
                    scope,
                    worker_index,
                    source,
                    cancelled,
                    ranges,
                    blocks_per_task,
                    Arc::clone(&task_queue),
                    Arc::clone(&stopped),
                    Arc::clone(&available_tasks),
                    Arc::clone(&work_signal),
                    sender_template.clone(),
                    Arc::clone(&adaptive_workers),
                    exited_sender.clone(),
                );
                *is_live = true;
            }
            if cancelled.load(Ordering::Relaxed) {
                stopped.store(true, Ordering::Relaxed);
                return Err(DecodeError::Cancelled);
            }
            let result = match receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(result) => {
                    running = running.saturating_sub(1);
                    result
                }
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    stopped.store(true, Ordering::Relaxed);
                    return Err(DecodeError::WorkerPanicked);
                }
            };
            reordered.insert(result.index, result.result);

            while let Some(result) = reordered.remove(&next_to_emit) {
                let decoded = match result {
                    Ok(decoded) => decoded,
                    Err(error) => {
                        stopped.store(true, Ordering::Relaxed);
                        return Err(error);
                    }
                };
                let next_total = config.checked_output_total(total_output, decoded.len())?;
                total_output = next_total;
                if !decoded.is_empty() {
                    output.emit(decoded)?;
                }
                next_to_emit += 1;
                runtime.set_member_count((next_to_emit * blocks_per_task).min(ranges.len()) as u64);
            }

            let active_limit = adaptive_workers.current_limit();
            let scheduling_limit = if runtime.uses_shared_pool() {
                active_limit.saturating_mul(SHARED_POOL_BGZF_TASK_PREFETCH)
            } else {
                active_limit
            };
            while running < scheduling_limit
                && next_to_schedule < task_count
                && reordered.len() < pending_limit
            {
                let (lock, signal) = &*work_signal;
                let _guard = lock.lock().expect("BGZF work mutex poisoned");
                // A worker decrements after stealing, so make its matching
                // count visible before the queued task.
                let queued = available_tasks.fetch_add(1, Ordering::Release) + 1;
                task_queue.push(next_to_schedule);
                runtime.set_queued_tasks(queued);
                next_to_schedule += 1;
                running += 1;
                signal.notify_one();
            }
        }
        stopped.store(true, Ordering::Relaxed);
        Ok(())
    });
    stopped.store(true, Ordering::Relaxed);
    scoped_result?;

    let final_length = source.len().map_err(|error| {
        DecodeError::input_io(ranges.last().map_or(0, |range| range.end), error)
    })?;
    let compressed_bytes = ranges.last().map_or(0, |range| range.end);
    if final_length != compressed_bytes {
        return Err(DecodeError::input_io(
            compressed_bytes,
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "compressed source length changed during decoding",
            ),
        ));
    }

    config.verify_expected_output(total_output)?;
    Ok(DecodeReport {
        compressed_bytes,
        decompressed_bytes: total_output,
        member_count: ranges.len() as u64,
        decoder_threads: config.decoder_threads,
        format: Format::Gzip,
        line_count: None,
    })
}

#[cfg(test)]
mod tests {
    use super::{
        INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES, InputCursor, MAX_EXACT_GAP_BITS, MemberAccounting,
        MemberHeader, NativeError, NativeResult, NativeResultInbox, ResolveResult, SourceCursor,
        Window, batch_independent_headers, bridge_exact_gap, find_gzip_magic,
        find_gzip_magic_scalar, independent_member_task_candidate_limit, inflate_tail,
        send_native_result, send_resolve_result, validate_footer, wait_for_resolved,
    };
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::{Arc, mpsc};
    use std::thread;
    use std::time::Duration;

    fn header(start: u64) -> MemberHeader {
        MemberHeader {
            start,
            deflate_start: start + 10,
            bgzf_block_size: None,
        }
    }

    #[test]
    fn independent_member_tasks_are_bounded_by_span_and_candidate_count() {
        let headers = [
            header(0),
            header(100),
            header(999),
            header(1_000),
            header(1_100),
        ];
        let tasks =
            batch_independent_headers(&headers, 1_000, INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES);
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].headers().len(), 3);
        assert_eq!(tasks[1].headers().len(), 2);

        let headers = (0..=INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES)
            .map(|offset| header(offset as u64))
            .collect::<Vec<_>>();
        let tasks =
            batch_independent_headers(&headers, usize::MAX, INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES);
        assert_eq!(tasks.len(), 2);
        assert_eq!(
            tasks[0].headers().len(),
            INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES
        );
        assert_eq!(tasks[1].headers().len(), 1);

        assert_eq!(
            independent_member_task_candidate_limit(4 * 1024, 1024 * 1024),
            INDEPENDENT_MEMBER_TASK_MAX_CANDIDATES
        );
        assert_eq!(
            independent_member_task_candidate_limit(4 * 1024 + 1, 1024 * 1024),
            1
        );
    }

    #[test]
    fn dispatched_gzip_magic_scan_matches_scalar_across_vector_edges() {
        let mut bytes = vec![0_u8; 128];
        for offset in [0, 1, 15, 31, 32, 63, 64, 95, 96, 127] {
            bytes[offset] = 0x1F;
        }
        let mut scalar = Vec::new();
        let mut dispatched = Vec::new();
        find_gzip_magic_scalar(&bytes, 97, &mut scalar);
        find_gzip_magic(&bytes, 97, &mut dispatched);
        assert_eq!(dispatched, scalar);
    }

    #[test]
    fn zlib_rs_tail_stops_at_exact_stored_block_boundary() {
        let encoded = [
            0, 5, 0, 250, 255, b'h', b'e', b'l', b'l', b'o', 1, 5, 0, 250, 255, b'w', b'o', b'r',
            b'l', b'd',
        ];
        let first_block_end = 10 * 8;
        let mut inflater = None;
        let tail = inflate_tail(
            &encoded,
            0,
            first_block_end,
            &Window::empty(),
            1024,
            true,
            15,
            &mut inflater,
        )
        .unwrap();
        assert_eq!(tail.output, b"hello");
        assert_eq!(tail.end_bit, first_block_end);
        assert!(!tail.reached_stream_end);
    }

    #[test]
    fn zlib_rs_tail_recognizes_final_z_block_boundary() {
        // Empty final fixed-Huffman block. Z_BLOCK reaches its end-of-block
        // before a subsequent inflate call would report Z_STREAM_END.
        let mut inflater = None;
        let tail = inflate_tail(
            &[0x03, 0x00],
            0,
            1,
            &Window::empty(),
            1024,
            false,
            15,
            &mut inflater,
        )
        .unwrap();
        assert!(tail.output.is_empty());
        assert_eq!(tail.end_bit, 16);
        assert!(tail.reached_stream_end);
    }

    #[test]
    fn exact_gap_bridge_accepts_empty_stored_flush_block() {
        let encoded = [
            0, 5, 0, 250, 255, b'h', b'e', b'l', b'l', b'o', // first stored block
            0, 0, 0, 255, 255, // empty non-final stored block
            1, 5, 0, 250, 255, b'w', b'o', b'r', b'l', b'd', // final block
        ];
        let predecessor = Window::empty().advanced_by(b"hello");
        let mut compressed = Vec::new();
        let mut inflater = None;
        let bridge = bridge_exact_gap(
            encoded.as_slice(),
            10 * 8,
            15 * 8,
            &predecessor,
            1024,
            15,
            &mut compressed,
            &mut inflater,
        )
        .unwrap()
        .expect("the empty stored block is a valid short bridge");

        assert_eq!(bridge.start_bit, 10 * 8);
        assert_eq!(bridge.end_bit, 15 * 8);
        assert!(bridge.output.resolve(&predecessor).unwrap().is_empty());
    }

    #[test]
    fn exact_gap_bridge_accepts_empty_fixed_block() {
        // Non-final fixed-Huffman block containing only its end-of-block code.
        // DEFLATE transmits the three-bit header and seven-bit EOB LSB-first.
        let encoded = [0x02, 0x00];
        let mut compressed = Vec::new();
        let mut inflater = None;
        let bridge = bridge_exact_gap(
            encoded.as_slice(),
            0,
            10,
            &Window::empty(),
            1024,
            15,
            &mut compressed,
            &mut inflater,
        )
        .unwrap()
        .expect("the empty fixed block is a valid short bridge");

        assert_eq!(bridge.end_bit, 10);
        assert!(bridge.output.resolve(&Window::empty()).unwrap().is_empty());
    }

    #[test]
    fn exact_gap_bridge_preserves_low_output_and_history() {
        let encoded = [
            0, 1, 0, 254, 255, b'!', // one-byte non-final stored block
            1, 0, 0, 255, 255, // empty final stored block
        ];
        let predecessor = Window::new(b"history".to_vec()).unwrap();
        let mut compressed = Vec::new();
        let mut inflater = None;
        let bridge = bridge_exact_gap(
            encoded.as_slice(),
            0,
            6 * 8,
            &predecessor,
            1024,
            15,
            &mut compressed,
            &mut inflater,
        )
        .unwrap()
        .expect("a low-output block is a valid short bridge");

        assert_eq!(
            bridge.output.window_after(&predecessor).unwrap().as_slice(),
            b"history!"
        );
        assert_eq!(bridge.output.resolve(&predecessor).unwrap(), b"!");
    }

    #[test]
    fn exact_gap_bridge_rejects_unbounded_or_inexact_spans() {
        let mut compressed = Vec::new();
        let mut inflater = None;
        assert!(
            bridge_exact_gap(
                &[][..],
                0,
                MAX_EXACT_GAP_BITS + 1,
                &Window::empty(),
                1024,
                15,
                &mut compressed,
                &mut inflater,
            )
            .unwrap()
            .is_none()
        );

        let empty_stored = [0, 0, 0, 255, 255];
        assert!(
            bridge_exact_gap(
                empty_stored.as_slice(),
                0,
                39,
                &Window::empty(),
                1024,
                15,
                &mut compressed,
                &mut inflater,
            )
            .is_err()
        );
    }

    #[test]
    fn footer_validation_recovers_backend_read_ahead() {
        let mut accounting = MemberAccounting::new();
        accounting.update(b"hello");
        let (crc, size) = accounting.gzip_values().unwrap();

        let mut encoded = Vec::new();
        encoded.extend_from_slice(&crc.to_le_bytes());
        encoded.extend_from_slice(&size.to_le_bytes());
        encoded.extend_from_slice(&[1, 2, 3, 4, 5, 6]);

        let mut cursor = SourceCursor::new(encoded.as_slice(), 4).unwrap();
        assert_eq!(validate_footer(&mut cursor, 6, 0, &accounting).unwrap(), 0);
        assert_eq!(cursor.position(), 8);
    }

    #[test]
    fn resolution_wait_drains_native_results_without_losing_order() {
        let (finished_sender, finished_receiver) = mpsc::channel();

        thread::spawn(move || {
            let stopped = Arc::new(AtomicBool::new(false));
            let (native_sender, native_receiver) = mpsc::sync_channel(2);
            let (resolve_sender, resolve_receiver) = mpsc::sync_channel(1);
            for index in [0, 1] {
                native_sender
                    .send(NativeResult {
                        index,
                        result: Err(NativeError::UnexpectedEof),
                    })
                    .unwrap();
            }

            let worker_stopped = Arc::clone(&stopped);
            let worker = thread::spawn(move || {
                send_native_result(
                    &native_sender,
                    &worker_stopped,
                    NativeResult {
                        index: 2,
                        result: Err(NativeError::UnexpectedEof),
                    },
                );
                send_resolve_result(
                    &resolve_sender,
                    &worker_stopped,
                    ResolveResult {
                        sequence: 0,
                        result: Ok((vec![1], vec![2], vec![3])),
                    },
                );
            });

            let mut native_results = NativeResultInbox::new(native_receiver);
            let mut resolve_pending = BTreeMap::new();
            let resolved = wait_for_resolved(
                &resolve_receiver,
                &mut resolve_pending,
                &mut native_results,
                1,
                0,
                &stopped,
                0,
            )
            .unwrap();
            worker.join().unwrap();
            native_results.drain_available(1);
            finished_sender
                .send((resolved, native_results.pending_indices()))
                .unwrap();
        });

        let (resolved, native_indices) = finished_receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("resolution wait deadlocked behind the full native-result channel");
        assert_eq!(resolved, (vec![1], vec![2], vec![3]));
        assert_eq!(native_indices, [1, 2]);
    }
}
