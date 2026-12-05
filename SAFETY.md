# Safety

The crate denies unsafe operations inside unsafe functions:

```rust
#![deny(unsafe_op_in_unsafe_fn)]
```

There is no unsafe public API. One private manual `Send` implementation, for the
resumable sequential decoder, is justified below; there is no manual `Sync`.

## Structural analysis

Structural analysis uses one private unaligned input load in its refill slow
path. It executes only after `available.len() >= 8` proves that a complete
initialized `u64` lies at the slice pointer. `read_unaligned` removes the
alignment requirement, and `to_le` normalizes the loaded word before the
cursor masks off only the bytes it consumes. A shorter page uses a local array
and safe slice copying instead.

Decoded output stays in a fixed 40 KiB linear allocation: 32 KiB of reachable
history and at most 8 KiB awaiting a checksum update. Every DEFLATE distance is
validated against both the declared zlib window and available history before
it selects a safe `copy_within` range. Result vectors use checked retention
limits and fallible reserve. Symbol and reference counters cannot exceed the
checked total output count, which is established before their direct
increments.

## zlib-rs ABI adapter

`inflate.rs` contains a private RAII wrapper around `libz-rs-sys`.

- `inflateInit2_` receives a live, uniquely borrowed `z_stream`, the matching
  Rust structure size, zlib-rs's static version string, and a checked raw-window
  value from `-8` through `-15`.
- Every `inflate` call sets `next_in/avail_in` to a live immutable page and
  `next_out/avail_out` to either a live unique `Vec<u8>` allocation or its spare
  capacity. Neither allocation moves during the call. Consumed and produced
  lengths come only from the backend's reduced `avail_*` fields. When spare
  capacity is used, `Vec::set_len` exposes exactly the byte count zlib-rs
  reported initialized and never more than the proven capacity.
- The resumable decoder clears `next_in`, `next_out`, and their lengths
  immediately after each `inflate` call, before it can yield or move.
- `inflatePrime` supplies at most seven unread low-order bits from one source
  byte before the first inflate call.
- `inflateSetDictionary` receives an immutable slice no larger than 32 KiB.
- `inflateReset` or `inflateReset2` receives the same uniquely owned initialized
  stream between completed streams. `inflateReset2` receives the same checked
  negative raw-window range used at initialization. Neither is called
  concurrently with `inflate`.
- `inflateEnd` runs exactly once for each successfully initialized stream.
- `crc32_z` and `adler32_z` receive live immutable byte slices and use their
  exact lengths.

The BGZF fast path reserves the footer-declared output size plus one byte,
passes only that spare capacity to zlib-rs, checks `Z_STREAM_END`, exact input
consumption, and exact output size, then calls `Vec::set_len` with the backend's
reported initialized byte count. The extra byte distinguishes an exact-size
decode from an output-buffer exhaustion condition, including empty EOF blocks.

The dense ordinary-member path supplies live immutable input chunks and only
the spare capacity remaining beneath its per-member output bound. It exposes
exactly the initialized byte count reported by zlib-rs, verifies that the
stream reached `Z_STREAM_END`, and authenticates CRC32 and ISIZE before the
coordinator can emit the buffer.

The existing-index parallel path reuses the same `RawInflater` and calls
`inflate` directly only to request `Z_BLOCK` boundary reporting. Its positional
cursor page cannot refill or move while the call is active. The output pointer
covers the spare capacity between the vector's current length and the
configured chunk bound, and `avail_out` advertises exactly that smaller count.
After clearing all backend pointers, the path advances the vector length by
only the reported produced count. Multiple internal blocks may append to one
allocation, but the capacity proof is repeated before every call. The worker
owns the inflater, cursor, and vector exclusively for its lifetime.

The unpublished benchmark crate has a smaller DEFLATE-only adapter for corpus
generation. It validates both slice and output-buffer lengths as `u32` before
initializing zlib-rs, gives `deflate` live non-overlapping input and output
allocations that cannot move during the call, and exposes only the produced
prefix reported through `avail_out`. Initialization, the sole `Z_FINISH` call,
and `deflateEnd` are serialized on one uniquely owned local `z_stream`;
`deflateEnd` runs exactly once after every successful initialization. No unsafe
function or value from this unpublished helper is part of a public decoder API.

## Resumable decoder `Send`

`SequentialDecoder<C>` has a private `unsafe impl<C: Send> Send`. Its zlib-rs
`z_stream` contains raw pointers, so Rust cannot derive this property even
though the state is movable:

- the decoder exclusively owns the cursor and initialized inflater, and all
  decode operations require `&mut self`, preventing concurrent calls;
- zlib-rs inflate state is not attached to the OS thread that initialized it;
- the only pointers into caller-owned input/output storage are `next_in` and
  `next_out`, and the state machine clears both before returning a chunk,
  returning an error, or otherwise yielding control;
- zlib-rs's private allocations remain at stable heap addresses when the Rust
  wrapper moves, and its RAII wrapper still invokes `inflateEnd` exactly once;
- when the optional `sirocco` feature is enabled, the additional `SiroccoStream`
  state is pure Rust and is statically asserted `Send` at compile time so the
  manual `unsafe impl Send` cannot mask a non-`Send` field;
- `C: Send` separately proves that the externally supplied input state can move.

This implementation is required to preserve `DecoderReader: Read + Send` when
the reader owns an in-progress non-seekable inflate operation. It does not make
the decoder `Sync` and exposes no unsafe contract to callers.

## SIMD gzip-header scan

The x86-64 header prefilter calls its AVX2 implementation only after runtime
feature detection. Each unaligned 32-byte load is guarded by
`offset + 32 <= candidate_limit <= input.len()`. The resulting bit mask only
selects byte offsets for safe Rust to validate; it never establishes a gzip
boundary or bypasses full member inflation and trailer verification.
The AArch64 NEON implementation similarly guards each 16-byte input load and
stores its comparison lanes only into a live local 16-byte array.

## SIMD newline counting

Optional line counting scans only final ordered byte slices. On x86-64, AVX2
is called only after runtime detection; otherwise the SSE2 implementation is
valid because SSE2 is part of the architecture baseline. Their unaligned loads
are guarded by `offset + width <= bytes.len()`, and comparison masks are only
counted, never used for memory access. On AArch64, Advanced SIMD is baseline and
the NEON loop applies the same 16-byte bound before each unaligned load. Every
implementation sends its shorter tail through safe scalar Rust and is
differentially tested against that scalar implementation across vector edges,
randomized contents, and every starting-address displacement from zero through
63 bytes.

## Native DEFLATE bit loads

The production bit reader, the speculative `FastBitReader`, and the analyzer
refill path perform an unaligned `u64` load only after proving that eight bytes
remain beginning at the requested offset.
`read_unaligned` removes the alignment requirement; conversion with `to_le`
gives the RFC 1951 stream bit order on every target. In `FastBitReader`,
`bitsleft` is maintained in `0..=63` so branchless refill (`bitbuf |= word <<
bitsleft; bitsleft |= 56`) never shifts out of range and guarantees at least 56
valid bits, covering any complete literal/length + distance + extra-bits
sequence (at most 48 bits). The short end-of-input path is entirely safe Rust
and retains the authoritative EOF checks.

`find_next_structural_candidate` performs two unaligned `u64` loads (covering
bytes `byte_offset..byte_offset + 16`) only after proving
`bytes.len().saturating_sub(byte_offset) >= 16`. Both loads are normalized with
`to_le`, and the trailing bytes within 16 bytes of the slice end fall back to
safe scalar reads.

## Speculative output word-wide LZ77 copies

In `decode_compressed_block_unknown`, the fast loop writes literal `Symbol`s
and in-chunk LZ77 matches directly into the `Vec<Symbol>` spare capacity via
`*mut u16` (`Symbol` is `#[repr(transparent)]` over `u16`). The loop maintains
`out_pos <= output.capacity().min(output_limit).saturating_sub(258 + 16)`,
proving that every literal store, max-length (258-symbol) match, and 8-symbol
(`u128`) or 4-symbol (`u64`) overrun write stays strictly inside the live
allocation and never exceeds `output_limit`. In `copy_match_fast`, every wide
copy branch requires `distance >= width`, so each unaligned load reads only
slots at indices `< out_pos + copied` that are already initialized. Matches
referencing the predecessor window (`distance > out_pos`), buffer growth, and
the tail within 274 symbols of `output_limit` sync `output.set_len(out_pos)`
before leaving the fast loop, and `set_len` exposes only initialized elements.

## SIMD marker replacement

The x86_64 implementation is called only after runtime SSE4.1 detection. Each
unaligned 128-bit input load operates on an eight-symbol chunk proven to be
inside the source slice; each 64-bit output store has the same proof. Vectors
containing any marker use the scalar checked mapper.

The AArch64 implementation relies on baseline NEON. Its eight-lane loads and
stores use the same chunk bounds. Both implementations are differentially
tested against scalar replacement with mixed literal/marker input.

Large marker buffers with a complete predecessor window use a branch-free
64 KiB lookup table. The output vector reserves exactly one byte per input
symbol. A safe loop writes every corresponding `MaybeUninit<u8>` slot in its
spare capacity exactly once; only then does one `Vec::set_len` expose precisely
that initialized count. The allocation does not move during the loop and no
uninitialized byte is read.
