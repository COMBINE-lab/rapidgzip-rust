//! Native block decoder used by speculative rapidgzip tasks.
//!
//! This is a clean Rust implementation of RFC 1951.  A task beginning at an
//! internal block boundary seeds its 32 KiB history with marker symbols. LZ77
//! copies retain those symbols, so successful work is resolved rather than
//! decoded again once the real predecessor window becomes available.

use super::marker::{MarkerBuffer, Symbol, WINDOW_SIZE, Window};
#[cfg(test)]
use std::array;
use std::sync::OnceLock;

const MAX_BITS: usize = 15;
pub(crate) const END_OF_BLOCK: usize = 256;

const LITLEN_ROOT_BITS: usize = 10;
const LITLEN_ROOT_SIZE: usize = 1 << LITLEN_ROOT_BITS;
const LITLEN_ROOT_MASK: u64 = (LITLEN_ROOT_SIZE - 1) as u64;
const LITLEN_TABLE_SIZE: usize = 1536;
const _: () = assert!(LITLEN_TABLE_SIZE >= LITLEN_ROOT_SIZE + 512);

const DIST_ROOT_BITS: usize = 9;
const DIST_ROOT_SIZE: usize = 1 << DIST_ROOT_BITS;
const DIST_ROOT_MASK: u64 = (DIST_ROOT_SIZE - 1) as u64;
const DIST_TABLE_SIZE: usize = 640;
const _: () = assert!(DIST_TABLE_SIZE >= DIST_ROOT_SIZE + 128);

const PRECODE_BITS: usize = 7;
const PRECODE_TABLE_SIZE: usize = 1 << PRECODE_BITS;
const PRECODE_MASK: u64 = (PRECODE_TABLE_SIZE - 1) as u64;

const ENTRY_LITERAL: u32 = 1 << 31;
const ENTRY_SUBTABLE: u32 = 1 << 30;
const ENTRY_EOB: u32 = 1 << 29;
const ENTRY_INVALID: u32 = 1 << 28;
const ENTRY_PAYLOAD_MASK: u32 = 0x7FFF;

pub(crate) const LENGTH_BASE: [usize; 29] = [
    3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99, 115, 131,
    163, 195, 227, 258,
];
pub(crate) const LENGTH_EXTRA: [u8; 29] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 0,
];
pub(crate) const DISTANCE_BASE: [usize; 30] = [
    1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025, 1537,
    2049, 3073, 4097, 6145, 8193, 12_289, 16_385, 24_577,
];
pub(crate) const DISTANCE_EXTRA: [u8; 30] = [
    0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12, 12, 13,
    13,
];
const PRECODE_ORDER: [usize; 19] = [
    16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15,
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Error {
    UnexpectedEof,
    InvalidBlockType,
    InvalidStoredLength,
    InvalidHuffmanTree,
    InvalidCodeLengths,
    InvalidSymbol,
    InvalidDistance,
    OutputLimit,
    BoundaryMismatch,
}

/// Bit operations shared by the speculative decoder and structural analyzer.
///
/// The production decoder implements this over an in-memory task slice. The
/// analyzer implements it over the common bounded input cursor. Generic
/// monomorphization keeps the existing hot decoder free of dynamic dispatch.
pub(crate) trait DeflateBits {
    /// Error type appropriate to the caller's input model.
    type Error;

    /// Reads `count` little-endian DEFLATE bits and advances the cursor.
    fn read_bits(&mut self, count: u8) -> Result<u32, Self::Error>;

    /// Peeks up to `count` bits, zero-padding past EOF while reporting how many
    /// real bits were available.
    fn peek_bits_padded(&mut self, count: u8) -> Result<(u32, u8), Self::Error>;

    /// Advances over bits already proven available by a preceding peek.
    fn advance_bits(&mut self, count: u8) -> Result<(), Self::Error>;

    /// Translates a structural decoder failure at the current bit position.
    fn error(&self, error: Error) -> Self::Error;
}

#[derive(Clone)]
struct BitReader<'a> {
    bytes: &'a [u8],
    bit_offset: usize,
}

impl<'a> BitReader<'a> {
    #[inline]
    fn at(bytes: &'a [u8], bit_offset: usize) -> Result<Self, Error> {
        if bit_offset > bytes.len().saturating_mul(8) {
            return Err(Error::UnexpectedEof);
        }
        Ok(Self { bytes, bit_offset })
    }

    #[cfg(test)]
    const fn position(&self) -> usize {
        self.bit_offset
    }

    #[inline(always)]
    fn word_at(&self, byte_offset: usize) -> u64 {
        word_at(self.bytes, byte_offset)
    }

    #[inline(always)]
    fn read_bits(&mut self, count: u8) -> Result<u32, Error> {
        debug_assert!(count <= 24);
        let byte_offset = self.bit_offset / 8;
        let shift = self.bit_offset % 8;
        if self.bytes.len().saturating_sub(byte_offset) >= 8 {
            // SAFETY: the length check proves that eight initialized bytes are
            // available. With `shift <= 7` and `count <= 24`, every requested
            // bit is contained in that word, so advancing cannot pass EOF.
            let word = unsafe {
                std::ptr::read_unaligned(self.bytes.as_ptr().add(byte_offset).cast::<u64>())
            }
            .to_le();
            self.bit_offset += usize::from(count);
            let mask = if count == 0 { 0 } else { (1_u64 << count) - 1 };
            return Ok(((word >> shift) & mask) as u32);
        }
        if self
            .bit_offset
            .checked_add(usize::from(count))
            .is_none_or(|end| end > self.bytes.len().saturating_mul(8))
        {
            return Err(Error::UnexpectedEof);
        }
        let word = self.word_at(byte_offset);
        self.bit_offset += usize::from(count);
        let mask = if count == 0 { 0 } else { (1_u64 << count) - 1 };
        Ok(((word >> shift) & mask) as u32)
    }

    #[inline(always)]
    fn peek_bits_padded(&self, count: u8) -> (u32, u8) {
        let byte_offset = self.bit_offset / 8;
        let shift = self.bit_offset % 8;
        if self.bytes.len().saturating_sub(byte_offset) >= 8 {
            // SAFETY: the length check proves that the unaligned eight-byte
            // load is within `bytes`. Huffman peeks request at most 15 bits,
            // which fit in the word even at the largest seven-bit shift.
            let word = unsafe {
                std::ptr::read_unaligned(self.bytes.as_ptr().add(byte_offset).cast::<u64>())
            }
            .to_le();
            let mask = if count == 0 { 0 } else { (1_u64 << count) - 1 };
            return (((word >> shift) & mask) as u32, count);
        }
        let available = self
            .bytes
            .len()
            .saturating_mul(8)
            .saturating_sub(self.bit_offset)
            .min(usize::from(count));
        let word = self.word_at(byte_offset);
        let mask = if count == 0 { 0 } else { (1_u64 << count) - 1 };
        (((word >> shift) & mask) as u32, available as u8)
    }

    #[cfg(test)]
    #[inline(always)]
    fn align_to_byte(&mut self) {
        self.bit_offset = self.bit_offset.saturating_add(7) & !7;
    }
}

impl DeflateBits for BitReader<'_> {
    type Error = Error;

    #[inline(always)]
    fn read_bits(&mut self, count: u8) -> Result<u32, Self::Error> {
        BitReader::read_bits(self, count)
    }

    #[inline(always)]
    fn peek_bits_padded(&mut self, count: u8) -> Result<(u32, u8), Self::Error> {
        Ok(BitReader::peek_bits_padded(self, count))
    }

    #[inline(always)]
    fn advance_bits(&mut self, count: u8) -> Result<(), Self::Error> {
        self.bit_offset += usize::from(count);
        Ok(())
    }

    #[inline(always)]
    fn error(&self, error: Error) -> Self::Error {
        error
    }
}

struct FastBitReader<'a> {
    bytes: &'a [u8],
    in_pos: usize,
    bitbuf: u64,
    bitsleft: u32,
}

impl<'a> FastBitReader<'a> {
    #[inline]
    fn at(bytes: &'a [u8], bit_offset: usize) -> Result<Self, Error> {
        if bit_offset > bytes.len().saturating_mul(8) {
            return Err(Error::UnexpectedEof);
        }
        let mut reader = Self {
            bytes,
            in_pos: bit_offset / 8,
            bitbuf: 0,
            bitsleft: 0,
        };
        reader.refill();
        let skip = (bit_offset % 8) as u32;
        if skip != 0 {
            if reader.bitsleft < skip {
                return Err(Error::UnexpectedEof);
            }
            reader.bitbuf >>= skip;
            reader.bitsleft -= skip;
        }
        Ok(reader)
    }

    #[inline(always)]
    const fn position(&self) -> usize {
        self.in_pos * 8 - self.bitsleft as usize
    }

    #[inline(always)]
    fn refill(&mut self) {
        if self.bytes.len().saturating_sub(self.in_pos) >= 8 {
            // SAFETY: the length check proves that eight initialized bytes
            // remain starting at `in_pos`. `bitsleft` is maintained in `0..=63`.
            let word = unsafe {
                std::ptr::read_unaligned(self.bytes.as_ptr().add(self.in_pos).cast::<u64>())
            }
            .to_le();
            self.bitbuf |= word << self.bitsleft;
            self.in_pos += ((63 - self.bitsleft) >> 3) as usize;
            self.bitsleft |= 56;
        } else {
            self.refill_slow();
        }
    }

    #[cold]
    fn refill_slow(&mut self) {
        debug_assert!(self.bitsleft <= 63);
        self.bitbuf &= (1_u64 << self.bitsleft) - 1;
        while self.bitsleft < 56 && self.in_pos < self.bytes.len() {
            self.bitbuf |= u64::from(self.bytes[self.in_pos]) << self.bitsleft;
            self.in_pos += 1;
            self.bitsleft += 8;
        }
    }

    #[inline(always)]
    fn read_bits(&mut self, count: u8) -> Result<u32, Error> {
        debug_assert!(count <= 24);
        if self.bitsleft < u32::from(count) {
            self.refill();
            if self.bitsleft < u32::from(count) {
                return Err(Error::UnexpectedEof);
            }
        }
        let mask = (1_u64 << count) - 1;
        let value = (self.bitbuf & mask) as u32;
        self.bitbuf >>= count;
        self.bitsleft -= u32::from(count);
        Ok(value)
    }

    #[inline(always)]
    fn align_to_byte(&mut self) {
        let drop = self.bitsleft & 7;
        self.bitbuf >>= drop;
        self.bitsleft -= drop;
    }

    fn read_stored_slice(&mut self, len: usize) -> Result<&'a [u8], Error> {
        debug_assert_eq!(self.bitsleft & 7, 0);
        let byte_pos = self.in_pos - (self.bitsleft as usize / 8);
        let Some(end) = byte_pos.checked_add(len) else {
            return Err(Error::UnexpectedEof);
        };
        if end > self.bytes.len() {
            return Err(Error::UnexpectedEof);
        }
        self.in_pos = end;
        self.bitbuf = 0;
        self.bitsleft = 0;
        Ok(&self.bytes[byte_pos..end])
    }
}

pub(crate) struct FastTables {
    litlen: [u32; LITLEN_TABLE_SIZE],
    dist: [u32; DIST_TABLE_SIZE],
}

impl FastTables {
    pub(crate) const fn new() -> Self {
        Self {
            litlen: [ENTRY_INVALID; LITLEN_TABLE_SIZE],
            dist: [ENTRY_INVALID; DIST_TABLE_SIZE],
        }
    }
}

fn validate_code_lengths(lengths: &[u8]) -> Result<([u16; MAX_BITS + 1], usize), Error> {
    let mut counts = [0_u16; MAX_BITS + 1];
    let mut max_len = 0_usize;
    let mut symbol_count = 0_usize;
    for &length in lengths {
        let len = usize::from(length);
        if len > MAX_BITS {
            return Err(Error::InvalidHuffmanTree);
        }
        if len != 0 {
            counts[len] += 1;
            symbol_count += 1;
            if len > max_len {
                max_len = len;
            }
        }
    }
    if symbol_count == 0 {
        return Err(Error::InvalidHuffmanTree);
    }
    let mut remaining = 1_i32;
    for &count in counts.iter().skip(1) {
        remaining = remaining * 2 - i32::from(count);
        if remaining < 0 {
            return Err(Error::InvalidHuffmanTree);
        }
    }
    if remaining != 0 && !(symbol_count == 1 && counts[1] == 1) {
        return Err(Error::InvalidHuffmanTree);
    }
    Ok((counts, max_len))
}

fn build_fast_table<const ROOT_BITS: usize, F>(
    lengths: &[u8],
    entries: &mut [u32],
    encode_payload: F,
) -> Result<(), Error>
where
    F: Fn(usize) -> u32,
{
    let (counts, max_len) = validate_code_lengths(lengths)?;
    let root_size = 1_usize << ROOT_BITS;
    entries[..root_size].fill(ENTRY_INVALID);

    let mut next_code = [0_u16; MAX_BITS + 1];
    let mut code = 0_u16;
    for bits in 1..=MAX_BITS {
        code = (code + counts[bits - 1]) << 1;
        next_code[bits] = code;
    }

    let mut long_syms = [(0_u16, 0_u8, 0_u32); 288];
    let mut long_count = 0_usize;

    for (symbol, &length) in lengths.iter().enumerate() {
        if length == 0 {
            continue;
        }
        let len = usize::from(length);
        let canonical = next_code[len];
        next_code[len] += 1;
        let payload = encode_payload(symbol);

        if len <= ROOT_BITS {
            let entry = if payload == ENTRY_INVALID {
                ENTRY_INVALID
            } else {
                payload | (len as u32)
            };
            let rev = usize::from(reverse_low_bits(canonical, len));
            let step = 1_usize << len;
            let mut idx = rev;
            while idx < root_size {
                entries[idx] = entry;
                idx += step;
            }
        } else {
            long_syms[long_count] = (canonical, length, payload);
            long_count += 1;
        }
    }

    if max_len > ROOT_BITS {
        const { assert!(ROOT_BITS <= LITLEN_ROOT_BITS) };
        let mut sub_bits_by_prefix = [0_u8; 1 << LITLEN_ROOT_BITS];
        for &(canonical, length, _) in &long_syms[..long_count] {
            let sub_len = length - ROOT_BITS as u8;
            let prefix = usize::from(reverse_low_bits(canonical >> sub_len, ROOT_BITS));
            if sub_len > sub_bits_by_prefix[prefix] {
                sub_bits_by_prefix[prefix] = sub_len;
            }
        }

        let mut next_free = root_size;
        for &(canonical, length, _) in &long_syms[..long_count] {
            let sub_len = length - ROOT_BITS as u8;
            let prefix = usize::from(reverse_low_bits(canonical >> sub_len, ROOT_BITS));
            if (entries[prefix] & ENTRY_SUBTABLE) == 0 {
                let sub_bits = sub_bits_by_prefix[prefix];
                let sub_size = 1_usize << sub_bits;
                if next_free + sub_size > entries.len() {
                    return Err(Error::InvalidHuffmanTree);
                }
                entries[prefix] = ENTRY_SUBTABLE
                    | ((next_free as u32) << 8)
                    | (u32::from(sub_bits) << 4)
                    | (ROOT_BITS as u32);
                next_free += sub_size;
            }
        }

        for &(canonical, length, payload) in &long_syms[..long_count] {
            let sub_len = usize::from(length) - ROOT_BITS;
            let prefix = usize::from(reverse_low_bits(canonical >> sub_len, ROOT_BITS));
            let root_entry = entries[prefix];
            let sub_offset = ((root_entry >> 8) & ENTRY_PAYLOAD_MASK) as usize;
            let sub_bits = ((root_entry >> 4) & 0xF) as usize;
            let sub_size = 1_usize << sub_bits;
            let sub_code = canonical & ((1_u16 << sub_len) - 1);
            let sub_rev = usize::from(reverse_low_bits(sub_code, sub_len));
            let sub_entry = if payload == ENTRY_INVALID {
                ENTRY_INVALID
            } else {
                payload | (sub_len as u32)
            };
            let step = 1_usize << sub_len;
            let mut idx = sub_rev;
            while idx < sub_size {
                entries[sub_offset + idx] = sub_entry;
                idx += step;
            }
        }
    }

    Ok(())
}

#[inline(always)]
fn encode_litlen_payload(symbol: usize) -> u32 {
    match symbol {
        0..=255 => ENTRY_LITERAL | ((symbol as u32) << 8),
        END_OF_BLOCK => ENTRY_EOB,
        257..=285 => {
            let idx = symbol - 257;
            ((LENGTH_BASE[idx] as u32) << 8) | (u32::from(LENGTH_EXTRA[idx]) << 4)
        }
        _ => ENTRY_INVALID,
    }
}

#[inline(always)]
fn encode_dist_payload(symbol: usize) -> u32 {
    if symbol < DISTANCE_BASE.len() {
        ((DISTANCE_BASE[symbol] as u32) << 8) | (u32::from(DISTANCE_EXTRA[symbol]) << 4)
    } else {
        ENTRY_INVALID
    }
}

fn fixed_fast_tables() -> &'static FastTables {
    static TABLES: OnceLock<FastTables> = OnceLock::new();
    TABLES.get_or_init(|| {
        let mut literal_lengths = [0_u8; 288];
        literal_lengths[..144].fill(8);
        literal_lengths[144..256].fill(9);
        literal_lengths[256..280].fill(7);
        literal_lengths[280..].fill(8);
        let distance_lengths = [5_u8; 32];
        let mut tables = FastTables::new();
        build_fast_table::<LITLEN_ROOT_BITS, _>(
            &literal_lengths,
            &mut tables.litlen,
            encode_litlen_payload,
        )
        .expect("RFC 1951 fixed literal tree is valid");
        build_fast_table::<DIST_ROOT_BITS, _>(
            &distance_lengths,
            &mut tables.dist,
            encode_dist_payload,
        )
        .expect("RFC 1951 fixed distance tree is valid");
        tables
    })
}

fn read_dynamic_lengths_fast(
    reader: &mut FastBitReader<'_>,
    lengths: &mut [u8; 320],
) -> Result<(usize, usize), Error> {
    let literal_count = 257 + reader.read_bits(5)? as usize;
    let distance_count = 1 + reader.read_bits(5)? as usize;
    let precode_count = 4 + reader.read_bits(4)? as usize;
    if literal_count > 286 || distance_count > 32 {
        return Err(Error::InvalidCodeLengths);
    }

    let mut precode_lengths = [0_u8; 19];
    for &symbol in PRECODE_ORDER.iter().take(precode_count) {
        precode_lengths[symbol] = reader.read_bits(3)? as u8;
    }

    let (counts, max_len) = validate_code_lengths(&precode_lengths)?;
    if max_len > PRECODE_BITS {
        return Err(Error::InvalidHuffmanTree);
    }
    let mut next_code = [0_u16; MAX_BITS + 1];
    let mut code = 0_u16;
    for bits in 1..=PRECODE_BITS {
        code = (code + counts[bits - 1]) << 1;
        next_code[bits] = code;
    }
    let mut precode_table = [u16::MAX; PRECODE_TABLE_SIZE];
    for (symbol, &length) in precode_lengths.iter().enumerate() {
        if length == 0 {
            continue;
        }
        let len = usize::from(length);
        let canonical = next_code[len];
        next_code[len] += 1;
        let rev = usize::from(reverse_low_bits(canonical, len));
        let packed = (u16::from(length) << 8) | (symbol as u16);
        let step = 1_usize << len;
        let mut idx = rev;
        while idx < PRECODE_TABLE_SIZE {
            precode_table[idx] = packed;
            idx += step;
        }
    }

    let target_count = literal_count + distance_count;
    let mut out_len = 0_usize;
    while out_len < target_count {
        if reader.bitsleft < 14 {
            reader.refill();
        }
        let packed = precode_table[(reader.bitbuf & PRECODE_MASK) as usize];
        if packed == u16::MAX {
            return Err(Error::InvalidSymbol);
        }
        let bits = (packed >> 8) as u32;
        if bits > reader.bitsleft {
            return Err(Error::UnexpectedEof);
        }
        reader.bitbuf >>= bits;
        reader.bitsleft -= bits;

        match packed & 0xFF {
            value @ 0..=15 => {
                lengths[out_len] = value as u8;
                out_len += 1;
            }
            16 => {
                if out_len == 0 {
                    return Err(Error::InvalidCodeLengths);
                }
                let previous = lengths[out_len - 1];
                let repetitions = 3 + reader.read_bits(2)? as usize;
                if out_len + repetitions > target_count {
                    return Err(Error::InvalidCodeLengths);
                }
                lengths[out_len..out_len + repetitions].fill(previous);
                out_len += repetitions;
            }
            17 => {
                let repetitions = 3 + reader.read_bits(3)? as usize;
                if out_len + repetitions > target_count {
                    return Err(Error::InvalidCodeLengths);
                }
                lengths[out_len..out_len + repetitions].fill(0);
                out_len += repetitions;
            }
            18 => {
                let repetitions = 11 + reader.read_bits(7)? as usize;
                if out_len + repetitions > target_count {
                    return Err(Error::InvalidCodeLengths);
                }
                lengths[out_len..out_len + repetitions].fill(0);
                out_len += repetitions;
            }
            _ => return Err(Error::InvalidSymbol),
        }
    }
    if lengths[END_OF_BLOCK] == 0 {
        return Err(Error::InvalidCodeLengths);
    }
    if distance_count > 30
        && lengths[literal_count + 30..target_count]
            .iter()
            .any(|&length| length != 0)
    {
        return Err(Error::InvalidCodeLengths);
    }
    Ok((literal_count, target_count))
}

fn load_dynamic_fast_tables(
    reader: &mut FastBitReader<'_>,
    tables: &mut FastTables,
) -> Result<(), Error> {
    let mut lengths = [0_u8; 320];
    let (literal_count, target_count) = read_dynamic_lengths_fast(reader, &mut lengths)?;
    build_fast_table::<LITLEN_ROOT_BITS, _>(
        &lengths[..literal_count],
        &mut tables.litlen,
        encode_litlen_payload,
    )?;
    build_fast_table::<DIST_ROOT_BITS, _>(
        &lengths[literal_count..target_count],
        &mut tables.dist,
        encode_dist_payload,
    )?;
    Ok(())
}

fn validate_dynamic_header_fast(bytes: &[u8], offset: usize) -> bool {
    let Ok(mut reader) = FastBitReader::at(bytes, offset + 3) else {
        return false;
    };
    let mut lengths = [0_u8; 320];
    let Ok((literal_count, target_count)) = read_dynamic_lengths_fast(&mut reader, &mut lengths)
    else {
        return false;
    };
    validate_code_lengths(&lengths[..literal_count]).is_ok()
        && validate_code_lengths(&lengths[literal_count..target_count]).is_ok()
}

#[inline(always)]
fn word_at(bytes: &[u8], byte_offset: usize) -> u64 {
    if bytes.len().saturating_sub(byte_offset) >= 8 {
        // SAFETY: the preceding length check proves that eight initialized
        // bytes beginning at `byte_offset` are within `bytes`.
        // `read_unaligned` imposes no alignment requirement and the loaded
        // integer is normalized to little endian before bit extraction.
        return unsafe { std::ptr::read_unaligned(bytes.as_ptr().add(byte_offset).cast::<u64>()) }
            .to_le();
    }
    let mut word = 0_u64;
    for (index, &byte) in bytes[byte_offset..].iter().take(8).enumerate() {
        word |= u64::from(byte) << (index * 8);
    }
    word
}

#[derive(Clone)]
pub(crate) struct Huffman {
    // Packed as `(bit_length << 9) | symbol`, indexed by the next
    // `maximum_length` stream bits.
    table: Vec<u16>,
    maximum_length: u8,
}

fn reverse_low_bits(value: u16, count: usize) -> u16 {
    value.reverse_bits() >> (u16::BITS as usize - count)
}

impl Huffman {
    fn from_lengths(lengths: &[u8]) -> Result<Self, Error> {
        let mut counts = [0_u16; MAX_BITS + 1];
        for &length in lengths {
            if usize::from(length) > MAX_BITS {
                return Err(Error::InvalidHuffmanTree);
            }
            if length != 0 {
                counts[usize::from(length)] += 1;
            }
        }
        if counts.iter().skip(1).all(|&count| count == 0) {
            return Err(Error::InvalidHuffmanTree);
        }

        let mut remaining = 1_i32;
        for &count in counts.iter().skip(1) {
            remaining = remaining * 2 - i32::from(count);
            if remaining < 0 {
                return Err(Error::InvalidHuffmanTree);
            }
        }
        let symbol_count: usize = counts.iter().skip(1).map(|&count| usize::from(count)).sum();
        if remaining != 0 && !(symbol_count == 1 && counts[1] == 1) {
            return Err(Error::InvalidHuffmanTree);
        }

        let mut next_code = [0_u16; MAX_BITS + 1];
        let mut code = 0_u16;
        for bits in 1..=MAX_BITS {
            code = (code + counts[bits - 1]) << 1;
            next_code[bits] = code;
        }

        let mut maximum_length = 0;
        for &length in lengths {
            maximum_length = maximum_length.max(length);
        }
        let mut table = vec![u16::MAX; 1_usize << maximum_length];
        for (symbol, &length) in lengths.iter().enumerate() {
            if length == 0 {
                continue;
            }
            let length_index = usize::from(length);
            let canonical = next_code[length_index];
            next_code[length_index] += 1;
            let reversed = usize::from(reverse_low_bits(canonical, length_index));
            let packed = (u16::from(length) << 9) | symbol as u16;
            let suffix_count = 1_usize << (usize::from(maximum_length) - length_index);
            for suffix in 0..suffix_count {
                let index = reversed | (suffix << length_index);
                if table[index] != u16::MAX {
                    return Err(Error::InvalidHuffmanTree);
                }
                table[index] = packed;
            }
        }
        Ok(Self {
            table,
            maximum_length,
        })
    }

    #[inline(always)]
    pub(crate) fn decode<B: DeflateBits>(&self, reader: &mut B) -> Result<usize, B::Error> {
        let (bits, available) = reader.peek_bits_padded(self.maximum_length)?;
        let packed = self.table[bits as usize];
        if packed == u16::MAX {
            return Err(reader.error(Error::InvalidSymbol));
        }
        let length = (packed >> 9) as u8;
        if length > available {
            return Err(reader.error(Error::UnexpectedEof));
        }
        reader.advance_bits(length)?;
        Ok(usize::from(packed & 0x01FF))
    }
}

#[cfg(test)]
struct History {
    symbols: [u16; WINDOW_SIZE],
    length: usize,
    next: usize,
    marker_count: usize,
}

#[cfg(test)]
impl History {
    fn unknown() -> Self {
        Self {
            symbols: array::from_fn(|index| (WINDOW_SIZE + index) as u16),
            length: WINDOW_SIZE,
            next: 0,
            marker_count: WINDOW_SIZE,
        }
    }

    const fn empty() -> Self {
        Self {
            symbols: [0; WINDOW_SIZE],
            length: 0,
            next: 0,
            marker_count: 0,
        }
    }

    #[allow(dead_code)]
    fn from_window(window: &Window) -> Self {
        let mut result = Self::empty();
        for &byte in window.as_slice() {
            result.push(Symbol::literal(byte));
        }
        result
    }

    #[inline(always)]
    fn push(&mut self, symbol: Symbol) {
        if self.length == WINDOW_SIZE && self.symbols[self.next] >= WINDOW_SIZE as u16 {
            self.marker_count -= 1;
        }
        self.symbols[self.next] = symbol.encoded();
        if symbol.encoded() >= WINDOW_SIZE as u16 {
            self.marker_count += 1;
        }
        self.next = (self.next + 1) & (WINDOW_SIZE - 1);
        self.length = (self.length + 1).min(WINDOW_SIZE);
    }

    #[inline(always)]
    const fn contains_markers(&self) -> bool {
        self.marker_count != 0
    }

    #[inline(always)]
    fn push_clean(&mut self, byte: u8) {
        debug_assert_eq!(self.marker_count, 0);
        self.symbols[self.next] = u16::from(byte);
        self.next = (self.next + 1) & (WINDOW_SIZE - 1);
        self.length = (self.length + 1).min(WINDOW_SIZE);
    }

    #[inline(always)]
    fn get_distance(&self, distance: usize) -> Result<Symbol, Error> {
        if distance == 0 || distance > self.length {
            return Err(Error::InvalidDistance);
        }
        let index = self.next.wrapping_sub(distance) & (WINDOW_SIZE - 1);
        Ok(Symbol::from_encoded(self.symbols[index]))
    }

    #[inline(always)]
    fn get_distance_byte(&self, distance: usize) -> Result<u8, Error> {
        self.get_distance(distance)?
            .as_literal()
            .ok_or(Error::InvalidDistance)
    }

    #[allow(dead_code)]
    fn literal_window(&self) -> Window {
        debug_assert!(!self.contains_markers());
        let mut bytes = Vec::with_capacity(self.length);
        let start = if self.length == WINDOW_SIZE {
            self.next
        } else {
            0
        };
        for index in 0..self.length {
            let encoded = self.symbols[(start + index) & (WINDOW_SIZE - 1)];
            bytes.push(
                Symbol::from_encoded(encoded)
                    .as_literal()
                    .expect("marker-free history contains only literals"),
            );
        }
        Window::new(bytes).expect("DEFLATE history never exceeds 32 KiB")
    }
}

pub(crate) fn fixed_trees() -> &'static (Huffman, Huffman) {
    static TREES: OnceLock<(Huffman, Huffman)> = OnceLock::new();
    TREES.get_or_init(|| {
        let mut literal_lengths = [0_u8; 288];
        literal_lengths[..144].fill(8);
        literal_lengths[144..256].fill(9);
        literal_lengths[256..280].fill(7);
        literal_lengths[280..].fill(8);
        let distance_lengths = [5_u8; 32];
        (
            Huffman::from_lengths(&literal_lengths).expect("RFC 1951 fixed literal tree is valid"),
            Huffman::from_lengths(&distance_lengths)
                .expect("RFC 1951 fixed distance tree is valid"),
        )
    })
}

/// Code lengths retained from one dynamic-Huffman header.
pub(crate) struct DeclaredCodeLengths {
    /// All nineteen precode lengths; undeclared suffix entries are zero.
    pub(crate) precode: [u8; 19],
    /// Number of precode entries physically present in the header.
    pub(crate) precode_count: usize,
    /// Combined literal/length and distance lengths in declaration order.
    pub(crate) lengths: Vec<u8>,
    /// Number of literal/length entries at the start of `lengths`.
    pub(crate) literal_count: usize,
    /// Number of distance entries at the end of `lengths`.
    pub(crate) distance_count: usize,
}

/// Parses a dynamic header while retaining its declared code lengths.
pub(crate) fn dynamic_trees_with_lengths<B: DeflateBits>(
    reader: &mut B,
) -> Result<(Huffman, Huffman, DeclaredCodeLengths), B::Error> {
    dynamic_trees_inner(reader, true).map(|(literal, distance, declared)| {
        (
            literal,
            distance,
            declared.expect("the retaining parser always returns code lengths"),
        )
    })
}

#[cfg(test)]
fn dynamic_trees<B: DeflateBits>(reader: &mut B) -> Result<(Huffman, Huffman), B::Error> {
    dynamic_trees_inner(reader, false).map(|(literal, distance, _)| (literal, distance))
}

fn dynamic_trees_inner<B: DeflateBits>(
    reader: &mut B,
    retain_lengths: bool,
) -> Result<(Huffman, Huffman, Option<DeclaredCodeLengths>), B::Error> {
    let literal_count = 257 + reader.read_bits(5)? as usize;
    let distance_count = 1 + reader.read_bits(5)? as usize;
    let precode_count = 4 + reader.read_bits(4)? as usize;
    if literal_count > 286 || distance_count > 32 {
        return Err(reader.error(Error::InvalidCodeLengths));
    }

    let mut precode_lengths = [0_u8; 19];
    for &symbol in PRECODE_ORDER.iter().take(precode_count) {
        precode_lengths[symbol] = reader.read_bits(3)? as u8;
    }
    let precode = Huffman::from_lengths(&precode_lengths).map_err(|error| reader.error(error))?;

    let target_count = literal_count + distance_count;
    let mut lengths = Vec::with_capacity(target_count);
    while lengths.len() < target_count {
        match precode.decode(reader)? {
            value @ 0..=15 => lengths.push(value as u8),
            16 => {
                let previous = *lengths
                    .last()
                    .ok_or_else(|| reader.error(Error::InvalidCodeLengths))?;
                let repetitions = 3 + reader.read_bits(2)? as usize;
                if lengths.len().saturating_add(repetitions) > target_count {
                    return Err(reader.error(Error::InvalidCodeLengths));
                }
                lengths.extend(std::iter::repeat_n(previous, repetitions));
            }
            17 => {
                let repetitions = 3 + reader.read_bits(3)? as usize;
                if lengths.len().saturating_add(repetitions) > target_count {
                    return Err(reader.error(Error::InvalidCodeLengths));
                }
                lengths.extend(std::iter::repeat_n(0, repetitions));
            }
            18 => {
                let repetitions = 11 + reader.read_bits(7)? as usize;
                if lengths.len().saturating_add(repetitions) > target_count {
                    return Err(reader.error(Error::InvalidCodeLengths));
                }
                lengths.extend(std::iter::repeat_n(0, repetitions));
            }
            _ => return Err(reader.error(Error::InvalidSymbol)),
        }
    }
    if lengths[END_OF_BLOCK] == 0 {
        return Err(reader.error(Error::InvalidCodeLengths));
    }
    if distance_count > 30
        && lengths[literal_count + 30..]
            .iter()
            .any(|&length| length != 0)
    {
        return Err(reader.error(Error::InvalidCodeLengths));
    }

    let literal =
        Huffman::from_lengths(&lengths[..literal_count]).map_err(|error| reader.error(error))?;
    let distance =
        Huffman::from_lengths(&lengths[literal_count..]).map_err(|error| reader.error(error))?;
    let declared = retain_lengths.then_some(DeclaredCodeLengths {
        precode: precode_lengths,
        precode_count,
        lengths,
        literal_count,
        distance_count,
    });
    Ok((literal, distance, declared))
}

struct DecodedBuffer {
    marked: Vec<Symbol>,
    clean: Vec<u8>,
}

impl DecodedBuffer {
    #[cfg(test)]
    fn with_capacity(capacity: usize) -> Self {
        Self {
            marked: Vec::with_capacity(capacity),
            clean: Vec::new(),
        }
    }

    #[cfg(test)]
    #[inline(always)]
    fn len(&self) -> usize {
        self.marked.len() + self.clean.len()
    }

    fn finish(self) -> ChunkOutput {
        ChunkOutput {
            marked: MarkerBuffer::new(self.marked),
            clean: self.clean,
            backend_tail: Vec::new(),
        }
    }

    fn from_marked(marked: Vec<Symbol>) -> Self {
        Self {
            marked,
            clean: Vec::new(),
        }
    }
}

/// Appends an LZ77 match to speculative output without maintaining a second
/// 32 KiB history ring.
///
/// Output before the chunk start is represented by the same marker values as
/// [`History::unknown`]. Once a match points into output produced by this
/// chunk, `Vec::extend_from_within` copies whole runs. The final doubling loop
/// preserves DEFLATE overlap semantics while reducing short-distance matches
/// to logarithmically many bulk copies.
fn copy_match_unknown(
    output: &mut Vec<Symbol>,
    distance: usize,
    length: usize,
    output_limit: usize,
    maximum_distance: usize,
) -> Result<(), Error> {
    if distance == 0 || distance > maximum_distance.min(WINDOW_SIZE) {
        return Err(Error::InvalidDistance);
    }
    if length > output_limit.saturating_sub(output.len()) {
        return Err(Error::OutputLimit);
    }

    output.reserve(length);
    let match_start = output.len();
    let mut copied = 0;

    if distance > match_start {
        let from_window = (distance - match_start).min(length);
        let first_index = WINDOW_SIZE + match_start - distance;
        output.extend(
            (0..from_window)
                .map(|offset| Symbol::from_encoded((WINDOW_SIZE + first_index + offset) as u16)),
        );
        copied = from_window;
    }

    let first_period = distance.min(length);
    if copied < first_period {
        let count = first_period - copied;
        let source = output.len() - distance;
        output.extend_from_within(source..source + count);
        copied += count;
    }

    while copied < length {
        let count = copied.min(length - copied);
        output.extend_from_within(match_start..match_start + count);
        copied += count;
    }
    Ok(())
}

const FAST_OUTPUT_SLACK: usize = 258 + 16;

/// Copies an in-chunk LZ77 match using word-wide unaligned loads and stores.
///
/// # Safety
/// - `1 <= distance <= out_pos`.
/// - `1 <= length <= 258`.
/// - `out_ptr` points to a live allocation of at least `out_pos + length + 8`
///   `u16` elements, with `0..out_pos` already initialized.
#[inline(always)]
unsafe fn copy_match_fast(out_ptr: *mut u16, out_pos: usize, distance: usize, length: usize) {
    // SAFETY: caller guarantees `1 <= distance <= out_pos`, `1 <= length <= 258`,
    // and at least `out_pos + length + 8` elements of capacity. For each wide
    // copy width `W` (`distance >= W`), every source read at step `k` ends at
    // `out_pos - distance + W * (k + 1) <= out_pos + W * k`, which is already
    // initialized; overrun stores stay strictly within `out_pos + length + 7`.
    unsafe {
        let mut src = out_ptr.add(out_pos - distance);
        let mut dst = out_ptr.add(out_pos);
        if distance >= 8 {
            dst.cast::<u128>()
                .write_unaligned(src.cast::<u128>().read_unaligned());
            if length > 8 {
                let mut rem = length - 8;
                src = src.add(8);
                dst = dst.add(8);
                loop {
                    dst.cast::<u128>()
                        .write_unaligned(src.cast::<u128>().read_unaligned());
                    if rem <= 8 {
                        break;
                    }
                    src = src.add(8);
                    dst = dst.add(8);
                    rem -= 8;
                }
            }
        } else if distance >= 4 {
            let mut rem = length;
            loop {
                dst.cast::<u64>()
                    .write_unaligned(src.cast::<u64>().read_unaligned());
                if rem <= 4 {
                    break;
                }
                src = src.add(4);
                dst = dst.add(4);
                rem -= 4;
            }
        } else if distance == 1 {
            let word = u64::from(*src) * 0x0001_0001_0001_0001;
            let mut rem = length;
            loop {
                dst.cast::<u64>().write_unaligned(word);
                if rem <= 4 {
                    break;
                }
                dst = dst.add(4);
                rem -= 4;
            }
        } else if distance == 2 {
            let pair = src.cast::<u32>().read_unaligned();
            let word = u64::from(pair) | (u64::from(pair) << 32);
            let mut rem = length;
            loop {
                dst.cast::<u64>().write_unaligned(word);
                if rem <= 4 {
                    break;
                }
                dst = dst.add(4);
                rem -= 4;
            }
        } else {
            for index in 0..length {
                *dst.add(index) = *src.add(index);
            }
        }
    }
}

fn decode_compressed_block_unknown(
    reader: &mut FastBitReader<'_>,
    tables: &FastTables,
    output: &mut Vec<Symbol>,
    output_limit: usize,
    maximum_distance: usize,
) -> Result<(), Error> {
    let mut bitbuf = reader.bitbuf;
    let mut bitsleft = reader.bitsleft;
    let mut in_pos = reader.in_pos;
    let bytes = reader.bytes;
    let max_dist = maximum_distance.min(WINDOW_SIZE);
    let mut out_pos = output.len();

    'fast: loop {
        if bytes.len().saturating_sub(in_pos) < 8
            || out_pos.saturating_add(FAST_OUTPUT_SLACK) > output_limit
        {
            break;
        }
        let cap = output.capacity();
        if out_pos.saturating_add(FAST_OUTPUT_SLACK) > cap {
            let grow = cap.max(64 * 1024).min(
                output_limit
                    .saturating_add(FAST_OUTPUT_SLACK)
                    .saturating_sub(out_pos),
            );
            output.reserve(grow.max(FAST_OUTPUT_SLACK));
        }
        let out_ptr = output.as_mut_ptr().cast::<u16>();
        let out_fast_end = output
            .capacity()
            .min(output_limit)
            .saturating_sub(FAST_OUTPUT_SLACK);

        while out_pos <= out_fast_end && bytes.len().saturating_sub(in_pos) >= 8 {
            // SAFETY: the loop condition proves eight initialized bytes remain
            // at `in_pos`. `bitsleft` is maintained in `0..=63`.
            let word =
                unsafe { std::ptr::read_unaligned(bytes.as_ptr().add(in_pos).cast::<u64>()) }
                    .to_le();
            bitbuf |= word << bitsleft;
            in_pos += ((63 - bitsleft) >> 3) as usize;
            bitsleft |= 56;

            let mut entry = tables.litlen[(bitbuf & LITLEN_ROOT_MASK) as usize];
            if (entry & ENTRY_SUBTABLE) != 0 {
                bitbuf >>= LITLEN_ROOT_BITS;
                bitsleft -= LITLEN_ROOT_BITS as u32;
                let sub_offset = ((entry >> 8) & ENTRY_PAYLOAD_MASK) as usize;
                let sub_mask = (1_u64 << ((entry >> 4) & 0xF)) - 1;
                entry = tables.litlen[sub_offset + (bitbuf & sub_mask) as usize];
            }
            let bits = entry & 0xF;
            bitbuf >>= bits;
            bitsleft -= bits;

            if (entry as i32) < 0 {
                // SAFETY: `out_pos <= out_fast_end` proves at least `258 + 16`
                // slots remain in `output`. `Symbol` is `#[repr(transparent)]`
                // over `u16`.
                unsafe { *out_ptr.add(out_pos) = ((entry >> 8) & 0xFF) as u16 };
                out_pos += 1;
                // `bitsleft >= 56 - 15 = 41`, enough for a second root literal
                // (`<= 10` bits) without refilling.
                let entry2 = tables.litlen[(bitbuf & LITLEN_ROOT_MASK) as usize];
                if (entry2 as i32) < 0 {
                    let bits2 = entry2 & 0xF;
                    bitbuf >>= bits2;
                    bitsleft -= bits2;
                    // SAFETY: `out_pos` increased by 1, well within `FAST_OUTPUT_SLACK`.
                    unsafe { *out_ptr.add(out_pos) = ((entry2 >> 8) & 0xFF) as u16 };
                    out_pos += 1;
                }
                continue;
            }
            if (entry & (ENTRY_EOB | ENTRY_INVALID)) != 0 {
                // SAFETY: every slot in `0..out_pos` has been initialized.
                unsafe { output.set_len(out_pos) };
                reader.bitbuf = bitbuf;
                reader.bitsleft = bitsleft;
                reader.in_pos = in_pos;
                if (entry & ENTRY_EOB) != 0 {
                    return Ok(());
                }
                return Err(Error::InvalidSymbol);
            }

            let extra = (entry >> 4) & 0xF;
            let length = ((entry >> 8) as usize) + ((bitbuf & ((1_u64 << extra) - 1)) as usize);
            bitbuf >>= extra;
            bitsleft -= extra;

            let mut dist_entry = tables.dist[(bitbuf & DIST_ROOT_MASK) as usize];
            if (dist_entry & ENTRY_SUBTABLE) != 0 {
                bitbuf >>= DIST_ROOT_BITS;
                bitsleft -= DIST_ROOT_BITS as u32;
                let sub_offset = ((dist_entry >> 8) & ENTRY_PAYLOAD_MASK) as usize;
                let sub_mask = (1_u64 << ((dist_entry >> 4) & 0xF)) - 1;
                dist_entry = tables.dist[sub_offset + (bitbuf & sub_mask) as usize];
            }
            if (dist_entry & ENTRY_INVALID) != 0 {
                // SAFETY: every slot in `0..out_pos` has been initialized.
                unsafe { output.set_len(out_pos) };
                reader.bitbuf = bitbuf;
                reader.bitsleft = bitsleft;
                reader.in_pos = in_pos;
                return Err(Error::InvalidDistance);
            }
            let dist_bits = dist_entry & 0xF;
            bitbuf >>= dist_bits;
            bitsleft -= dist_bits;
            let dist_extra = (dist_entry >> 4) & 0xF;
            let copy_distance =
                ((dist_entry >> 8) as usize) + ((bitbuf & ((1_u64 << dist_extra) - 1)) as usize);
            bitbuf >>= dist_extra;
            bitsleft -= dist_extra;

            if copy_distance > max_dist {
                // SAFETY: every slot in `0..out_pos` has been initialized.
                unsafe { output.set_len(out_pos) };
                reader.bitbuf = bitbuf;
                reader.bitsleft = bitsleft;
                reader.in_pos = in_pos;
                return Err(Error::InvalidDistance);
            }
            if copy_distance <= out_pos {
                // SAFETY: `1 <= copy_distance <= out_pos`, `3 <= length <= 258`,
                // and `out_pos <= out_fast_end` proves at least `258 + 16`
                // elements of spare capacity remain in `output`.
                unsafe { copy_match_fast(out_ptr, out_pos, copy_distance, length) };
                out_pos += length;
            } else {
                // Predecessor-window reference (only occurs in the first 32 KiB).
                // SAFETY: every slot in `0..out_pos` has been initialized.
                unsafe { output.set_len(out_pos) };
                if let Err(err) =
                    copy_match_unknown(output, copy_distance, length, output_limit, max_dist)
                {
                    reader.bitbuf = bitbuf;
                    reader.bitsleft = bitsleft;
                    reader.in_pos = in_pos;
                    return Err(err);
                }
                out_pos = output.len();
                continue 'fast;
            }
        }

        // SAFETY: every slot in `0..out_pos` has been initialized.
        unsafe { output.set_len(out_pos) };
    }

    reader.bitbuf = bitbuf;
    reader.bitsleft = bitsleft;
    reader.in_pos = in_pos;

    loop {
        let entry = decode_entry_slow::<LITLEN_ROOT_BITS>(
            reader,
            &tables.litlen,
            LITLEN_ROOT_MASK,
            Error::InvalidSymbol,
        )?;
        if (entry as i32) < 0 {
            if output.len() >= output_limit {
                return Err(Error::OutputLimit);
            }
            output.push(Symbol::literal(((entry >> 8) & 0xFF) as u8));
            continue;
        }
        if (entry & ENTRY_EOB) != 0 {
            return Ok(());
        }
        let extra = ((entry >> 4) & 0xF) as u8;
        let length = ((entry >> 8) as usize) + reader.read_bits(extra)? as usize;

        let dist_entry = decode_entry_slow::<DIST_ROOT_BITS>(
            reader,
            &tables.dist,
            DIST_ROOT_MASK,
            Error::InvalidDistance,
        )?;
        let dist_extra = ((dist_entry >> 4) & 0xF) as u8;
        let copy_distance = ((dist_entry >> 8) as usize) + reader.read_bits(dist_extra)? as usize;

        copy_match_unknown(output, copy_distance, length, output_limit, max_dist)?;
    }
}

#[cold]
fn decode_entry_slow<const ROOT_BITS: usize>(
    reader: &mut FastBitReader<'_>,
    table: &[u32],
    root_mask: u64,
    invalid_error: Error,
) -> Result<u32, Error> {
    reader.refill();
    let mut entry = table[(reader.bitbuf & root_mask) as usize];
    if (entry & ENTRY_SUBTABLE) != 0 {
        if reader.bitsleft < ROOT_BITS as u32 {
            return Err(Error::UnexpectedEof);
        }
        reader.bitbuf >>= ROOT_BITS;
        reader.bitsleft -= ROOT_BITS as u32;
        let sub_offset = ((entry >> 8) & ENTRY_PAYLOAD_MASK) as usize;
        let sub_mask = (1_u64 << ((entry >> 4) & 0xF)) - 1;
        entry = table[sub_offset + (reader.bitbuf & sub_mask) as usize];
    }
    if (entry & ENTRY_INVALID) != 0 {
        return Err(invalid_error);
    }
    let bits = entry & 0xF;
    if bits > reader.bitsleft {
        return Err(Error::UnexpectedEof);
    }
    reader.bitbuf >>= bits;
    reader.bitsleft -= bits;
    Ok(entry)
}

fn decode_stored_block_unknown(
    reader: &mut FastBitReader<'_>,
    output: &mut Vec<Symbol>,
    output_limit: usize,
) -> Result<(), Error> {
    reader.align_to_byte();
    let header = reader.read_stored_slice(4)?;
    let length = u16::from_le_bytes([header[0], header[1]]);
    let complement = u16::from_le_bytes([header[2], header[3]]);
    if length != !complement {
        return Err(Error::InvalidStoredLength);
    }
    if usize::from(length) > output_limit.saturating_sub(output.len()) {
        return Err(Error::OutputLimit);
    }
    let payload = reader.read_stored_slice(usize::from(length))?;
    output.reserve(payload.len());
    output.extend(payload.iter().map(|&byte| Symbol::literal(byte)));
    Ok(())
}

fn marker_free_window(output: &[Symbol]) -> Option<Window> {
    let window = output.get(output.len().checked_sub(WINDOW_SIZE)?..)?;
    for chunk in window.chunks(64) {
        let mut combined = 0_u16;
        for &symbol in chunk {
            combined |= symbol.encoded();
        }
        if combined > u8::MAX as u16 {
            return None;
        }
    }
    let bytes = window.iter().map(|symbol| symbol.encoded() as u8).collect();
    Some(Window::new(bytes).expect("DEFLATE window has exactly 32 KiB"))
}

pub(crate) fn decode_to_estimated_boundary_unknown_reusing(
    bytes: &[u8],
    start_bit: usize,
    estimated_stop_bit: usize,
    maximum_output: usize,
    maximum_distance: usize,
    mut marked: Vec<Symbol>,
    dynamic_tables: &mut FastTables,
) -> Result<Chunk, (Error, Vec<Symbol>)> {
    marked.clear();
    if estimated_stop_bit <= start_bit {
        return Err((Error::BoundaryMismatch, marked));
    }
    let mut reader = match FastBitReader::at(bytes, start_bit) {
        Ok(reader) => reader,
        Err(err) => return Err((err, marked)),
    };

    loop {
        let reached_stream_end = match reader.read_bits(1) {
            Ok(bit) => bit != 0,
            Err(err) => return Err((err, marked)),
        };
        let block_type = match reader.read_bits(2) {
            Ok(btype) => btype,
            Err(err) => return Err((err, marked)),
        };
        let block_result = match block_type {
            0 => decode_stored_block_unknown(&mut reader, &mut marked, maximum_output),
            1 => decode_compressed_block_unknown(
                &mut reader,
                fixed_fast_tables(),
                &mut marked,
                maximum_output,
                maximum_distance,
            ),
            2 => load_dynamic_fast_tables(&mut reader, dynamic_tables).and_then(|()| {
                decode_compressed_block_unknown(
                    &mut reader,
                    dynamic_tables,
                    &mut marked,
                    maximum_output,
                    maximum_distance,
                )
            }),
            _ => Err(Error::InvalidBlockType),
        };
        if let Err(err) = block_result {
            return Err((err, marked));
        }

        if reached_stream_end {
            reader.align_to_byte();
            return Ok(Chunk {
                start_bit,
                end_bit: reader.position(),
                output: DecodedBuffer::from_marked(marked).finish(),
                reached_stream_end: true,
                backend_continuation: None,
            });
        }
        if reader.position() >= estimated_stop_bit {
            return Ok(Chunk {
                start_bit,
                end_bit: reader.position(),
                output: DecodedBuffer::from_marked(marked).finish(),
                reached_stream_end: false,
                backend_continuation: None,
            });
        }
        if let Some(window) = marker_free_window(&marked) {
            return Ok(Chunk {
                start_bit,
                end_bit: reader.position(),
                output: DecodedBuffer::from_marked(marked).finish(),
                reached_stream_end: false,
                backend_continuation: Some(window),
            });
        }
    }
}

#[cfg(test)]
#[inline(always)]
fn emit_marked(
    symbol: Symbol,
    history: &mut History,
    output: &mut DecodedBuffer,
    output_limit: usize,
) -> Result<(), Error> {
    if output.len() >= output_limit {
        return Err(Error::OutputLimit);
    }
    history.push(symbol);
    output.marked.push(symbol);
    Ok(())
}

#[cfg(test)]
#[inline(always)]
fn copy_match_marked(
    length: usize,
    distance: usize,
    history: &mut History,
    output: &mut DecodedBuffer,
    output_limit: usize,
    maximum_distance: usize,
) -> Result<(), Error> {
    if distance == 0 || distance > maximum_distance.min(WINDOW_SIZE) {
        return Err(Error::InvalidDistance);
    }
    if length > output_limit.saturating_sub(output.len()) {
        return Err(Error::OutputLimit);
    }
    output.marked.reserve(length);
    for _ in 0..length {
        let copied = history.get_distance(distance)?;
        history.push(copied);
        output.marked.push(copied);
    }
    Ok(())
}

#[cfg(test)]
fn decode_compressed_block(
    reader: &mut BitReader<'_>,
    literal: &Huffman,
    distance: &Huffman,
    history: &mut History,
    output: &mut DecodedBuffer,
    output_limit: usize,
    maximum_distance: usize,
) -> Result<(), Error> {
    if !history.contains_markers() {
        return decode_compressed_block_clean(
            reader,
            literal,
            distance,
            history,
            output,
            output_limit,
            maximum_distance,
        );
    }
    loop {
        let symbol = literal.decode(reader)?;
        match symbol {
            0..=255 => emit_marked(Symbol::literal(symbol as u8), history, output, output_limit)?,
            END_OF_BLOCK => return Ok(()),
            257..=285 => {
                let length_index = symbol - 257;
                let length = LENGTH_BASE[length_index]
                    + reader.read_bits(LENGTH_EXTRA[length_index])? as usize;
                let distance_symbol = distance.decode(reader)?;
                if distance_symbol >= DISTANCE_BASE.len() {
                    return Err(Error::InvalidDistance);
                }
                let copy_distance = DISTANCE_BASE[distance_symbol]
                    + reader.read_bits(DISTANCE_EXTRA[distance_symbol])? as usize;
                copy_match_marked(
                    length,
                    copy_distance,
                    history,
                    output,
                    output_limit,
                    maximum_distance,
                )?;
            }
            _ => return Err(Error::InvalidSymbol),
        }
        if !history.contains_markers() {
            return decode_compressed_block_clean(
                reader,
                literal,
                distance,
                history,
                output,
                output_limit,
                maximum_distance,
            );
        }
    }
}

#[cfg(test)]
#[inline(always)]
fn emit_clean_unchecked(byte: u8, history: &mut History, output: &mut DecodedBuffer) {
    output.clean.push(byte);
    history.push_clean(byte);
}

#[cfg(test)]
fn decode_compressed_block_clean(
    reader: &mut BitReader<'_>,
    literal: &Huffman,
    distance: &Huffman,
    history: &mut History,
    output: &mut DecodedBuffer,
    output_limit: usize,
    maximum_distance: usize,
) -> Result<(), Error> {
    debug_assert!(!history.contains_markers());
    loop {
        let symbol = literal.decode(reader)?;
        match symbol {
            0..=255 => {
                if output.len() >= output_limit {
                    return Err(Error::OutputLimit);
                }
                emit_clean_unchecked(symbol as u8, history, output);
            }
            END_OF_BLOCK => return Ok(()),
            257..=285 => {
                let length_index = symbol - 257;
                let length = LENGTH_BASE[length_index]
                    + reader.read_bits(LENGTH_EXTRA[length_index])? as usize;
                let distance_symbol = distance.decode(reader)?;
                if distance_symbol >= DISTANCE_BASE.len() {
                    return Err(Error::InvalidDistance);
                }
                let copy_distance = DISTANCE_BASE[distance_symbol]
                    + reader.read_bits(DISTANCE_EXTRA[distance_symbol])? as usize;
                if copy_distance == 0 || copy_distance > maximum_distance.min(WINDOW_SIZE) {
                    return Err(Error::InvalidDistance);
                }
                if length > output_limit.saturating_sub(output.len()) {
                    return Err(Error::OutputLimit);
                }
                output.clean.reserve(length);
                for _ in 0..length {
                    let copied = history.get_distance_byte(copy_distance)?;
                    emit_clean_unchecked(copied, history, output);
                }
            }
            _ => return Err(Error::InvalidSymbol),
        }
    }
}

#[cfg(test)]
fn decode_stored_block(
    reader: &mut BitReader<'_>,
    history: &mut History,
    output: &mut DecodedBuffer,
    output_limit: usize,
) -> Result<(), Error> {
    reader.align_to_byte();
    let length = reader.read_bits(16)? as u16;
    let complement = reader.read_bits(16)? as u16;
    if length != !complement {
        return Err(Error::InvalidStoredLength);
    }
    for _ in 0..length {
        let byte = reader.read_bits(8)? as u8;
        if history.contains_markers() {
            emit_marked(Symbol::literal(byte), history, output, output_limit)?;
        } else {
            if output.len() >= output_limit {
                return Err(Error::OutputLimit);
            }
            emit_clean_unchecked(byte, history, output);
        }
    }
    Ok(())
}

#[cfg(test)]
#[derive(Clone, Copy)]
pub(crate) enum InitialHistory<'a> {
    Unknown,
    Empty,
    Known(&'a Window),
}

#[derive(Debug)]
pub(crate) struct ChunkOutput {
    marked: MarkerBuffer,
    clean: Vec<u8>,
    backend_tail: Vec<u8>,
}

pub(crate) type ResolvedParts = (Vec<u8>, Vec<u8>, Vec<u8>);

impl ChunkOutput {
    pub(crate) fn from_clean(bytes: Vec<u8>) -> Self {
        Self {
            marked: MarkerBuffer::new(Vec::new()),
            clean: bytes,
            backend_tail: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn resolve_parts(
        self,
        window: &Window,
    ) -> Result<ResolvedParts, super::marker::MarkerError> {
        Ok((self.marked.resolve(window)?, self.clean, self.backend_tail))
    }

    pub(crate) fn resolve_parts_reusing(
        self,
        window: &Window,
        lut: &mut Option<Box<[u8; u16::MAX as usize + 1]>>,
    ) -> Result<(ResolvedParts, Vec<Symbol>), super::marker::MarkerError> {
        let resolved = self.marked.resolve_ref_with_lut(window, lut)?;
        let symbols = self.marked.into_symbols();
        Ok(((resolved, self.clean, self.backend_tail), symbols))
    }

    /// Executes the only compute work performed by [`Self::resolve_parts`]
    /// without consuming the buffer needed to derive its successor window.
    pub(crate) fn measure_marker_resolution(
        &self,
        window: &Window,
    ) -> Result<(), super::marker::MarkerError> {
        self.marked.resolve_ref(window).map(drop)
    }

    #[cfg(test)]
    pub(crate) fn resolve(self, window: &Window) -> Result<Vec<u8>, super::marker::MarkerError> {
        let (mut result, clean, backend_tail) = self.resolve_parts(window)?;
        result.extend_from_slice(&clean);
        result.extend_from_slice(&backend_tail);
        Ok(result)
    }

    pub(crate) fn len(&self) -> usize {
        self.marked.symbols().len() + self.clean.len() + self.backend_tail.len()
    }

    pub(crate) fn window_after(
        &self,
        predecessor: &Window,
    ) -> Result<Window, super::marker::MarkerError> {
        let total = self.len();
        let skip = total.saturating_sub(WINDOW_SIZE);
        let marked_end = self.marked.len();
        let clean_end = marked_end + self.clean.len();
        let mut suffix = Vec::with_capacity(total.min(WINDOW_SIZE));

        if skip < marked_end {
            self.marked
                .append_resolved_range(skip..marked_end, &mut suffix, predecessor)?;
        }
        if skip < clean_end {
            let clean_start = skip.saturating_sub(marked_end);
            suffix.extend_from_slice(&self.clean[clean_start..]);
        }
        let backend_start = skip.saturating_sub(clean_end);
        suffix.extend_from_slice(&self.backend_tail[backend_start..]);
        Ok(predecessor.advanced_by(&suffix))
    }

    pub(crate) fn append_clean(&mut self, bytes: Vec<u8>) {
        debug_assert!(
            self.backend_tail.is_empty(),
            "a chunk can have only one backend continuation"
        );
        self.backend_tail = bytes;
    }
}

#[derive(Debug)]
pub(crate) struct Chunk {
    pub(crate) start_bit: usize,
    pub(crate) end_bit: usize,
    pub(crate) output: ChunkOutput,
    pub(crate) reached_stream_end: bool,
    pub(crate) backend_continuation: Option<Window>,
}

#[cfg(test)]
fn decode_chunk(
    bytes: &[u8],
    start_bit: usize,
    initial_history: InitialHistory<'_>,
    target_output: usize,
    maximum_output: usize,
) -> Result<Chunk, Error> {
    let mut reader = BitReader::at(bytes, start_bit)?;
    let mut history = match initial_history {
        InitialHistory::Unknown => History::unknown(),
        #[cfg(test)]
        InitialHistory::Empty => History::empty(),
        InitialHistory::Known(window) => History::from_window(window),
    };
    let mut output = DecodedBuffer::with_capacity(target_output.min(maximum_output));
    let mut reached_stream_end;

    loop {
        reached_stream_end = reader.read_bits(1)? != 0;
        match reader.read_bits(2)? {
            0 => decode_stored_block(&mut reader, &mut history, &mut output, maximum_output)?,
            1 => {
                let (literal, distance) = fixed_trees();
                decode_compressed_block(
                    &mut reader,
                    literal,
                    distance,
                    &mut history,
                    &mut output,
                    maximum_output,
                    WINDOW_SIZE,
                )?;
            }
            2 => {
                let (literal, distance) = dynamic_trees(&mut reader)?;
                decode_compressed_block(
                    &mut reader,
                    &literal,
                    &distance,
                    &mut history,
                    &mut output,
                    maximum_output,
                    WINDOW_SIZE,
                )?;
            }
            _ => return Err(Error::InvalidBlockType),
        }
        if reached_stream_end || output.len() >= target_output {
            break;
        }
    }

    if reached_stream_end {
        reader.align_to_byte();
    }
    Ok(Chunk {
        start_bit,
        end_bit: reader.position(),
        output: output.finish(),
        reached_stream_end,
        backend_continuation: None,
    })
}

/// Saturated Kraft-weight sum (`sum_{i=0..4} 2^(7 - L_i)`) for four 3-bit
/// precode lengths packed into 12 bits. Any single group exceeding 128 saturates
/// above 128 and therefore cannot produce a valid complete (`128`) or
/// single-symbol (`64`) precode total.
const PRECODE_KRAFT4: [u8; 4096] = {
    const WEIGHT: [u16; 8] = [0, 64, 32, 16, 8, 4, 2, 1];
    let mut table = [0_u8; 4096];
    let mut index = 0;
    while index < 4096 {
        let sum = WEIGHT[index & 7]
            + WEIGHT[(index >> 3) & 7]
            + WEIGHT[(index >> 6) & 7]
            + WEIGHT[(index >> 9) & 7];
        table[index] = if sum > 255 { 255 } else { sum as u8 };
        index += 1;
    }
    table
};

/// Finds the next structurally validated non-final dynamic-Huffman boundary.
///
/// Stored blocks are handled by the dedicated stored-stream path. Treating a
/// chance LEN/NLEN match as an independent speculative boundary has a much
/// higher false-positive rate than a fully validated dynamic tree.
pub(crate) fn find_next_structural_candidate(
    bytes: &[u8],
    start_bit: usize,
    end_bit: usize,
) -> Option<usize> {
    const STEP_BYTES: usize = 6;
    const STEP_BITS: usize = STEP_BYTES * 8;
    const STEP_MASK: u64 = (1_u64 << STEP_BITS) - 1;

    let end = end_bit.min(bytes.len().saturating_mul(8));
    let mut byte_offset = start_bit / 8;
    let last_byte = end.div_ceil(8).min(bytes.len());

    // Fast SWAR path: scan 48 candidate bit positions (6 bytes) per iteration
    // from two unaligned `u64` loads (16 bytes cover the 48-bit window plus
    // the 74-bit dynamic-header + precode prefix of the highest bit).
    while bytes.len().saturating_sub(byte_offset) >= 16
        && byte_offset
            .saturating_add(STEP_BYTES)
            .saturating_mul(8)
            .saturating_add(13)
            <= end
    {
        // SAFETY: the loop condition proves 16 initialized bytes remain at
        // `byte_offset`. `read_unaligned` removes alignment requirements and
        // `to_le` normalizes to RFC 1951 bit order.
        let (w0, w1) = unsafe {
            let ptr = bytes.as_ptr().add(byte_offset);
            (
                std::ptr::read_unaligned(ptr.cast::<u64>()).to_le(),
                std::ptr::read_unaligned(ptr.add(8).cast::<u64>()).to_le(),
            )
        };
        // Bit `b` in `0..48` has:
        // - bits `b..b+3 == 0b100` (BFINAL=0, BTYPE=10),
        // - bits `b+3..b+8 <= 29` (top four bits not all 1),
        // - bits `b+8..b+13 <= 29` (top four bits not all 1).
        let lit_ok = !((w0 >> 4) & (w0 >> 5) & (w0 >> 6) & (w0 >> 7));
        let dist_ok = !((w0 >> 9) & (w0 >> 10) & (w0 >> 11) & (w0 >> 12));
        let mut hits = (!w0) & (!(w0 >> 1)) & (w0 >> 2) & lit_ok & dist_ok & STEP_MASK;
        let base_bit = byte_offset * 8;
        if base_bit < start_bit {
            hits &= !((1_u64 << (start_bit - base_bit)) - 1);
        }
        while hits != 0 {
            let bit_in_step = hits.trailing_zeros() as usize;
            hits &= hits - 1;
            let shift = bit_in_step + 13;
            let precode_bits = (w0 >> shift) | (w1 << (64 - shift));
            let precode_count = 4 + (precode_bits & 0xF) as usize;
            let code_lengths = precode_bits >> 4;
            let masked = code_lengths & ((1_u64 << (precode_count * 3)) - 1);
            let sum = usize::from(PRECODE_KRAFT4[(masked & 0xFFF) as usize])
                + usize::from(PRECODE_KRAFT4[((masked >> 12) & 0xFFF) as usize])
                + usize::from(PRECODE_KRAFT4[((masked >> 24) & 0xFFF) as usize])
                + usize::from(PRECODE_KRAFT4[((masked >> 36) & 0xFFF) as usize])
                + usize::from(PRECODE_KRAFT4[(masked >> 48) as usize]);
            if (sum == 128 || sum == 64)
                && validate_dynamic_header_fast(bytes, base_bit + bit_in_step)
            {
                return Some(base_bit + bit_in_step);
            }
        }
        byte_offset += STEP_BYTES;
    }

    for byte_offset in byte_offset..last_byte {
        let low = u16::from(bytes[byte_offset]);
        let high = bytes
            .get(byte_offset + 1)
            .map_or(0, |byte| u16::from(*byte));
        let header_window = low | (high << 8);
        for bit_in_byte in 0..8 {
            let offset = byte_offset * 8 + bit_in_byte;
            if offset < start_bit {
                continue;
            }
            let header = (header_window >> bit_in_byte) & 0b111;
            let structurally_valid = match header {
                // Non-final dynamic block.
                0b100 if offset.saturating_add(13) < end => {
                    let mut fields =
                        BitReader::at(bytes, offset + 3).expect("offset was range checked");
                    let literal_delta = fields.read_bits(5).unwrap_or(31);
                    let distance_delta = fields.read_bits(5).unwrap_or(31);
                    literal_delta <= 29
                        && distance_delta <= 29
                        && valid_precode_shape(bytes, offset)
                        && validate_dynamic_header_fast(bytes, offset)
                }
                _ => false,
            };
            if structurally_valid {
                return Some(offset);
            }
        }
    }
    None
}

/// Finds strongly validated, non-final dynamic-Huffman block candidates.
#[cfg(test)]
pub(crate) fn find_dynamic_candidates(
    bytes: &[u8],
    start_bit: usize,
    end_bit: usize,
) -> Vec<usize> {
    let mut candidates = Vec::new();
    let end = end_bit.min(bytes.len().saturating_mul(8));
    let first_byte = start_bit / 8;
    let last_byte = end.div_ceil(8).min(bytes.len());
    for byte_offset in first_byte..last_byte {
        let low = u16::from(bytes[byte_offset]);
        let high = bytes
            .get(byte_offset + 1)
            .map_or(0, |byte| u16::from(*byte));
        let header_window = low | (high << 8);
        for bit_in_byte in 0..8 {
            let offset = byte_offset * 8 + bit_in_byte;
            if offset < start_bit || offset.saturating_add(13) >= end {
                continue;
            }
            // 0b100 means BFINAL=0 followed by BTYPE=10 in stream order.
            if ((header_window >> bit_in_byte) & 0b111) != 0b100 {
                continue;
            }
            let mut header = BitReader::at(bytes, offset + 3).expect("offset was range checked");
            let literal_delta = header.read_bits(5).unwrap_or(31);
            let distance_delta = header.read_bits(5).unwrap_or(31);
            if literal_delta > 29 || distance_delta > 29 || !valid_precode_shape(bytes, offset) {
                continue;
            }
            // Reparse the complete tree. Canonical-tree validation makes
            // surviving random false positives rare without decoding and then
            // discarding an arbitrary output prefix.
            let mut validation =
                BitReader::at(bytes, offset + 3).expect("offset was range checked");
            if dynamic_trees(&mut validation).is_ok() {
                candidates.push(offset);
            }
        }
    }
    candidates
}

fn valid_precode_shape(bytes: &[u8], block_offset: usize) -> bool {
    const PRECODE_BITS: usize = 4 + 19 * 3;
    let Some(precode_offset) = block_offset.checked_add(13) else {
        return false;
    };
    if precode_offset
        .checked_add(PRECODE_BITS)
        .is_none_or(|end| end > bytes.len().saturating_mul(8))
    {
        return false;
    }
    let byte_offset = precode_offset / 8;
    let shift = precode_offset % 8;
    let low = word_at(bytes, byte_offset);
    let bits = if shift == 0 {
        low
    } else {
        let high = u64::from(bytes.get(byte_offset + 8).copied().unwrap_or(0));
        (low >> shift) | (high << (u64::BITS as usize - shift))
    };
    let precode_count = 4 + (bits & 0b1111) as usize;
    let code_lengths = bits >> 4;
    let mut counts = [0_u8; 8];
    let mut used = 0_u8;
    for index in 0..precode_count {
        let length = ((code_lengths >> (index * 3)) & 0b111) as usize;
        if length != 0 {
            counts[length] += 1;
            used += 1;
        }
    }
    if used == 0 {
        return false;
    }
    let mut remaining = 1_i16;
    for count in counts.iter().skip(1) {
        remaining = remaining * 2 - i16::from(*count);
        if remaining < 0 {
            return false;
        }
    }
    // RFC 1951 code-length alphabets must be complete. Accept the degenerate
    // one-symbol form defensively; the complete parser remains authoritative.
    remaining == 0 || used == 1
}

#[cfg(test)]
mod tests {
    use super::{
        ChunkOutput, InitialHistory, Symbol, WINDOW_SIZE, copy_match_unknown, decode_chunk,
        find_dynamic_candidates,
    };
    use crate::parallel::{MarkerBuffer, Window};

    fn hex(text: &str) -> Vec<u8> {
        text.as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| {
                let pair = std::str::from_utf8(pair).unwrap();
                u8::from_str_radix(pair, 16).unwrap()
            })
            .collect()
    }

    #[test]
    fn decodes_stored_block_from_empty_member_window() {
        let encoded = [1, 5, 0, 250, 255, b'h', b'e', b'l', b'l', b'o'];
        let chunk = decode_chunk(&encoded, 0, InitialHistory::Empty, 1, 1024).unwrap();
        assert!(chunk.reached_stream_end);
        assert_eq!(chunk.start_bit, 0);
        assert_eq!(chunk.output.resolve(&Window::empty()).unwrap(), b"hello");
    }

    #[test]
    fn decodes_final_dynamic_block() {
        let encoded = hex(
            "edc3410900000804b06c870f0b5cff2c82393658661b5555555555555555555555555555555555555555555555555555555555555555555555555555f51f",
        );
        let chunk = decode_chunk(&encoded, 0, InitialHistory::Empty, usize::MAX, 50_000).unwrap();
        assert!(chunk.reached_stream_end);
        assert_eq!(
            chunk.output.resolve(&Window::empty()).unwrap(),
            b"ACGT".repeat(10_000)
        );
    }

    #[test]
    fn fast_structural_candidate_search_matches_reference_across_offsets() {
        let mut encoded = vec![0xA5_u8; 32];
        encoded.extend_from_slice(&hex(
            "ecc3410900000804b06c870f0b5cff2c82393658661b5555555555555555555555555555555555555555555555555555555555555555555555555555f51f000000ffffedc3310d00000803306d640706f0af856336daa4b7195555555555555555555555555555555555555555555555555555555555555b51f",
        ));
        let end_bit = encoded.len() * 8;
        let all = find_dynamic_candidates(&encoded, 0, end_bit);
        assert!(all.contains(&(32 * 8)));
        for start in 0..=(32 * 8 + 16) {
            let expected = all.iter().copied().find(|&pos| pos >= start);
            let actual = super::find_next_structural_candidate(&encoded, start, end_bit);
            assert_eq!(actual, expected, "start={start}");
        }
    }

    #[test]
    fn finds_and_decodes_nonfinal_dynamic_candidate() {
        let encoded = hex(
            "ecc3410900000804b06c870f0b5cff2c82393658661b5555555555555555555555555555555555555555555555555555555555555555555555555555f51f000000ffffedc3310d00000803306d640706f0af856336daa4b7195555555555555555555555555555555555555555555555555555555555555555555555555555b51f",
        );
        let candidates = find_dynamic_candidates(&encoded, 0, encoded.len() * 8);
        assert_eq!(candidates.first(), Some(&0));
        let chunk =
            decode_chunk(&encoded, candidates[0], InitialHistory::Unknown, 1, 50_000).unwrap();
        assert!(!chunk.reached_stream_end);
        assert!(chunk.end_bit > chunk.start_bit);
        let predecessor = Window::new((0..WINDOW_SIZE).map(|index| index as u8).collect()).unwrap();
        assert_eq!(
            chunk.output.resolve(&predecessor).unwrap(),
            b"ACGT".repeat(10_000)
        );
    }

    #[test]
    fn known_history_supports_overlapping_copies() {
        // Fixed-Huffman final block for "hellohellohello".
        let encoded = hex("cb48cdc9c9cf801300");
        let empty = Window::empty();
        let chunk = decode_chunk(&encoded, 0, InitialHistory::Known(&empty), 1, 1024).unwrap();
        assert_eq!(chunk.output.resolve(&empty).unwrap(), b"hellohellohello");
    }

    #[test]
    fn fast_word_wide_match_copy_matches_naive_oracle() {
        for distance in [1, 2, 3, 4, 5, 6, 7, 8, 9, 15, 16, 31, 257, WINDOW_SIZE] {
            for length in [1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 258] {
                let prefix_len = distance.max(16);
                let prefix: Vec<Symbol> = (0..prefix_len)
                    .map(|i| {
                        Symbol::from_encoded(if i % 5 == 0 {
                            (WINDOW_SIZE + i) as u16
                        } else {
                            (i as u8) as u16
                        })
                    })
                    .collect();

                let mut expected = prefix.clone();
                for _ in 0..length {
                    let sym = expected[expected.len() - distance];
                    expected.push(sym);
                }

                let mut actual = Vec::with_capacity(prefix_len + super::FAST_OUTPUT_SLACK);
                actual.extend_from_slice(&prefix);
                // SAFETY: `actual` has `FAST_OUTPUT_SLACK >= length + 8` spare capacity
                // and `1 <= distance <= prefix_len`.
                unsafe {
                    super::copy_match_fast(
                        actual.as_mut_ptr().cast::<u16>(),
                        prefix_len,
                        distance,
                        length,
                    );
                    actual.set_len(prefix_len + length);
                }
                assert_eq!(actual, expected, "d={distance} l={length}");
            }
        }
    }

    #[test]
    fn bulk_unknown_match_matches_a_naive_window_for_overlap_and_wraparound() {
        let prefixes = [0, 1, 7, 257, WINDOW_SIZE - 1, WINDOW_SIZE, WINDOW_SIZE + 19];
        let lengths = [1, 2, 7, 31, 258];
        for prefix_length in prefixes {
            let prefix: Vec<_> = (0..prefix_length)
                .map(|index| Symbol::literal(index as u8))
                .collect();
            for distance in [1, 2, 7, 31, 257, 4096, WINDOW_SIZE] {
                for length in lengths {
                    let mut expected_history: Vec<_> = (0..WINDOW_SIZE)
                        .map(|index| Symbol::from_encoded((WINDOW_SIZE + index) as u16))
                        .chain(prefix.iter().copied())
                        .collect();
                    for _ in 0..length {
                        let source = expected_history.len() - distance;
                        let symbol = expected_history[source];
                        expected_history.push(symbol);
                    }
                    let expected = &expected_history[WINDOW_SIZE..];

                    let mut actual = prefix.clone();
                    copy_match_unknown(&mut actual, distance, length, usize::MAX, WINDOW_SIZE)
                        .unwrap();
                    assert_eq!(
                        actual, expected,
                        "prefix={prefix_length} d={distance} l={length}"
                    );
                }
            }
        }
    }

    #[test]
    fn speculative_matches_respect_the_container_window() {
        let mut output = Vec::new();
        assert_eq!(
            copy_match_unknown(&mut output, 257, 3, usize::MAX, 256),
            Err(super::Error::InvalidDistance)
        );
        assert!(copy_match_unknown(&mut output, 256, 3, usize::MAX, 256).is_ok());
    }

    #[test]
    fn unresolved_suffix_produces_the_same_window_as_full_resolution() {
        let predecessor = Window::new(
            (0..WINDOW_SIZE)
                .map(|index| index.wrapping_mul(17) as u8)
                .collect(),
        )
        .unwrap();
        for (marked_len, clean_len, backend_len) in [
            (127, 0, 0),
            (40_000, 0, 0),
            (40_000, 9000, 0),
            (9000, 9000, 20_000),
        ] {
            let make_output = || {
                let marked = (0..marked_len)
                    .map(|index| {
                        if index % 3 == 0 {
                            Symbol::marker(index % WINDOW_SIZE).unwrap()
                        } else {
                            Symbol::literal(index as u8)
                        }
                    })
                    .collect();
                ChunkOutput {
                    marked: MarkerBuffer::new(marked),
                    clean: (0..clean_len).map(|index| (index * 3) as u8).collect(),
                    backend_tail: (0..backend_len).map(|index| (index * 5) as u8).collect(),
                }
            };

            let actual = make_output().window_after(&predecessor).unwrap();
            let (mut resolved, clean, backend) = make_output().resolve_parts(&predecessor).unwrap();
            resolved.extend_from_slice(&clean);
            resolved.extend_from_slice(&backend);
            assert_eq!(actual, predecessor.advanced_by(&resolved));
        }
    }

    struct BitWriter {
        bytes: Vec<u8>,
        bitbuf: u64,
        bitcount: u32,
    }

    impl BitWriter {
        fn new() -> Self {
            Self {
                bytes: Vec::new(),
                bitbuf: 0,
                bitcount: 0,
            }
        }

        fn write_bits(&mut self, value: u32, count: u8) {
            let mask = (1_u64 << count) - 1;
            self.bitbuf |= (u64::from(value) & mask) << self.bitcount;
            self.bitcount += u32::from(count);
            while self.bitcount >= 8 {
                self.bytes.push(self.bitbuf as u8);
                self.bitbuf >>= 8;
                self.bitcount -= 8;
            }
        }

        fn write_code(&mut self, code: (u16, u8)) {
            let (canonical, len) = code;
            let rev = super::reverse_low_bits(canonical, usize::from(len));
            self.write_bits(u32::from(rev), len);
        }

        fn align_to_byte(&mut self) {
            if self.bitcount > 0 {
                self.bytes.push(self.bitbuf as u8);
                self.bitbuf = 0;
                self.bitcount = 0;
            }
        }

        fn write_bytes(&mut self, data: &[u8]) {
            self.align_to_byte();
            self.bytes.extend_from_slice(data);
        }

        fn finish(mut self) -> Vec<u8> {
            self.align_to_byte();
            self.bytes
        }
    }

    fn canonical_codes(lengths: &[u8]) -> Vec<(u16, u8)> {
        let (counts, _) = super::validate_code_lengths(lengths).expect("valid test tree");
        let mut next_code = [0_u16; super::MAX_BITS + 1];
        let mut code = 0_u16;
        for bits in 1..=super::MAX_BITS {
            code = (code + counts[bits - 1]) << 1;
            next_code[bits] = code;
        }
        lengths
            .iter()
            .map(|&length| {
                if length == 0 {
                    (0, 0)
                } else {
                    let c = next_code[usize::from(length)];
                    next_code[usize::from(length)] += 1;
                    (c, length)
                }
            })
            .collect()
    }

    fn write_dynamic_header(
        writer: &mut BitWriter,
        bfinal: bool,
        litlen_lengths: &[u8],
        dist_lengths: &[u8],
    ) {
        writer.write_bits(u32::from(bfinal), 1);
        writer.write_bits(2, 2);
        writer.write_bits((litlen_lengths.len() - 257) as u32, 5);
        writer.write_bits((dist_lengths.len() - 1) as u32, 5);
        writer.write_bits(15, 4); // all 19 precode entries

        // Precode alphabet: symbols 0..=15 all have length 4 (complete tree),
        // symbols 16..=18 are unused.
        let mut precode_lengths = [0_u8; 19];
        precode_lengths[..16].fill(4);
        for &symbol in &super::PRECODE_ORDER {
            writer.write_bits(u32::from(precode_lengths[symbol]), 3);
        }
        let precode_codes = canonical_codes(&precode_lengths);
        for &len in litlen_lengths.iter().chain(dist_lengths.iter()) {
            writer.write_code(precode_codes[usize::from(len)]);
        }
    }

    fn decode_reference_unknown(
        bytes: &[u8],
        start_bit: usize,
        estimated_stop_bit: usize,
        maximum_output: usize,
        maximum_distance: usize,
    ) -> Result<super::Chunk, super::Error> {
        if estimated_stop_bit <= start_bit {
            return Err(super::Error::BoundaryMismatch);
        }
        let mut reader = super::BitReader::at(bytes, start_bit)?;
        let mut history = super::History::unknown();
        let mut output = super::DecodedBuffer::with_capacity(0);

        loop {
            let reached_stream_end = reader.read_bits(1)? != 0;
            match reader.read_bits(2)? {
                0 => super::decode_stored_block(
                    &mut reader,
                    &mut history,
                    &mut output,
                    maximum_output,
                )?,
                1 => {
                    let (literal, distance) = super::fixed_trees();
                    super::decode_compressed_block(
                        &mut reader,
                        literal,
                        distance,
                        &mut history,
                        &mut output,
                        maximum_output,
                        maximum_distance,
                    )?;
                }
                2 => {
                    let (literal, distance) = super::dynamic_trees(&mut reader)?;
                    super::decode_compressed_block(
                        &mut reader,
                        &literal,
                        &distance,
                        &mut history,
                        &mut output,
                        maximum_output,
                        maximum_distance,
                    )?;
                }
                _ => return Err(super::Error::InvalidBlockType),
            }

            if reached_stream_end {
                reader.align_to_byte();
                return Ok(super::Chunk {
                    start_bit,
                    end_bit: reader.position(),
                    output: output.finish(),
                    reached_stream_end: true,
                    backend_continuation: None,
                });
            }
            if reader.position() >= estimated_stop_bit {
                return Ok(super::Chunk {
                    start_bit,
                    end_bit: reader.position(),
                    output: output.finish(),
                    reached_stream_end: false,
                    backend_continuation: None,
                });
            }
            if !history.contains_markers() {
                return Ok(super::Chunk {
                    start_bit,
                    end_bit: reader.position(),
                    output: output.finish(),
                    reached_stream_end: false,
                    backend_continuation: Some(history.literal_window()),
                });
            }
        }
    }

    fn build_deep_subtable_stream(pad_bits: u8, include_trailing_blocks: bool) -> Vec<u8> {
        let mut writer = BitWriter::new();
        if pad_bits > 0 {
            writer.write_bits(0xAA, pad_bits);
        }

        // Skewed 15-bit complete litlen tree: covers root literals (1..=10 bits),
        // subtable literals (11 & 14 bits), subtable length symbols (12, 13, 15 bits),
        // and a 15-bit subtable END_OF_BLOCK.
        let mut litlen_lengths = [0_u8; 286];
        for (idx, len) in (1_u8..=10).enumerate() {
            litlen_lengths[b'A' as usize + idx] = len;
        }
        litlen_lengths[b'Z' as usize] = 11;
        litlen_lengths[257] = 12; // length 3, 0 extra
        litlen_lengths[285] = 13; // length 258, 0 extra
        litlen_lengths[b'!' as usize] = 14;
        litlen_lengths[284] = 15; // length 227..=257, 5 extra (48-bit worst-case match)
        litlen_lengths[super::END_OF_BLOCK] = 15;

        // Skewed 15-bit complete distance tree: covers short overlapping distances
        // (1, 2, 3, 4, 7, 8) and 15-bit subtable distance symbol 29 (13 extra bits).
        let mut dist_lengths = [0_u8; 30];
        let dist_syms = [
            (0_usize, 1_u8),
            (1, 2),
            (2, 3),
            (3, 4),
            (5, 5),
            (7, 6),
            (8, 7),
            (9, 8),
            (10, 9),
            (11, 10),
            (12, 11),
            (13, 12),
            (14, 13),
            (28, 14),
            (29, 15),
            (4, 15),
        ];
        for (sym, len) in dist_syms {
            dist_lengths[sym] = len;
        }

        let litlen_codes = canonical_codes(&litlen_lengths);
        let dist_codes = canonical_codes(&dist_lengths);

        write_dynamic_header(
            &mut writer,
            !include_trailing_blocks,
            &litlen_lengths,
            &dist_lengths,
        );

        // Predecessor-window match via 15-bit length (284 + 5 extra = 230) and
        // 15-bit distance (29 + 13 extra = 30000): worst-case 48 bits in one match.
        writer.write_code(litlen_codes[284]);
        writer.write_bits(3, 5); // 227 + 3 = 230
        writer.write_code(dist_codes[29]);
        writer.write_bits((30_000 - super::DISTANCE_BASE[29]) as u32, 13);

        // Back-to-back root literals and subtable literals.
        for &byte in b"ABCDEFGHIJZ!AAABBB" {
            writer.write_code(litlen_codes[usize::from(byte)]);
        }

        // Overlapping in-chunk matches for distances 1, 2, 3, 4, 5, 7, 8, 16.
        for (dist_sym, dist_extra_val, dist_extra_bits, len_sym) in [
            (0_usize, 0_u32, 0_u8, 257_usize), // d=1, l=3
            (1, 0, 0, 285),                    // d=2, l=258
            (2, 0, 0, 257),                    // d=3, l=3
            (3, 0, 0, 285),                    // d=4, l=258
            (4, 0, 1, 257),                    // d=5 (15-bit subtable dist), l=3
            (5, 0, 1, 257),                    // d=7, l=3
            (5, 1, 1, 285),                    // d=8, l=258
            (7, 3, 2, 257),                    // d=16, l=3
        ] {
            writer.write_code(litlen_codes[len_sym]);
            writer.write_code(dist_codes[dist_sym]);
            if dist_extra_bits > 0 {
                writer.write_bits(dist_extra_val, dist_extra_bits);
            }
        }

        // Subtable literal + 15-bit subtable EOB right at the end of the block
        // (exercises `decode_entry_slow` when `!include_trailing_blocks`).
        writer.write_code(litlen_codes[b'!' as usize]);
        writer.write_code(litlen_codes[super::END_OF_BLOCK]);

        if include_trailing_blocks {
            // Empty non-final stored block.
            writer.write_bits(0, 1);
            writer.write_bits(0, 2);
            writer.write_bytes(&[0, 0, 0xFF, 0xFF]);

            // Non-empty non-final stored block.
            writer.write_bits(0, 1);
            writer.write_bits(0, 2);
            let stored = b"stored-block!";
            let len = stored.len() as u16;
            writer.write_bytes(&len.to_le_bytes());
            writer.write_bytes(&(!len).to_le_bytes());
            writer.write_bytes(stored);

            // Non-final fixed-Huffman block: literal 'X', length 3 dist 1, EOB.
            let mut fixed_lit = [0_u8; 288];
            fixed_lit[..144].fill(8);
            fixed_lit[144..256].fill(9);
            fixed_lit[256..280].fill(7);
            fixed_lit[280..].fill(8);
            let fixed_lit_codes = canonical_codes(&fixed_lit);
            let fixed_dist_codes = canonical_codes(&[5_u8; 32]);
            writer.write_bits(0, 1);
            writer.write_bits(1, 2);
            writer.write_code(fixed_lit_codes[b'X' as usize]);
            writer.write_code(fixed_lit_codes[257]);
            writer.write_code(fixed_dist_codes[0]);
            writer.write_code(fixed_lit_codes[super::END_OF_BLOCK]);

            // Final single-symbol dynamic block (EOB length 1, dist 0 length 1).
            let mut single_lit = [0_u8; 257];
            single_lit[super::END_OF_BLOCK] = 1;
            let single_dist = [1_u8; 1];
            write_dynamic_header(&mut writer, true, &single_lit, &single_dist);
            writer.write_bits(0, 1); // EOB code 0 (1 bit)
        }

        writer.finish()
    }

    #[test]
    fn fast_unknown_decoder_matches_reference_across_deep_subtables_and_blocks() {
        let predecessor = Window::new(
            (0..WINDOW_SIZE)
                .map(|index| index.wrapping_mul(31).wrapping_add(7) as u8)
                .collect(),
        )
        .unwrap();
        let mut tables = super::FastTables::new();
        let mut marked = Vec::new();

        for include_trailing in [false, true] {
            for pad_bits in 0_u8..8 {
                let encoded = build_deep_subtable_stream(pad_bits, include_trailing);
                let start_bit = usize::from(pad_bits);
                let stop_bit = encoded.len() * 8;

                let expected = decode_reference_unknown(
                    &encoded,
                    start_bit,
                    stop_bit,
                    usize::MAX,
                    WINDOW_SIZE,
                )
                .expect("reference decode succeeds");
                let actual = super::decode_to_estimated_boundary_unknown_reusing(
                    &encoded,
                    start_bit,
                    stop_bit,
                    usize::MAX,
                    WINDOW_SIZE,
                    marked,
                    &mut tables,
                )
                .expect("fast decode succeeds");

                assert_eq!(
                    actual.end_bit, expected.end_bit,
                    "trailing={include_trailing} pad={pad_bits}"
                );
                assert_eq!(actual.reached_stream_end, expected.reached_stream_end);
                assert_eq!(actual.backend_continuation, expected.backend_continuation);

                let expected_bytes = expected.output.resolve(&predecessor).unwrap();
                let (actual_bytes, recycled) = actual
                    .output
                    .resolve_parts_reusing(&predecessor, &mut None)
                    .unwrap();
                assert_eq!(
                    actual_bytes.0, expected_bytes,
                    "trailing={include_trailing} pad={pad_bits}"
                );
                assert!(actual_bytes.1.is_empty());
                assert!(actual_bytes.2.is_empty());
                marked = recycled;
            }
        }
    }

    #[test]
    fn fast_unknown_decoder_matches_reference_at_output_limit_edges() {
        let predecessor = Window::new((0..WINDOW_SIZE).map(|i| (i * 13) as u8).collect()).unwrap();
        let encoded = build_deep_subtable_stream(3, true);
        let start_bit = 3;
        let stop_bit = encoded.len() * 8;

        let full = decode_reference_unknown(&encoded, start_bit, stop_bit, usize::MAX, WINDOW_SIZE)
            .expect("full decode succeeds");
        let full_len = full.output.len();
        assert!(full_len > super::FAST_OUTPUT_SLACK + 258);

        let mut tables = super::FastTables::new();
        let mut marked = Vec::with_capacity(64);
        for limit in [
            0,
            1,
            2,
            super::FAST_OUTPUT_SLACK - 1,
            super::FAST_OUTPUT_SLACK,
            super::FAST_OUTPUT_SLACK + 1,
            full_len - 1,
            full_len,
            full_len + 1,
        ] {
            let expected =
                decode_reference_unknown(&encoded, start_bit, stop_bit, limit, WINDOW_SIZE);
            let actual = super::decode_to_estimated_boundary_unknown_reusing(
                &encoded,
                start_bit,
                stop_bit,
                limit,
                WINDOW_SIZE,
                marked,
                &mut tables,
            );
            match (expected, actual) {
                (Ok(exp), Ok(act)) => {
                    assert_eq!(act.end_bit, exp.end_bit, "limit={limit}");
                    assert_eq!(
                        act.reached_stream_end, exp.reached_stream_end,
                        "limit={limit}"
                    );
                    let exp_bytes = exp.output.resolve(&predecessor).unwrap();
                    let (act_parts, recycled) = act
                        .output
                        .resolve_parts_reusing(&predecessor, &mut None)
                        .unwrap();
                    assert_eq!(act_parts.0, exp_bytes, "limit={limit}");
                    marked = recycled;
                }
                (Err(exp_err), Err((act_err, recycled))) => {
                    assert_eq!(act_err, exp_err, "limit={limit}");
                    marked = recycled;
                }
                (exp, act) => panic!("mismatch at limit={limit}: exp={exp:?}, act={act:?}"),
            }
        }
    }

    #[test]
    fn fast_unknown_decoder_matches_reference_on_backend_continuation() {
        let predecessor = Window::new((0..WINDOW_SIZE).map(|i| (i * 29) as u8).collect()).unwrap();
        let mut writer = BitWriter::new();

        // Non-final fixed block emitting > 32 KiB of marker-free symbols so
        // both decoders hand off to `backend_continuation`.
        let mut fixed_lit = [0_u8; 288];
        fixed_lit[..144].fill(8);
        fixed_lit[144..256].fill(9);
        fixed_lit[256..280].fill(7);
        fixed_lit[280..].fill(8);
        let fixed_lit_codes = canonical_codes(&fixed_lit);
        let fixed_dist_codes = canonical_codes(&[5_u8; 32]);

        writer.write_bits(0, 1); // non-final
        writer.write_bits(1, 2); // fixed
        for &byte in b"ABCD" {
            writer.write_code(fixed_lit_codes[usize::from(byte)]);
        }
        // 130 * 258 = 33,540 bytes (> 32 KiB) at distance 4.
        for _ in 0..130 {
            writer.write_code(fixed_lit_codes[285]);
            writer.write_code(fixed_dist_codes[3]);
        }
        writer.write_code(fixed_lit_codes[super::END_OF_BLOCK]);

        // Final trailing stored block that must not be consumed before handoff.
        writer.write_bits(1, 1);
        writer.write_bits(0, 2);
        writer.write_bytes(&[3, 0, 252, 255, b'e', b'n', b'd']);
        let encoded = writer.finish();

        let stop_bit = encoded.len() * 8;
        let expected =
            decode_reference_unknown(&encoded, 0, stop_bit, usize::MAX, WINDOW_SIZE).unwrap();
        let mut tables = super::FastTables::new();
        let actual = super::decode_to_estimated_boundary_unknown_reusing(
            &encoded,
            0,
            stop_bit,
            usize::MAX,
            WINDOW_SIZE,
            Vec::new(),
            &mut tables,
        )
        .unwrap();

        assert!(!actual.reached_stream_end);
        assert!(actual.backend_continuation.is_some());
        assert_eq!(actual.end_bit, expected.end_bit);
        assert_eq!(actual.backend_continuation, expected.backend_continuation);
        assert_eq!(
            actual.output.resolve(&predecessor).unwrap(),
            expected.output.resolve(&predecessor).unwrap()
        );
    }
}
