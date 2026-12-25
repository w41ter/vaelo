// SPDX-License-Identifier: Apache-2.0

//! HPACK state and header-block representation.
//!
//! The decoder owns the peer's dynamic table and the encoder owns the local
//! dynamic table. The reader and the protocol writer each own one direction.

mod huffman;

use std::collections::VecDeque;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use bytes::{Buf, BufMut, Bytes};
use smallvec::SmallVec;

use super::{ConnectionError, ErrorCode, H2Error};
use crate::runtime::profile::{self, ProfileEvent};
use crate::{IoBuf, IoBufBuilder, Resource, StaticResource};

const INLINE_HEADER_FIELDS: usize = 8;

#[derive(Clone, Debug, Default)]
pub(crate) struct PseudoHeaders {
    pub method: Option<Bytes>,
    pub scheme: Option<Bytes>,
    pub authority: Option<Bytes>,
    pub path: Option<Bytes>,
    pub status: Option<u16>,
    pub protocol: Option<Bytes>,
}

impl PseudoHeaders {
    pub(crate) fn has_request_fields(&self) -> bool {
        self.method.is_some()
            || self.scheme.is_some()
            || self.authority.is_some()
            || self.path.is_some()
            || self.protocol.is_some()
    }

    pub(crate) fn has_fields(&self) -> bool {
        self.method.is_some()
            || self.scheme.is_some()
            || self.authority.is_some()
            || self.path.is_some()
            || self.status.is_some()
            || self.protocol.is_some()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HeaderIndexing {
    Indexed,
    WithoutIndexing,
    NeverIndexed,
}

#[derive(Clone, Debug)]
pub(crate) struct HeaderField {
    pub name: Bytes,
    pub value: Bytes,
    pub indexing: HeaderIndexing,
}

#[derive(Clone)]
pub(crate) struct HeaderBlock {
    storage: Resource<HeaderBlockStorage>,
}

#[derive(Clone, Debug, vaelo_derive::StaticResource)]
pub(crate) struct HeaderBlockStorage {
    pub pseudo: PseudoHeaders,
    fields: SmallVec<[HeaderField; INLINE_HEADER_FIELDS]>,
}

impl HeaderBlock {
    pub fn new() -> Self {
        Self {
            storage: HeaderBlockStorage::resource_pool()
                .acquire_with_init(|| HeaderBlockStorage {
                    pseudo: PseudoHeaders::default(),
                    fields: SmallVec::new(),
                })
                .expect("HTTP/2 header block resource pool exhausted"),
        }
    }

    pub fn push(&mut self, field: HeaderField) {
        self.fields.push(field);
    }

    pub fn fields(&self) -> impl Iterator<Item = &HeaderField> {
        self.fields.iter()
    }

    pub(crate) fn shares_storage(&self, other: &Self) -> bool {
        self.storage.id() == other.storage.id()
    }
}

impl std::fmt::Debug for HeaderBlock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.storage.fmt(formatter)
    }
}

impl Deref for HeaderBlock {
    type Target = HeaderBlockStorage;

    fn deref(&self) -> &Self::Target {
        &self.storage
    }
}

impl DerefMut for HeaderBlock {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: the ResourceId never escapes HeaderBlock. A clone shares
        // only immutable storage until a writer takes its own copy.
        if unsafe { self.storage.get_mut_unchecked() }.is_none() {
            self.storage = HeaderBlockStorage::resource_pool()
                .acquire_with_init(|| (**self).clone())
                .expect("HTTP/2 header block resource pool exhausted");
        }
        // SAFETY: the only handle is now behind this exclusive borrow.
        unsafe { self.storage.get_mut_unchecked() }.expect("unique header storage")
    }
}

impl Default for HeaderBlock {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HpackConfig {
    pub max_dynamic_table_size: usize,
    pub max_header_block_size: usize,
    pub max_header_list_size: usize,
    pub max_header_fields: usize,
}

impl Default for HpackConfig {
    fn default() -> Self {
        Self {
            max_dynamic_table_size: 4096,
            max_header_block_size: 32 * 1024,
            max_header_list_size: 32 * 1024,
            max_header_fields: 128,
        }
    }
}

const HEADER_CACHE_BYTES: usize = 256;
// Charge pending wire bytes, per-block storage, and a conservative share of
// any pinned table to the connection. The reader is the only producer.
const DEFERRED_HEADER_BYTES: usize = 1024 * 1024;

pub(crate) struct HpackDecoder {
    last: Option<(Bytes, HeaderBlock)>,
    candidate: Option<IoBuf>,
    config: HpackConfig,
    dynamic_table: Arc<DynamicTable>,
    deferred_bytes: Arc<AtomicUsize>,
}

pub(crate) struct InspectedHeaders {
    pub(crate) early: HeaderBlock,
    decoded_literals: u128,
    reads_dynamic: bool,
    reusable: bool,
}

pub(crate) struct DeferredHeaders {
    block: IoBuf,
    inspected: InspectedHeaders,
    config: HpackConfig,
    table: Option<Arc<DynamicTable>>,
    _budget: HeaderBudget,
}

struct HeaderBudget {
    outstanding: Arc<AtomicUsize>,
    bytes: usize,
}

impl Drop for HeaderBudget {
    fn drop(&mut self) {
        self.outstanding.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

impl DeferredHeaders {
    pub(crate) fn decode(mut self) -> Result<HeaderBlock, H2Error> {
        decode_fields(
            &mut self.block,
            Table::Snapshot(self.table.as_deref()),
            &self.config,
            Some(&self.inspected),
        )
        .map(|(headers, _, _)| headers)
    }
}

impl HpackDecoder {
    pub fn new(config: HpackConfig) -> Self {
        Self {
            last: None,
            candidate: None,
            dynamic_table: Arc::new(DynamicTable::new(config.max_dynamic_table_size)),
            config,
            deferred_bytes: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn max_header_block_size(&self) -> usize {
        self.config.max_header_block_size
    }

    pub(crate) fn has_cached_block(&self, block: &[u8]) -> bool {
        self.last.as_ref().is_some_and(|(wire, _)| wire.as_ref() == block)
    }

    pub(crate) fn cached(&self, block: &IoBuf) -> Option<HeaderBlock> {
        self.cached_wire(block.single_chunk()?)
    }

    pub(crate) fn cached_wire(&self, block: &[u8]) -> Option<HeaderBlock> {
        let (wire, headers) = self.last.as_ref()?;
        if block != wire.as_ref() {
            return None;
        }
        if let Some(events) = profile::events() {
            events.record(ProfileEvent::H2HpackCacheHit, 1);
        }
        Some(headers.clone())
    }

    pub fn decode(&mut self, block: IoBuf) -> Result<HeaderBlock, H2Error> {
        if let Some((previous, decoded)) = &self.last
            && previous.len() == block.len()
            && previous.as_ref() == block.chunk()
        {
            return Ok(decoded.clone());
        }
        self.decode_cache_miss(block)
    }

    pub(crate) fn decode_cache_miss(&mut self, mut block: IoBuf) -> Result<HeaderBlock, H2Error> {
        self.check_block_size(&block)?;
        let wire = block.chunk();
        if wire.len() != block.len() {
            return self.decode_uncached(&mut block).map(|(headers, _)| headers);
        }
        let mut cursor = wire;
        let (headers, reusable) = self.decode_uncached(&mut cursor)?;
        if reusable && wire.len() <= HEADER_CACHE_BYTES {
            self.last = Some((Bytes::copy_from_slice(wire), headers.clone()));
        }
        Ok(headers)
    }

    fn decode_uncached(&mut self, block: &mut impl Buf) -> Result<(HeaderBlock, bool), H2Error> {
        let result =
            decode_fields(block, Table::Write(&mut self.dynamic_table), &self.config, None);
        if !matches!(&result, Ok((_, _, false))) {
            self.last = None;
            self.candidate = None;
        }
        result.map(|(headers, reusable, _)| (headers, reusable))
    }

    pub(crate) fn inspect(&self, block: &IoBuf) -> Result<Option<InspectedHeaders>, H2Error> {
        self.check_block_size(block)?;
        let wire = block.chunk();
        if wire.len() == block.len() {
            // Let the existing synchronous cache handle a hit or warm up on
            // consecutive repeats. The candidate never contains decoded data.
            if self.candidate.as_ref().is_some_and(|previous| previous.chunk() == wire) {
                return Ok(None);
            }
            self.inspect_fields(wire)
        } else {
            self.inspect_fields(block.clone())
        }
    }

    fn inspect_fields(&self, mut block: impl Buf) -> Result<Option<InspectedHeaders>, H2Error> {
        let mut early = HeaderBlock::new();
        let mut decoded_literals = 0_u128;
        let mut reads_dynamic = false;
        let mut reusable = true;
        let mut regular_seen = false;
        let mut fields = 0;
        let table = Some(self.dynamic_table.as_ref());

        while block.has_remaining() {
            if fields >= self.config.max_header_fields {
                return Err(compression_error("decoded header list exceeds configured limit"));
            }
            if fields >= u128::BITS as usize {
                return Ok(None);
            }
            let (field, literal) = match representation(&mut block)? {
                Representation::Size(_) => return Ok(None),
                Representation::Indexed(index) => {
                    reads_dynamic |= index > STATIC_TABLE.len();
                    let field = indexed_field(table, index)?;
                    (inspected_name(&field.name).then_some(field), false)
                }
                Representation::Literal { indexing: HeaderIndexing::Indexed, .. } => {
                    return Ok(None);
                }
                Representation::Literal { name, indexing } => {
                    reusable &= indexing != HeaderIndexing::NeverIndexed;
                    let name = if name == 0 {
                        read_inspected_name(&mut block)?
                    } else {
                        reads_dynamic |= name > STATIC_TABLE.len();
                        let name = indexed_name(table, name)?;
                        inspected_name(&name).then_some(name)
                    };
                    let field = if let Some(name) = name {
                        Some(HeaderField { name, value: decode_string(&mut block)?, indexing })
                    } else {
                        skip_string(&mut block)?;
                        None
                    };
                    (field, true)
                }
            };
            if let Some(field) = field {
                // Keep the first-value semantics of regular fields on the
                // complete decode path when their names are repeated.
                if field.name[0] != b':'
                    && early.fields().any(|previous| previous.name == field.name)
                {
                    return Ok(None);
                }
                // :status is kept as a number in the early view. Its
                // original three bytes can be read again on the full decode.
                if literal && field.name.as_ref() != b":status" {
                    decoded_literals |= 1 << fields;
                }
                insert_decoded_header(
                    &mut early,
                    field.name,
                    field.value,
                    field.indexing,
                    &mut regular_seen,
                )?;
            } else {
                regular_seen = true;
            }
            fields += 1;
        }

        Ok(Some(InspectedHeaders { early, decoded_literals, reads_dynamic, reusable }))
    }

    pub(crate) fn try_defer(
        &mut self,
        block: IoBuf,
        inspected: InspectedHeaders,
    ) -> Result<DeferredHeaders, IoBuf> {
        let bytes = block.len()
            + std::mem::size_of::<DeferredHeaders>()
            + if inspected.reads_dynamic {
                self.dynamic_table.size
                    + self.dynamic_table.entries.capacity() * std::mem::size_of::<HeaderField>()
            } else {
                0
            };
        if self.deferred_bytes.load(Ordering::Relaxed).saturating_add(bytes) > DEFERRED_HEADER_BYTES
        {
            if let Some(events) = profile::events() {
                events.record(ProfileEvent::H2HpackBudgetFallback, 1);
            }
            return Err(block);
        }
        if let Some(events) = profile::events() {
            events.record(ProfileEvent::H2HpackDeferred, 1);
        }
        self.deferred_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.candidate = (inspected.reusable
            && block.len() <= HEADER_CACHE_BYTES
            && block.chunk().len() == block.len())
        .then(|| block.clone());
        let table = inspected.reads_dynamic.then(|| self.dynamic_table.clone());
        Ok(DeferredHeaders {
            block,
            inspected,
            config: self.config.clone(),
            table,
            _budget: HeaderBudget { outstanding: self.deferred_bytes.clone(), bytes },
        })
    }

    fn check_block_size(&self, block: &IoBuf) -> Result<(), H2Error> {
        if block.len() > self.config.max_header_block_size {
            return Err(compression_error("compressed header block exceeds configured limit"));
        }
        Ok(())
    }
}

enum Representation {
    Indexed(usize),
    Literal { name: usize, indexing: HeaderIndexing },
    Size(usize),
}

fn representation(block: &mut impl Buf) -> Result<Representation, H2Error> {
    let first = block.get_u8();
    if first & 0x80 != 0 {
        return Ok(Representation::Indexed(decode_integer(block, first, 7)?));
    }
    if first & 0x40 != 0 {
        return Ok(Representation::Literal {
            name: decode_integer(block, first, 6)?,
            indexing: HeaderIndexing::Indexed,
        });
    }
    if first & 0x20 != 0 {
        return Ok(Representation::Size(decode_integer(block, first, 5)?));
    }
    let indexing = if first & 0x10 != 0 {
        HeaderIndexing::NeverIndexed
    } else {
        HeaderIndexing::WithoutIndexing
    };
    Ok(Representation::Literal { name: decode_integer(block, first, 4)?, indexing })
}

enum Table<'a> {
    Write(&'a mut Arc<DynamicTable>),
    Snapshot(Option<&'a DynamicTable>),
}

impl Table<'_> {
    fn read(&self) -> Option<&DynamicTable> {
        match self {
            Self::Write(table) => Some(table.as_ref()),
            Self::Snapshot(table) => *table,
        }
    }

    fn write(&mut self) -> Result<&mut DynamicTable, H2Error> {
        match self {
            Self::Write(table) => {
                let previous = Arc::as_ptr(table);
                let table = Arc::make_mut(table);
                if !std::ptr::eq(previous, table)
                    && let Some(events) = profile::events()
                {
                    events.record(ProfileEvent::H2HpackTableCopy, 1);
                }
                Ok(table)
            }
            Self::Snapshot(_) => {
                Err(compression_error("dynamic table update in a read-only block"))
            }
        }
    }
}

fn decode_fields(
    block: &mut impl Buf,
    mut table: Table<'_>,
    config: &HpackConfig,
    inspected: Option<&InspectedHeaders>,
) -> Result<(HeaderBlock, bool, bool), H2Error> {
    let mut reusable = true;
    let mut mutated = false;
    let mut headers = HeaderBlock::new();
    let mut fields = 0;
    let mut list_size = 0;
    let mut regular_seen = false;
    let mut can_resize = true;

    while block.has_remaining() {
        let field = match representation(block)? {
            Representation::Indexed(index) => indexed_field(table.read(), index)?,
            Representation::Size(size) => {
                if !can_resize {
                    return Err(compression_error(
                        "HPACK table-size update appears after a header field",
                    ));
                }
                if size > config.max_dynamic_table_size {
                    return Err(compression_error("HPACK dynamic table size exceeds local limit"));
                }
                reusable = false;
                mutated = true;
                table.write()?.set_max_size(size);
                continue;
            }
            Representation::Literal { name, indexing } => {
                let early = inspected.filter(|early| early.decoded_literals & (1 << fields) != 0);
                let name = if name != 0 {
                    indexed_name(table.read(), name)?
                } else if early.is_some() {
                    read_inspected_name(block)?.expect("inspected literal name")
                } else {
                    decode_string(block)?
                };
                let value = if let Some(early) = early {
                    skip_string(block)?;
                    early.value(&name).expect("inspected literal value").clone()
                } else {
                    decode_string(block)?
                };
                let field = HeaderField { name, value, indexing };
                if indexing == HeaderIndexing::Indexed {
                    mutated = true;
                    table.write()?.insert(field.clone());
                }
                reusable &= indexing == HeaderIndexing::WithoutIndexing;
                field
            }
        };
        can_resize = false;
        fields += 1;
        list_size += field.name.len() + field.value.len() + 32;
        if fields > config.max_header_fields || list_size > config.max_header_list_size {
            return Err(compression_error("decoded header list exceeds configured limit"));
        }
        insert_decoded_header(
            &mut headers,
            field.name,
            field.value,
            field.indexing,
            &mut regular_seen,
        )?;
    }
    Ok((headers, reusable, mutated))
}

const INSPECTED_NAMES: [&[u8]; 10] = [
    b":method",
    b":scheme",
    b":authority",
    b":path",
    b":status",
    b":protocol",
    b"content-type",
    b"te",
    b"grpc-timeout",
    b"grpc-status",
];

static HUFFMAN_NAMES: LazyLock<[Vec<u8>; INSPECTED_NAMES.len()]> = LazyLock::new(|| {
    INSPECTED_NAMES.map(|name| {
        let mut encoded = Vec::new();
        huffman::encode_into(name, &mut encoded);
        encoded
    })
});

fn inspected_name(name: &[u8]) -> bool {
    INSPECTED_NAMES.contains(&name)
}

fn read_inspected_name(block: &mut impl Buf) -> Result<Option<Bytes>, H2Error> {
    let (length, huffman) = string_prefix(block)?;
    let mut fragmented = [0; 16];
    // Every name of interest and its encoded form fit in this buffer.
    if length > fragmented.len() {
        block.advance(length);
        return Ok(None);
    }
    let find = |wire: &[u8]| {
        let index = if huffman {
            HUFFMAN_NAMES.iter().position(|name| name.as_slice() == wire)
        } else {
            INSPECTED_NAMES.iter().position(|&name| name == wire)
        };
        index.map(|index| Bytes::from_static(INSPECTED_NAMES[index]))
    };
    if let Some(wire) = block.chunk().get(..length) {
        let name = find(wire);
        block.advance(length);
        Ok(name)
    } else {
        block.copy_to_slice(&mut fragmented[..length]);
        Ok(find(&fragmented[..length]))
    }
}

impl InspectedHeaders {
    fn value(&self, name: &[u8]) -> Option<&Bytes> {
        match name {
            b":method" => self.early.pseudo.method.as_ref(),
            b":scheme" => self.early.pseudo.scheme.as_ref(),
            b":authority" => self.early.pseudo.authority.as_ref(),
            b":path" => self.early.pseudo.path.as_ref(),
            b":protocol" => self.early.pseudo.protocol.as_ref(),
            _ => self.early.fields().find(|field| field.name.as_ref() == name).map(|f| &f.value),
        }
    }
}

pub(crate) struct HpackEncoder {
    config: HpackConfig,
    dynamic_table: DynamicTable,
    pending_table_size_update: Option<usize>,
}

/// An encoded prefix containing only static indices and non-indexing literals.
pub(crate) struct HeaderPrefix {
    pub(crate) bytes: Bytes,
    fields: usize,
    list_size: usize,
}

impl HpackEncoder {
    pub fn new(config: HpackConfig) -> Self {
        Self {
            dynamic_table: DynamicTable::new(config.max_dynamic_table_size),
            config,
            pending_table_size_update: None,
        }
    }

    pub fn set_max_dynamic_table_size(&mut self, size: usize) {
        self.dynamic_table.set_max_size(size);
        self.pending_table_size_update = Some(size);
    }

    pub(crate) fn prepend_updates(&mut self, mut block: IoBuf) -> IoBuf {
        let Some(size) = self.pending_table_size_update.take() else { return block };
        let mut builder = IoBufBuilder::new();
        encode_integer(&mut builder, size, 5, 0x20);
        let mut output = builder.finish();
        output.append_movable(&mut block);
        output
    }

    pub fn encode(&mut self, headers: &HeaderBlock) -> Result<IoBuf, H2Error> {
        let mut builder = IoBufBuilder::new();
        if let Some(size) = self.pending_table_size_update.take() {
            encode_integer(&mut builder, size, 5, 0x20);
        }
        self.encode_fields(&mut builder, headers, 0, 0)?;
        self.finish_block(builder)
    }

    pub(crate) fn encode_prefix(headers: &HeaderBlock) -> Result<HeaderPrefix, H2Error> {
        debug_assert!(headers.fields().all(|f| f.indexing != HeaderIndexing::Indexed));
        let mut encoder = Self::new(HpackConfig::default());
        let mut builder = IoBufBuilder::new();
        let (fields, list_size) = encoder.encode_fields(&mut builder, headers, 0, 0)?;
        let mut block = encoder.finish_block(builder)?;
        let bytes = block.copy_to_bytes(block.len());
        Ok(HeaderPrefix { bytes, fields, list_size })
    }

    pub(crate) fn encode_suffix(
        prefix: &HeaderPrefix,
        fields: &HeaderBlock,
    ) -> Result<IoBuf, H2Error> {
        let mut encoder = Self::new(HpackConfig::default());
        let mut builder = IoBufBuilder::new();
        builder.put_slice(&prefix.bytes);
        encoder.encode_fields(&mut builder, fields, prefix.fields, prefix.list_size)?;
        encoder.finish_block(builder)
    }

    pub(crate) fn has_pending_update(&self) -> bool {
        self.pending_table_size_update.is_some()
    }

    fn encode_fields(
        &mut self,
        builder: &mut IoBufBuilder,
        headers: &HeaderBlock,
        mut fields: usize,
        mut list_size: usize,
    ) -> Result<(usize, usize), H2Error> {
        macro_rules! pseudo {
            ($name:literal, $value:expr, $exact:expr, $name_index:expr) => {
                if let Some(value) = $value {
                    self.encode_field(
                        builder,
                        $name.as_bytes(),
                        value,
                        HeaderIndexing::WithoutIndexing,
                        $exact,
                        $name_index,
                    );
                    fields += 1;
                    list_size += $name.len() + value.len() + 32;
                }
            };
        }

        pseudo!(":method", headers.pseudo.method.as_deref(), method_index, Some(2));
        pseudo!(":scheme", headers.pseudo.scheme.as_deref(), scheme_index, Some(6));
        pseudo!(":authority", headers.pseudo.authority.as_deref(), no_exact_index, Some(1));
        pseudo!(":path", headers.pseudo.path.as_deref(), path_index, Some(4));
        if let Some(status) = headers.pseudo.status {
            let length = if let Some(index) = status_index(status) {
                encode_integer(builder, index, 7, 0x80);
                3
            } else {
                let status = status.to_string();
                self.encode_field(
                    builder,
                    b":status",
                    status.as_bytes(),
                    HeaderIndexing::WithoutIndexing,
                    no_exact_index,
                    Some(8),
                );
                status.len()
            };
            fields += 1;
            list_size += 7 + length + 32;
        }
        pseudo!(":protocol", headers.pseudo.protocol.as_deref(), no_exact_index, None);

        for field in headers.fields() {
            if field.name.is_empty() || field.name.iter().any(|byte| byte.is_ascii_uppercase()) {
                return Err(compression_error("HTTP/2 header name is empty or contains uppercase"));
            }
            self.encode_field(
                builder,
                &field.name,
                &field.value,
                field.indexing,
                no_exact_index,
                static_name_index(&field.name),
            );
            fields += 1;
            list_size += field.name.len() + field.value.len() + 32;
        }

        if fields > self.config.max_header_fields || list_size > self.config.max_header_list_size {
            return Err(compression_error("outbound header list exceeds configured limit"));
        }
        Ok((fields, list_size))
    }

    fn finish_block(&self, builder: IoBufBuilder) -> Result<IoBuf, H2Error> {
        let output = builder.finish();
        if output.len() > self.config.max_header_block_size {
            return Err(compression_error("outbound HPACK block exceeds configured limit"));
        }
        Ok(output)
    }

    fn encode_field(
        &mut self,
        builder: &mut IoBufBuilder,
        name: &[u8],
        value: &[u8],
        indexing: HeaderIndexing,
        exact_index: fn(&[u8]) -> Option<usize>,
        name_index: Option<usize>,
    ) {
        if let Some(index) = exact_index(value) {
            encode_integer(builder, index, 7, 0x80);
            return;
        }
        let (prefix, bits) = match indexing {
            HeaderIndexing::Indexed => (0x40, 6),
            HeaderIndexing::WithoutIndexing => (0, 4),
            HeaderIndexing::NeverIndexed => (0x10, 4),
        };
        encode_integer(builder, name_index.unwrap_or(0), bits, prefix);
        if name_index.is_none() {
            encode_string(builder, name);
        }
        encode_string(builder, value);
        if indexing == HeaderIndexing::Indexed {
            self.dynamic_table.insert(HeaderField {
                name: Bytes::copy_from_slice(name),
                value: Bytes::copy_from_slice(value),
                indexing,
            });
        }
    }
}

#[derive(Clone)]
struct DynamicTable {
    entries: VecDeque<HeaderField>,
    size: usize,
    max_size: usize,
}

impl DynamicTable {
    fn new(max_size: usize) -> Self {
        Self { entries: VecDeque::new(), size: 0, max_size }
    }

    fn insert(&mut self, field: HeaderField) {
        let field_size = field.name.len() + field.value.len() + 32;
        if field_size > self.max_size {
            self.entries.clear();
            self.size = 0;
            return;
        }
        while self.size + field_size > self.max_size {
            let Some(evicted) = self.entries.pop_back() else { break };
            self.size -= evicted.name.len() + evicted.value.len() + 32;
        }
        self.entries.push_front(field);
        self.size += field_size;
    }

    fn set_max_size(&mut self, max_size: usize) {
        self.max_size = max_size;
        while self.size > self.max_size {
            let Some(evicted) = self.entries.pop_back() else { break };
            self.size -= evicted.name.len() + evicted.value.len() + 32;
        }
    }
}

fn indexed_field(table: Option<&DynamicTable>, index: usize) -> Result<HeaderField, H2Error> {
    if index == 0 {
        return Err(compression_error("HPACK index zero is invalid"));
    }
    if index <= STATIC_TABLE.len() {
        let (name, value) = STATIC_TABLE[index - 1];
        return Ok(HeaderField {
            name: Bytes::from_static(name),
            value: Bytes::from_static(value),
            indexing: HeaderIndexing::Indexed,
        });
    }
    dynamic_field(table, index).cloned()
}

fn indexed_name(table: Option<&DynamicTable>, index: usize) -> Result<Bytes, H2Error> {
    if index <= STATIC_TABLE.len() {
        return Ok(Bytes::from_static(STATIC_TABLE[index - 1].0));
    }
    Ok(dynamic_field(table, index)?.name.clone())
}

fn dynamic_field(table: Option<&DynamicTable>, index: usize) -> Result<&HeaderField, H2Error> {
    table
        .and_then(|table| table.entries.get(index - STATIC_TABLE.len() - 1))
        .ok_or_else(|| compression_error("HPACK dynamic table index is invalid"))
}

fn decode_integer(block: &mut impl Buf, first: u8, prefix_bits: u8) -> Result<usize, H2Error> {
    let mask = (1_u8 << prefix_bits) - 1;
    let mut value = usize::from(first & mask);
    if value < usize::from(mask) {
        return Ok(value);
    }

    let mut shift = 0;
    loop {
        if !block.has_remaining() || shift >= usize::BITS as usize {
            return Err(compression_error("invalid HPACK integer"));
        }
        let byte = block.get_u8();
        let part = usize::from(byte & 0x7f)
            .checked_shl(shift as u32)
            .ok_or_else(|| compression_error("HPACK integer overflow"))?;
        value =
            value.checked_add(part).ok_or_else(|| compression_error("HPACK integer overflow"))?;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
    }
}

fn string_prefix(block: &mut impl Buf) -> Result<(usize, bool), H2Error> {
    if !block.has_remaining() {
        return Err(compression_error("truncated HPACK string"));
    }
    let first = block.get_u8();
    let huffman = first & 0x80 != 0;
    let length = decode_integer(block, first, 7)?;
    if length > block.remaining() {
        return Err(compression_error("HPACK string exceeds header block"));
    }
    Ok((length, huffman))
}

fn skip_string(block: &mut impl Buf) -> Result<(), H2Error> {
    let (length, _) = string_prefix(block)?;
    block.advance(length);
    Ok(())
}

fn decode_string(block: &mut impl Buf) -> Result<Bytes, H2Error> {
    let (length, huffman) = string_prefix(block)?;
    let decode_huffman = |input: &[u8]| {
        huffman::decode(input)
            .map(Bytes::from)
            .ok_or_else(|| compression_error("invalid HPACK Huffman string"))
    };
    if let Some(input) = block.chunk().get(..length) {
        let value = if huffman { decode_huffman(input)? } else { Bytes::copy_from_slice(input) };
        block.advance(length);
        return Ok(value);
    }
    let encoded = block.copy_to_bytes(length);
    if huffman { decode_huffman(&encoded) } else { Ok(encoded) }
}

fn insert_decoded_header(
    headers: &mut HeaderBlock,
    name: Bytes,
    value: Bytes,
    indexing: HeaderIndexing,
    regular_seen: &mut bool,
) -> Result<(), H2Error> {
    if name.is_empty() || name.iter().any(|byte| byte.is_ascii_uppercase()) {
        return Err(compression_error("decoded HTTP/2 header name is invalid"));
    }
    if name[0] == b':' {
        if *regular_seen {
            return Err(compression_error("pseudo-header appears after a regular header"));
        }
        match name.as_ref() {
            b":method" => set_once(&mut headers.pseudo.method, value)?,
            b":scheme" => set_once(&mut headers.pseudo.scheme, value)?,
            b":authority" => set_once(&mut headers.pseudo.authority, value)?,
            b":path" => set_once(&mut headers.pseudo.path, value)?,
            b":protocol" => set_once(&mut headers.pseudo.protocol, value)?,
            b":status" => {
                if headers.pseudo.status.is_some()
                    || value.len() != 3
                    || value.iter().any(|byte| !byte.is_ascii_digit())
                {
                    return Err(compression_error("invalid or duplicate :status"));
                }
                headers.pseudo.status = Some(
                    u16::from(value[0] - b'0') * 100
                        + u16::from(value[1] - b'0') * 10
                        + u16::from(value[2] - b'0'),
                );
            }
            _ => return Err(compression_error("unknown HTTP/2 pseudo-header")),
        }
        return Ok(());
    }

    *regular_seen = true;
    match name.as_ref() {
        b"connection" | b"proxy-connection" | b"keep-alive" | b"upgrade" | b"transfer-encoding" => {
            return Err(compression_error("connection-specific HTTP/2 header is forbidden"));
        }
        b"te" if value.as_ref() != b"trailers" => {
            return Err(compression_error("HTTP/2 TE header must equal trailers"));
        }
        _ => {}
    }
    headers.push(HeaderField { name, value, indexing });
    Ok(())
}

fn set_once(slot: &mut Option<Bytes>, value: Bytes) -> Result<(), H2Error> {
    if slot.replace(value).is_some() {
        return Err(compression_error("duplicate HTTP/2 pseudo-header"));
    }
    Ok(())
}

const STATIC_TABLE: [(&[u8], &[u8]); 61] = [
    (b":authority", b""),
    (b":method", b"GET"),
    (b":method", b"POST"),
    (b":path", b"/"),
    (b":path", b"/index.html"),
    (b":scheme", b"http"),
    (b":scheme", b"https"),
    (b":status", b"200"),
    (b":status", b"204"),
    (b":status", b"206"),
    (b":status", b"304"),
    (b":status", b"400"),
    (b":status", b"404"),
    (b":status", b"500"),
    (b"accept-charset", b""),
    (b"accept-encoding", b"gzip, deflate"),
    (b"accept-language", b""),
    (b"accept-ranges", b""),
    (b"accept", b""),
    (b"access-control-allow-origin", b""),
    (b"age", b""),
    (b"allow", b""),
    (b"authorization", b""),
    (b"cache-control", b""),
    (b"content-disposition", b""),
    (b"content-encoding", b""),
    (b"content-language", b""),
    (b"content-length", b""),
    (b"content-location", b""),
    (b"content-range", b""),
    (b"content-type", b""),
    (b"cookie", b""),
    (b"date", b""),
    (b"etag", b""),
    (b"expect", b""),
    (b"expires", b""),
    (b"from", b""),
    (b"host", b""),
    (b"if-match", b""),
    (b"if-modified-since", b""),
    (b"if-none-match", b""),
    (b"if-range", b""),
    (b"if-unmodified-since", b""),
    (b"last-modified", b""),
    (b"link", b""),
    (b"location", b""),
    (b"max-forwards", b""),
    (b"proxy-authenticate", b""),
    (b"proxy-authorization", b""),
    (b"range", b""),
    (b"referer", b""),
    (b"refresh", b""),
    (b"retry-after", b""),
    (b"server", b""),
    (b"set-cookie", b""),
    (b"strict-transport-security", b""),
    (b"transfer-encoding", b""),
    (b"user-agent", b""),
    (b"vary", b""),
    (b"via", b""),
    (b"www-authenticate", b""),
];

fn encode_integer(builder: &mut IoBufBuilder, mut value: usize, prefix_bits: u8, prefix: u8) {
    let mask = (1_usize << prefix_bits) - 1;
    if value < mask {
        builder.put_u8(prefix | value as u8);
        return;
    }
    builder.put_u8(prefix | mask as u8);
    value -= mask;
    while value >= 128 {
        builder.put_u8((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    builder.put_u8(value as u8);
}

fn encode_string(builder: &mut IoBufBuilder, value: &[u8]) {
    let encoded_len = huffman::encoded_len(value);
    if encoded_len < value.len() {
        encode_integer(builder, encoded_len, 7, 0x80);
        huffman::encode_into(value, builder);
    } else {
        encode_integer(builder, value.len(), 7, 0);
        builder.put_slice(value);
    }
}

fn no_exact_index(_: &[u8]) -> Option<usize> {
    None
}

fn method_index(value: &[u8]) -> Option<usize> {
    match value {
        b"GET" => Some(2),
        b"POST" => Some(3),
        _ => None,
    }
}

fn scheme_index(value: &[u8]) -> Option<usize> {
    match value {
        b"http" => Some(6),
        b"https" => Some(7),
        _ => None,
    }
}

fn path_index(value: &[u8]) -> Option<usize> {
    match value {
        b"/" => Some(4),
        b"/index.html" => Some(5),
        _ => None,
    }
}

fn status_index(value: u16) -> Option<usize> {
    match value {
        200 => Some(8),
        204 => Some(9),
        206 => Some(10),
        304 => Some(11),
        400 => Some(12),
        404 => Some(13),
        500 => Some(14),
        _ => None,
    }
}

fn static_name_index(name: &[u8]) -> Option<usize> {
    match name {
        b"content-length" => Some(28),
        b"content-type" => Some(31),
        b"grpc-encoding" => None,
        b"grpc-status" => None,
        b"te" => None,
        b"user-agent" => Some(58),
        _ => None,
    }
}

fn compression_error(detail: &'static str) -> H2Error {
    H2Error::Connection(ConnectionError::new(ErrorCode::CompressionError, detail))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_block_is_a_small_pool_handle() {
        assert_eq!(
            std::mem::size_of::<HeaderBlock>(),
            std::mem::size_of::<Resource<HeaderBlockStorage>>()
        );
        assert!(std::mem::size_of::<HeaderBlock>() <= 2 * std::mem::size_of::<usize>());
    }

    fn flatten(buffer: &IoBuf) -> Vec<u8> {
        buffer.chunks().flatten().copied().collect()
    }

    fn input(bytes: &[u8]) -> IoBuf {
        let mut builder = IoBufBuilder::new();
        builder.put_slice(bytes);
        builder.finish()
    }

    #[test]
    fn encoder_uses_static_indices_for_common_request_pseudo_headers() {
        let mut headers = HeaderBlock::new();
        headers.pseudo.method = Some(Bytes::from_static(b"POST"));
        headers.pseudo.scheme = Some(Bytes::from_static(b"https"));
        headers.pseudo.path = Some(Bytes::from_static(b"/"));

        let encoded = HpackEncoder::new(HpackConfig::default()).encode(&headers).unwrap();
        assert_eq!(flatten(&encoded), [0x83, 0x87, 0x84]);
    }

    #[test]
    fn encoder_uses_huffman_when_it_shortens_a_literal() {
        let mut headers = HeaderBlock::new();
        headers.push(HeaderField {
            name: Bytes::from_static(b"grpc-status"),
            value: Bytes::from_static(b"0"),
            indexing: HeaderIndexing::NeverIndexed,
        });

        let encoded = HpackEncoder::new(HpackConfig::default()).encode(&headers).unwrap();
        let bytes = flatten(&encoded);
        assert_eq!(bytes[0], 0x10);
        assert_ne!(bytes[1] & 0x80, 0);

        let decoded = HpackDecoder::new(HpackConfig::default()).decode(input(&bytes)).unwrap();
        let field = decoded.fields().next().unwrap();
        assert_eq!(field.name, "grpc-status");
        assert_eq!(field.value, "0");
    }

    #[test]
    fn encoder_rejects_uppercase_header_names() {
        let mut headers = HeaderBlock::new();
        headers.push(HeaderField {
            name: Bytes::from_static(b"Content-Type"),
            value: Bytes::from_static(b"application/grpc"),
            indexing: HeaderIndexing::WithoutIndexing,
        });
        assert!(HpackEncoder::new(HpackConfig::default()).encode(&headers).is_err());
    }

    #[test]
    fn decoder_round_trips_pseudo_and_regular_headers() {
        let mut expected = HeaderBlock::new();
        expected.pseudo.status = Some(200);
        expected.push(HeaderField {
            name: Bytes::from_static(b"content-type"),
            value: Bytes::from_static(b"application/grpc"),
            indexing: HeaderIndexing::WithoutIndexing,
        });
        let encoded = HpackEncoder::new(HpackConfig::default()).encode(&expected).unwrap();
        let actual = HpackDecoder::new(HpackConfig::default()).decode(encoded).unwrap();
        assert_eq!(actual.pseudo.status, Some(200));
        let field = actual.fields().next().unwrap();
        assert_eq!(field.name, "content-type");
        assert_eq!(field.value, "application/grpc");
    }

    #[test]
    fn cached_headers_are_immutable_across_streams() {
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        let mut first = decoder.decode(input(&[0x88])).unwrap();
        let second = decoder.decode(input(&[0x88])).unwrap();
        assert_eq!(first.storage.id(), second.storage.id());
        first.pseudo.status = Some(500);
        assert_eq!(second.pseudo.status, Some(200));
        assert_eq!(decoder.decode(input(&[0x88])).unwrap().pseudo.status, Some(200));
        assert_eq!(first.pseudo.status, Some(500));
    }

    #[test]
    fn repeated_headers_respect_table_changes_and_never_indexed_fields() {
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        for &value in b"ab" {
            decoder.decode(input(&[0x40, 1, b'x', 1, value])).unwrap();
            assert!(decoder.last.is_none());
            for _ in 0..2 {
                let block = decoder.decode(input(&[0xbe])).unwrap();
                assert_eq!(block.fields().next().unwrap().value.as_ref(), &[value]);
            }
        }
        decoder.decode(input(&[0x20])).unwrap();
        assert!(decoder.decode(input(&[0xbe])).is_err());
        decoder.decode(input(&[0x10, 1, b'x', 1, b'a'])).unwrap();
        assert!(decoder.last.is_none());
    }

    #[test]
    fn decoder_resolves_dynamic_indices_across_header_blocks() {
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        let literal =
            input(&[0x40, 6, b'c', b'u', b's', b't', b'o', b'm', 5, b'v', b'a', b'l', b'u', b'e']);
        decoder.decode(literal).unwrap();
        let indexed = decoder.decode(input(&[0xbe])).unwrap();
        let field = indexed.fields().next().unwrap();
        assert_eq!(field.name, "custom");
        assert_eq!(field.value, "value");
    }

    #[test]
    fn deferred_headers_keep_their_table_across_insertions_and_evictions() {
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        decoder.decode(input(&[0x40, 1, b'x', 1, b'a'])).unwrap();
        // Index 62 as an entire field and as the name in a literal.
        let old = input(&[0xbe, 0x0f, 0x2f, 1, b'v']);
        let preflight = decoder.inspect(&old).unwrap().unwrap();
        let old = decoder.try_defer(old, preflight).unwrap();
        assert!(Arc::ptr_eq(old.table.as_ref().unwrap(), &decoder.dynamic_table));

        decoder.decode(input(&[0x40, 1, b'x', 1, b'b'])).unwrap();
        let new = input(&[0xbe]);
        let preflight = decoder.inspect(&new).unwrap().unwrap();
        let new = decoder.try_defer(new, preflight).unwrap();
        assert!(!Arc::ptr_eq(old.table.as_ref().unwrap(), new.table.as_ref().unwrap()));
        decoder.decode(input(&[0x20])).unwrap();
        assert!(decoder.dynamic_table.entries.is_empty());

        let headers = new.decode().unwrap();
        assert_eq!(headers.fields().next().unwrap().value, &b"b"[..]);
        let headers = old.decode().unwrap();
        let fields: Vec<_> = headers.fields().collect();
        assert_eq!(fields[0].value, &b"a"[..]);
        assert_eq!(fields[1].name, &b"x"[..]);
        assert_eq!(fields[1].value, &b"v"[..]);
        assert_eq!(decoder.deferred_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn deferred_static_headers_reuse_predecoded_literals_across_buffer_chunks() {
        let mut encoded = IoBufBuilder::new();
        encode_integer(&mut encoded, 3, 7, 0x80);
        encode_integer(&mut encoded, 6, 7, 0x80);
        encode_integer(&mut encoded, 4, 4, 0);
        encode_string(&mut encoded, b"/test.Service/Method");
        encode_integer(&mut encoded, 0, 4, 0);
        encode_string(&mut encoded, b"grpc-timeout");
        encode_string(&mut encoded, b"100m");
        encode_integer(&mut encoded, 0, 4, 0);
        encode_string(&mut encoded, b"x-metadata");
        encode_string(&mut encoded, b"arbitrary metadata to decode");
        let wire = encoded.finish();
        let mut fragmented = IoBuf::new();
        for byte in wire.chunks().flatten() {
            fragmented.append_movable(&mut input(&[*byte]));
        }
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        let preflight = decoder.inspect(&fragmented).unwrap().unwrap();
        assert_ne!(preflight.decoded_literals, 0);
        let deferred = decoder.try_defer(fragmented, preflight).unwrap();
        assert!(deferred.table.is_none());
        let headers = deferred.decode().unwrap();
        let expected = decoder.decode(wire).unwrap();
        assert_eq!(headers.pseudo.path, expected.pseudo.path);
        for (actual, expected) in headers.fields().zip(expected.fields()) {
            assert_eq!(actual.name, expected.name);
            assert_eq!(actual.value, expected.value);
            assert_eq!(actual.indexing, expected.indexing);
        }
    }

    #[test]
    fn deferred_budget_falls_back_and_is_returned_on_decoding_error() {
        let wire = [0x00, 1, b'x', 0x84, 0xff, 0xff, 0xff, 0xff];
        let mut decoder = HpackDecoder::new(HpackConfig::default());
        decoder.deferred_bytes.store(DEFERRED_HEADER_BYTES, Ordering::Relaxed);
        let block = input(&wire);
        let preflight = decoder.inspect(&block).unwrap().unwrap();
        assert!(decoder.try_defer(block, preflight).is_err());
        assert_eq!(decoder.deferred_bytes.swap(0, Ordering::Relaxed), DEFERRED_HEADER_BYTES);
        let block = input(&wire);
        let preflight = decoder.inspect(&block).unwrap().unwrap();
        let deferred = decoder.try_defer(block, preflight).unwrap();
        assert!(decoder.deferred_bytes.load(Ordering::Relaxed) > 0);
        assert!(deferred.decode().is_err());
        assert_eq!(decoder.deferred_bytes.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn decoder_accepts_rfc_huffman_literal() {
        let block = input(&[
            0x01, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff,
        ]);
        let decoded = HpackDecoder::new(HpackConfig::default()).decode(block).unwrap();
        assert_eq!(decoded.pseudo.authority.as_deref(), Some(b"www.example.com".as_slice()));
    }

    #[test]
    fn decoder_rejects_invalid_huffman_eos() {
        let error = HpackDecoder::new(HpackConfig::default())
            .decode(input(&[0x01, 0x84, 0xff, 0xff, 0xff, 0xff]))
            .unwrap_err();
        assert!(
            matches!(error, H2Error::Connection(error) if error.code == ErrorCode::CompressionError)
        );
    }

    #[test]
    fn encoder_publishes_peer_table_size_change_in_the_next_block() {
        let mut encoder = HpackEncoder::new(HpackConfig::default());
        encoder.set_max_dynamic_table_size(0);
        let encoded = encoder.encode(&HeaderBlock::new()).unwrap();
        assert_eq!(flatten(&encoded), [0x20]);
        HpackDecoder::new(HpackConfig::default()).decode(encoded).unwrap();
    }
}
