use std::borrow::Cow;
use std::cell::UnsafeCell;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard, Weak};

use arc_swap::ArcSwap;

use crate::model::{
    ColumnKind, Error, ExtraValue, FieldMask, Kline, KlineField, KlineKey, MultiKlineSpec, Result,
    Scalar, SeriesModel, SeriesSchema, Symbol, Tick, TickField, TickKey, UpdateId, invalid,
};

pub(crate) struct CellImage<T> {
    pub(crate) value: T,
    pub(crate) present: bool,
    pub(crate) update: UpdateId,
    pub(crate) fields: FieldMask,
    pub(crate) extra: Arc<[(String, ExtraValue)]>,
    pub(crate) extra_changed: Arc<[String]>,
    pub(crate) born: bool,
    pub(crate) died: bool,
}

impl<T> CellImage<T> {
    pub(crate) fn plain(value: T, present: bool, update: UpdateId, fields: FieldMask) -> Self {
        Self {
            value,
            present,
            update,
            fields,
            extra: Arc::new([]),
            extra_changed: Arc::new([]),
            born: false,
            died: false,
        }
    }
}

pub(crate) struct LiveCell<T> {
    current: ArcSwap<CellImage<T>>,
}

impl<T> LiveCell<T> {
    pub(crate) fn placeholder(value: T) -> Arc<Self> {
        let image = CellImage::plain(value, false, UpdateId(0), FieldMask::EMPTY);
        Arc::new(Self {
            current: ArcSwap::from_pointee(image),
        })
    }
    pub(crate) fn load(&self) -> Arc<CellImage<T>> {
        self.current.load_full()
    }
    pub(crate) fn publish(&self, image: Arc<CellImage<T>>) {
        self.current.store(image);
    }
}

pub struct LiveRef<T> {
    pub(crate) cell: Arc<LiveCell<T>>,
}

impl<T> LiveRef<T> {
    pub(crate) fn new(cell: Arc<LiveCell<T>>) -> Self {
        Self { cell }
    }
    pub fn with<R>(&self, read: impl FnOnce(&T) -> R) -> R {
        read(&self.cell.current.load().value)
    }
    pub fn is_present(&self) -> bool {
        self.cell.current.load().present
    }
    pub fn extra_fields(&self) -> Vec<(String, ExtraValue)> {
        self.cell.current.load().extra.to_vec()
    }
}

impl<T: Clone> LiveRef<T> {
    pub fn snapshot(&self) -> T {
        self.cell.current.load().value.clone()
    }
}

impl<T> Clone for LiveRef<T> {
    fn clone(&self) -> Self {
        Self {
            cell: self.cell.clone(),
        }
    }
}
impl<T> PartialEq for LiveRef<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.cell, &other.cell)
    }
}
impl<T> Eq for LiveRef<T> {}
impl<T> Hash for LiveRef<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.cell).hash(state);
    }
}
impl<T> fmt::Debug for LiveRef<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "LiveRef({:p})", Arc::as_ptr(&self.cell))
    }
}

pub struct VersionRef<T> {
    live: LiveRef<T>,
    image: Arc<CellImage<T>>,
}

impl<T> VersionRef<T> {
    pub(crate) fn new(live: LiveRef<T>, image: Arc<CellImage<T>>) -> Self {
        Self { live, image }
    }
    pub fn value(&self) -> &T {
        &self.image.value
    }
    pub fn live(&self) -> &LiveRef<T> {
        &self.live
    }
    pub fn is_present(&self) -> bool {
        self.image.present
    }
    pub fn update(&self) -> UpdateId {
        self.image.update
    }
    pub(crate) fn fields(&self) -> FieldMask {
        self.image.fields
    }
    pub fn extra_fields(&self) -> Vec<(String, ExtraValue)> {
        self.image.extra.to_vec()
    }
    pub(crate) fn image(&self) -> &CellImage<T> {
        &self.image
    }
}

impl<T> Clone for VersionRef<T> {
    fn clone(&self) -> Self {
        Self {
            live: self.live.clone(),
            image: self.image.clone(),
        }
    }
}
impl<T: fmt::Debug> fmt::Debug for VersionRef<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VersionRef")
            .field("update", &self.image.update)
            .field("present", &self.image.present)
            .field("value", &self.image.value)
            .finish()
    }
}

const PRESENT: u64 = 1 << 63;

pub(crate) struct ColumnAlloc {
    id: u64,
    retired: AtomicBool,
    cells: Box<[UnsafeCell<u64>]>,
}

unsafe impl Sync for ColumnAlloc {}

impl ColumnAlloc {
    fn new(id: u64, len: usize, fill: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            retired: AtomicBool::new(false),
            cells: (0..len).map(|_| UnsafeCell::new(fill)).collect(),
        })
    }
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
    pub(crate) fn len(&self) -> usize {
        self.cells.len()
    }
    pub(crate) fn byte_len(&self) -> usize {
        self.cells.len() * 8
    }
    pub(crate) fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
    pub(crate) fn base(&self) -> NonNull<u8> {
        NonNull::from(&*self.cells).cast()
    }
    unsafe fn read(&self, index: usize) -> u64 {
        unsafe { *self.cells[index].get() }
    }
    unsafe fn slice<V: Slot>(&self, range: Range<usize>) -> &[V] {
        let cells = &self.cells[range];
        unsafe { std::slice::from_raw_parts(cells.as_ptr().cast::<V>(), cells.len()) }
    }
    unsafe fn write(&self, index: usize, value: u64) {
        unsafe { *self.cells[index].get() = value }
    }
}

pub(crate) struct Chunk {
    pub(crate) first: i64,
    pub(crate) columns: Vec<Arc<ColumnAlloc>>,
    rows: Vec<u64>,
}

impl Chunk {
    fn new(first: i64, capacity: usize, kinds: &[ColumnKind], next_alloc: &mut u64) -> Self {
        let columns = kinds
            .iter()
            .map(|kind| {
                *next_alloc += 1;
                ColumnAlloc::new(*next_alloc, capacity, default_bits(*kind))
            })
            .collect();
        Self {
            first,
            columns,
            rows: vec![0; capacity],
        }
    }
    pub(crate) fn end(&self) -> i64 {
        self.first + self.rows.len() as i64
    }
    fn local(&self, id: i64) -> usize {
        debug_assert!(self.first <= id && id < self.end());
        (id - self.first) as usize
    }
    pub(crate) fn byte_len(&self) -> usize {
        self.columns.iter().map(|c| c.byte_len()).sum()
    }
    fn get(&self, column: usize, local: usize) -> u64 {
        unsafe { self.columns[column].read(local) }
    }
    fn slice<V: Slot>(&self, column: usize, ids: Range<i64>) -> &[V] {
        let range = self.local(ids.start)..self.local(ids.end - 1) + 1;
        unsafe { self.columns[column].slice(range) }
    }
    fn set(&mut self, column: usize, local: usize, value: u64) {
        debug_assert!(!self.columns[column].is_retired());
        unsafe { self.columns[column].write(local, value) }
    }
    fn mark_retired(&self) {
        for column in &self.columns {
            column.retired.store(true, Ordering::Release);
        }
    }
}

pub(crate) trait Slot: Copy {
    fn from_bits(bits: u64) -> Self;
    fn matches(kind: ColumnKind) -> bool;
}
impl Slot for f64 {
    fn from_bits(bits: u64) -> Self {
        f64::from_bits(bits)
    }
    fn matches(kind: ColumnKind) -> bool {
        matches!(kind, ColumnKind::F64(_))
    }
}
impl Slot for i64 {
    fn from_bits(bits: u64) -> Self {
        bits as i64
    }
    fn matches(kind: ColumnKind) -> bool {
        matches!(kind, ColumnKind::I64(_))
    }
}

pub(crate) fn default_bits(kind: ColumnKind) -> u64 {
    match kind {
        ColumnKind::F64(v) => v.to_bits(),
        ColumnKind::I64(v) => v as u64,
    }
}

pub(crate) fn scalar(kind: ColumnKind, bits: u64) -> Scalar {
    match kind {
        ColumnKind::F64(_) => Scalar::F64(f64::from_bits(bits)),
        ColumnKind::I64(_) => Scalar::I64(bits as i64),
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RowImage {
    pub(crate) present: bool,
    pub(crate) valid: u64,
    pub(crate) values: Vec<u64>,
}

pub(crate) struct Partition {
    pub(crate) kinds: &'static [ColumnKind],
    pub(crate) last_id: Option<i64>,
    pub(crate) chunks: BTreeMap<i64, Chunk>,
    pub(crate) windows: Vec<usize>,
    pub(crate) retired: Vec<Weak<ColumnAlloc>>,
    pub(crate) binding: HashMap<Symbol, BTreeMap<i64, i64>>,
    pub(crate) multi_span: Option<usize>,
}

impl Partition {
    pub(crate) fn chunk_of(&self, id: i64) -> Option<&Chunk> {
        self.chunks
            .range(..=id)
            .next_back()
            .map(|(_, c)| c)
            .filter(|c| id < c.end())
    }

    pub(crate) fn row(&self, id: i64) -> Option<RowImage> {
        let chunk = self.chunk_of(id)?;
        let local = chunk.local(id);
        let state = chunk.rows[local];
        (state & PRESENT != 0).then(|| RowImage {
            present: true,
            valid: state & !PRESENT,
            values: (0..chunk.columns.len())
                .map(|c| chunk.get(c, local))
                .collect(),
        })
    }

    pub(crate) fn cell(&self, id: i64, code: usize) -> u64 {
        match self.chunk_of(id) {
            Some(chunk) => chunk.get(code, chunk.local(id)),
            None => default_bits(self.kinds[code]),
        }
    }

    pub(crate) fn state(&self, id: i64) -> (bool, u64) {
        self.chunk_of(id).map_or((false, 0), |c| {
            let s = c.rows[c.local(id)];
            (s & PRESENT != 0, s & !PRESENT)
        })
    }

    fn write_row(&mut self, id: i64, row: &RowImage, block_rows: usize, next_alloc: &mut u64) {
        if self.chunk_of(id).is_none() {
            if !row.present {
                return;
            }
            let first = id.div_euclid(block_rows as i64) * block_rows as i64;
            self.chunks
                .insert(first, Chunk::new(first, block_rows, self.kinds, next_alloc));
        }
        let kinds = self.kinds;
        let chunk = self
            .chunks
            .range_mut(..=id)
            .next_back()
            .map(|(_, c)| c)
            .expect("刚确认覆盖");
        let local = chunk.local(id);
        chunk.rows[local] = if row.present { PRESENT | row.valid } else { 0 };
        for (code, kind) in kinds.iter().enumerate() {
            let valid = row.present && row.valid & (1 << code) != 0;
            chunk.set(
                code,
                local,
                if valid {
                    row.values[code]
                } else {
                    default_bits(*kind)
                },
            );
        }
    }

    pub(crate) fn window_first(&self, width: usize) -> i64 {
        self.last_id
            .map_or(-(width as i64), |l| l - width as i64 + 1)
    }

    pub(crate) fn retention_lower(
        &self,
        last_id: Option<i64>,
        widths: impl Iterator<Item = usize>,
        margin: usize,
    ) -> i64 {
        let widest = widths.max().unwrap_or(0) as i64;
        let lower = last_id.map_or(-widest, |l| l - widest + 1) - margin as i64;
        match (self.multi_span, last_id) {
            (Some(span), Some(l)) => lower.min(l - span as i64 + 1),
            _ => lower,
        }
    }

    fn retire(&mut self, chunk: Chunk) {
        chunk.mark_retired();
        for column in chunk.columns {
            if Arc::strong_count(&column) > 1 {
                self.retired.push(Arc::downgrade(&column));
            }
        }
    }

    pub(crate) fn retired_bytes(&self) -> usize {
        self.retired
            .iter()
            .filter_map(Weak::upgrade)
            .map(|c| c.byte_len())
            .sum()
    }

    pub(crate) fn chunk_covering(&self, first: i64, last: i64) -> Option<&Chunk> {
        self.chunk_of(first).filter(|c| last < c.end())
    }

    pub(crate) fn plan_consolidation(
        &self,
        first: i64,
        last: i64,
        headroom: usize,
        block_rows: usize,
        retention_lower: i64,
    ) -> Option<Consolidation> {
        if self.chunk_covering(first, last).is_some() {
            return None;
        }
        let block = block_rows as i64;
        let floor = |v: i64| v.div_euclid(block) * block;
        let mut start = floor(first);
        let mut end = floor(last + headroom as i64) + block;
        let lower = floor(retention_lower);
        loop {
            let overlapping = self
                .chunks
                .values()
                .filter(|c| c.first < end && start < c.end());
            let (s, e) = overlapping.fold((start, end), |(s, e), c| {
                (s.min(c.first.max(lower)), e.max(c.end()))
            });
            if (s, e) == (start, end) {
                break;
            }
            (start, end) = (s, e);
        }
        let absorbed: Vec<i64> = self
            .chunks
            .values()
            .filter(|c| c.first < end && start < c.end())
            .map(|c| c.first)
            .collect();
        let retiring = absorbed
            .iter()
            .flat_map(|f| &self.chunks[f].columns)
            .filter(|c| Arc::strong_count(c) > 1)
            .map(|c| c.byte_len())
            .sum();
        let new_bytes = (end - start) as usize * self.kinds.len() * 8;
        Some(Consolidation {
            start,
            end,
            absorbed,
            retiring,
            new_bytes,
        })
    }

    pub(crate) fn consolidate(&mut self, plan: &Consolidation, next_alloc: &mut u64) -> u64 {
        let capacity = (plan.end - plan.start) as usize;
        let mut chunk = Chunk::new(plan.start, capacity, self.kinds, next_alloc);
        let mut copied = 0;
        for first in &plan.absorbed {
            let old = &self.chunks[first];
            for id in old.first.max(plan.start)..old.end() {
                let (from, to) = (old.local(id), chunk.local(id));
                chunk.rows[to] = old.rows[from];
                for column in 0..old.columns.len() {
                    chunk.set(column, to, old.get(column, from));
                }
                copied += 1;
            }
        }
        for first in &plan.absorbed {
            let old = self.chunks.remove(first).expect("规划时存在");
            self.retire(old);
        }
        self.retired.retain(|w| w.strong_count() > 0);
        self.chunks.insert(plan.start, chunk);
        copied
    }
}

pub(crate) struct Consolidation {
    start: i64,
    end: i64,
    absorbed: Vec<i64>,
    pub(crate) retiring: usize,
    pub(crate) new_bytes: usize,
}

pub(crate) struct Window {
    pub(crate) width: usize,
    pub(crate) ready: bool,
}

pub(crate) struct SeriesStore {
    pub(crate) update: UpdateId,
    pub(crate) closed: bool,
    pub(crate) partitions: Vec<Partition>,
    pub(crate) windows: Vec<Window>,
    pub(crate) multis: Vec<MultiRows>,
    pub(crate) next_alloc: u64,
    pub(crate) block_rows: usize,
    pub(crate) retention_margin: usize,
}

impl SeriesStore {
    pub(crate) fn new(block_rows: usize, retention_margin: usize) -> Self {
        Self {
            update: UpdateId(0),
            closed: false,
            partitions: Vec::new(),
            windows: Vec::new(),
            multis: Vec::new(),
            next_alloc: 0,
            block_rows,
            retention_margin,
        }
    }

    pub(crate) fn add_partition(&mut self, kinds: &'static [ColumnKind]) -> usize {
        self.partitions.push(Partition {
            kinds,
            last_id: None,
            chunks: BTreeMap::new(),
            windows: Vec::new(),
            retired: Vec::new(),
            binding: HashMap::new(),
            multi_span: None,
        });
        self.partitions.len() - 1
    }

    pub(crate) fn add_window(&mut self, partition: usize, width: usize) -> usize {
        self.windows.push(Window {
            width,
            ready: false,
        });
        let id = self.windows.len() - 1;
        self.partitions[partition].windows.push(id);
        id
    }

    pub(crate) fn widths(&self, partition: usize) -> impl Iterator<Item = usize> + '_ {
        self.partitions[partition]
            .windows
            .iter()
            .map(|w| self.windows[*w].width)
    }

    pub(crate) fn install_partition(
        &mut self,
        partition: usize,
        reset: bool,
        rows: &BTreeMap<i64, RowImage>,
        last_id: Option<Option<i64>>,
    ) {
        let block_rows = self.block_rows;
        let mut next_alloc = self.next_alloc;
        let margin = self.retention_margin;
        let widths: Vec<usize> = self.widths(partition).collect();
        let p = &mut self.partitions[partition];
        if reset {
            for chunk in std::mem::take(&mut p.chunks).into_values() {
                p.retire(chunk);
            }
        }
        for (id, row) in rows {
            p.write_row(*id, row, block_rows, &mut next_alloc);
        }
        if let Some(last) = last_id {
            p.last_id = last;
        }
        let lower = p.retention_lower(p.last_id, widths.into_iter(), margin);
        let expired: Vec<i64> = p
            .chunks
            .values()
            .filter(|c| c.end() <= lower)
            .map(|c| c.first)
            .collect();
        for first in expired {
            let chunk = p.chunks.remove(&first).expect("刚列出");
            p.retire(chunk);
        }
        for map in p.binding.values_mut() {
            map.retain(|id, _| *id >= lower);
        }
        p.retired.retain(|w| w.strong_count() > 0);
        self.next_alloc = next_alloc;
    }

    pub(crate) fn close(&mut self) {
        self.closed = true;
        for chunk in self.partitions.iter().flat_map(|p| p.chunks.values()) {
            chunk.mark_retired();
        }
    }

    pub(crate) fn allocated_bytes(&self) -> (usize, usize) {
        let current = self
            .partitions
            .iter()
            .flat_map(|p| p.chunks.values())
            .map(Chunk::byte_len)
            .sum();
        let retired = self.partitions.iter().map(Partition::retired_bytes).sum();
        (current, retired)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) enum SeriesKey {
    Kline(KlineKey),
    Tick(TickKey),
}

impl SeriesKey {
    pub(crate) fn symbol(&self) -> &Symbol {
        match self {
            SeriesKey::Kline(k) => &k.symbol,
            SeriesKey::Tick(k) => &k.symbol,
        }
    }
}

pub(crate) struct WindowHandle {
    pub(crate) shared: Arc<RwLock<SeriesStore>>,
    pub(crate) window: usize,
    pub(crate) partition: usize,
    pub(crate) width: usize,
    pub(crate) key: SeriesKey,
}

pub struct SeriesRef<T: SeriesModel> {
    pub(crate) inner: Arc<WindowHandle>,
    _model: PhantomData<fn() -> T>,
}

impl<T: SeriesModel> Clone for SeriesRef<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            _model: PhantomData,
        }
    }
}
impl<T: SeriesModel> PartialEq for SeriesRef<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}
impl<T: SeriesModel> Eq for SeriesRef<T> {}
impl<T: SeriesModel> Hash for SeriesRef<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.inner).hash(state);
    }
}
impl<T: SeriesModel> fmt::Debug for SeriesRef<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SeriesRef({:?}, width {})",
            self.inner.key, self.inner.width
        )
    }
}

impl<T: SeriesModel> SeriesRef<T> {
    pub(crate) fn new(inner: Arc<WindowHandle>) -> Self {
        Self {
            inner,
            _model: PhantomData,
        }
    }

    pub fn width(&self) -> usize {
        self.inner.width
    }

    fn read(&self) -> Result<RwLockReadGuard<'_, SeriesStore>> {
        let guard = self.inner.shared.read().expect("序列存储的锁未被毒化");
        if guard.closed {
            return Err(Error::Closed);
        }
        Ok(guard)
    }

    pub(crate) fn ready(&self) -> Result<bool> {
        Ok(self.read()?.windows[self.inner.window].ready)
    }

    pub(crate) fn window(&self) -> usize {
        self.inner.window
    }
}

impl<T: SeriesSchema> SeriesRef<T> {
    pub fn with_columns<R>(&self, read: impl for<'a> FnOnce(SeriesRead<'a, T>) -> R) -> Result<R> {
        let guard = self.read()?;
        Ok(read(SeriesRead::new(&guard, &self.inner)))
    }

    pub fn snapshot(&self, rows: Range<usize>, fields: &[T::Field]) -> Result<SeriesSnapshot<T>> {
        self.with_columns(|read| read.snapshot(rows, fields))?
    }
}

impl SeriesRef<Kline> {
    pub fn key(&self) -> &KlineKey {
        match &self.inner.key {
            SeriesKey::Kline(k) => k,
            SeriesKey::Tick(_) => unreachable!("Kline 窗口的键"),
        }
    }
}
impl SeriesRef<Tick> {
    pub fn key(&self) -> &TickKey {
        match &self.inner.key {
            SeriesKey::Tick(k) => k,
            SeriesKey::Kline(_) => unreachable!("Tick 窗口的键"),
        }
    }
}

pub struct SeriesRead<'a, T: SeriesModel> {
    pub(crate) store: &'a SeriesStore,
    pub(crate) handle: &'a WindowHandle,
    pub(crate) first: i64,
    _model: PhantomData<fn() -> T>,
}

impl<'a, T: SeriesSchema> SeriesRead<'a, T> {
    pub(crate) fn new(store: &'a SeriesStore, handle: &'a WindowHandle) -> Self {
        let first = store.partitions[handle.partition].window_first(handle.width);
        Self {
            store,
            handle,
            first,
            _model: PhantomData,
        }
    }

    pub(crate) fn partition(&self) -> &'a Partition {
        &self.store.partitions[self.handle.partition]
    }

    pub fn update(&self) -> UpdateId {
        self.store.update
    }
    pub fn is_for(&self, series: &SeriesRef<T>) -> bool {
        std::ptr::eq(self.handle, &*series.inner)
    }
    pub fn len(&self) -> usize {
        self.handle.width
    }
    pub fn is_empty(&self) -> bool {
        self.handle.width == 0
    }
    pub fn last_id(&self) -> Option<i64> {
        self.partition().last_id
    }
    pub fn first_logical_id(&self) -> i64 {
        self.first
    }
    pub fn row_id(&self, index: usize) -> Option<i64> {
        self.is_present(index).then(|| self.first + index as i64)
    }
    pub fn is_present(&self, index: usize) -> bool {
        index < self.len() && self.partition().state(self.first + index as i64).0
    }
    pub fn field_valid(&self, index: usize, field: T::Field) -> bool {
        let (present, valid) = self.partition().state(self.first + index as i64);
        index < self.len() && present && valid & (1 << T::field_code(field)) != 0
    }
    pub fn row(&self, index: usize) -> Option<T> {
        let id = self.row_id(index)?;
        let p = self.partition();
        Some(T::build(id, |code| {
            scalar(T::KINDS[code], p.cell(id, code))
        }))
    }

    fn column<V: Slot>(&self, code: usize) -> Result<Cow<'_, [V]>> {
        debug_assert!(V::matches(T::KINDS[code]));
        let p = self.partition();
        let ids = self.first..self.first + self.len() as i64;
        Ok(match p.chunk_covering(ids.start, ids.end - 1) {
            Some(chunk) => Cow::Borrowed(chunk.slice(code, ids)),
            None => Cow::Owned(ids.map(|id| V::from_bits(p.cell(id, code))).collect()),
        })
    }

    fn snapshot(&self, rows: Range<usize>, fields: &[T::Field]) -> Result<SeriesSnapshot<T>> {
        if rows.start > rows.end || rows.end > self.len() {
            return invalid(format!("行范围 {rows:?} 超出窗口宽度 {}", self.len()));
        }
        let p = self.partition();
        let ids = rows.clone().map(|i| self.first + i as i64);
        let states: Vec<(bool, u64)> = ids.clone().map(|id| p.state(id)).collect();
        let values = fields
            .iter()
            .map(|f| {
                ids.clone()
                    .map(|id| p.cell(id, T::field_code(*f) as usize))
                    .collect()
            })
            .collect();
        Ok(SeriesSnapshot {
            update: self.store.update,
            first: self.first + rows.start as i64,
            states,
            fields: fields.to_vec(),
            values,
        })
    }
}

macro_rules! column_reads {
    ($model:ident : $field:ident { $( $method:ident : $variant:ident => $ty:ty, )* }) => {
        impl SeriesRead<'_, $model> {
            $(
                pub fn $method(&self) -> Result<Cow<'_, [$ty]>> {
                    self.column::<$ty>($field::$variant as usize)
                }
            )*
        }
    };
}

column_reads!(Kline: KlineField {
    datetime: Datetime => i64,
    open: Open => f64,
    high: High => f64,
    low: Low => f64,
    close: Close => f64,
    volume: Volume => i64,
    open_oi: OpenOi => f64,
    close_oi: CloseOi => f64,
});

column_reads!(Tick: TickField {
    datetime: Datetime => i64,
    last_price: LastPrice => f64,
    average: Average => f64,
    highest: Highest => f64,
    lowest: Lowest => f64,
    ask_price1: AskPrice1 => f64,
    ask_volume1: AskVolume1 => i64,
    bid_price1: BidPrice1 => f64,
    bid_volume1: BidVolume1 => i64,
    ask_price2: AskPrice2 => f64,
    ask_volume2: AskVolume2 => i64,
    bid_price2: BidPrice2 => f64,
    bid_volume2: BidVolume2 => i64,
    ask_price3: AskPrice3 => f64,
    ask_volume3: AskVolume3 => i64,
    bid_price3: BidPrice3 => f64,
    bid_volume3: BidVolume3 => i64,
    ask_price4: AskPrice4 => f64,
    ask_volume4: AskVolume4 => i64,
    bid_price4: BidPrice4 => f64,
    bid_volume4: BidVolume4 => i64,
    ask_price5: AskPrice5 => f64,
    ask_volume5: AskVolume5 => i64,
    bid_price5: BidPrice5 => f64,
    bid_volume5: BidVolume5 => i64,
    volume: Volume => i64,
    amount: Amount => f64,
    open_interest: OpenInterest => f64,
});

pub struct SeriesSnapshot<T: SeriesModel> {
    pub(crate) update: UpdateId,
    pub(crate) first: i64,
    pub(crate) states: Vec<(bool, u64)>,
    pub(crate) fields: Vec<T::Field>,
    pub(crate) values: Vec<Vec<u64>>,
}

impl<T: SeriesModel> Clone for SeriesSnapshot<T> {
    fn clone(&self) -> Self {
        Self {
            update: self.update,
            first: self.first,
            states: self.states.clone(),
            fields: self.fields.clone(),
            values: self.values.clone(),
        }
    }
}

impl<T: SeriesSchema> SeriesSnapshot<T> {
    pub(crate) fn bytes(&self) -> usize {
        self.states.len() * size_of::<(bool, u64)>()
            + self
                .values
                .iter()
                .map(|v| v.len() * size_of::<u64>())
                .sum::<usize>()
    }
    pub fn update(&self) -> UpdateId {
        self.update
    }
    pub fn len(&self) -> usize {
        self.states.len()
    }
    pub fn is_empty(&self) -> bool {
        self.states.is_empty()
    }
    pub fn fields(&self) -> &[T::Field] {
        &self.fields
    }
    pub fn row_id(&self, index: usize) -> Option<i64> {
        self.is_present(index).then(|| self.first + index as i64)
    }
    pub fn is_present(&self, index: usize) -> bool {
        self.states.get(index).is_some_and(|s| s.0)
    }
    pub fn field_valid(&self, index: usize, field: T::Field) -> Result<bool> {
        self.column_of(field)?;
        Ok(self
            .states
            .get(index)
            .is_some_and(|(p, v)| *p && v & (1 << T::field_code(field)) != 0))
    }
    pub(crate) fn column_of(&self, field: T::Field) -> Result<usize> {
        match self.fields.iter().position(|f| *f == field) {
            Some(i) => Ok(i),
            None => invalid(format!("快照中没有字段 {field:?}")),
        }
    }
}

pub(crate) struct MultiRows {
    pub(crate) partitions: Vec<usize>,
    pub(crate) width: usize,
    pub(crate) ready: bool,
    pub(crate) rows: VecDeque<Box<[i64]>>,
    pub(crate) total_appended: u64,
}

pub(crate) struct MultiHandle {
    pub(crate) shared: Arc<RwLock<SeriesStore>>,
    pub(crate) index: usize,
    pub(crate) spec: MultiKlineSpec,
    pub(crate) members: Vec<SeriesRef<Kline>>,
}

#[derive(Clone)]
pub struct MultiKlines {
    pub(crate) inner: Arc<MultiHandle>,
}

impl PartialEq for MultiKlines {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}
impl Eq for MultiKlines {}
impl fmt::Debug for MultiKlines {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MultiKlines")
            .field(&self.inner.spec)
            .finish()
    }
}

impl MultiKlines {
    pub fn spec(&self) -> &MultiKlineSpec {
        &self.inner.spec
    }
    pub fn member(&self, index: usize) -> Option<&SeriesRef<Kline>> {
        self.inner.members.get(index)
    }
    pub fn with_rows<R>(&self, read: impl for<'a> FnOnce(MultiKlineRows<'a>) -> R) -> Result<R> {
        let guard = self.inner.shared.read().expect("序列存储的锁未被毒化");
        if guard.closed {
            return Err(Error::Closed);
        }
        let view = &guard.multis[self.inner.index];
        Ok(read(MultiKlineRows {
            store: &guard,
            view,
        }))
    }
    pub(crate) fn index(&self) -> usize {
        self.inner.index
    }
}

pub struct MultiKlineRows<'a> {
    pub(crate) store: &'a SeriesStore,
    pub(crate) view: &'a MultiRows,
}

impl MultiKlineRows<'_> {
    pub fn update(&self) -> UpdateId {
        self.store.update
    }
    pub fn len(&self) -> usize {
        self.view.width
    }
    pub fn is_empty(&self) -> bool {
        self.view.width == 0
    }
    pub fn selected(&self) -> usize {
        self.view.rows.len()
    }
    pub fn total_appended(&self) -> u64 {
        self.view.total_appended
    }
    pub fn is_present(&self, index: usize) -> bool {
        self.row_ids(index).is_some()
    }
    pub fn row_ids(&self, index: usize) -> Option<&[i64]> {
        let offset = self.view.width - self.view.rows.len();
        index
            .checked_sub(offset)
            .and_then(|i| self.view.rows.get(i))
            .map(|r| &r[..])
    }
    pub fn kline(&self, index: usize, member: usize) -> Option<Kline> {
        let id = *self.row_ids(index)?.get(member)?;
        let p = &self.store.partitions[self.view.partitions[member]];
        Some(Kline::build(id, |code| {
            scalar(Kline::KINDS[code], p.cell(id, code))
        }))
    }
    pub(crate) fn member_partition(&self, member: usize) -> Result<&Partition> {
        match self.view.partitions.get(member) {
            Some(p) => Ok(&self.store.partitions[*p]),
            None => invalid(format!("视图没有第 {member} 个合约")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct MultiChange {
    pub appended: usize,
    pub rows: Range<usize>,
    pub reset: bool,
    pub binding_changed: bool,
    pub(crate) members: Vec<Vec<RowChange>>,
    pub(crate) appended_master: Option<Range<i64>>,
}

impl MultiChange {
    pub fn row_changed(&self, member: usize, id: i64) -> bool {
        self.find(member, id).is_some()
    }
    pub fn field_changed(&self, member: usize, id: i64, field: KlineField) -> bool {
        self.find(member, id)
            .is_some_and(|r| r.fields & (1 << Kline::field_code(field)) != 0)
    }
    pub fn appended_master_ids(&self) -> Option<Range<i64>> {
        self.appended_master.clone()
    }
    fn find(&self, member: usize, id: i64) -> Option<&RowChange> {
        let rows = self.members.get(member)?;
        rows.binary_search_by_key(&id, |r| r.id)
            .ok()
            .map(|i| &rows[i])
    }
}

#[derive(Clone, Debug)]
pub struct SeriesChange {
    pub shifted: bool,
    pub rows: Range<usize>,
    pub(crate) row_fields: Vec<RowChange>,
    pub(crate) reset: bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct RowChange {
    pub(crate) id: i64,
    pub(crate) fields: u64,
}

impl SeriesChange {
    pub(crate) fn heap_bytes(&self) -> usize {
        size_of_val(&self.row_fields[..])
    }
    pub fn row_changed(&self, id: i64) -> bool {
        self.reset || self.row_fields.binary_search_by_key(&id, |r| r.id).is_ok()
    }
    pub fn field_changed<T: SeriesModel>(&self, id: i64, field: T::Field) -> bool {
        self.row_fields
            .binary_search_by_key(&id, |r| r.id)
            .is_ok_and(|i| self.row_fields[i].fields & (1 << T::field_code(field)) != 0)
    }
    pub fn changed_row_ids(&self) -> impl Iterator<Item = i64> + '_ {
        self.row_fields.iter().map(|r| r.id)
    }
}
