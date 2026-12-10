use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::ops::Range;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::core::TqCore;
use crate::model::{ColumnKind, Error, Kline, KlineField, Result, SeriesSchema, UpdateId, invalid};
use crate::store::{
    ColumnAlloc, MultiKlineRows, Partition, SeriesRead, SeriesRef, SeriesSnapshot, SeriesStore,
    default_bits,
};

pub enum ColumnOutput<'a> {
    I32(&'a mut [i32]),
    I64(&'a mut [i64]),
    F64(&'a mut [f64]),
}

impl ColumnOutput<'_> {
    fn len(&self) -> usize {
        match self {
            ColumnOutput::I32(v) => v.len(),
            ColumnOutput::I64(v) => v.len(),
            ColumnOutput::F64(v) => v.len(),
        }
    }
}

pub struct ColumnTarget<'a> {
    pub values: ColumnOutput<'a>,
    pub present: &'a mut [bool],
    pub valid: &'a mut [bool],
}

pub struct ColumnRequest<'a, F> {
    pub field: F,
    pub target: ColumnTarget<'a>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ColumnExportSchema {
    python: bool,
}

impl ColumnExportSchema {
    pub fn exact() -> Self {
        Self { python: false }
    }
    pub fn python_compat() -> Self {
        Self { python: true }
    }

    pub(crate) fn is_direct(&self, kind: ColumnKind) -> bool {
        match (self.python, kind) {
            (true, ColumnKind::F64(_)) => true,
            (true, ColumnKind::I64(_)) => false,
            (false, ColumnKind::I64(_)) => true,
            (false, ColumnKind::F64(default)) => default.is_nan(),
        }
    }
}

const MAX_EXACT: i64 = 1 << 53;

pub(crate) trait Source {
    fn row_id(&self, index: usize) -> i64;
    fn len(&self) -> usize;
    fn state(&self, index: usize) -> (bool, u64);
    fn cell(&self, index: usize, code: usize) -> Result<u64>;
    fn has_field(&self, code: usize) -> bool;
    fn missing_nan(&self) -> bool {
        false
    }
}

pub(crate) struct PartitionSource<'a> {
    pub(crate) partition: &'a Partition,
    pub(crate) first: i64,
    pub(crate) len: usize,
}

impl Source for PartitionSource<'_> {
    fn row_id(&self, index: usize) -> i64 {
        self.first + index as i64
    }
    fn len(&self) -> usize {
        self.len
    }
    fn state(&self, index: usize) -> (bool, u64) {
        self.partition.state(self.first + index as i64)
    }
    fn cell(&self, index: usize, code: usize) -> Result<u64> {
        Ok(self.partition.cell(self.first + index as i64, code))
    }
    fn has_field(&self, _code: usize) -> bool {
        true
    }
}

impl<T: SeriesSchema> Source for SeriesSnapshot<T> {
    fn row_id(&self, index: usize) -> i64 {
        self.first + index as i64
    }
    fn len(&self) -> usize {
        self.states.len()
    }
    fn state(&self, index: usize) -> (bool, u64) {
        self.states[index]
    }
    fn cell(&self, index: usize, code: usize) -> Result<u64> {
        let column = self.column_of(T::FIELDS[code])?;
        Ok(self.values[column][index])
    }
    fn has_field(&self, code: usize) -> bool {
        self.fields.contains(&T::FIELDS[code])
    }
}

fn check_rows(rows: &Range<usize>, len: usize) -> Result<()> {
    if rows.start > rows.end || rows.end > len {
        return invalid(format!("行范围 {rows:?} 超出窗口宽度 {len}"));
    }
    Ok(())
}

pub(crate) fn copy_row_ids(
    src: &impl Source,
    rows: Range<usize>,
    ids: &mut [i64],
    present: &mut [bool],
) -> Result<()> {
    check_rows(&rows, src.len())?;
    if ids.len() != rows.len() || present.len() != rows.len() {
        return invalid("目标长度与行数不符");
    }
    for (slot, index) in rows.enumerate() {
        ids[slot] = src.row_id(index);
        present[slot] = src.state(index).0;
    }
    Ok(())
}

pub(crate) fn copy_columns<T: SeriesSchema>(
    src: &impl Source,
    rows: Range<usize>,
    schema: &ColumnExportSchema,
    columns: &mut [ColumnRequest<'_, T::Field>],
) -> Result<()> {
    check_rows(&rows, src.len())?;
    for request in columns.iter() {
        check_request::<T>(src, &rows, schema, request)?;
    }
    for request in columns.iter_mut() {
        write_request::<T>(src, &rows, schema, request)?;
    }
    Ok(())
}

fn check_request<T: SeriesSchema>(
    src: &impl Source,
    rows: &Range<usize>,
    schema: &ColumnExportSchema,
    request: &ColumnRequest<'_, T::Field>,
) -> Result<()> {
    let target = &request.target;
    let n = rows.len();
    if target.values.len() != n || target.present.len() != n || target.valid.len() != n {
        return invalid(format!(
            "字段 {:?} 的目标长度与行数 {n} 不符",
            request.field
        ));
    }
    let code = T::field_code(request.field) as usize;
    let kind = T::KINDS[code];
    let name = T::field_name(request.field);
    if !src.has_field(code) {
        return invalid(format!("快照中没有字段 {name}"));
    }
    match (&target.values, kind, schema.python) {
        (ColumnOutput::F64(_), _, true) | (ColumnOutput::F64(_), ColumnKind::F64(_), false) => {}
        (ColumnOutput::I64(_) | ColumnOutput::I32(_), ColumnKind::I64(_), false) => {}
        _ => return invalid(format!("字段 {name} 不能写入这种目标类型")),
    }
    let ColumnKind::I64(_) = kind else {
        return Ok(());
    };
    let check: fn(i64) -> bool = match (&target.values, schema.python) {
        (ColumnOutput::I32(_), _) => |v| i32::try_from(v).is_ok(),
        (ColumnOutput::F64(_), true) if name == "datetime" => return Ok(()),
        (ColumnOutput::F64(_), true) => |v| v.abs() <= MAX_EXACT,
        _ => return Ok(()),
    };
    for index in rows.clone() {
        let (present, valid) = src.state(index);
        if present && valid & (1 << code) != 0 {
            let v = src.cell(index, code)? as i64;
            if !check(v) {
                return Err(Error::InvalidRequest(format!(
                    "字段 {name} 的值 {v} 无法无损写入目标"
                )));
            }
        }
    }
    Ok(())
}

fn write_request<T: SeriesSchema>(
    src: &impl Source,
    rows: &Range<usize>,
    schema: &ColumnExportSchema,
    request: &mut ColumnRequest<'_, T::Field>,
) -> Result<()> {
    let code = T::field_code(request.field) as usize;
    let kind = T::KINDS[code];
    let missing = if schema.python {
        default_bits(kind)
    } else {
        match kind {
            ColumnKind::F64(_) => f64::NAN.to_bits(),
            ColumnKind::I64(_) => 0,
        }
    };
    let nan_missing = schema.python && src.missing_nan();
    let target = &mut request.target;
    for (slot, index) in rows.clone().enumerate() {
        let (present, valid) = src.state(index);
        let field_valid = present && valid & (1 << code) != 0;
        if !field_valid && nan_missing {
            target.present[slot] = present;
            target.valid[slot] = false;
            if let ColumnOutput::F64(out) = &mut target.values {
                out[slot] = f64::NAN;
            }
            continue;
        }
        let bits = if field_valid {
            src.cell(index, code)?
        } else {
            missing
        };
        target.present[slot] = present;
        target.valid[slot] = field_valid;
        match (&mut target.values, kind) {
            (ColumnOutput::F64(out), ColumnKind::F64(_)) => out[slot] = f64::from_bits(bits),
            (ColumnOutput::F64(out), ColumnKind::I64(_)) => out[slot] = bits as i64 as f64,
            (ColumnOutput::I64(out), _) => out[slot] = bits as i64,
            (ColumnOutput::I32(out), _) => out[slot] = bits as i64 as i32,
        }
    }
    Ok(())
}

impl<T: SeriesSchema> SeriesRead<'_, T> {
    fn source(&self) -> PartitionSource<'_> {
        PartitionSource {
            partition: self.partition(),
            first: self.first,
            len: self.len(),
        }
    }

    pub fn copy_row_ids_into(
        &self,
        rows: Range<usize>,
        ids: &mut [i64],
        present: &mut [bool],
    ) -> Result<()> {
        copy_row_ids(&self.source(), rows, ids, present)
    }

    pub fn copy_column_into(
        &self,
        field: T::Field,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        target: ColumnTarget<'_>,
    ) -> Result<()> {
        copy_columns::<T>(
            &self.source(),
            rows,
            schema,
            &mut [ColumnRequest { field, target }],
        )
    }

    pub fn copy_columns_into(
        &self,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        columns: &mut [ColumnRequest<'_, T::Field>],
    ) -> Result<()> {
        copy_columns::<T>(&self.source(), rows, schema, columns)
    }
}

struct MemberSource<'a> {
    partition: &'a Partition,
    ids: Vec<Option<i64>>,
}
impl Source for MemberSource<'_> {
    fn row_id(&self, index: usize) -> i64 {
        self.ids[index].unwrap_or(-1)
    }
    fn len(&self) -> usize {
        self.ids.len()
    }
    fn state(&self, index: usize) -> (bool, u64) {
        self.ids[index].map_or((false, 0), |id| self.partition.state(id))
    }
    fn cell(&self, index: usize, code: usize) -> Result<u64> {
        Ok(
            self.ids[index].map_or(default_bits(self.partition.kinds[code]), |id| {
                self.partition.cell(id, code)
            }),
        )
    }
    fn has_field(&self, _code: usize) -> bool {
        true
    }
}
impl MultiKlineRows<'_> {
    fn member_source(&self, member: usize) -> Result<MemberSource<'_>> {
        let partition = self.member_partition(member)?;
        let ids = (0..self.len())
            .map(|i| self.row_ids(i).map(|r| r[member]))
            .collect();
        Ok(MemberSource { partition, ids })
    }
    pub fn copy_member_columns_into(
        &self,
        member: usize,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        columns: &mut [ColumnRequest<'_, KlineField>],
    ) -> Result<()> {
        copy_columns::<Kline>(&self.member_source(member)?, rows, schema, columns)
    }
    pub fn copy_member_row_ids_into(
        &self,
        member: usize,
        rows: Range<usize>,
        ids: &mut [i64],
        present: &mut [bool],
    ) -> Result<()> {
        copy_row_ids(&self.member_source(member)?, rows, ids, present)
    }
}
impl<T: SeriesSchema> SeriesSnapshot<T> {
    pub fn copy_row_ids_into(
        &self,
        rows: Range<usize>,
        ids: &mut [i64],
        present: &mut [bool],
    ) -> Result<()> {
        copy_row_ids(self, rows, ids, present)
    }

    pub fn copy_column_into(
        &self,
        field: T::Field,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        target: ColumnTarget<'_>,
    ) -> Result<()> {
        copy_columns::<T>(self, rows, schema, &mut [ColumnRequest { field, target }])
    }

    pub fn copy_columns_into(
        &self,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        columns: &mut [ColumnRequest<'_, T::Field>],
    ) -> Result<()> {
        copy_columns::<T>(self, rows, schema, columns)
    }
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ExportWindow {
    owner: usize,
    id: u64,
}

impl fmt::Debug for ExportWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ExportWindow({})", self.id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnDtype {
    F64,
    I64,
}

#[derive(Clone)]
pub struct ColumnLease {
    alloc: Arc<ColumnAlloc>,
    dtype: ColumnDtype,
    _not_sync: PhantomData<Cell<()>>,
}

impl ColumnLease {
    pub fn allocation_id(&self) -> u64 {
        self.alloc.id()
    }
    pub fn dtype(&self) -> ColumnDtype {
        self.dtype
    }
    pub fn capacity_rows(&self) -> usize {
        self.alloc.len()
    }
    pub fn byte_len(&self) -> usize {
        self.alloc.byte_len()
    }
    pub fn is_retired(&self) -> bool {
        self.alloc.is_retired()
    }

    /// 分配首元素的地址。
    ///
    /// # Safety
    ///
    /// 只交给 FFI 消费者，消费者必须保证：
    /// - **只读。** 不得通过这个地址写入；写入会与持读锁的 Rust 读取和核心自己的读取竞争。
    /// - **保活。** 每次访问时，这份凭据或它的某个 clone 仍然存活；地址本身不携带保活。
    /// - **不与写入并发。** 访问发生在 `PreparedExports::complete` 返回之后、下一次 `finish_update` 开始之前，
    ///   并且与这两个调用之间有 happens-before 关系（同一线程，或经由同一把锁，例如全程持有 GIL）。
    ///   已退役（`is_retired()` 为 true）的分配不再被写入，没有这条限制。
    /// - 不得用它构造存活时间跨过任何 `&mut TqCore` 调用的 Rust 引用或切片；读取范围不超出 `capacity_rows()`。
    ///
    /// 只要求内存安全时，"不与写入并发"只需排除 `finish_update` 安装期间的写入；读到的值与当前窗口一致
    /// 则还要求在 `complete` 之后读取（偏移以本次准备为准）。
    pub unsafe fn base_ptr(&self) -> NonNull<u8> {
        self.alloc.base()
    }
}

impl fmt::Debug for ColumnLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ColumnLease")
            .field("allocation_id", &self.alloc.id())
            .field("dtype", &self.dtype)
            .field("capacity_rows", &self.alloc.len())
            .field("retired", &self.alloc.is_retired())
            .finish()
    }
}

#[derive(Debug)]
pub enum ColumnPlan {
    Direct {
        lease: ColumnLease,
        offset_rows: usize,
    },
    Copy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Continuity {
    Incremental { shift: usize },
    Rebuild,
}

#[derive(Clone, Debug)]
pub struct PreparedWindow {
    window: ExportWindow,
    update: UpdateId,
    len: usize,
    first: i64,
    last_id: Option<i64>,
    continuity: Continuity,
    layout_changed: bool,
    layout: Vec<Option<(u64, usize)>>,
}

impl PreparedWindow {
    pub fn window(&self) -> &ExportWindow {
        &self.window
    }
    pub fn update(&self) -> UpdateId {
        self.update
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn first_logical_id(&self) -> i64 {
        self.first
    }
    pub fn last_id(&self) -> Option<i64> {
        self.last_id
    }
    pub fn continuity(&self) -> Continuity {
        self.continuity
    }
    pub fn layout_changed(&self) -> bool {
        self.layout_changed
    }
}

#[derive(Clone)]
struct Acked {
    first: i64,
    layout: Vec<Option<(u64, usize)>>,
}

struct Registration {
    partition: usize,
    width: usize,
    kinds: &'static [crate::model::ColumnKind],
    model: &'static str,
    schema: ColumnExportSchema,
    acked: Option<Acked>,
    dirty: bool,
    rebuild: bool,
}

#[derive(Default)]
pub(crate) struct Exports {
    next_id: u64,
    registrations: BTreeMap<u64, Registration>,
}

impl Exports {
    pub(crate) fn pending(&self) -> bool {
        self.registrations.values().any(|r| r.dirty)
    }
    pub(crate) fn window_count(&self) -> usize {
        self.registrations.len()
    }
    pub(crate) fn after_publish(&mut self, touched: &[(usize, bool)]) {
        for r in self.registrations.values_mut() {
            if let Some((_, reset)) = touched.iter().find(|(p, _)| *p == r.partition) {
                r.dirty = true;
                r.rebuild |= *reset;
            }
        }
    }
}

impl TqCore {
    pub fn register_export<T: SeriesSchema>(
        &mut self,
        series: &SeriesRef<T>,
        schema: &ColumnExportSchema,
    ) -> Result<ExportWindow> {
        self.ensure_open()?;
        if !Arc::ptr_eq(&series.inner.shared, self.market.store()) {
            return invalid("序列不属于这个会话");
        }
        let owner = self.owner();
        let exports = &mut self.exports;
        exports.next_id += 1;
        exports.registrations.insert(
            exports.next_id,
            Registration {
                partition: series.inner.partition,
                width: series.inner.width,
                kinds: T::KINDS,
                model: T::NAME,
                schema: schema.clone(),
                acked: None,
                dirty: true,
                rebuild: true,
            },
        );
        Ok(ExportWindow {
            owner,
            id: exports.next_id,
        })
    }

    pub fn unregister_export(&mut self, window: ExportWindow) -> Result<()> {
        self.ensure_open()?;
        self.check_owner(&window)?;
        match self.exports.registrations.remove(&window.id) {
            Some(_) => Ok(()),
            None => invalid(format!("{window:?} 未登记")),
        }
    }

    pub fn export_pending(&self) -> bool {
        self.exports.pending()
    }

    pub fn prepare_exports(&mut self, update: UpdateId) -> Result<PreparedExports<'_>> {
        self.ensure_open()?;
        if update != self.last_update {
            return invalid(format!(
                "准备的是 {update:?}，最近一次发布是 {:?}",
                self.last_update
            ));
        }
        self.consolidate()?;
        let store = self.market.read();
        let mut windows = Vec::new();
        for (id, r) in &self.exports.registrations {
            let p = &store.partitions[r.partition];
            let first = p.window_first(r.width);
            let layout = layout_of(p, r, first);
            let continuity = match &r.acked {
                Some(acked) if !r.rebuild && first >= acked.first => Continuity::Incremental {
                    shift: (first - acked.first) as usize,
                },
                _ => Continuity::Rebuild,
            };
            let layout_changed = r.acked.as_ref().is_none_or(|a| a.layout != layout);
            if r.dirty || layout_changed {
                windows.push(PreparedWindow {
                    window: ExportWindow {
                        owner: self.owner(),
                        id: *id,
                    },
                    update,
                    len: r.width,
                    first,
                    last_id: p.last_id,
                    continuity,
                    layout_changed,
                    layout,
                });
            }
        }
        drop(store);
        let acknowledged = vec![false; windows.len()];
        Ok(PreparedExports {
            core: self,
            update,
            windows,
            acknowledged,
            completed: false,
        })
    }

    fn consolidate(&mut self) -> Result<()> {
        let mut store = self.market.write();
        let block_rows = store.block_rows;
        let margin = self.options.retention_margin_rows;
        let mut plans = Vec::new();
        let mut partitions: Vec<usize> = self
            .exports
            .registrations
            .values()
            .map(|r| r.partition)
            .collect();
        partitions.dedup();
        partitions.sort_unstable();
        partitions.dedup();
        for partition in partitions {
            let widest = self
                .exports
                .registrations
                .values()
                .filter(|r| r.partition == partition)
                .map(|r| r.width)
                .max();
            let widest = widest.expect("分区有登记窗口");
            let p = &store.partitions[partition];
            let first = p.window_first(widest);
            let last = first + widest as i64 - 1;
            let headroom = match self.options.export_headroom_rows {
                0 => widest.max(block_rows).next_multiple_of(block_rows),
                rows => rows,
            };
            let lower = p.retention_lower(p.last_id, store.widths(partition), margin);
            if let Some(plan) = p.plan_consolidation(first, last, headroom, block_rows, lower) {
                plans.push((partition, plan));
            }
        }
        let (_, retired) = store.allocated_bytes();
        let retiring: usize = plans.iter().map(|(_, plan)| plan.retiring).sum();
        if retired + retiring > self.options.max_retired_bytes {
            return Err(Error::ResourceExhausted(format!(
                "整理后退役分配将达 {} 字节，超过上限 {}",
                retired + retiring,
                self.options.max_retired_bytes
            )));
        }
        let mut next_alloc = store.next_alloc;
        for (partition, plan) in &plans {
            let rows = store.partitions[*partition].consolidate(plan, &mut next_alloc);
            self.diagnostics.consolidations += 1;
            self.diagnostics.consolidated_rows += rows;
            tracing::debug!(partition, rows, bytes = plan.new_bytes, "整理连续列");
        }
        store.next_alloc = next_alloc;
        Ok(())
    }

    fn owner(&self) -> usize {
        Arc::as_ptr(self.market.store()) as usize
    }

    fn check_owner(&self, window: &ExportWindow) -> Result<()> {
        if window.owner == self.owner() {
            Ok(())
        } else {
            invalid("导出窗口不属于这个会话")
        }
    }
}

fn layout_of(p: &Partition, r: &Registration, first: i64) -> Vec<Option<(u64, usize)>> {
    let chunk = p
        .chunk_covering(first, first + r.width as i64 - 1)
        .expect("准备时已整理");
    r.kinds
        .iter()
        .enumerate()
        .map(|(code, kind)| {
            r.schema
                .is_direct(*kind)
                .then(|| (chunk.columns[code].id(), (first - chunk.first) as usize))
        })
        .collect()
}

pub struct PreparedExports<'a> {
    core: &'a mut TqCore,
    update: UpdateId,
    windows: Vec<PreparedWindow>,
    acknowledged: Vec<bool>,
    completed: bool,
}

impl PreparedExports<'_> {
    pub fn update(&self) -> UpdateId {
        self.update
    }

    pub fn windows(&self) -> &[PreparedWindow] {
        &self.windows
    }

    fn registration(&self, window: &ExportWindow) -> Result<&Registration> {
        self.core.check_owner(window)?;
        self.core
            .exports
            .registrations
            .get(&window.id)
            .map_or_else(|| invalid(format!("{window:?} 未登记")), Ok)
    }

    fn typed<T: SeriesSchema>(&self, window: &ExportWindow) -> Result<&Registration> {
        let r = self.registration(window)?;
        if r.model != T::NAME {
            return invalid("字段类型与窗口的序列种类不符");
        }
        Ok(r)
    }

    fn with_source<R>(&self, r: &Registration, read: impl FnOnce(&PartitionSource<'_>) -> R) -> R {
        let store: std::sync::RwLockReadGuard<'_, SeriesStore> = self.core.market.read();
        let partition = &store.partitions[r.partition];
        read(&PartitionSource {
            partition,
            first: partition.window_first(r.width),
            len: r.width,
        })
    }

    pub fn column<T: SeriesSchema>(
        &self,
        window: &ExportWindow,
        field: T::Field,
    ) -> Result<ColumnPlan> {
        let r = self.typed::<T>(window)?;
        let code = T::field_code(field) as usize;
        if !r.schema.is_direct(T::KINDS[code]) {
            return Ok(ColumnPlan::Copy);
        }
        let store = self.core.market.read();
        let p = &store.partitions[r.partition];
        let first = p.window_first(r.width);
        let chunk = p
            .chunk_covering(first, first + r.width as i64 - 1)
            .expect("准备时已整理");
        let dtype = match T::KINDS[code] {
            ColumnKind::F64(_) => ColumnDtype::F64,
            ColumnKind::I64(_) => ColumnDtype::I64,
        };
        let lease = ColumnLease {
            alloc: chunk.columns[code].clone(),
            dtype,
            _not_sync: PhantomData,
        };
        Ok(ColumnPlan::Direct {
            lease,
            offset_rows: (first - chunk.first) as usize,
        })
    }

    pub fn copy_row_ids_into(
        &self,
        window: &ExportWindow,
        rows: Range<usize>,
        ids: &mut [i64],
        present: &mut [bool],
    ) -> Result<()> {
        let r = self.registration(window)?;
        self.with_source(r, |src| copy_row_ids(src, rows, ids, present))
    }

    pub fn copy_columns_into<T: SeriesSchema>(
        &self,
        window: &ExportWindow,
        rows: Range<usize>,
        columns: &mut [ColumnRequest<'_, T::Field>],
    ) -> Result<()> {
        let r = self.typed::<T>(window)?;
        self.with_source(r, |src| copy_columns::<T>(src, rows, &r.schema, columns))
    }

    pub fn acknowledge(&mut self, window: &ExportWindow) -> Result<()> {
        match self.windows.iter().position(|w| w.window == *window) {
            Some(i) => {
                self.acknowledged[i] = true;
                Ok(())
            }
            None => invalid(format!("{window:?} 不在本次准备的窗口中")),
        }
    }

    pub fn complete(mut self) -> Result<()> {
        if let Some(i) = self.acknowledged.iter().position(|a| !a) {
            return invalid(format!("{:?} 尚未确认", self.windows[i].window));
        }
        for w in &self.windows {
            if let Some(r) = self.core.exports.registrations.get_mut(&w.window.id) {
                r.acked = Some(Acked {
                    first: w.first,
                    layout: w.layout.clone(),
                });
                r.dirty = false;
                r.rebuild = false;
            }
        }
        self.completed = true;
        Ok(())
    }
}

impl Drop for PreparedExports<'_> {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        for w in &self.windows {
            if let Some(r) = self.core.exports.registrations.get_mut(&w.window.id) {
                r.dirty = true;
                r.rebuild = true;
            }
        }
    }
}
