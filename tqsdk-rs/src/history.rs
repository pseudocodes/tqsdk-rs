use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::marker::PhantomData;
use std::ops::{Deref, Range};

use crate::core::{CoreOptions, Layer, TqCore};
use crate::export::{ColumnExportSchema, ColumnRequest, Source, copy_columns};
use crate::market::{AdjustKind, DividendTable, Market, RowEdit};
use crate::model::{
    ColumnKind, ConnectionSource, Error, Kline, KlineField, KlineKey, Readiness, Result,
    SeriesModel, SeriesSchema, Symbol, TickKey, invalid,
};
use crate::protocol::{Node, WirePacket, json_packet, wire};
use crate::query::{Entry, Outcome, Payload, RequestBook, RequestId, RequestKind, merge};
use crate::store::{SeriesKey, default_bits, scalar};

const DAY_NS: i64 = 86_400_000_000_000;
const DATETIME: usize = 0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryRequest {
    pub symbol: Symbol,
    pub duration_ns: i64,
    pub start_ns: i64,
    pub end_ns: i64,
}

impl HistoryRequest {
    pub fn klines(
        symbol: Symbol,
        duration: std::time::Duration,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<Self> {
        let duration_ns = i64::try_from(duration.as_nanos())
            .map_err(|_| Error::InvalidRequest(format!("K 线周期过大：{duration:?}")))?;
        KlineKey::new(symbol.clone(), duration_ns)?;
        let request = Self {
            symbol,
            duration_ns,
            start_ns,
            end_ns,
        };
        request.check()?;
        Ok(request)
    }

    pub fn ticks(symbol: Symbol, start_ns: i64, end_ns: i64) -> Result<Self> {
        let request = Self {
            symbol,
            duration_ns: 0,
            start_ns,
            end_ns,
        };
        request.check()?;
        Ok(request)
    }

    fn check(&self) -> Result<()> {
        if self.duration_ns < 0 {
            return invalid(format!("周期不能为负：{}", self.duration_ns));
        }
        if self.start_ns >= self.end_ns {
            return invalid(format!(
                "起始时间 {} 应小于结束时间 {}",
                self.start_ns, self.end_ns
            ));
        }
        Ok(())
    }

    pub(crate) fn key(&self) -> SeriesKey {
        series_key(&self.symbol, self.duration_ns)
    }
}

pub(crate) fn series_key(symbol: &Symbol, duration_ns: i64) -> SeriesKey {
    match duration_ns {
        0 => SeriesKey::Tick(TickKey::new(symbol.clone())),
        d => SeriesKey::Kline(KlineKey {
            symbol: symbol.clone(),
            duration_ns: d,
        }),
    }
}

pub(crate) fn kinds(key: &SeriesKey) -> &'static [ColumnKind] {
    match key {
        SeriesKey::Kline(_) => Kline::KINDS,
        SeriesKey::Tick(_) => crate::model::Tick::KINDS,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Rows {
    width: usize,
    ids: Vec<i64>,
    valid: Vec<u64>,
    values: Vec<u64>,
}

impl Rows {
    pub(crate) fn new(width: usize) -> Self {
        Self {
            width,
            ids: Vec::new(),
            valid: Vec::new(),
            values: Vec::new(),
        }
    }
    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }
    pub(crate) fn bytes(&self) -> usize {
        size_of_val(&self.ids[..]) + size_of_val(&self.valid[..]) + size_of_val(&self.values[..])
    }
    pub(crate) fn push(&mut self, id: i64, valid: u64, values: &[u64]) {
        debug_assert_eq!(values.len(), self.width);
        self.ids.push(id);
        self.valid.push(valid);
        self.values.extend_from_slice(values);
    }
    fn take(&mut self) -> Self {
        std::mem::replace(self, Self::new(self.width))
    }
    pub(crate) fn cell(&self, index: usize, code: usize) -> u64 {
        self.values[index * self.width + code]
    }
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn id(&self, index: usize) -> i64 {
        self.ids[index]
    }
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn valid(&self, index: usize) -> u64 {
        self.valid[index]
    }
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn row_values(&self, index: usize) -> &[u64] {
        &self.values[index * self.width..(index + 1) * self.width]
    }
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn extend(&mut self, other: &Rows, range: std::ops::Range<usize>) {
        for i in range {
            self.push(other.ids[i], other.valid[i], other.row_values(i));
        }
    }
}

pub struct HistorySlice<T: SeriesModel> {
    rows: Rows,
    _model: PhantomData<fn() -> T>,
}

impl<T: SeriesModel> Clone for HistorySlice<T> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            _model: PhantomData,
        }
    }
}

impl<T: SeriesModel> std::fmt::Debug for HistorySlice<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HistorySlice")
            .field("len", &self.rows.len())
            .field("first_id", &self.rows.ids.first())
            .finish()
    }
}

impl<T: SeriesSchema> HistorySlice<T> {
    pub(crate) fn new(rows: Rows) -> Self {
        Self {
            rows,
            _model: PhantomData,
        }
    }
    pub fn len(&self) -> usize {
        self.rows.len()
    }
    pub fn is_empty(&self) -> bool {
        self.rows.ids.is_empty()
    }
    pub fn first_id(&self) -> Option<i64> {
        self.rows.ids.first().copied()
    }
    pub fn row_id(&self, index: usize) -> i64 {
        self.rows.ids[index]
    }
    pub fn row(&self, index: usize) -> T {
        T::build(self.rows.ids[index], |code| {
            scalar(T::KINDS[code], self.rows.cell(index, code))
        })
    }
    pub fn field_valid(&self, index: usize, field: T::Field) -> bool {
        self.rows.valid[index] & (1 << T::field_code(field)) != 0
    }
    pub fn copy_columns_into(
        &self,
        rows: Range<usize>,
        schema: &ColumnExportSchema,
        columns: &mut [ColumnRequest<'_, T::Field>],
    ) -> Result<()> {
        copy_columns::<T>(self, rows, schema, columns)
    }

    pub fn adjusted(&self, kind: AdjustKind, factors: &[HistoryFactor]) -> Self {
        let codes: Vec<usize> = (0..T::KINDS.len())
            .filter(|c| is_price_field(T::field_name(T::field_from_code(*c as u16))))
            .collect();
        let mut out = self.clone();
        let rows = &mut out.rows;
        let mut apply = |factor: &HistoryFactor, forward: bool| {
            for i in 0..rows.len() {
                if rows.valid[i] & (1 << DATETIME) == 0 {
                    continue;
                }
                let datetime = rows.cell(i, DATETIME) as i64;
                if (datetime < factor.ex_date_ns) != forward {
                    continue;
                }
                for &code in &codes {
                    if rows.valid[i] & (1 << code) == 0 {
                        continue;
                    }
                    let slot = &mut rows.values[i * rows.width + code];
                    let v = f64::from_bits(*slot);
                    *slot = if forward {
                        v * factor.factor
                    } else {
                        v / factor.factor
                    }
                    .to_bits();
                }
            }
        };
        match kind {
            AdjustKind::Forward => factors.iter().rev().for_each(|f| apply(f, true)),
            AdjustKind::Back => factors.iter().for_each(|f| apply(f, false)),
        }
        out
    }
}

fn is_price_field(name: &str) -> bool {
    matches!(
        name,
        "open" | "high" | "low" | "close" | "last_price" | "highest" | "lowest" | "average"
    ) || name.starts_with("bid_price")
        || name.starts_with("ask_price")
}

impl<T: SeriesSchema> Source for HistorySlice<T> {
    fn row_id(&self, index: usize) -> i64 {
        self.rows.ids[index]
    }
    fn len(&self) -> usize {
        self.rows.len()
    }
    fn state(&self, index: usize) -> (bool, u64) {
        (true, self.rows.valid[index])
    }
    fn cell(&self, index: usize, code: usize) -> Result<u64> {
        Ok(self.rows.cell(index, code))
    }
    fn has_field(&self, _code: usize) -> bool {
        true
    }
    fn missing_nan(&self) -> bool {
        true
    }
}

pub struct HistoryPage<T: SeriesModel> {
    slice: HistorySlice<T>,
}

impl<T: SeriesModel> Deref for HistoryPage<T> {
    type Target = HistorySlice<T>;
    fn deref(&self) -> &HistorySlice<T> {
        &self.slice
    }
}

impl<T: SeriesModel> std::fmt::Debug for HistoryPage<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.slice.fmt(f)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct HistoryFactor {
    pub ex_date_ns: i64,
    pub factor: f64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeSet {
    ranges: Vec<(i64, i64)>,
}

impl RangeSet {
    pub fn from_sorted(ranges: Vec<(i64, i64)>) -> Result<Self> {
        let empty = ranges.iter().any(|(s, e)| s >= e);
        let overlapping = ranges.windows(2).any(|w| w[0].1 > w[1].0);
        if empty || overlapping {
            return invalid(format!("区间应升序、不相交、非空：{ranges:?}"));
        }
        Ok(Self { ranges })
    }
    pub fn ranges(&self) -> &[(i64, i64)] {
        &self.ranges
    }
    pub fn difference(&self, other: &RangeSet) -> RangeSet {
        let mut out = Vec::new();
        for &(mut s, e) in &self.ranges {
            for &(os, oe) in &other.ranges {
                if oe <= s || os >= e {
                    continue;
                }
                if os > s {
                    out.push((s, os));
                }
                s = s.max(oe);
            }
            if s < e {
                out.push((s, e));
            }
        }
        RangeSet { ranges: out }
    }
    pub fn intersection(&self, other: &RangeSet) -> RangeSet {
        let (a, b) = (&self.ranges, &other.ranges);
        let (mut i, mut j, mut out) = (0, 0, Vec::new());
        while i < a.len() && j < b.len() {
            let (s, e) = (a[i].0.max(b[j].0), a[i].1.min(b[j].1));
            if s < e {
                out.push((s, e));
            }
            if a[i].1 <= b[j].1 {
                i += 1;
            } else {
                j += 1;
            }
        }
        RangeSet { ranges: out }
    }
}

pub(crate) enum SeriesEdit {
    Reset,
    Rows {
        last_id: Option<Option<i64>>,
        rows: Vec<(i64, RowEdit)>,
        binding: Option<Option<Vec<crate::market::BindingEdit>>>,
    },
}

#[derive(Default)]
pub(crate) struct HistoryTxn {
    pub(crate) series: Vec<(SeriesKey, SeriesEdit)>,
    pub(crate) charts: Vec<(String, Node<'static>)>,
}

impl HistoryTxn {
    pub(crate) fn is_empty(&self) -> bool {
        self.series.is_empty() && self.charts.is_empty()
    }
}

pub(crate) fn is_history_chart(name: &str, nonce: &str) -> bool {
    name.strip_prefix("TQRS_hist_")
        .and_then(|rest| rest.strip_prefix(nonce))
        .is_some_and(|rest| rest.starts_with('_'))
}

#[derive(Default)]
struct MirrorSeries {
    last_id: Option<Option<i64>>,
    rows: BTreeMap<i64, (u64, Box<[u64]>)>,
    collected: Vec<(i64, i64)>,
    dropped: Vec<(i64, i64)>,
    binding: HashMap<Symbol, BTreeMap<i64, i64>>,
}

#[derive(Default)]
pub(crate) struct Mirror {
    series: HashMap<SeriesKey, MirrorSeries>,
    lost: HashSet<SeriesKey>,
    rows: usize,
}

impl Mirror {
    pub(crate) fn tracks(&self, key: &SeriesKey) -> bool {
        self.series.contains_key(key)
    }

    pub(crate) fn keys(&self) -> impl Iterator<Item = &SeriesKey> {
        self.series.keys()
    }

    fn apply(&mut self, key: &SeriesKey, edit: SeriesEdit) {
        let Some(series) = self.series.get_mut(key) else {
            return;
        };
        let kinds = kinds(key);
        match edit {
            SeriesEdit::Reset => {
                self.rows -= series.rows.len();
                series.rows.clear();
                series.binding.clear();
                series.last_id = Some(None);
            }
            SeriesEdit::Rows {
                last_id,
                rows,
                binding,
            } => {
                match binding {
                    Some(None) => series.binding.clear(),
                    Some(Some(edits)) => {
                        for (sub, list) in edits {
                            let Some(list) = list else {
                                series.binding.remove(&sub);
                                continue;
                            };
                            let map = series.binding.entry(sub).or_default();
                            for (main, other) in list {
                                match other {
                                    Some(o) => map.insert(main, o),
                                    None => map.remove(&main),
                                };
                            }
                        }
                    }
                    None => {}
                }
                if last_id.is_some() {
                    series.last_id = last_id;
                }
                for (id, edit) in rows {
                    let Some(fields) = edit else {
                        self.rows -= usize::from(series.rows.remove(&id).is_some());
                        continue;
                    };
                    let row = series.rows.entry(id).or_insert_with(|| {
                        self.rows += 1;
                        (0, kinds.iter().map(|k| default_bits(*k)).collect())
                    });
                    for (code, value) in fields {
                        match value {
                            Some(bits) => {
                                row.1[code] = bits;
                                row.0 |= 1 << code;
                            }
                            None => {
                                row.1[code] = default_bits(kinds[code]);
                                row.0 &= !(1 << code);
                            }
                        }
                    }
                }
            }
        }
    }

    fn note_collected(&mut self, key: &SeriesKey, range: Range<i64>) {
        if range.is_empty() {
            return;
        }
        let collected = &mut self
            .series
            .get_mut(key)
            .expect("收集器的序列被跟踪")
            .collected;
        match collected.last_mut() {
            Some(last) if last.1 == range.start => last.1 = range.end,
            _ => collected.push((range.start, range.end)),
        }
    }

    fn evict_collected(&mut self, limit: usize) -> bool {
        for series in self.series.values_mut() {
            for (s, e) in series.collected.drain(..) {
                let ids: Vec<i64> = series.rows.range(s..e).map(|(id, _)| *id).collect();
                self.rows -= ids.len();
                for id in ids {
                    series.rows.remove(&id);
                }
                series.dropped.push((s, e));
            }
        }
        self.rows <= limit
    }

    fn dropped(&self, key: &SeriesKey, id: i64) -> bool {
        self.series
            .get(key)
            .is_some_and(|s| s.dropped.iter().any(|(a, b)| (*a..*b).contains(&id)))
    }

    fn reset(&mut self, keys: impl Iterator<Item = SeriesKey>) {
        self.series = keys.map(|k| (k, MirrorSeries::default())).collect();
        self.lost.clear();
        self.rows = 0;
    }
}

enum Goal {
    Rows {
        start_ns: i64,
        end_ns: i64,
    },
    Factors {
        pending: VecDeque<(i64, f64, f64)>,
        done: Vec<HistoryFactor>,
    },
}

pub(crate) struct Collector {
    key: SeriesKey,
    legs: Vec<SeriesKey>,
    leg_index: Vec<Vec<Option<usize>>>,
    leg_out: Vec<Rows>,
    chart_id: String,
    view_width: usize,
    goal: Goal,
    request: serde_json::Value,
    pub(crate) queued: bool,
    pub(crate) sent: bool,
    chart: Option<Node<'static>>,
    next_id: Option<i64>,
    out: Rows,
    pub(crate) answered: bool,
}

enum Step {
    Wait,
    Ready,
    Fail(Error),
    NextFactor,
}

impl Collector {
    fn new(key: SeriesKey, chart_id: String, view_width: usize, goal: Goal) -> Self {
        let width = kinds(&key).len();
        let mut c = Self {
            key,
            legs: Vec::new(),
            leg_index: Vec::new(),
            leg_out: Vec::new(),
            chart_id,
            view_width,
            goal,
            request: serde_json::Value::Null,
            queued: false,
            sent: false,
            chart: None,
            next_id: None,
            out: Rows::new(width),
            answered: false,
        };
        if !matches!(&c.goal, Goal::Factors { pending, .. } if pending.is_empty()) {
            c.restart();
        }
        c
    }

    fn restart(&mut self) {
        self.chart = None;
        self.sent = false;
        self.request = self.first_request();
        self.queued = true;
    }

    fn ins_list(&self) -> String {
        std::iter::once(&self.key)
            .chain(&self.legs)
            .map(|k| k.symbol().as_str())
            .collect::<Vec<_>>()
            .join(",")
    }

    fn base(&self, ins_list: &str) -> serde_json::Value {
        serde_json::json!({
            "aid": "set_chart",
            "chart_id": self.chart_id,
            "ins_list": ins_list,
            "duration": self.duration(),
            "view_width": self.view_width,
        })
    }

    fn duration(&self) -> i64 {
        match &self.key {
            SeriesKey::Kline(k) => k.duration_ns,
            SeriesKey::Tick(_) => 0,
        }
    }

    fn first_request(&self) -> serde_json::Value {
        let mut r = self.base(&self.ins_list());
        let (focus, position) = match &self.goal {
            Goal::Rows { start_ns, .. } => (*start_ns, 0),
            Goal::Factors { pending, .. } => (pending[0].0, 1),
        };
        r["focus_datetime"] = focus.into();
        r["focus_position"] = position.into();
        r
    }

    pub(crate) fn clear_packet(&self) -> WirePacket {
        json_packet(&self.base(""))
    }

    pub(crate) fn take_request(&mut self) -> WirePacket {
        self.queued = false;
        self.sent = true;
        json_packet(&self.request)
    }

    pub(crate) fn connection_lost(&mut self) {
        self.chart = None;
        self.sent = false;
    }

    pub(crate) fn resend(&mut self) {
        self.queued = true;
        self.answered = false;
    }

    fn chart_int(&self, key: &str) -> i64 {
        self.chart
            .as_ref()
            .and_then(|c| c.get(key))
            .and_then(|v| wire::integer(v, key).ok())
            .unwrap_or(-1)
    }

    fn page_ready(&self) -> bool {
        let Some(chart) = &self.chart else {
            return false;
        };
        let Some(state) = chart.get("state") else {
            return false;
        };
        let echoed = self
            .request
            .as_object()
            .expect("set_chart 是对象")
            .iter()
            .all(|(key, sent)| match (state.get(key), sent) {
                (Some(Node::Str(s)), serde_json::Value::String(v)) => s == v,
                (Some(n), serde_json::Value::Number(v)) => wire::integer(n, key).ok() == v.as_i64(),
                _ => false,
            });
        echoed && chart.get("ready") == Some(&Node::Bool(true))
    }

    fn advance(&mut self, rows: &RowLookup<'_>, max_rows: usize) -> (Step, Range<i64>) {
        let before = self.out.len();
        let step = self.step(rows, max_rows);
        let ids = &self.out.ids[before..];
        let collected = match (ids.first(), ids.last()) {
            (Some(first), Some(last)) => *first..last + 1,
            _ => 0..0,
        };
        (step, collected)
    }

    fn step(&mut self, rows: &RowLookup<'_>, max_rows: usize) -> Step {
        if !self.page_ready() {
            return Step::Wait;
        }
        self.answered = true;
        let left = self.chart_int("left_id");
        let right = self.chart_int("right_id");
        match &mut self.goal {
            Goal::Rows { end_ns, .. } => {
                let end_ns = *end_ns;
                if rows.last_id(&self.key).flatten().is_none() {
                    return Step::Ready;
                }
                let mut next = self.next_id.unwrap_or(left.max(0));
                while next <= right {
                    let Some((valid, values)) = rows.row(&self.key, next) else {
                        if rows.mirror.dropped(&self.key, next) {
                            return Step::Fail(Error::ResourceExhausted(format!(
                                "{:?} 在本连接上已收到的第 {next} 行因超过上限被丢弃，重连之后才能再请求",
                                self.key
                            )));
                        }
                        return Step::Ready;
                    };
                    let datetime = if valid & (1 << DATETIME) != 0 {
                        values[DATETIME] as i64
                    } else {
                        0
                    };
                    if datetime == 0 || datetime >= end_ns {
                        return Step::Ready;
                    }
                    if self.out.len() >= max_rows {
                        return Step::Fail(Error::ResourceExhausted(format!(
                            "历史请求未取走的行将超过 {max_rows} 行"
                        )));
                    }
                    self.out.push(next, valid, &values);
                    let mut row_legs = Vec::with_capacity(self.legs.len());
                    for (leg, out) in self.legs.iter().zip(&mut self.leg_out) {
                        let found = rows
                            .binding(&self.key, leg.symbol(), next)
                            .and_then(|tid| rows.row(leg, tid).map(|(v, values)| (tid, v, values)));
                        row_legs.push(found.map(|(tid, v, values)| {
                            out.push(tid, v, &values);
                            out.len() - 1
                        }));
                    }
                    if !self.legs.is_empty() {
                        self.leg_index.push(row_legs);
                    }
                    next += 1;
                }
                self.next_id = Some(next);
                let mut request = self.base(&self.ins_list());
                request["left_kline_id"] = next.into();
                self.request = request;
                self.queued = true;
                Step::Wait
            }
            Goal::Factors { pending, done } => {
                if left == -1 {
                    return Step::Fail(Error::Protocol(format!(
                        "{} 在除权日之前没有日线",
                        self.key.symbol()
                    )));
                }
                let close = KlineField::Close as usize;
                let pre_close = rows
                    .row(&self.key, left)
                    .filter(|(valid, _)| valid & (1 << close) != 0)
                    .map(|(_, values)| f64::from_bits(values[close]))
                    .filter(|c| *c != 0.0)
                    .unwrap_or(f64::NAN);
                let (ex_date_ns, stock, cash) = pending.pop_front().expect("有待处理的除权日");
                let factor = (pre_close - cash) / pre_close / (1.0 + stock);
                done.push(HistoryFactor {
                    ex_date_ns,
                    factor: if factor.is_nan() { 1.0 } else { factor },
                });
                if pending.is_empty() {
                    Step::Ready
                } else {
                    Step::NextFactor
                }
            }
        }
    }
}

struct RowLookup<'a> {
    mirror: &'a Mirror,
    market: &'a Market,
    candidate: &'a Layer,
}

impl RowLookup<'_> {
    fn row(&self, key: &SeriesKey, id: i64) -> Option<(u64, Cow<'_, [u64]>)> {
        if let Some((valid, values)) = self.mirror.series.get(key).and_then(|s| s.rows.get(&id)) {
            return Some((*valid, Cow::Borrowed(values)));
        }
        self.market
            .live_row(self.candidate, key, id)
            .map(|(valid, values)| (valid, Cow::Owned(values)))
    }

    fn binding(&self, key: &SeriesKey, leg: &Symbol, main: i64) -> Option<i64> {
        self.mirror
            .series
            .get(key)?
            .binding
            .get(leg)?
            .get(&main)
            .copied()
    }

    fn last_id(&self, key: &SeriesKey) -> Option<Option<i64>> {
        self.mirror
            .series
            .get(key)
            .and_then(|s| s.last_id)
            .or_else(|| self.market.live_last_id(self.candidate, key))
    }
}

fn chart_id(nonce: &str, n: u64) -> String {
    format!("TQRS_hist_{nonce}_{n}")
}

impl RequestBook {
    fn pending_history(&self) -> impl Iterator<Item = (&RequestId, &Collector)> {
        self.entries
            .iter()
            .filter(|(_, e)| matches!(e.outcome, Outcome::Pending))
            .filter_map(|(id, e)| e.history.as_ref().map(|c| (id, c)))
    }

    fn new_chart(&mut self, nonce: &str) -> String {
        self.next_chart += 1;
        chart_id(nonce, self.next_chart)
    }

    pub(crate) fn reset_mirror(&mut self) {
        let keys: Vec<SeriesKey> = self
            .pending_history()
            .flat_map(|(_, c)| std::iter::once(c.key.clone()).chain(c.legs.iter().cloned()))
            .collect();
        self.mirror.reset(keys.into_iter());
    }

    pub(crate) fn history_diagnostics(&self) -> (usize, usize, usize) {
        let buffered = self
            .entries
            .values()
            .filter_map(|e| e.history.as_ref())
            .map(|c| c.out.len())
            .sum();
        let open = self.pending_history().filter(|(_, c)| c.sent).count();
        (buffered, open, self.mirror.rows)
    }

    fn begin_collector(
        &mut self,
        options: &CoreOptions,
        key: SeriesKey,
        view_width: usize,
        goal: Goal,
    ) -> Result<RequestId> {
        self.begin_aligned_collector(options, key, Vec::new(), view_width, goal)
    }

    fn begin_aligned_collector(
        &mut self,
        options: &CoreOptions,
        key: SeriesKey,
        legs: Vec<SeriesKey>,
        view_width: usize,
        goal: Goal,
    ) -> Result<RequestId> {
        if self.pending() >= options.max_pending_requests {
            return Err(Error::ResourceExhausted(format!(
                "在途请求已有 {} 个",
                options.max_pending_requests
            )));
        }
        if self.pending_history().count() >= options.max_history_requests {
            return Err(Error::ResourceExhausted(format!(
                "在途历史请求已有 {} 个",
                options.max_history_requests
            )));
        }
        if self.mirror.lost.contains(&key) {
            return Err(Error::ResourceExhausted(format!(
                "本连接上 {key:?} 已收到的行因超过上限被丢弃，重连之后才能再请求"
            )));
        }
        let id = self.alloc();
        let chart = self.new_chart(&options.session_nonce);
        for k in std::iter::once(&key).chain(&legs) {
            self.mirror.series.entry(k.clone()).or_default();
        }
        let mut collector = Collector::new(key, chart, view_width, goal);
        collector.leg_out = legs.iter().map(|k| Rows::new(kinds(k).len())).collect();
        collector.legs = legs;
        if !collector.legs.is_empty() {
            collector.restart();
        }
        self.entries.insert(id, Entry::history(collector));
        Ok(id)
    }

    pub(crate) fn apply_history(
        &mut self,
        txn: HistoryTxn,
        market: &Market,
        candidate: &Layer,
        options: &CoreOptions,
    ) {
        for (key, edit) in txn.series {
            self.mirror.apply(&key, edit);
        }
        for (name, node) in txn.charts {
            let owner = self
                .entries
                .values_mut()
                .filter(|e| matches!(e.outcome, Outcome::Pending))
                .filter_map(|e| e.history.as_mut())
                .find(|c| c.sent && c.chart_id == name);
            if let Some(c) = owner {
                match node {
                    Node::Null => c.chart = None,
                    node => merge(&mut c.chart, node),
                }
            }
        }
        let ids: Vec<RequestId> = self.pending_history().map(|(id, _)| *id).collect();
        for id in ids {
            let lookup = RowLookup {
                mirror: &self.mirror,
                market,
                candidate,
            };
            let c = self
                .entries
                .get_mut(&id)
                .and_then(|e| e.history.as_mut())
                .expect("上面取自在途请求");
            let (step, collected) = c.advance(&lookup, options.max_history_rows);
            let key = c.key.clone();
            match step {
                Step::Wait => {}
                Step::Ready => self.finish(id, Outcome::Ready(Payload::History)),
                Step::Fail(e) => self.finish(id, Outcome::Failed(e)),
                Step::NextFactor => {
                    self.clears.push(c.clear_packet());
                    self.next_chart += 1;
                    c.chart_id = chart_id(&options.session_nonce, self.next_chart);
                    c.restart();
                }
            }
            self.mirror.note_collected(&key, collected);
        }
        if self.mirror.rows > options.max_history_rows
            && !self.mirror.evict_collected(options.max_history_rows)
        {
            self.drop_mirror(options);
        }
    }

    fn drop_mirror(&mut self, options: &CoreOptions) {
        let ids: Vec<RequestId> = self.pending_history().map(|(id, _)| *id).collect();
        for id in ids {
            self.finish(
                id,
                Outcome::Failed(Error::ResourceExhausted(format!(
                    "本连接已收到的历史行超过 {} 行",
                    options.max_history_rows
                ))),
            );
        }
        let keys: Vec<SeriesKey> = self.mirror.series.drain().map(|(k, _)| k).collect();
        self.mirror.lost.extend(keys);
        self.mirror.rows = 0;
    }

    fn history_entry<T: SeriesSchema>(&self, id: RequestId) -> Result<&Entry> {
        let entry = self
            .entries
            .get(&id)
            .ok_or_else(|| Error::InvalidRequest(format!("请求 {id:?} 不存在或已释放")))?;
        let Some(c) = entry
            .history
            .as_ref()
            .filter(|c| matches!(c.goal, Goal::Rows { .. }))
        else {
            return invalid(format!("请求 {id:?} 不是历史数据请求"));
        };
        if matches!(c.key, SeriesKey::Tick(_)) != (T::NAME == "Tick") {
            return invalid(format!("请求 {id:?} 的行类型不是 {}", T::NAME));
        }
        Ok(entry)
    }

    fn take_failed(&mut self, id: RequestId) -> Error {
        match self.entries.remove(&id).expect("调用方已确认").outcome {
            Outcome::Failed(e) => e,
            _ => unreachable!("调用方已确认"),
        }
    }
}

impl TqCore {
    pub fn begin_history(&mut self, request: HistoryRequest) -> Result<RequestId> {
        self.ensure_open()?;
        if self.backtest.is_some() {
            return Err(Error::InvalidRequest("回测模式下不支持历史数据请求".into()));
        }
        request.check()?;
        let goal = Goal::Rows {
            start_ns: request.start_ns,
            end_ns: request.end_ns,
        };
        let width = self.options.history_view_width;
        self.requests
            .begin_collector(&self.options, request.key(), width, goal)
    }

    fn collector_mut(&mut self, id: RequestId) -> &mut Collector {
        self.requests
            .entries
            .get_mut(&id)
            .and_then(|e| e.history.as_mut())
            .expect("调用方已核对")
    }

    pub fn take_history_page<T: SeriesSchema>(
        &mut self,
        id: RequestId,
    ) -> Result<Option<HistoryPage<T>>> {
        self.requests.history_entry::<T>(id)?;
        Ok(self.take_history_rows(id)?.map(|rows| HistoryPage {
            slice: HistorySlice::new(rows),
        }))
    }

    pub fn take_history<T: SeriesSchema>(&mut self, id: RequestId) -> Result<HistorySlice<T>> {
        self.requests.history_entry::<T>(id)?;
        self.take_history_all(id).map(HistorySlice::new)
    }

    pub(crate) fn take_history_rows(&mut self, id: RequestId) -> Result<Option<Rows>> {
        match self.requests.entries.get(&id).map(|e| &e.outcome) {
            Some(Outcome::Failed(_)) => return Err(self.requests.take_failed(id)),
            Some(Outcome::Cancelled) => return invalid(format!("请求 {id:?} 已取消")),
            _ => {}
        }
        let c = self.collector_mut(id);
        Ok((c.out.len() > 0).then(|| c.out.take()))
    }

    pub(crate) fn take_history_all(&mut self, id: RequestId) -> Result<Rows> {
        match self.requests.entries.get(&id).map(|e| &e.outcome) {
            Some(Outcome::Pending) => return invalid(format!("请求 {id:?} 尚未完成")),
            Some(Outcome::Cancelled) => return invalid(format!("请求 {id:?} 已取消")),
            Some(Outcome::Failed(_)) => return Err(self.requests.take_failed(id)),
            _ => {}
        }
        let entry = self.requests.entries.remove(&id).expect("上面已确认");
        let mut c = entry.history.expect("上面已确认");
        Ok(c.out.take())
    }

    pub fn begin_history_factors(
        &mut self,
        symbol: &Symbol,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<RequestId> {
        self.ensure_open()?;
        if self.market.metadata_readiness(symbol)? != Readiness::Ready {
            return invalid(format!("{symbol} 的合约信息尚未就绪"));
        }
        let quote = self
            .published_quote(symbol)
            .unwrap_or_else(|| crate::model::Quote::placeholder(symbol.clone()));
        let table = DividendTable::parse(&quote.stock_dividend_ratio, &quote.cash_dividend_ratio)?;
        let pending: VecDeque<(i64, f64, f64)> = table
            .rows()
            .iter()
            .filter(|(date, _, _)| start_ns < *date && *date <= end_ns)
            .copied()
            .collect();
        let empty = pending.is_empty();
        let goal = Goal::Factors {
            pending,
            done: Vec::new(),
        };
        let id =
            self.requests
                .begin_collector(&self.options, series_key(symbol, DAY_NS), 2, goal)?;
        if empty {
            self.requests.finish(id, Outcome::Ready(Payload::History));
        }
        Ok(id)
    }

    pub fn take_history_factors(&mut self, id: RequestId) -> Result<Vec<HistoryFactor>> {
        let entry = self
            .requests
            .entries
            .get(&id)
            .ok_or_else(|| Error::InvalidRequest(format!("请求 {id:?} 不存在或已释放")))?;
        if !entry
            .history
            .as_ref()
            .is_some_and(|c| matches!(c.goal, Goal::Factors { .. }))
        {
            return invalid(format!("请求 {id:?} 不是复权因子请求"));
        }
        match entry.outcome {
            Outcome::Pending => return invalid(format!("请求 {id:?} 尚未完成")),
            Outcome::Cancelled => return invalid(format!("请求 {id:?} 已取消")),
            Outcome::Failed(_) => return Err(self.requests.take_failed(id)),
            Outcome::Ready(_) => {}
        }
        let entry = self.requests.entries.remove(&id).expect("上面已确认");
        match entry.history.expect("上面已确认").goal {
            Goal::Factors { done, .. } => Ok(done),
            Goal::Rows { .. } => unreachable!("上面已确认"),
        }
    }
}

impl Entry {
    fn history(collector: Collector) -> Self {
        Entry {
            kind: RequestKind::History,
            source: Some(ConnectionSource::Market),
            resent: false,
            resend: false,
            graphql: None,
            http: None,
            history: Some(collector),
            preview: None,
            statement_day: None,
            outcome: Outcome::Pending,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlignedHistoryRequest {
    pub symbols: Vec<Symbol>,
    pub duration_ns: i64,
    pub start_ns: i64,
    pub end_ns: i64,
}

pub struct AlignedHistoryPage {
    main: HistorySlice<crate::model::Kline>,
    legs: Vec<HistorySlice<crate::model::Kline>>,
    index: Vec<Vec<Option<usize>>>,
}

impl AlignedHistoryPage {
    pub fn len(&self) -> usize {
        self.main.len()
    }
    pub fn is_empty(&self) -> bool {
        self.main.is_empty()
    }
    pub fn row_id(&self, index: usize) -> i64 {
        self.main.row_id(index)
    }
    pub fn row(&self, index: usize, leg: usize) -> Option<crate::model::Kline> {
        if leg == 0 {
            return Some(self.main.row(index));
        }
        self.index[index][leg - 1].map(|j| self.legs[leg - 1].row(j))
    }
    pub fn leg_row_id(&self, index: usize, leg: usize) -> Option<i64> {
        self.index[index][leg - 1].map(|j| self.legs[leg - 1].row_id(j))
    }
}

impl TqCore {
    pub fn begin_aligned_history(&mut self, request: AlignedHistoryRequest) -> Result<RequestId> {
        self.ensure_open()?;
        if self.backtest.is_some() {
            return Err(Error::InvalidRequest("回测模式下不支持历史数据请求".into()));
        }
        if request.symbols.len() < 2
            || request.duration_ns <= 0
            || request.start_ns >= request.end_ns
        {
            return invalid("多合约历史请求需要至少两个合约、周期大于 0、起始时间早于结束时间");
        }
        let keys: Vec<SeriesKey> = request
            .symbols
            .iter()
            .map(|s| series_key(s, request.duration_ns))
            .collect();
        let goal = Goal::Rows {
            start_ns: request.start_ns,
            end_ns: request.end_ns,
        };
        let width = self.options.history_view_width;
        self.requests.begin_aligned_collector(
            &self.options,
            keys[0].clone(),
            keys[1..].to_vec(),
            width,
            goal,
        )
    }

    pub fn take_aligned_history_page(
        &mut self,
        id: RequestId,
    ) -> Result<Option<AlignedHistoryPage>> {
        match self.requests.entries.get(&id) {
            Some(e) if e.history.as_ref().is_some_and(|c| !c.legs.is_empty()) => {}
            _ => return invalid(format!("请求 {id:?} 不是多合约历史请求")),
        }
        let done = matches!(self.requests.entries[&id].outcome, Outcome::Ready(_));
        let Some(main) = self.take_history_rows(id)? else {
            if done {
                self.requests.entries.remove(&id);
            }
            return Ok(None);
        };
        let c = self.collector_mut(id);
        let legs = c
            .leg_out
            .iter_mut()
            .map(|r| HistorySlice::new(r.take()))
            .collect();
        let index = std::mem::take(&mut c.leg_index);
        Ok(Some(AlignedHistoryPage {
            main: HistorySlice::new(main),
            legs,
            index,
        }))
    }
}
