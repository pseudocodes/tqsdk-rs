use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::model::{Error, Result, TradingDay};
use crate::query::ContinuousTable;

mod history;
pub(crate) mod minute;
use minute::{Bar, Minute, MinuteBatch};

const DAY_NS: i64 = 86_400_000_000_000;
pub(crate) const MINUTE_NS: i64 = 60_000_000_000;
const EPOCH_1990_NS: i64 = 631_123_200_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BacktestSpec {
    pub start_ns: i64,
    pub end_ns: i64,
}

impl BacktestSpec {
    pub fn from_trading_days(start: TradingDay, end: TradingDay) -> Result<Self> {
        Self::from_instants(
            trading_day_start_time(day_ns(start)),
            day_ns(end) + 64_799_999_999_999,
        )
    }

    pub fn from_instants(start_ns: i64, end_ns: i64) -> Result<Self> {
        if start_ns > end_ns {
            return Err(Error::InvalidRequest(format!(
                "回测起点 {start_ns} 晚于终点 {end_ns}"
            )));
        }
        Ok(Self { start_ns, end_ns })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BacktestPhase {
    Preparing,
    Running,
    Finalizing,
    Finished,
    Failed,
}

#[derive(Clone, Debug)]
pub struct BacktestStatus {
    pub phase: BacktestPhase,
    pub spec: BacktestSpec,
    pub current_ns: i64,
    pub cursors_total: usize,
    pub cursors_active: usize,
    pub cursors_loading: usize,
    pub batches_admitted: u64,
    pub rows_buffered: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BacktestStep {
    Admitted,
    NeedData,
    Idle,
    Finished,
}

pub(crate) fn calendar_days(
    holidays: &crate::query::HolidayTable,
    spec: BacktestSpec,
) -> Result<Vec<i64>> {
    let (start, end) = (
        crate::core::trading_day(spec.start_ns),
        crate::core::trading_day(spec.end_ns),
    );
    Ok(holidays
        .trading_days(start, end)?
        .into_iter()
        .map(day_ns)
        .collect())
}

pub(crate) fn day_ns(day: TradingDay) -> i64 {
    let v = day.yyyymmdd() as i64;
    crate::protocol::days_from_civil(v / 10000, v / 100 % 100, v % 100) * DAY_NS
        - 8 * 3_600_000_000_000
}

pub(crate) fn trading_day_start_time(trading_day_ns: i64) -> i64 {
    let mut start = trading_day_ns - 21_600_000_000_000;
    let week_day = (start - EPOCH_1990_NS).div_euclid(DAY_NS).rem_euclid(7);
    if week_day >= 5 {
        start -= DAY_NS * (week_day - 4);
    }
    start
}

pub(crate) fn trading_day_end_time(trading_day_ns: i64) -> i64 {
    trading_day_ns + 64_799_999_999_999
}

pub(crate) fn cst_text(ns: i64) -> String {
    let micro = ns.div_euclid(1000) + 8 * 3_600_000_000;
    let secs = micro.div_euclid(1_000_000);
    let (y, m, d) = crate::protocol::civil_from_days(secs.div_euclid(86_400));
    let rest = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:06}",
        rest / 3600,
        rest / 60 % 60,
        rest % 60,
        micro.rem_euclid(1_000_000)
    )
}

fn merge(target: &mut Value, diff: &Value) {
    let (Some(t), Some(d)) = (target.as_object_mut(), diff.as_object()) else {
        *target = diff.clone();
        return;
    };
    for (k, v) in d {
        if v.is_null() {
            t.remove(k);
        } else if v.is_object() && t.get(k).is_some_and(Value::is_object) {
            merge(t.get_mut(k).expect("刚确认"), v);
        } else {
            t.insert(k.clone(), v.clone());
        }
    }
}

fn path<'a>(root: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().try_fold(root, |v, k| v.get(*k))
}

fn int(v: Option<&Value>) -> Option<i64> {
    v.and_then(|v| v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)))
}

fn num(v: f64) -> Value {
    serde_json::Number::from_f64(v).map_or_else(|| Value::String("-".into()), Value::Number)
}

fn f(v: Option<&Value>) -> f64 {
    v.and_then(Value::as_f64).unwrap_or(f64::NAN)
}

#[derive(Clone, Debug)]
struct Event {
    timestamp: i64,
    diff: EventDiff,
    item: Option<Value>,
    when: When,
}

#[derive(Clone, Debug)]
enum EventDiff {
    Ready(Value),
    Minute(Bar),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum When {
    Tick,
    Open,
    Close,
}

#[derive(Clone, Debug)]
enum GenState {
    Waiting,
    Reading {
        right_id: i64,
        last_id: i64,
    },
    MinuteClose {
        right_id: i64,
        last_id: i64,
        row: minute::Row,
    },
    Close {
        right_id: i64,
        last_id: i64,
        item: Value,
    },
    Done,
}

#[derive(Clone, Debug)]
struct Cursor {
    ins: String,
    dur: i64,
    charts: Arc<CursorCharts>,
    current_id: Option<i64>,
    state: GenState,
    head: Option<Event>,
    finished: bool,
}

#[derive(Clone, Debug)]
struct CursorCharts {
    ids: BTreeSet<String>,
    a: String,
    b: String,
    info: Value,
}

#[derive(Clone, Debug, Default)]
struct QuoteState {
    min_duration: i64,
    sended_init_quote: bool,
}

#[derive(Clone, Debug)]
struct Helper {
    key: (String, i64),
    timestamp: i64,
    item: Option<Value>,
    when: When,
    is_before_current_dt: bool,
}

#[derive(Clone, Debug)]
struct Batch {
    keep_current: bool,
    helpers: Vec<Helper>,
    fetching: Option<(String, i64)>,
}

#[derive(Clone, Debug)]
enum Op {
    EnsureQuery {
        query_id: String,
        query: String,
    },
    EnsureSymbols(Vec<String>),
    WaitSymbols(Vec<String>),
    EnsureQuote(String),
    EnsureSerial {
        ins: String,
        dur: i64,
        chart_id: Option<String>,
    },
    Fetch((String, i64)),
    Peek,
    SendDiff,
}

#[derive(Clone, Debug)]
struct Timeline {
    current_dt: i64,
    trading_day: i64,
    trading_day_start: i64,
    trading_day_end: i64,
    cursors: Vec<Cursor>,
    quotes: HashMap<String, QuoteState>,
    had_any_generator: bool,
    diffs: Vec<Value>,
    ops: VecDeque<Op>,
    pending_peek: bool,
    batch: Option<Batch>,
    is_first_send: bool,
    chart_seq: u64,
    sent_to_api: Vec<((String, i64), RangeSet)>,
    send_count: u64,
}

type RangeSet = Vec<(i64, i64)>;

fn range_union(rs: &mut RangeSet, (start, end): (i64, i64)) {
    if let Some(last) = rs.last_mut()
        && last.0 <= start
        && start <= last.1
    {
        last.1 = last.1.max(end);
        return;
    }
    let mut merged = (start, end);
    let mut out = Vec::with_capacity(rs.len() + 1);
    for &(a, b) in rs.iter() {
        if b < merged.0 || a > merged.1 {
            out.push((a, b));
        } else {
            merged = (merged.0.min(a), merged.1.max(b));
        }
    }
    let at = out.partition_point(|r| r.0 < merged.0);
    out.insert(at, merged);
    *rs = out;
}

fn range_difference(a: &RangeSet, b: &RangeSet) -> RangeSet {
    let mut out = Vec::new();
    for &(start, end) in a {
        let mut cursor = start;
        for &(bs, be) in b.iter().filter(|r| r.1 > start && r.0 < end) {
            if bs > cursor {
                out.push((cursor, bs));
            }
            cursor = cursor.max(be);
        }
        if cursor < end {
            out.push((cursor, end));
        }
    }
    out
}

pub(crate) enum Prepared {
    Prefetch,
    Finished,
    Minute(MinuteBatch),
    NeedData,
    Idle,
    Batch {
        packet: Value,
        report: bool,
        finishing: bool,
    },
}

#[derive(Clone, Debug, Default)]
struct Info {
    price_tick: Option<f64>,
    expire_datetime: Option<f64>,
    class: Option<String>,
    cash_dividend_ratio: Option<Value>,
    stock_dividend_ratio: Option<Value>,
}

#[derive(Clone, Debug)]
enum Dividend {
    Pending,
    Failed,
    Records(Vec<crate::query::DividendRecord>),
}

pub(crate) struct BacktestDriver {
    spec: BacktestSpec,
    nonce: String,
    view_width: i64,
    max_cursors: usize,
    max_batch_rows: usize,
    pub(crate) phase: BacktestPhase,
    store: Value,
    minutes: history::MinutePages,
    infos: HashMap<String, Info>,
    info_order: Vec<String>,
    tl: Timeline,
    saved: Option<Timeline>,
    md_out: Vec<Value>,
    pending_queries: Vec<Value>,
    reserved: Vec<(String, i64)>,
    query_seq: u64,
    cont: Option<(Vec<i64>, ContinuousTable)>,
    snapshot_sent: bool,
    host_pending: bool,
    pub(crate) batches_admitted: u64,
    pub(crate) pages_received: u64,
    pub(crate) events_generated: u64,
    pub(crate) stale_pages: u64,
    stocks: Vec<(String, Dividend)>,
    dividend_out: Vec<Vec<String>>,
}

impl BacktestDriver {
    pub(crate) fn new(
        spec: BacktestSpec,
        nonce: &str,
        view_width: usize,
        max_cursors: usize,
        max_batch_rows: usize,
    ) -> Self {
        let trading_day = crate::core::trading_day_start_ns(spec.start_ns);
        Self {
            spec,
            nonce: nonce.to_owned(),
            view_width: view_width as i64,
            max_cursors,
            max_batch_rows,
            phase: BacktestPhase::Preparing,
            store: json!({}),
            minutes: history::MinutePages::default(),
            infos: HashMap::new(),
            info_order: Vec::new(),
            tl: Timeline {
                current_dt: spec.start_ns,
                trading_day,
                trading_day_start: trading_day_start_time(trading_day),
                trading_day_end: trading_day_end_time(trading_day),
                cursors: Vec::new(),
                quotes: HashMap::new(),
                had_any_generator: false,
                diffs: Vec::new(),
                ops: VecDeque::new(),
                pending_peek: false,
                batch: None,
                is_first_send: true,
                chart_seq: 0,
                sent_to_api: Vec::new(),
                send_count: 0,
            },
            saved: None,
            md_out: vec![json!({"aid": "peek_message"})],
            pending_queries: Vec::new(),
            reserved: Vec::new(),
            query_seq: 0,
            cont: None,
            snapshot_sent: false,
            host_pending: false,
            batches_admitted: 0,
            pages_received: 0,
            events_generated: 0,
            stale_pages: 0,
            stocks: Vec::new(),
            dividend_out: Vec::new(),
        }
    }

    pub(crate) fn spec(&self) -> BacktestSpec {
        self.spec
    }

    pub(crate) fn current_ns(&self) -> i64 {
        self.tl.current_dt
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn seek_before_first_order(&mut self, id: i64) -> Option<()> {
        if self.saved.is_some()
            || self.tl.batch.is_some()
            || !self.tl.diffs.is_empty()
            || !self.tl.ops.is_empty()
            || self.tl.pending_peek
        {
            return None;
        }
        let [cursor] = self.tl.cursors.as_mut_slice() else {
            return None;
        };
        if cursor.finished
            || cursor.dur != MINUTE_NS
            || cursor.current_id? >= id
            || cursor.head.as_ref()?.when != When::Close
        {
            return None;
        }
        *Arc::make_mut(&mut cursor.charts)
            .info
            .get_mut("left_kline_id")? = Value::from(id);
        cursor.current_id = Some(id);
        cursor.head = None;
        cursor.state = GenState::Waiting;
        self.md_out.push(cursor.charts.info.clone());
        Some(())
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn replay_tick(&self, symbol: &str, last_ns: i64) -> Option<f64> {
        let [cursor] = self.tl.cursors.as_slice() else {
            return None;
        };
        let (days, table) = self.cont.as_ref()?;
        if cursor.ins != symbol
            || cursor.dur != MINUTE_NS
            || crate::core::trading_day_start_ns(last_ns) > *days.last()?
            || !self.stocks.is_empty()
            || !self.pending_queries.is_empty()
            || self
                .infos
                .values()
                .any(|info| info.class.as_deref() == Some("STOCK"))
        {
            return None;
        }
        let limits = crate::core::CoreOptions::default();
        let mut budget = limits.max_packet_bytes.checked_sub(1 << 20)?;
        for (cont, switches) in table.entries() {
            let longest = switches
                .iter()
                .map(|(_, s)| s.as_str().len())
                .max()
                .unwrap_or(0);
            if longest > limits.max_string_bytes {
                return None;
            }
            budget = budget.checked_sub(64 + 6 * (cont.as_str().len() + longest))?;
        }
        for key in self.infos.keys() {
            budget = budget.checked_sub(32 + 6 * key.len())?;
        }
        self.infos
            .get(symbol)?
            .price_tick
            .filter(|v| v.is_finite() && *v > 0.0)
    }

    pub(crate) fn status(&self) -> BacktestStatus {
        let rows = count_rows(&self.store) + self.minutes.len();
        BacktestStatus {
            phase: self.phase,
            spec: self.spec,
            current_ns: self.tl.current_dt,
            cursors_total: self.tl.cursors.len(),
            cursors_active: self.tl.cursors.iter().filter(|c| !c.finished).count(),
            cursors_loading: self
                .tl
                .cursors
                .iter()
                .filter(|c| !c.finished && c.head.is_none())
                .count(),
            batches_admitted: self.batches_admitted,
            rows_buffered: rows,
        }
    }

    pub(crate) fn set_continuous(&mut self, days: Vec<i64>, table: ContinuousTable) {
        self.cont = Some((days, table));
    }

    pub(crate) fn trading_day_start(&self) -> i64 {
        self.tl.trading_day_start
    }

    pub(crate) fn can_prefetch(&self) -> bool {
        let Some((page, prefix)) = self.md_out.split_last() else {
            return false;
        };
        page["aid"] == "set_chart"
            && page.get("left_kline_id").is_some()
            && page["ins_list"].as_str().is_some_and(|s| !s.is_empty())
            && prefix.iter().all(|p| p["aid"] == "peek_message")
    }

    pub(crate) fn take_md_packets(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.md_out)
    }

    pub(crate) fn on_api_packet(&mut self, pack: Value) {
        let tl = &mut self.tl;
        match pack["aid"].as_str() {
            Some("ins_query") => {
                let query = pack["query"].as_str().unwrap_or_default().to_owned();
                let query_id = pack["query_id"].as_str().unwrap_or_default().to_owned();
                self.send_query(pack);
                let tl = &mut self.tl;
                if !query.is_empty() {
                    tl.ops.push_back(Op::EnsureQuery { query_id, query });
                }
                tl.ops.push_back(Op::SendDiff);
            }
            Some("subscribe_quote") => {
                let list = pack["ins_list"].as_str().unwrap_or_default().to_owned();
                tl.diffs.push(json!({"ins_list": list}));
                let symbols: Vec<String> = list.split(',').map(str::to_owned).collect();
                tl.ops.push_back(Op::EnsureSymbols(symbols.clone()));
                tl.ops.extend(symbols.into_iter().map(Op::EnsureQuote));
                tl.ops.push_back(Op::SendDiff);
            }
            Some("set_chart") => {
                let chart_id = pack["chart_id"].as_str().unwrap_or_default().to_owned();
                let ins = pack["ins_list"].as_str().unwrap_or_default().to_owned();
                if ins.is_empty() {
                    tl.diffs.push(json!({"charts": {chart_id: null}}));
                } else {
                    let dur = int(pack.get("duration")).unwrap_or(0);
                    tl.diffs.push(json!({"charts": {chart_id.clone(): {
                        "left_id": -1, "right_id": -1, "ready": true, "more_data": false, "state": pack}}}));
                    tl.ops.push_back(Op::EnsureSerial {
                        ins,
                        dur,
                        chart_id: Some(chart_id),
                    });
                }
                tl.ops.push_back(Op::SendDiff);
            }
            Some("peek_message") => self.on_peek(),
            _ => self.md_out.push(pack),
        }
    }

    pub(crate) fn on_peek(&mut self) {
        self.tl.ops.push_back(Op::Peek);
        self.tl.ops.push_back(Op::SendDiff);
    }

    pub(crate) fn reserve(&mut self, ins: &str, dur: i64) -> Result<()> {
        if self.reserved.iter().any(|(i, d)| i == ins && *d == dur) {
            return Ok(());
        }
        if self.reserved.len() >= self.max_cursors {
            return Err(Error::ResourceExhausted(format!(
                "回测游标已有 {} 个",
                self.max_cursors
            )));
        }
        self.reserved.push((ins.to_owned(), dur));
        Ok(())
    }

    pub(crate) fn reserve_quote(&mut self, symbol: &str) -> Result<()> {
        let covered = self
            .reserved
            .iter()
            .any(|(i, d)| i.split(',').next() == Some(symbol) && *d <= MINUTE_NS);
        if covered {
            Ok(())
        } else {
            self.reserve(symbol, MINUTE_NS)
        }
    }

    fn send_query(&mut self, pack: Value) {
        let id = pack["query_id"].clone();
        self.pending_queries.retain(|q| q["query_id"] != id);
        if pack["query"].as_str().is_some_and(|q| !q.is_empty()) {
            self.pending_queries.push(pack.clone());
        }
        self.md_out.push(pack);
    }

    pub(crate) fn connection_closed(&mut self) {
        self.md_out.clear();
    }

    pub(crate) fn connection_opened(&mut self) {
        self.md_out = vec![json!({"aid": "peek_message"})];
        self.md_out.extend(self.pending_queries.iter().cloned());
        let pages = self
            .tl
            .cursors
            .iter()
            .filter(|c| !c.finished)
            .map(|c| c.charts.info.clone());
        self.md_out.extend(pages);
    }

    pub(crate) fn on_md_packet(&mut self, pack: crate::protocol::Node<'_>) -> Result<()> {
        use crate::protocol::Node;
        self.md_out.push(json!({"aid": "peek_message"}));
        if pack.get("aid").and_then(Node::as_str) != Some("rtn_data") {
            return Ok(());
        }
        let Node::Obj(fields) = pack else {
            unreachable!("已读取 aid")
        };
        let Some((_, Node::Arr(data))) = fields.into_iter().find(|(k, _)| k == "data") else {
            return Err(Error::Protocol("rtn_data 缺少数组字段 data".into()));
        };
        let mut recv_quotes = false;
        for mut element in data {
            self.minutes.collect(&mut self.store, &mut element);
            let d = Value::from(element);
            for id in d
                .get("charts")
                .and_then(Value::as_object)
                .into_iter()
                .flat_map(|c| c.keys())
            {
                let live = self
                    .tl
                    .cursors
                    .iter()
                    .any(|c| !c.finished && (c.charts.a == *id || c.charts.b == *id));
                if live {
                    self.pages_received += 1;
                } else {
                    self.stale_pages += 1;
                }
            }
            merge(&mut self.store, &d);
            let store = &self.store;
            self.pending_queries.retain(|q| {
                let id = q["query_id"].as_str().unwrap_or_default();
                path(store, &["symbols", id, "query"]) != Some(&q["query"])
            });
            if let Some(quotes) = d.get("quotes").and_then(Value::as_object) {
                let filtered = self.update_valid_quotes(quotes);
                self.tl.diffs.push(json!({"quotes": filtered}));
            }
            if let Some(symbols) = d
                .get("symbols")
                .filter(|s| s.as_object().is_some_and(|o| !o.is_empty()))
            {
                recv_quotes |= self.learn_infos(symbols);
                self.tl.diffs.push(json!({"symbols": symbols}));
            }
        }
        if recv_quotes {
            let new: Vec<String> = self
                .info_order
                .iter()
                .filter(|s| self.infos[*s].class.as_deref() == Some("STOCK"))
                .filter(|s| !self.stocks.iter().any(|(k, _)| k == *s))
                .cloned()
                .collect();
            if !new.is_empty() {
                self.stocks
                    .extend(new.iter().map(|s| (s.clone(), Dividend::Pending)));
                self.dividend_out.push(new);
            }
            if !self.stocks.is_empty() {
                self.tl.diffs.push(Value::Null);
            }
        }
        Ok(())
    }

    pub(crate) fn take_dividend_requests(&mut self) -> Vec<Vec<String>> {
        std::mem::take(&mut self.dividend_out)
    }

    pub(crate) fn dividends_ready(
        &mut self,
        symbols: &[String],
        records: Option<Vec<crate::query::DividendRecord>>,
    ) {
        for (s, state) in self.stocks.iter_mut().filter(|(s, _)| symbols.contains(s)) {
            *state = match &records {
                Some(all) => Dividend::Records(
                    all.iter()
                        .filter(|r| r.symbol.as_str() == s)
                        .cloned()
                        .collect(),
                ),
                None => Dividend::Failed,
            };
        }
    }

    fn dividend_quotes(&self) -> Value {
        let today = cst_text(self.tl.trading_day)[..10].replace('-', "");
        let mut quotes = Map::new();
        for (symbol, state) in &self.stocks {
            let lists = match state {
                Dividend::Records(records) => {
                    let pick = |value: fn(&crate::query::DividendRecord) -> f64| -> Vec<String> {
                        records
                            .iter()
                            .filter(|r| r.record_date <= today && value(r) > 0.0)
                            .map(|r| format!("{},{}", r.ex_date, py_float(value(r))))
                            .collect()
                    };
                    json!({"cash_dividend_ratio": pick(|r| r.cash), "stock_dividend_ratio": pick(|r| r.share)})
                }
                _ => {
                    let info = &self.infos[symbol];
                    json!({"cash_dividend_ratio": info.cash_dividend_ratio.clone().unwrap_or(json!([])),
                           "stock_dividend_ratio": info.stock_dividend_ratio.clone().unwrap_or(json!([]))})
                }
            };
            quotes.insert(symbol.clone(), lists);
        }
        Value::Object(quotes)
    }

    fn update_valid_quotes(&self, quotes: &Map<String, Value>) -> Value {
        let mut out = Map::new();
        for (symbol, quote) in quotes {
            let Some(q) = quote.as_object() else {
                out.insert(symbol.clone(), quote.clone());
                continue;
            };
            let mut q = q.clone();
            q.retain(|k, _| !invalid_quote_key(k));
            if symbol.starts_with("KQ.m") {
                q.remove("underlying_symbol");
            }
            if let Some(expire) = q
                .get("expire_datetime")
                .and_then(Value::as_f64)
                .filter(|e| *e != 0.0)
            {
                q.insert(
                    "expired".into(),
                    Value::Bool(expire * 1e9 <= self.tl.trading_day_start as f64),
                );
            }
            out.insert(symbol.clone(), Value::Object(q));
        }
        Value::Object(out)
    }

    fn learn_infos(&mut self, symbols: &Value) -> bool {
        let quote_queries = symbols
            .as_object()
            .into_iter()
            .flatten()
            .filter(|(id, _)| id.starts_with("TQRS_quote_") || id.starts_with("TQRS_btquote_"));
        let mut items = Vec::new();
        let mut table = Vec::new();
        for (_, node) in quote_queries {
            let listed = path(node, &["variables", "instrument_id"]).and_then(Value::as_array);
            if node
                .get("error")
                .is_some_and(|e| e.as_str().is_some_and(|t| !t.is_empty()))
                && let Some(listed) = listed
            {
                let symbols: Vec<&str> = listed.iter().filter_map(Value::as_str).collect();
                let all = symbols
                    .iter()
                    .all(|s| crate::market::expired_table().find(s).is_some());
                if all {
                    table.extend(
                        symbols
                            .iter()
                            .filter_map(|s| crate::market::expired_table().item(s, true)),
                    );
                }
                continue;
            }
            let lists = node.get("result").and_then(Value::as_object);
            for item in lists
                .into_iter()
                .flat_map(|l| l.values())
                .filter_map(Value::as_array)
                .flatten()
            {
                items.push(item);
                let edges = path(item, &["underlying", "edges"]).and_then(Value::as_array);
                items.extend(edges.into_iter().flatten().filter_map(|e| e.get("node")));
            }
        }
        let found = !items.is_empty() || !table.is_empty();
        for item in items.into_iter().chain(table.iter()) {
            let Some(id) = item["instrument_id"].as_str() else {
                continue;
            };
            if !self.infos.contains_key(id) {
                self.info_order.push(id.to_owned());
            }
            let info = self.infos.entry(id.to_owned()).or_default();
            if let Some(c) = item["class"].as_str() {
                info.class = Some(c.to_owned());
            }
            for (key, slot) in [
                ("cash_dividend_ratio", &mut info.cash_dividend_ratio),
                ("stock_dividend_ratio", &mut info.stock_dividend_ratio),
            ] {
                if let Some(v) = item.get(key).filter(|v| !v.is_null()) {
                    *slot = Some(v.clone());
                }
            }
            if let Some(t) = item["price_tick"].as_f64() {
                info.price_tick = Some(t);
            }
            if let Some(e) = item["expire_datetime"].as_f64().filter(|e| *e != 0.0) {
                info.expire_datetime = Some(e / 1e9);
            }
        }
        found
    }

    fn snapshot(&mut self) -> Result<()> {
        let quotes = self.cont_quotes()?;
        let time = self.backtest_time();
        self.tl.diffs.push(
            json!({"quotes": quotes, "ins_list": "", "mdhis_more_data": false,
                                  "_tqsdk_backtest": time["_tqsdk_backtest"]}),
        );
        self.snapshot_sent = true;
        self.phase = BacktestPhase::Running;
        Ok(())
    }

    fn cont_quotes(&self) -> Result<Value> {
        let (days, table) = self.cont.as_ref().expect("快照之前已取得主连表");
        let Some(&day) = days.iter().find(|d| **d >= self.tl.trading_day) else {
            return Err(Error::InvalidRequest(format!(
                "交易日 {} 不在回测区间的交易日历里",
                cst_text(self.tl.trading_day)
            )));
        };
        let day = crate::core::trading_day(day);
        let mut quotes = Map::new();
        for (cont, switches) in table.entries() {
            let at = switches.partition_point(|(d, _)| *d <= day);
            let underlying = if at == 0 {
                ""
            } else {
                switches[at - 1].1.as_str()
            };
            quotes.insert(cont.to_string(), json!({"underlying_symbol": underlying}));
        }
        Ok(Value::Object(quotes))
    }

    pub(crate) fn prepare(&mut self, host_pending: bool, prefetch: bool) -> Result<Prepared> {
        if self.saved.is_none() {
            self.saved = Some(self.tl.clone());
        }
        if !self.snapshot_sent {
            let ready = self.store.get("mdhis_more_data") == Some(&Value::Bool(false));
            if !ready || self.cont.is_none() {
                return Ok(Prepared::NeedData);
            }
            self.snapshot()?;
        }
        self.host_pending = host_pending;
        if self
            .stocks
            .iter()
            .any(|(_, d)| matches!(d, Dividend::Pending))
        {
            return Ok(Prepared::NeedData);
        }
        if self.tl.diffs.iter().any(Value::is_null) {
            let dividends = json!({"quotes": self.dividend_quotes()});
            for d in self.tl.diffs.iter_mut().filter(|d| d.is_null()) {
                *d = dividends.clone();
            }
        }
        let mut retried = false;
        loop {
            let Some(op) = self.tl.ops.front().cloned() else {
                if self.tl.pending_peek && !self.host_pending && !retried {
                    retried = true;
                    self.tl.ops.push_back(Op::SendDiff);
                    continue;
                }
                return Ok(Prepared::Idle);
            };
            if prefetch && matches!(op, Op::SendDiff) && self.can_prefetch() {
                return Ok(Prepared::Prefetch);
            }
            match self.run_op(op)? {
                Progress::Done => {
                    self.tl.ops.pop_front();
                }
                Progress::Replace(next) => {
                    *self.tl.ops.front_mut().expect("刚取出") = next;
                }
                Progress::Blocked => return Ok(Prepared::NeedData),
                Progress::Send(prepared) => {
                    self.tl.ops.pop_front();
                    return Ok(prepared);
                }
            }
        }
    }

    pub(crate) fn rollback(&mut self) {
        if let Some(saved) = self.saved.take() {
            self.tl = saved;
        }
    }

    pub(crate) fn committed(&mut self) {
        self.saved = None;
        self.batches_admitted += 1;
    }

    fn run_op(&mut self, op: Op) -> Result<Progress> {
        match op {
            Op::EnsureQuery { query_id, query } => {
                let answered = path(&self.store, &["symbols", &query_id, "query"])
                    .and_then(Value::as_str)
                    == Some(query.as_str());
                Ok(if answered {
                    Progress::Done
                } else {
                    Progress::Blocked
                })
            }
            Op::EnsureSymbols(symbols) => {
                let missing: Vec<String> = symbols
                    .iter()
                    .filter(|s| self.infos.get(*s).and_then(|i| i.price_tick).is_none())
                    .cloned()
                    .collect();
                if missing.is_empty() {
                    return Ok(Progress::Done);
                }
                let (single, batch): (Vec<&String>, Vec<&String>) = missing
                    .iter()
                    .partition(|s| crate::market::expired_table().find(s).is_some());
                let list: Vec<crate::model::Symbol> = batch
                    .iter()
                    .filter_map(|s| crate::model::Symbol::new(s.as_str()).ok())
                    .collect();
                if !list.is_empty() {
                    self.query_seq += 1;
                    self.send_query(json!({
                        "aid": "ins_query",
                        "query_id": format!("TQRS_btquote_{}_{}", self.nonce, self.query_seq),
                        "query": crate::market::quote_query(&list),
                    }));
                }
                for s in single {
                    self.query_seq += 1;
                    self.send_query(json!({
                        "aid": "ins_query",
                        "query_id": format!("TQRS_btquote_{}_{}", self.nonce, self.query_seq),
                        "query": crate::market::quote_query_variables(),
                        "variables": {"instrument_id": [s]},
                    }));
                }
                Ok(Progress::Replace(Op::WaitSymbols(missing)))
            }
            Op::WaitSymbols(symbols) => Ok(
                if symbols
                    .iter()
                    .all(|s| self.infos.get(s).and_then(|i| i.price_tick).is_some())
                {
                    Progress::Done
                } else {
                    Progress::Blocked
                },
            ),
            Op::EnsureQuote(symbol) => {
                let need = self
                    .tl
                    .quotes
                    .get(&symbol)
                    .is_none_or(|q| q.min_duration > MINUTE_NS);
                Ok(if need {
                    Progress::Replace(Op::EnsureSerial {
                        ins: symbol,
                        dur: MINUTE_NS,
                        chart_id: None,
                    })
                } else {
                    Progress::Done
                })
            }
            Op::EnsureSerial { ins, dur, chart_id } => {
                if let Some(c) = self
                    .tl
                    .cursors
                    .iter_mut()
                    .find(|c| c.ins == ins && c.dur == dur)
                {
                    if let Some(id) = chart_id {
                        Arc::make_mut(&mut c.charts).ids.insert(id);
                    }
                    return Ok(Progress::Done);
                }
                self.reserve(&ins, dur)?;
                let symbol = ins.split(',').next().unwrap_or_default().to_owned();
                let q = self.tl.quotes.entry(symbol).or_insert(QuoteState {
                    min_duration: dur,
                    sended_init_quote: false,
                });
                q.min_duration = q.min_duration.min(dur);
                self.new_cursor(ins.clone(), dur, chart_id);
                self.tl.had_any_generator = true;
                Ok(Progress::Replace(Op::Fetch((ins, dur))))
            }
            Op::Fetch(key) => Ok(if self.fetch(&key)? {
                Progress::Done
            } else {
                Progress::Blocked
            }),
            Op::Peek => {
                self.tl.pending_peek = true;
                Ok(Progress::Done)
            }
            Op::SendDiff => self.send_diff(),
        }
    }

    fn new_cursor(&mut self, ins: String, dur: i64, chart_id: Option<String>) {
        let mut name = || {
            self.tl.chart_seq += 1;
            format!("TQRS_bt_{}_{}", self.nonce, self.tl.chart_seq)
        };
        let (a, b) = (name(), name());
        let chart_info = json!({
            "aid": "set_chart",
            "chart_id": a,
            "ins_list": ins,
            "duration": dur,
            "view_width": self.view_width,
            "focus_datetime": self.tl.current_dt,
            "focus_position": self.view_width,
        });
        self.md_out.push(chart_info.clone());
        self.tl.cursors.push(Cursor {
            ins,
            dur,
            charts: Arc::new(CursorCharts {
                ids: chart_id.into_iter().collect(),
                a,
                b,
                info: chart_info,
            }),
            current_id: None,
            state: GenState::Waiting,
            head: None,
            finished: false,
        });
    }

    fn fetch(&mut self, key: &(String, i64)) -> Result<bool> {
        let i = self
            .tl
            .cursors
            .iter()
            .position(|c| c.ins == key.0 && c.dur == key.1)
            .expect("游标存在");
        self.fetch_at(i)
    }

    fn fetch_at(&mut self, i: usize) -> Result<bool> {
        if self.tl.cursors[i].finished || self.tl.cursors[i].head.is_some() {
            return Ok(true);
        }
        let current_dt = self.tl.current_dt;
        let (end, width) = (self.spec.end_ns, self.view_width);
        let mut out = Vec::new();
        let next = step_cursor(
            &mut self.tl.cursors[i],
            &self.store,
            &self.minutes,
            end,
            width,
            current_dt,
            &mut out,
        )?;
        self.md_out.extend(out);
        match next {
            Next::Pending => Ok(false),
            Next::Event(e) => {
                self.events_generated += 1;
                self.tl.cursors[i].head = Some(e);
                Ok(true)
            }
            Next::End => {
                self.tl.cursors[i].finished = true;
                Ok(true)
            }
        }
    }

    fn send_diff(&mut self) -> Result<Progress> {
        if !self.tl.pending_peek {
            return Ok(Progress::Done);
        }
        if self.tl.batch.is_none() {
            self.tl.batch = Some(Batch {
                keep_current: !self.tl.diffs.is_empty() || self.host_pending,
                helpers: Vec::new(),
                fetching: None,
            });
        }
        match self.generator_diffs()? {
            Gen::Minute(minute) => {
                self.tl.batch = None;
                self.tl.pending_peek = false;
                self.tl.send_count += 1;
                return Ok(Progress::Send(Prepared::Minute(minute)));
            }
            Gen::Blocked => return Ok(Progress::Blocked),
            Gen::Finished => {
                self.tl.batch = None;
                self.tl.pending_peek = false;
                self.phase = BacktestPhase::Finalizing;
                let packet = json!({"aid": "rtn_data", "data": [self.backtest_time()]});
                return Ok(Progress::Send(Prepared::Batch {
                    packet,
                    report: true,
                    finishing: true,
                }));
            }
            Gen::Done => {}
        }
        let batch = self.tl.batch.take().expect("上面建立");
        self.quote_diffs(&batch.helpers);
        if self.tl.diffs.is_empty() {
            return Ok(Progress::Done);
        }
        let time = self.backtest_time();
        self.tl.diffs.push(time);
        if self.tl.current_dt > self.tl.trading_day_end {
            self.tl.trading_day = crate::core::trading_day_start_ns(self.tl.current_dt);
            self.tl.trading_day_start = trading_day_start_time(self.tl.trading_day);
            self.tl.trading_day_end = trading_day_end_time(self.tl.trading_day);
            let conts = self.cont_quotes()?;
            self.tl.diffs.push(json!({"quotes": conts}));
            let dividends = self.dividend_quotes();
            self.tl.diffs.push(json!({"quotes": dividends}));
            let start = self.tl.trading_day_start as f64;
            let expired: Map<String, Value> = self
                .infos
                .iter()
                .map(|(k, v)| {
                    let e = v.expire_datetime.unwrap_or(f64::NAN);
                    (k.clone(), json!({"expired": e * 1e9 <= start}))
                })
                .collect();
            self.tl.diffs.push(json!({"quotes": expired}));
        }
        self.tl.send_count += 1;
        if self.tl.send_count > 10000 {
            self.tl.send_count = 0;
            let gc = self.gc_data();
            self.tl.diffs.push(gc);
        }
        let rows: usize = self.tl.diffs.iter().map(count_rows).sum();
        if rows > self.max_batch_rows {
            return Err(Error::ResourceExhausted(format!(
                "一批有 {rows} 行，超过上限 {}",
                self.max_batch_rows
            )));
        }
        let data = std::mem::take(&mut self.tl.diffs);
        self.tl.pending_peek = false;
        let report = self.tl.current_dt >= self.spec.end_ns;
        let mut packet = Map::new();
        packet.insert("aid".into(), Value::String("rtn_data".into()));
        packet.insert("data".into(), Value::Array(data));
        Ok(Progress::Send(Prepared::Batch {
            packet: Value::Object(packet),
            report,
            finishing: false,
        }))
    }

    fn sent_ranges(&mut self, symbol: &str, duration: i64) -> &mut RangeSet {
        let at = self
            .tl
            .sent_to_api
            .iter()
            .position(|(k, _)| k.0 == symbol && k.1 == duration)
            .unwrap_or_else(|| {
                self.tl
                    .sent_to_api
                    .push(((symbol.to_owned(), duration), Vec::new()));
                self.tl.sent_to_api.len() - 1
            });
        &mut self.tl.sent_to_api[at].1
    }

    fn record_sent(&mut self, diff: &Value) {
        let Some(klines) = diff.get("klines").and_then(Value::as_object) else {
            return;
        };
        for (symbol, durs) in klines {
            for (dur, serial) in durs.as_object().into_iter().flatten() {
                let ranges = self.sent_ranges(symbol, dur.parse::<i64>().unwrap_or_default());
                let ids = serial
                    .get("data")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten();
                for id in ids.filter_map(|(id, _)| id.parse::<i64>().ok()) {
                    range_union(ranges, (id, id + 1));
                }
            }
        }
    }

    fn gc_data(&mut self) -> Value {
        let mut need: Vec<((String, i64), RangeSet)> = Vec::new();
        let mut need_of = |key: (String, i64)| -> usize {
            match need.iter().position(|(k, _)| *k == key) {
                Some(at) => at,
                None => {
                    need.push((key, Vec::new()));
                    need.len() - 1
                }
            }
        };
        let mut wanted: Vec<(usize, (i64, i64))> = Vec::new();
        for c in self.tl.cursors.iter().filter(|c| c.dur != 0) {
            let symbols: Vec<&str> = c.ins.split(',').collect();
            let slots: Vec<usize> = symbols
                .iter()
                .map(|s| need_of((s.to_string(), c.dur)))
                .collect();
            let main = self
                .tl
                .sent_to_api
                .iter()
                .find(|(k, _)| k.0 == symbols[0] && k.1 == c.dur)
                .map(|(_, rs)| rs);
            let Some(&(_, end)) = main.and_then(|rs| rs.last()) else {
                continue;
            };
            let last_id = end - 1;
            wanted.push((slots[0], (last_id - 8963, last_id + 1)));
            let dur = c.dur.to_string();
            let binding = path(&self.store, &["klines", symbols[0], &dur, "binding"]);
            for (k, symbol) in symbols.iter().enumerate().skip(1) {
                let Some(map) = binding
                    .and_then(|b| b.get(*symbol))
                    .and_then(Value::as_object)
                else {
                    continue;
                };
                for i in last_id - 8963..=last_id {
                    if let Some(other) = map
                        .get(&i.to_string())
                        .and_then(Value::as_i64)
                        .filter(|o| *o != 0)
                    {
                        wanted.push((slots[k], (other, other + 1)));
                    }
                }
            }
        }
        for (slot, range) in wanted {
            range_union(&mut need[slot].1, range);
        }
        let mut klines = Map::new();
        for (key, sent) in &mut self.tl.sent_to_api {
            let keep = need
                .iter()
                .find(|(k, _)| k == key)
                .map_or(&[][..], |(_, rs)| rs);
            let gone = range_difference(sent, &keep.to_vec());
            *sent = range_difference(sent, &gone);
            let dur = key.1.to_string();
            let binding = path(&self.store, &["klines", &key.0, &dur, "binding"])
                .and_then(Value::as_object)
                .filter(|b| !b.is_empty());
            let mut data = Map::new();
            let mut bound: Map<String, Value> = binding
                .map(|b| b.keys().map(|s| (s.clone(), json!({}))).collect())
                .unwrap_or_default();
            for &(start, end) in &gone {
                for i in start..end {
                    data.insert(i.to_string(), Value::Null);
                    for v in bound.values_mut() {
                        v.as_object_mut()
                            .expect("上面建立")
                            .insert(i.to_string(), Value::Null);
                    }
                }
            }
            let mut serial = json!({"data": data});
            if binding.is_some() {
                serial["binding"] = Value::Object(bound);
            }
            let entry = klines.entry(key.0.clone()).or_insert_with(|| json!({}));
            entry[dur] = serial;
        }
        json!({"klines": klines})
    }

    fn backtest_time(&mut self) -> Value {
        if std::mem::take(&mut self.tl.is_first_send) {
            json!({"_tqsdk_backtest": {"start_dt": self.spec.start_ns, "current_dt": self.tl.current_dt,
                                       "end_dt": self.spec.end_ns}})
        } else {
            json!({"_tqsdk_backtest": {"current_dt": self.tl.current_dt}})
        }
    }

    fn generator_diffs(&mut self) -> Result<Gen> {
        let mut earlier: Vec<Minute> = Vec::new();
        loop {
            if let Some(key) = self.tl.batch.as_ref().and_then(|b| b.fetching.clone()) {
                if !self.fetch(&key)? {
                    return Ok(Gen::Blocked);
                }
                self.tl.batch.as_mut().expect("在准备").fetching = None;
            }
            if let Some(c) = self
                .tl
                .cursors
                .iter()
                .find(|c| !c.finished && c.head.is_none())
            {
                let key = (c.ins.clone(), c.dur);
                self.tl.batch.as_mut().expect("在准备").fetching = Some(key);
                continue;
            }
            let Some(i) = self
                .tl
                .cursors
                .iter()
                .enumerate()
                .filter(|(_, c)| !c.finished)
                .min_by_key(|(_, c)| c.head.as_ref().expect("上面确认").timestamp)
                .map(|(i, _)| i)
            else {
                break;
            };
            let timestamp = self.tl.cursors[i].head.as_ref().expect("有队首").timestamp;
            let is_before = timestamp < self.tl.current_dt;
            if timestamp > self.tl.current_dt {
                let keep = self.tl.batch.as_ref().expect("在准备").keep_current;
                if !self.tl.diffs.is_empty() || keep {
                    break;
                }
                self.tl.current_dt = timestamp;
            }
            let event = self.tl.cursors[i].head.take().expect("有队首");
            let key = (self.tl.cursors[i].ins.clone(), self.tl.cursors[i].dur);
            let (diff, item) = match event.diff {
                EventDiff::Ready(value) => (value, event.item),
                EventDiff::Minute(bar) => {
                    let raw = bar.row;
                    let tick = self
                        .infos
                        .get(&key.0)
                        .and_then(|info| info.price_tick)
                        .unwrap_or(f64::NAN);
                    let min = self.tl.quotes.get(&key.0).map_or(0, |q| q.min_duration);
                    let minute = Minute::new(
                        key.clone(),
                        min,
                        bar,
                        event.when,
                        timestamp,
                        self.view_width,
                        tick,
                    );
                    if self.tl.diffs.is_empty()
                        && !is_before
                        && !self.tl.is_first_send
                        && timestamp <= self.tl.trading_day_end
                        && timestamp < self.spec.end_ns
                        && self.tl.send_count < 10000
                        && earlier.len() < self.max_batch_rows
                        && min > 0
                        && minute.regular()
                        && earlier.first().is_none_or(|m| m.symbol == minute.symbol)
                        && self.fetch_at(i)?
                        && self.tl.cursors[i]
                            .head
                            .as_ref()
                            .is_none_or(|next| next.timestamp > timestamp)
                    {
                        if self
                            .tl
                            .cursors
                            .iter()
                            .any(|c| c.head.as_ref().is_some_and(|e| e.timestamp == timestamp))
                        {
                            earlier.push(minute);
                            continue;
                        }
                        let batch = MinuteBatch::finish(earlier, minute);
                        for m in batch.rows() {
                            range_union(self.sent_ranges(&m.symbol, m.duration), (m.id, m.id + 1));
                        }
                        self.tl
                            .quotes
                            .get_mut(&key.0)
                            .expect("已登记")
                            .sended_init_quote = true;
                        return Ok(Gen::Minute(batch));
                    }
                    (
                        minute.kline_value(),
                        Some(serde_json::to_value(raw).expect("分钟行")),
                    )
                }
            };
            for m in earlier.drain(..) {
                let prev = Helper {
                    key: (m.symbol.clone(), m.duration),
                    timestamp: m.time,
                    item: Some(serde_json::to_value(m.row).expect("分钟行")),
                    when: if m.opening { When::Open } else { When::Close },
                    is_before_current_dt: false,
                };
                self.append_event(m.kline_value(), prev);
            }
            self.append_event(
                diff,
                Helper {
                    key: key.clone(),
                    timestamp,
                    item,
                    when: event.when,
                    is_before_current_dt: is_before,
                },
            );
            self.tl.batch.as_mut().expect("在准备").fetching = Some(key);
        }
        let none_left = self.tl.cursors.iter().all(|c| c.finished);
        if self.tl.had_any_generator && none_left && self.tl.diffs.is_empty() {
            return Ok(Gen::Finished);
        }
        Ok(Gen::Done)
    }

    fn append_event(&mut self, diff: Value, helper: Helper) {
        self.record_sent(&diff);
        self.tl.diffs.push(diff);
        let helpers = &mut self.tl.batch.as_mut().expect("在准备").helpers;
        match helpers.iter_mut().find(|h| h.key == helper.key) {
            Some(h) => *h = helper,
            None => helpers.push(helper),
        }
    }

    fn quote_diffs(&mut self, helpers: &[Helper]) {
        for h in helpers {
            let symbol = h.key.0.split(',').next().unwrap_or_default().to_owned();
            let dur = h.key.1;
            let state = self.tl.quotes.get_mut(&symbol).expect("游标建立时登记");
            if h.is_before_current_dt && state.sended_init_quote {
                continue;
            }
            let Some(item) = &h.item else {
                state.sended_init_quote = true;
                self.tl
                    .diffs
                    .push(json!({"quotes": {symbol: {"_backtest_no_kline": true}}}));
                continue;
            };
            let min = state.min_duration;
            let mut diffs = Vec::new();
            if min == 0 && dur == 0 {
                let mut quote = item.as_object().cloned().unwrap_or_default();
                let dt = int(quote.get("datetime")).unwrap_or(0);
                quote.insert("datetime".into(), Value::String(cst_text(dt)));
                diffs.push(json!({"quotes": {symbol.clone(): quote}}));
            }
            if min != 0 {
                let mut froms: &[&str] = if h.when == When::Open {
                    &["open"]
                } else {
                    &["close"]
                };
                if h.when == When::Close && min == dur {
                    froms = &["high", "low", "close"];
                }
                let tick = self
                    .infos
                    .get(&symbol)
                    .and_then(|i| i.price_tick)
                    .unwrap_or(f64::NAN);
                diffs = kline_quote_diffs(&symbol, tick, h.timestamp, item, froms);
            }
            if !diffs.is_empty() {
                self.tl
                    .quotes
                    .get_mut(&symbol)
                    .expect("上面建立")
                    .sended_init_quote = true;
                self.tl.diffs.extend(diffs);
            }
        }
    }
}

enum Progress {
    Done,
    Replace(Op),
    Blocked,
    Send(Prepared),
}

enum Gen {
    Minute(MinuteBatch),
    Done,
    Blocked,
    Finished,
}

enum Next {
    Pending,
    Event(Event),
    End,
}

fn invalid_quote_key(k: &str) -> bool {
    const KEYS: &[&str] = &[
        "datetime",
        "last_price",
        "highest",
        "lowest",
        "average",
        "volume",
        "amount",
        "open_interest",
        "cash_dividend_ratio",
        "stock_dividend_ratio",
        "open",
        "close",
        "settlement",
        "lower_limit",
        "upper_limit",
        "pre_open_interest",
        "pre_settlement",
        "pre_close",
        "expired",
    ];
    if KEYS.contains(&k) {
        return true;
    }
    ["ask_price", "ask_volume", "bid_price", "bid_volume"]
        .iter()
        .any(|p| {
            k.strip_prefix(p)
                .is_some_and(|n| matches!(n, "1" | "2" | "3" | "4" | "5"))
        })
}

fn count_rows(v: &Value) -> usize {
    let mut n = 0;
    if let Some(k) = v.get("klines").and_then(Value::as_object) {
        for durs in k.values().filter_map(Value::as_object) {
            for s in durs.values() {
                n += s.get("data").and_then(Value::as_object).map_or(0, Map::len);
            }
        }
    }
    if let Some(t) = v.get("ticks").and_then(Value::as_object) {
        for s in t.values() {
            n += s.get("data").and_then(Value::as_object).map_or(0, Map::len);
        }
    }
    n
}

fn kline_quote_diffs(
    symbol: &str,
    tick: f64,
    timestamp: i64,
    kline: &Value,
    froms: &[&str],
) -> Vec<Value> {
    let last = *froms.last().expect("至少一个");
    froms
        .iter()
        .enumerate()
        .map(|(i, key)| {
            let price = f(kline.get(*key));
            if i == 0 {
                json!({"quotes": {symbol: {
                    "datetime": cst_text(timestamp),
                    "ask_price1": num(price + tick),
                    "ask_volume1": 1,
                    "bid_price1": num(price - tick),
                    "bid_volume1": 1,
                    "last_price": num(f(kline.get(last))),
                    "highest": "-",
                    "lowest": "-",
                    "average": "-",
                    "volume": 0,
                    "amount": "-",
                    "open_interest": kline.get(format!("{last}_oi").as_str()).cloned().unwrap_or(Value::Null),
                }}})
            } else {
                json!({"quotes": {symbol: {"ask_price1": num(price + tick), "bid_price1": num(price - tick)}}})
            }
        })
        .collect()
}

fn step_cursor(
    c: &mut Cursor,
    store: &Value,
    minutes: &history::MinutePages,
    end: i64,
    width: i64,
    current_dt: i64,
    out: &mut Vec<Value>,
) -> Result<Next> {
    let ins = c.ins.as_str();
    let legs;
    let symbols: &[&str] = if ins.contains(',') {
        legs = ins.split(',').collect::<Vec<_>>();
        &legs
    } else {
        std::slice::from_ref(&ins)
    };
    let dur = c.dur;
    let dur_key = std::cell::OnceCell::new();
    let serial = |s: &str| {
        if dur == 0 {
            path(store, &["ticks", s])
        } else {
            path(
                store,
                &["klines", s, dur_key.get_or_init(|| dur.to_string())],
            )
        }
    };
    let raw_row = |s: &str, id: i64| serial(s).and_then(|v| path(v, &["data", &id.to_string()]));
    let row_value = |s: &str, id: i64| {
        minutes
            .get(s, dur, id)
            .map(|r| r.original())
            .or_else(|| raw_row(s, id).cloned())
    };
    loop {
        match c.state.clone() {
            GenState::Done => {
                finish_cursor(c, out);
                return Ok(Next::End);
            }
            GenState::Waiting => {
                let id = c.charts.info["chart_id"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let Some(chart) = path(store, &["charts", &id]) else {
                    return Ok(Next::Pending);
                };
                let state = chart.get("state").and_then(Value::as_object);
                let echoed = c
                    .charts
                    .info
                    .as_object()
                    .expect("对象")
                    .iter()
                    .all(|(k, v)| state.and_then(|s| s.get(k)) == Some(v));
                if !echoed || chart.get("ready") != Some(&Value::Bool(true)) {
                    return Ok(Next::Pending);
                }
                let last_id = int(serial(symbols[0]).and_then(|s| s.get("last_id"))).unwrap_or(-1);
                if last_id == -1 {
                    if c.dur == 0 {
                        return Err(Error::Protocol(format!("{} 没有任何 Tick 数据", c.ins)));
                    }
                    c.state = GenState::Done;
                    return Ok(Next::Event(Event {
                        timestamp: current_dt,
                        diff: EventDiff::Ready(
                            json!({"klines": {symbols[0]: {c.dur.to_string(): {"last_id": -1}}}}),
                        ),
                        item: None,
                        when: When::Open,
                    }));
                }
                if store.get("mdhis_more_data") != Some(&Value::Bool(false)) {
                    return Ok(Next::Pending);
                }
                let left_id = int(chart.get("left_id")).unwrap_or(-1);
                let right_id = int(chart.get("right_id")).unwrap_or(-1);
                if c.current_id.is_none() {
                    c.current_id = Some(left_id.max(0));
                }
                let charts = Arc::make_mut(&mut c.charts);
                let next = if id == charts.a {
                    charts.b.clone()
                } else {
                    charts.a.clone()
                };
                let info = charts.info.as_object_mut().expect("对象");
                info.insert("chart_id".into(), Value::String(next));
                info.insert("left_kline_id".into(), Value::from(right_id));
                info.remove("focus_datetime");
                info.remove("focus_position");
                out.push(charts.info.clone());
                c.state = GenState::Reading { right_id, last_id };
            }
            GenState::MinuteClose {
                right_id,
                last_id,
                row,
            } => {
                let id = c.current_id.expect("在读");
                let timestamp = row.datetime + dur - 1000;
                if timestamp > end {
                    c.state = GenState::Done;
                    continue;
                }
                c.current_id = Some(id + 1);
                c.state = GenState::Reading { right_id, last_id };
                return Ok(Next::Event(Event {
                    timestamp,
                    when: When::Close,
                    item: None,
                    diff: EventDiff::Minute(Bar {
                        id,
                        row,
                        chart: None,
                    }),
                }));
            }
            GenState::Close {
                right_id,
                last_id,
                item,
            } => {
                let id = c.current_id.expect("在读");
                let start = int(item.get("datetime")).unwrap_or(0);
                let timestamp = if c.dur < DAY_NS {
                    start + c.dur - 1000
                } else {
                    trading_day_start_time(start + c.dur) - 1000
                };
                if timestamp > end {
                    c.state = GenState::Done;
                    continue;
                }
                let mut diff = json!({"klines": {symbols[0]: {c.dur.to_string(): {"data": {id.to_string(): item}}}}});
                let binding = serial(symbols[0])
                    .and_then(|s| s.get("binding"))
                    .cloned()
                    .unwrap_or(json!({}));
                for s in &symbols[1..] {
                    let Some(other) =
                        int(path(&binding, &[s, &id.to_string()])).filter(|o| *o >= 0)
                    else {
                        continue;
                    };
                    let row = row_value(s, other).unwrap_or_else(|| json!({}));
                    diff["klines"][*s] =
                        json!({c.dur.to_string(): {"data": {other.to_string(): row}}});
                }
                c.current_id = Some(id + 1);
                c.state = GenState::Reading { right_id, last_id };
                return Ok(Next::Event(Event {
                    timestamp,
                    diff: EventDiff::Ready(diff),
                    item: Some(item),
                    when: When::Close,
                }));
            }
            GenState::Reading { right_id, last_id } => {
                let id = c.current_id.expect("在读");
                if id > last_id {
                    c.state = GenState::Done;
                    continue;
                }
                if id > right_id {
                    c.state = GenState::Waiting;
                    continue;
                }
                if history::intraday(dur)
                    && symbols.len() == 1
                    && c.charts.ids.len() <= 1
                    && let Some(row) = minutes
                        .get(symbols[0], dur, id)
                        .map(|cached| cached.row)
                        .or_else(|| minute::Row::read(raw_row(symbols[0], id)?))
                {
                    if row.datetime > end {
                        c.state = GenState::Done;
                        continue;
                    }
                    c.state = GenState::MinuteClose {
                        right_id,
                        last_id,
                        row,
                    };
                    let chart = c.charts.ids.first().cloned();
                    return Ok(Next::Event(Event {
                        timestamp: row.datetime,
                        when: When::Open,
                        item: None,
                        diff: EventDiff::Minute(Bar { id, row, chart }),
                    }));
                }
                let Some(mut item) = row_value(symbols[0], id) else {
                    return Err(Error::Protocol(format!("{} 的历史页缺少第 {id} 行", c.ins)));
                };
                with_prototype(&mut item, c.dur == 0);
                let datetime = int(item.get("datetime")).unwrap_or(0);
                if c.dur == 0 {
                    if datetime > end {
                        c.state = GenState::Done;
                        continue;
                    }
                    let mut data = Map::new();
                    data.insert(id.to_string(), item.clone());
                    if id >= 10000 {
                        data.insert((id - 10000).to_string(), Value::Null);
                    }
                    let diff = json!({"ticks": {c.ins.clone(): {"last_id": id, "data": data}}});
                    c.current_id = Some(id + 1);
                    return Ok(Next::Event(Event {
                        timestamp: datetime,
                        diff: EventDiff::Ready(diff),
                        item: Some(item),
                        when: When::Tick,
                    }));
                }
                let timestamp = if c.dur < DAY_NS {
                    datetime
                } else {
                    trading_day_start_time(datetime)
                };
                if timestamp > end {
                    c.state = GenState::Done;
                    continue;
                }
                let open = item.get("open").cloned().unwrap_or(Value::Null);
                let open_oi = item.get("open_oi").cloned().unwrap_or(Value::Null);
                let mut diff = json!({"klines": {symbols[0]: {c.dur.to_string(): {"last_id": id, "data": {id.to_string(): {
                    "datetime": datetime, "open": open, "high": open, "low": open, "close": open,
                    "volume": 0, "open_oi": open_oi, "close_oi": open_oi}}}}}});
                let charts: Map<String, Value> = c
                    .charts
                    .ids
                    .iter()
                    .map(|cid| {
                        (
                            cid.clone(),
                            json!({"left_id": id - width + 1, "right_id": id}),
                        )
                    })
                    .collect();
                if !charts.is_empty() {
                    diff["charts"] = Value::Object(charts);
                }
                let binding = serial(symbols[0])
                    .and_then(|s| s.get("binding"))
                    .cloned()
                    .unwrap_or(json!({}));
                diff["klines"][symbols[0]][c.dur.to_string()]["binding"] = json!({});
                for s in &symbols[1..] {
                    let Some(other) =
                        int(path(&binding, &[s, &id.to_string()])).filter(|o| *o >= 0)
                    else {
                        continue;
                    };
                    diff["klines"][symbols[0]][c.dur.to_string()]["binding"][*s] =
                        json!({id.to_string(): other});
                    let row = row_value(s, other).unwrap_or_else(|| json!({}));
                    let o = row.get("open").cloned().unwrap_or(Value::Null);
                    let ooi = row.get("open_oi").cloned().unwrap_or(Value::Null);
                    diff["klines"][*s] = json!({c.dur.to_string(): {"last_id": other, "data": {other.to_string(): {
                        "datetime": row.get("datetime").cloned().unwrap_or(Value::Null),
                        "open": o, "high": o, "low": o, "close": o, "volume": 0, "open_oi": ooi, "close_oi": ooi}}}});
                }
                c.state = GenState::Close {
                    right_id,
                    last_id,
                    item: item.clone(),
                };
                return Ok(Next::Event(Event {
                    timestamp,
                    diff: EventDiff::Ready(diff),
                    item: Some(item),
                    when: When::Open,
                }));
            }
        }
    }
}

fn py_float(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e16 {
        format!("{v:.1}")
    } else {
        format!("{v}")
    }
}

fn with_prototype(item: &mut Value, tick: bool) {
    const KLINE: &[(&str, bool)] = &[
        ("datetime", false),
        ("open", true),
        ("high", true),
        ("low", true),
        ("close", true),
        ("volume", false),
        ("open_oi", false),
        ("close_oi", false),
    ];
    let row = item.as_object_mut().expect("历史行是对象");
    let mut fill = |name: String, price: bool| {
        row.entry(name)
            .or_insert_with(|| if price { json!("-") } else { json!(0) });
    };
    if !tick {
        KLINE.iter().for_each(|(k, p)| fill((*k).to_owned(), *p));
        return;
    }
    for (k, p) in [
        ("datetime", false),
        ("last_price", true),
        ("average", true),
        ("highest", true),
        ("lowest", true),
    ] {
        fill(k.to_owned(), p);
    }
    for level in 1..=5 {
        for (k, p) in [
            ("ask_price", true),
            ("ask_volume", false),
            ("bid_price", true),
            ("bid_volume", false),
        ] {
            fill(format!("{k}{level}"), p);
        }
    }
    for (k, p) in [
        ("volume", false),
        ("amount", true),
        ("open_interest", false),
    ] {
        fill(k.to_owned(), p);
    }
}

fn finish_cursor(c: &mut Cursor, out: &mut Vec<Value>) {
    if c.finished {
        return;
    }
    let charts = Arc::make_mut(&mut c.charts);
    let info = charts.info.as_object_mut().expect("对象");
    info.insert("ins_list".into(), Value::String(String::new()));
    out.push(charts.info.clone());
    let current = charts.info["chart_id"].as_str().unwrap_or_default();
    let other = if current == charts.a {
        charts.b.clone()
    } else {
        charts.a.clone()
    };
    charts.info["chart_id"] = Value::String(other);
    out.push(charts.info.clone());
    c.finished = true;
}
