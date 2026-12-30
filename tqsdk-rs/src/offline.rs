use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::{Map, Value, json};

use crate::auth::{AuthAccess, AuthRequest, AuthSource, ConnectOptions, HandshakeAuth, Provider};
use crate::model::private::{ColumnKind, SeriesSchema};
use crate::model::{
    ConnectionGeneration, Error, Kline, Result, Tick, TradingAccount, invalid, is_interest_field,
};
use crate::native::{HttpExecutor, HttpResponse, Session, SessionOptions};
use crate::protocol::WirePacket;
use crate::query::{HttpEndpoints, HttpRequestSpec};
use crate::transport::{
    CloseReason, Incoming, IoRequest, LinkId, Rejected, Transport, TransportError,
    TransportErrorKind, TransportEvent, VirtualClock, WriteResult, symbol_query,
};

const FORMAT: i64 = 1;
const ENVELOPE: usize = 28;

pub struct OfflineCase {
    input_id: String,
    series: HashMap<(String, i64), Series>,
    bindings: HashMap<(String, i64), Binding>,
    symbols: Map<String, Value>,
    holidays: Vec<u8>,
    continuous: Vec<u8>,
}

pub(crate) struct Series {
    first_id: i64,
    datetime: Vec<i64>,
    columns: Vec<Column>,
}

struct Column {
    name: &'static str,
    interest: bool,
    values: Values,
    valid: Option<Vec<u8>>,
}

enum Values {
    I64(Vec<i64>),
    F64(Vec<f64>),
}

struct Binding {
    main: Vec<i64>,
    legs: Vec<(String, Vec<Option<i64>>)>,
}

#[derive(Deserialize)]
struct Manifest {
    format: i64,
    input_id: String,
    series: Vec<SeriesEntry>,
    #[serde(default)]
    bindings: Vec<BindingEntry>,
}

#[derive(Deserialize)]
struct SeriesEntry {
    symbol: String,
    duration_ns: i64,
    dir: String,
    first_id: i64,
    rows: usize,
    columns: HashMap<String, ColumnEntry>,
}

#[derive(Deserialize)]
struct ColumnEntry {
    valid: Option<IgnoredAny>,
}

#[derive(Deserialize)]
struct BindingEntry {
    ins_list: String,
    duration_ns: i64,
    dir: String,
    rows: usize,
    legs: Vec<LegEntry>,
}

#[derive(Deserialize)]
struct LegEntry {
    symbol: String,
    valid: Option<IgnoredAny>,
}

fn bad(dir: &Path, message: impl std::fmt::Display) -> Error {
    Error::InvalidRequest(format!("快照 {}：{message}", dir.display()))
}

fn label(symbol: &str, duration_ns: i64) -> String {
    format!("{symbol} 周期 {duration_ns} 纳秒")
}

fn read(dir: &Path, file: &str) -> Result<Vec<u8>> {
    std::fs::read(dir.join(file)).map_err(|e| bad(dir, format!("无法读取 {file}：{e}")))
}

fn read_column(dir: &Path, file: &str, rows: usize, width: usize) -> Result<Vec<u8>> {
    let bytes = read(dir, file)?;
    if rows.checked_mul(width) != Some(bytes.len()) {
        return Err(bad(
            dir,
            format!("{file} 有 {} 字节，应为 {rows} 行 × {width}", bytes.len()),
        ));
    }
    Ok(bytes)
}

fn words(bytes: &[u8]) -> impl Iterator<Item = [u8; 8]> + '_ {
    bytes
        .chunks_exact(8)
        .map(|b| b.try_into().expect("按 8 字节切分"))
}

fn schema(duration_ns: i64) -> Vec<(&'static str, ColumnKind)> {
    fn of<T: SeriesSchema>() -> Vec<(&'static str, ColumnKind)> {
        T::FIELDS
            .iter()
            .zip(T::KINDS)
            .map(|(f, k)| (T::field_name(*f), *k))
            .collect()
    }
    if duration_ns == 0 {
        of::<Tick>()
    } else {
        of::<Kline>()
    }
}

impl OfflineCase {
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        let manifest: Manifest = serde_json::from_slice(&read(dir, "manifest.json")?)
            .map_err(|e| bad(dir, format!("manifest.json：{e}")))?;
        if manifest.format != FORMAT {
            return Err(bad(dir, format!("不支持的格式版本 {}", manifest.format)));
        }
        let mut series = HashMap::new();
        for entry in &manifest.series {
            let loaded = Series::load(&dir.join(&entry.dir), entry)?;
            if series
                .insert((entry.symbol.clone(), entry.duration_ns), loaded)
                .is_some()
            {
                let what = label(&entry.symbol, entry.duration_ns);
                return Err(bad(dir, format!("{what} 出现两次")));
            }
        }
        let mut bindings = HashMap::new();
        for entry in &manifest.bindings {
            let loaded = Binding::load(&dir.join(&entry.dir), entry, &series)?;
            bindings.insert((entry.ins_list.clone(), entry.duration_ns), loaded);
        }
        let symbols = match serde_json::from_slice(&read(dir, "symbols.json")?) {
            Ok(Value::Object(m)) if m.values().all(Value::is_object) => m,
            _ => return Err(bad(dir, "symbols.json 应为 {合约: 合约信息对象}")),
        };
        let holidays = read(dir, "holidays.json")?;
        let days_ok = |v: &Value| {
            v.as_array().is_some_and(|days| {
                days.iter().all(|d| {
                    d.as_str().is_some_and(|s| {
                        s.len() == 10
                            && s.bytes().enumerate().all(|(i, b)| {
                                (b == b'-') == (i == 4 || i == 7)
                                    && (b == b'-' || b.is_ascii_digit())
                            })
                    })
                })
            })
        };
        if !serde_json::from_slice(&holidays).is_ok_and(|v| days_ok(&v)) {
            return Err(bad(dir, "holidays.json 应为 YYYY-MM-DD 字符串的数组"));
        }
        let continuous = read(dir, "continuous.json")?;
        let table_ok = |v: &Value| {
            v.as_object().is_some_and(|m| {
                m.values().all(|rows| {
                    rows.as_array().is_some_and(|rows| {
                        rows.iter().all(|r| {
                            r.as_array()
                                .is_some_and(|p| p.len() == 2 && p.iter().all(Value::is_string))
                        })
                    })
                })
            })
        };
        if !serde_json::from_slice(&continuous).is_ok_and(|v| table_ok(&v)) {
            return Err(bad(dir, "continuous.json 应为 {品种: [[交易日, 合约], …]}"));
        }
        Ok(Self {
            input_id: manifest.input_id,
            series,
            bindings,
            symbols,
            holidays,
            continuous,
        })
    }

    pub fn input_id(&self) -> &str {
        &self.input_id
    }

    pub fn columns(duration_ns: i64) -> Vec<(&'static str, &'static str)> {
        schema(duration_ns)
            .into_iter()
            .map(|(name, kind)| match kind {
                ColumnKind::I64(_) => (name, "i64"),
                ColumnKind::F64(_) => (name, "f64"),
            })
            .collect()
    }

    pub(crate) fn bar_times(&self, symbol: &str, duration_ns: i64) -> Result<(i64, &[i64])> {
        let s = self.series_of(symbol, duration_ns)?;
        Ok((s.first_id, &s.datetime))
    }

    pub(crate) fn series_of(&self, symbol: &str, duration_ns: i64) -> Result<&Series> {
        self.series
            .get(&(symbol.to_owned(), duration_ns))
            .ok_or_else(|| {
                let what = label(symbol, duration_ns);
                Error::InvalidRequest(format!("离线快照没有 {what} 的数据"))
            })
    }

    fn page(&self, req: &Value) -> Result<Value> {
        let ins = req["ins_list"].as_str().unwrap_or_default();
        let dur = req["duration"].as_i64().unwrap_or(0);
        let symbols: Vec<&str> = ins.split(',').collect();
        let main = self.series_of(symbols[0], dur)?;
        let last_id = main.last_id();
        let width = req["view_width"].as_i64().unwrap_or(0);
        let (left, right) = if main.datetime.is_empty() {
            (-1, -1)
        } else {
            let left = match req["left_kline_id"].as_i64() {
                Some(left) => left,
                None => {
                    let focus = req["focus_datetime"].as_i64().unwrap_or(0);
                    let i = main.datetime.partition_point(|t| *t < focus) as i64;
                    main.first_id + i - req["focus_position"].as_i64().unwrap_or(0)
                }
            };
            (left, left + width - 1)
        };
        if main.first_id > 0 && left < main.first_id {
            let what = label(symbols[0], dur);
            return invalid(format!(
                "离线快照的 {what} 从行号 {} 起，回测需要从行号 {left} 起（预热不足）",
                main.first_id
            ));
        }
        let chart_id = req["chart_id"].as_str().unwrap_or_default();
        let mut element = json!({
            "charts": {chart_id: {"left_id": left, "right_id": right, "more_data": false,
                                  "ready": true, "state": req}},
            "mdhis_more_data": false,
        });
        let data = main.rows(left..=right);
        if dur == 0 {
            element["ticks"] = json!({symbols[0]: {"last_id": last_id, "data": data}});
            return Ok(element);
        }
        let dur_key = dur.to_string();
        element["klines"] =
            json!({symbols[0]: {dur_key.clone(): {"last_id": last_id, "data": data}}});
        if symbols.len() > 1 {
            let binding = self.bindings.get(&(ins.to_owned(), dur)).ok_or_else(|| {
                Error::InvalidRequest(format!("离线快照没有 {ins} 周期 {dur} 纳秒的多合约映射"))
            })?;
            let lo = binding.main.partition_point(|m| *m < left);
            let hi = binding.main.partition_point(|m| *m <= right);
            let mut map = Map::new();
            for (other, ids) in &binding.legs {
                let leg = self.series_of(other, dur)?;
                let pairs: Vec<(i64, i64)> = (lo..hi)
                    .filter_map(|i| ids[i].map(|o| (binding.main[i], o)))
                    .collect();
                map.insert(
                    other.clone(),
                    pairs
                        .iter()
                        .map(|(m, o)| (m.to_string(), Value::from(*o)))
                        .collect::<Map<_, _>>()
                        .into(),
                );
                element["klines"][other.as_str()] = json!({dur_key.clone(): {
                    "last_id": leg.last_id(), "data": leg.rows_at(pairs.iter().map(|p| p.1))}});
            }
            element["klines"][symbols[0]][&dur_key]["binding"] = Value::Object(map);
        }
        Ok(element)
    }
}

impl Series {
    pub(crate) fn prices(&self, name: &str) -> Option<&[f64]> {
        let column = self.columns.iter().find(|c| c.name == name)?;
        match &column.values {
            Values::F64(values) if column.valid.is_none() => Some(values),
            _ => None,
        }
    }

    fn load(dir: &Path, e: &SeriesEntry) -> Result<Self> {
        let what = label(&e.symbol, e.duration_ns);
        let fail = |m: String| bad(dir, format!("{what}：{m}"));
        let schema = schema(e.duration_ns);
        if e.first_id < 0 {
            return Err(fail(format!("首行号 {} 小于 0", e.first_id)));
        }
        if let Some(name) = e
            .columns
            .keys()
            .find(|n| !schema.iter().any(|(s, _)| s == n))
        {
            return Err(fail(format!("序列模式里没有 {name} 列")));
        }
        if e.first_id
            .checked_add(e.rows.saturating_sub(1) as i64)
            .is_none()
        {
            return Err(fail("末行号超出 i64 范围".into()));
        }
        let workers = if e.rows >= 131_072 { 4 } else { 1 };
        let mut columns = Self::load_columns(dir, e, &schema, workers)?;
        let index = columns
            .iter()
            .position(|c| c.name == "datetime")
            .expect("已校验时间列");
        let Values::I64(datetime) = columns.remove(index).values else {
            unreachable!()
        };
        Ok(Self {
            first_id: e.first_id,
            datetime,
            columns,
        })
    }

    fn load_columns(
        dir: &Path,
        e: &SeriesEntry,
        schema: &[(&'static str, ColumnKind)],
        workers: usize,
    ) -> Result<Vec<Column>> {
        if workers > 1 && schema.len() > 1 {
            let (left, right) = schema.split_at(schema.len() / 2);
            return std::thread::scope(|scope| {
                let job = std::thread::Builder::new()
                    .spawn_scoped(scope, || Self::load_columns(dir, e, right, workers / 2));
                let front = Self::load_columns(dir, e, left, workers / 2);
                let tail = match job {
                    Ok(job) => job
                        .join()
                        .unwrap_or_else(|err| std::panic::resume_unwind(err)),
                    Err(_) => Self::load_columns(dir, e, right, 1),
                };
                let mut columns = front?;
                columns.extend(tail?);
                Ok(columns)
            });
        }
        let fail = |m: String| bad(dir, format!("{}：{m}", label(&e.symbol, e.duration_ns)));
        let row_id = |i: usize| e.first_id + i as i64;
        let mut columns = Vec::new();
        for &(name, kind) in schema {
            let Some(c) = e.columns.get(name) else {
                if name == "datetime" {
                    return Err(fail("缺少 datetime 列".into()));
                }
                continue;
            };
            let valid = match c.valid {
                Some(_) if name == "datetime" => {
                    return Err(fail("datetime 不能缺失".into()));
                }
                Some(_) => {
                    let valid = read_column(dir, &format!("{name}.valid"), e.rows, 1)?;
                    if let Some(i) = valid.iter().position(|b| *b > 1) {
                        return Err(fail(format!("{name}.valid 第 {} 行不是 0 或 1", row_id(i))));
                    }
                    Some(valid)
                }
                None => None,
            };
            let ok = |i: usize| valid.as_ref().is_none_or(|v| v[i] == 1);
            let values = match kind {
                ColumnKind::I64(_) => Values::I64(
                    words(&read_column(dir, &format!("{name}.i64"), e.rows, 8)?)
                        .map(i64::from_le_bytes)
                        .collect(),
                ),
                ColumnKind::F64(_) => {
                    let v: Vec<f64> = words(&read_column(dir, &format!("{name}.f64"), e.rows, 8)?)
                        .map(f64::from_le_bytes)
                        .collect();
                    let interest = is_interest_field(name);
                    if let Some(i) = (0..v.len()).find(|&i| {
                        ok(i) && (!v[i].is_finite() || (interest && v[i].fract() != 0.0))
                    }) {
                        return Err(fail(format!(
                            "第 {} 行的 {name} 不合法：{}",
                            row_id(i),
                            v[i]
                        )));
                    }
                    Values::F64(v)
                }
            };
            if name == "datetime" {
                let Values::I64(v) = &values else {
                    unreachable!("datetime 是 i64")
                };
                let ordered = |a: &i64, b: &i64| if e.duration_ns == 0 { a <= b } else { a < b };
                if let Some(i) = v.windows(2).position(|w| !ordered(&w[0], &w[1])) {
                    return Err(fail(format!("第 {} 行的 datetime 没有递增", row_id(i + 1))));
                }
            }
            columns.push(Column {
                name,
                interest: is_interest_field(name),
                values,
                valid,
            });
        }
        Ok(columns)
    }

    fn last_id(&self) -> i64 {
        if self.datetime.is_empty() {
            -1
        } else {
            self.first_id + self.datetime.len() as i64 - 1
        }
    }

    fn row(&self, id: i64) -> Option<Value> {
        let i = usize::try_from(id.checked_sub(self.first_id)?)
            .ok()
            .filter(|i| *i < self.datetime.len())?;
        let mut row = Map::new();
        row.insert("datetime".into(), self.datetime[i].into());
        for c in &self.columns {
            let value = match &c.values {
                _ if c.valid.as_ref().is_some_and(|v| v[i] == 0) => Value::from("-"),
                Values::I64(v) => v[i].into(),
                Values::F64(v) if c.interest => (v[i] as i64).into(),
                Values::F64(v) => v[i].into(),
            };
            row.insert(c.name.into(), value);
        }
        Some(Value::Object(row))
    }

    fn rows(&self, ids: std::ops::RangeInclusive<i64>) -> Value {
        let (lo, hi) = (*ids.start(), *ids.end());
        let lo = lo.max(self.first_id);
        let hi = hi.min(self.last_id());
        self.rows_at(lo..=hi)
    }

    fn rows_at(&self, ids: impl Iterator<Item = i64>) -> Value {
        Value::Object(
            ids.filter_map(|id| self.row(id).map(|r| (id.to_string(), r)))
                .collect(),
        )
    }
}

impl Binding {
    fn load(dir: &Path, e: &BindingEntry, series: &HashMap<(String, i64), Series>) -> Result<Self> {
        let fail = |m: String| bad(dir, format!("{} 的多合约映射：{m}", e.ins_list));
        let main: Vec<i64> = words(&read_column(dir, "main_id.i64", e.rows, 8)?)
            .map(i64::from_le_bytes)
            .collect();
        if let Some(i) = main.windows(2).position(|w| w[0] >= w[1]) {
            return Err(fail(format!("主行号在第 {} 项没有递增", i + 1)));
        }
        let mut legs = Vec::new();
        for (n, leg) in e.legs.iter().enumerate() {
            let Some(s) = series.get(&(leg.symbol.clone(), e.duration_ns)) else {
                return Err(fail(format!("快照里没有副合约 {} 的序列", leg.symbol)));
            };
            let bytes = read_column(dir, &format!("{n}.i64"), e.rows, 8)?;
            let valid = match leg.valid {
                Some(_) => Some(read_column(dir, &format!("{n}.valid"), e.rows, 1)?),
                None => None,
            };
            let ids: Vec<Option<i64>> = words(&bytes)
                .map(i64::from_le_bytes)
                .enumerate()
                .map(|(i, id)| (valid.as_ref().is_none_or(|v| v[i] == 1)).then_some(id))
                .collect();
            if let Some((i, id)) = ids.iter().enumerate().find_map(|(i, id)| {
                id.filter(|id| !(s.first_id..=s.last_id()).contains(id))
                    .map(|id| (i, id))
            }) {
                return Err(fail(format!(
                    "主行 {} 对应的 {} 行号 {id} 不在它的序列里",
                    main[i], leg.symbol
                )));
            }
            legs.push((leg.symbol.clone(), ids));
        }
        Ok(Self { main, legs })
    }
}

struct OfflineTransport {
    case: Arc<OfflineCase>,
    max_packet_bytes: usize,
    link: Option<(LinkId, ConnectionGeneration)>,
    events: VecDeque<TransportEvent>,
    pending: VecDeque<Vec<u8>>,
    peek: bool,
    error: Option<Error>,
}

impl OfflineTransport {
    fn receive(&mut self, packet: &WirePacket) -> Result<()> {
        let msg: Value = serde_json::from_slice(packet.as_bytes())
            .map_err(|e| Error::Protocol(format!("离线行情源收到无法解析的消息：{e}")))?;
        let element = match msg["aid"].as_str() {
            Some("peek_message") => {
                self.peek = true;
                return Ok(());
            }
            Some("set_chart") if msg["ins_list"].as_str().is_some_and(|s| !s.is_empty()) => {
                self.case.page(&msg)?
            }
            Some("ins_query") if msg["query"].as_str().is_some_and(|s| !s.is_empty()) => {
                symbol_query(&self.case.symbols, &msg)
            }
            Some("set_chart" | "ins_query") => return Ok(()),
            other => {
                return invalid(format!(
                    "离线行情源不支持 {} 消息",
                    other.unwrap_or("没有 aid 的")
                ));
            }
        };
        let bytes = serde_json::to_vec(&element).expect("JSON 值总能编码");
        if ENVELOPE + bytes.len() > self.max_packet_bytes {
            return Err(Error::ResourceExhausted(format!(
                "离线行情源的一条应答有 {} 字节，超过单包上限 {}",
                bytes.len(),
                self.max_packet_bytes
            )));
        }
        self.pending.push_back(bytes);
        Ok(())
    }

    fn poll_next(&mut self) -> Option<Result<Option<TransportEvent>>> {
        if let Some(e) = self.error.take() {
            return Some(Err(e));
        }
        if let Some(event) = self.events.pop_front() {
            return Some(Ok(Some(event)));
        }
        let (link, generation) = self.link?;
        if !self.peek || self.pending.is_empty() {
            return None;
        }
        let mut bytes = br#"{"aid":"rtn_data","data":["#.to_vec();
        let mut first = true;
        while let Some(element) = self.pending.front() {
            if !first && bytes.len() + 1 + element.len() + 2 > self.max_packet_bytes {
                break;
            }
            if !first {
                bytes.push(b',');
            }
            bytes.extend_from_slice(element);
            self.pending.pop_front();
            first = false;
        }
        bytes.extend_from_slice(b"]}");
        self.peek = false;
        Some(Ok(Some(TransportEvent::Message(Incoming {
            link,
            generation,
            packet: WirePacket::from_json(bytes),
        }))))
    }
}

impl Transport for OfflineTransport {
    type Next<'a> = OfflineNext<'a>;

    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>> {
        match request {
            IoRequest::Open {
                link, generation, ..
            } if link == LinkId::new(0) => {
                self.link = Some((link, generation));
                self.pending = VecDeque::from([br#"{"mdhis_more_data":false}"#.to_vec()]);
                self.peek = false;
                self.events
                    .push_back(TransportEvent::Opened { link, generation });
            }
            IoRequest::Open {
                link, generation, ..
            } => self.events.push_back(TransportEvent::OpenFailed {
                link,
                generation,
                reason: TransportError::new(TransportErrorKind::Connect, "离线快照只有行情来源"),
            }),
            IoRequest::Write {
                link,
                generation,
                id,
                packet,
            } => {
                let result = if self.link == Some((link, generation)) {
                    if let Err(e) = self.receive(&packet) {
                        self.error.get_or_insert(e);
                    }
                    WriteResult::Written
                } else {
                    WriteResult::NotWritten(TransportError::new(
                        TransportErrorKind::Io,
                        "连接未打开",
                    ))
                };
                self.events
                    .push_back(TransportEvent::WriteFinished { id, result });
            }
            IoRequest::Close { link, generation } => {
                if self.link != Some((link, generation)) {
                    return Ok(());
                }
                self.link = None;
                self.pending.clear();
                self.peek = false;
                let queued = self.events.iter().position(|e| {
                    matches!(e, TransportEvent::Opened { link: l, generation: g } if *l == link && *g == generation)
                });
                let event = match queued {
                    Some(i) => {
                        self.events.remove(i);
                        TransportEvent::OpenFailed {
                            link,
                            generation,
                            reason: TransportError::new(
                                TransportErrorKind::Cancelled,
                                "建连被取消",
                            ),
                        }
                    }
                    None => TransportEvent::Closed {
                        link,
                        generation,
                        reason: CloseReason::Requested,
                    },
                };
                self.events.push_back(event);
            }
        }
        Ok(())
    }

    fn next_event(&mut self) -> OfflineNext<'_> {
        OfflineNext(self)
    }
}

struct OfflineNext<'a>(&'a mut OfflineTransport);

impl Future for OfflineNext<'_> {
    type Output = Result<Option<TransportEvent>>;
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.0.poll_next() {
            Some(r) => Poll::Ready(r),
            None => Poll::Pending,
        }
    }
}

struct LocalHttp {
    endpoints: HttpEndpoints,
    case: Arc<OfflineCase>,
}

impl std::fmt::Debug for LocalHttp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LocalHttp")
    }
}

impl HttpExecutor for LocalHttp {
    fn execute(
        &self,
        request: HttpRequestSpec,
        _auth: HandshakeAuth,
        done: Box<dyn FnOnce(std::result::Result<HttpResponse, TransportError>) + Send>,
    ) {
        let e = &self.endpoints;
        let body = if request.url == e.holidays {
            Ok(self.case.holidays.clone())
        } else if request.url == e.continuous_table {
            Ok(self.case.continuous.clone())
        } else {
            let name = [
                (&e.settlement, "结算价"),
                (&e.ranking, "持仓排名"),
                (&e.edb, "EDB 指标"),
                (&e.stock_dividend, "分红表"),
            ]
            .iter()
            .find(|(url, _)| **url == request.url)
            .map_or("这个地址", |(_, name)| name);
            Err(TransportError::new(
                TransportErrorKind::Protocol,
                format!("离线快照没有{name}的数据"),
            ))
        };
        done(body.map(|body| HttpResponse { status: 200, body }));
    }
}

impl Session {
    pub fn offline(
        mut options: SessionOptions,
        accounts: &[TradingAccount],
        case: Arc<OfflineCase>,
    ) -> Result<Self> {
        let Some(start_ns) = options.core.backtest.as_ref().map(|s| s.start_ns) else {
            return invalid("离线会话必须给出回测区间（CoreOptions::backtest）");
        };
        if let Some(a) = accounts.iter().find(|a| !a.is_local_sim()) {
            return invalid(format!("离线回测只支持本地模拟账户：{}", a.key()));
        }
        let provider = Provider::new(|_: AuthRequest| async {
            Ok(AuthAccess::anonymous("ws://offline/md".parse()?))
        });
        options.connect = ConnectOptions::new(AuthSource::Provider(provider));
        options
            .clock
            .get_or_insert_with(|| VirtualClock::new(start_ns));
        options.backoff_seed = Some(1);
        options.core.sim_deterministic = true;
        options.http_executor = Some(Arc::new(LocalHttp {
            endpoints: options.core.http_endpoints.clone(),
            case: case.clone(),
        }));
        let transport = OfflineTransport {
            case,
            max_packet_bytes: options.core.max_packet_bytes,
            link: None,
            events: VecDeque::new(),
            pending: VecDeque::new(),
            peek: false,
            error: None,
        };
        Session::with_transport(options, accounts, transport)
    }
}
