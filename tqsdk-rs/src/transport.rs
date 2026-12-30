use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use serde_json::Value;
use serde_json::value::RawValue;

use crate::auth::{AccessRights, Endpoint, HandshakeAuth};
use crate::core::ClockSample;
use crate::model::{ConnectionGeneration, ConnectionSource, Error, Result};
use crate::protocol::WirePacket;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LinkId(u32);
impl LinkId {
    pub const fn new(n: u32) -> Self {
        Self(n)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct EffectId(u64);
impl EffectId {
    pub fn new(n: u64) -> Self {
        Self(n)
    }
}

#[derive(Clone, Debug)]
pub struct TransportError {
    pub kind: TransportErrorKind,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransportErrorKind {
    Resolve,
    Connect,
    Tls,
    Handshake,
    Timeout,
    Io,
    Protocol,
    Cancelled,
    TooLarge,
}

impl TransportError {
    pub fn new(kind: TransportErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum CloseReason {
    Requested,
    Remote { code: Option<u16> },
    Error(TransportError),
}

#[derive(Clone, Debug)]
pub struct Incoming {
    pub link: LinkId,
    pub generation: ConnectionGeneration,
    pub packet: WirePacket,
}

#[derive(Clone, Debug)]
pub enum WriteResult {
    Written,
    NotWritten(TransportError),
    Unknown(TransportError),
}

#[derive(Clone, Debug)]
pub enum TransportEvent {
    Opened {
        link: LinkId,
        generation: ConnectionGeneration,
    },
    OpenFailed {
        link: LinkId,
        generation: ConnectionGeneration,
        reason: TransportError,
    },
    Message(Incoming),
    WriteFinished {
        id: EffectId,
        result: WriteResult,
    },
    Closed {
        link: LinkId,
        generation: ConnectionGeneration,
        reason: CloseReason,
    },
}

#[derive(Clone, Debug)]
pub enum IoRequest {
    Open {
        link: LinkId,
        generation: ConnectionGeneration,
        endpoint: Endpoint,
        handshake: HandshakeAuth,
        timeout: std::time::Duration,
    },
    Write {
        link: LinkId,
        generation: ConnectionGeneration,
        id: EffectId,
        packet: WirePacket,
    },
    Close {
        link: LinkId,
        generation: ConnectionGeneration,
    },
}

#[derive(Debug)]
pub struct Rejected<T> {
    pub request: T,
    pub error: TransportError,
}

pub trait Transport {
    type Next<'a>: Future<Output = Result<Option<TransportEvent>>> + 'a
    where
        Self: 'a;
    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>>;
    fn next_event(&mut self) -> Self::Next<'_>;
}

#[derive(Clone, Debug)]
pub struct Outbound {
    pub source: ConnectionSource,
    pub generation: ConnectionGeneration,
    pub packet: WirePacket,
}

#[derive(Clone, Debug)]
pub struct VirtualClock(Arc<Mutex<ClockSample>>);

impl VirtualClock {
    pub fn new(start_wall_ns: i64) -> Self {
        Self(Arc::new(Mutex::new(ClockSample {
            monotonic_ns: 0,
            wall_ns: start_wall_ns,
        })))
    }
    pub fn now(&self) -> ClockSample {
        *self.0.lock().expect("时钟锁未被毒化")
    }
    pub fn advance(&self, ns: u64) {
        let mut c = self.0.lock().expect("时钟锁未被毒化");
        c.monotonic_ns += ns;
        c.wall_ns += ns as i64;
    }
    pub fn advance_to(&self, wall_ns: i64) {
        let now = self.now().wall_ns;
        if wall_ns > now {
            self.advance((wall_ns - now) as u64);
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FixtureAccount {
    Broker {
        broker_id: String,
        user_id: String,
    },
    KqSim {
        number: Option<u8>,
    },
    LocalSim {
        account_id: String,
        init_balance: f64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteMode {
    Ok,
    Fail,
    Drop,
}

#[derive(Clone, Debug)]
enum Step {
    Recv {
        source: Option<usize>,
        text: String,
        is_rtn_data: bool,
    },
    Expect {
        source: Option<usize>,
        packet: Value,
        write: WriteMode,
    },
    Clock {
        advance_ms: u64,
    },
    Close {
        source: Option<usize>,
        reason: String,
    },
    Open {
        source: Option<usize>,
    },
    OpenFail {
        source: Option<usize>,
        reason: String,
    },
}

#[derive(Clone, Debug)]
pub struct FixtureScript {
    version: u32,
    id: String,
    start_wall_ns: i64,
    assume_metadata: bool,
    rights: AccessRights,
    accounts: Vec<FixtureAccount>,
    auth_id: Option<String>,
    steps: VecDeque<Step>,
    sends: VecDeque<Value>,
    http: Vec<Value>,
    backtest: Option<(String, String)>,
    history_header: Option<Value>,
    history_faults: Vec<(String, u32, HistoryFault)>,
    history: Option<HistoryResponder>,
}

fn format_err(m: impl Into<String>) -> Error {
    Error::InvalidRequest(format!("fixture 格式错误：{}", m.into()))
}

#[derive(serde::Deserialize)]
struct Wrapped<'a> {
    source: String,
    #[serde(borrow)]
    packet: &'a RawValue,
}

const STATUS_SOURCE: usize = u32::MAX as usize - 1;

fn parse_source(value: Option<&Value>) -> Result<Option<usize>> {
    match value.and_then(Value::as_str) {
        None | Some("md") => Ok(None),
        Some("ts") => Ok(Some(STATUS_SOURCE)),
        Some(s) => s
            .strip_prefix("trade:")
            .and_then(|i| i.parse().ok())
            .map(Some)
            .ok_or_else(|| format_err(format!("未知的来源 {s:?}"))),
    }
}

fn parse_account(a: &Value) -> Result<FixtureAccount> {
    if let Some(sim) = a.get("local_sim") {
        return Ok(FixtureAccount::LocalSim {
            account_id: sim["account_id"].as_str().unwrap_or("TQSIM").to_owned(),
            init_balance: sim["init_balance"].as_f64().unwrap_or(10_000_000.0),
        });
    }
    let text = |key: &str| {
        a[key]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format_err(format!("账户缺少 {key}")))
    };
    match a.get("kind").and_then(Value::as_str) {
        None | Some("broker") => Ok(FixtureAccount::Broker {
            broker_id: text("broker_id")?,
            user_id: text("user_id")?,
        }),
        Some("kq") => Ok(FixtureAccount::KqSim {
            number: a["number"].as_u64().map(|n| n as u8),
        }),
        Some("sim") => Ok(FixtureAccount::LocalSim {
            account_id: a["account_id"].as_str().unwrap_or("TQSIM").to_owned(),
            init_balance: a["init_balance"].as_f64().unwrap_or(10_000_000.0),
        }),
        Some(other) => Err(format_err(format!("未知的账户类型 {other}"))),
    }
}

impl FixtureScript {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes).map_err(|_| format_err("不是 UTF-8"))?;
        let mut lines = text.lines().filter(|l| !l.trim().is_empty());
        let header: Value =
            serde_json::from_str(lines.next().ok_or_else(|| format_err("文件为空"))?)
                .map_err(|e| format_err(format!("头不是 JSON：{e}")))?;
        let version = header["fixture"]
            .as_u64()
            .filter(|v| *v == 1 || *v == 2)
            .ok_or_else(|| format_err("头中 fixture 应为 1 或 2"))? as u32;
        let accounts = header["accounts"]
            .as_array()
            .ok_or_else(|| format_err("头中缺少 accounts"))?
            .iter()
            .map(parse_account)
            .collect::<Result<Vec<_>>>()?;
        let assume_metadata = match header.get("metadata_mode").and_then(Value::as_str) {
            None | Some("assume") => true,
            Some("query") => false,
            Some(other) => return Err(format_err(format!("未知的 metadata_mode {other}"))),
        };
        let rights = match header.get("rights") {
            None | Some(Value::Null) => AccessRights::Unrestricted,
            Some(r) => AccessRights::Grants {
                features: strings(&r["features"]),
                accounts: strings(&r["accounts"]),
            },
        };
        let (mut steps, mut sends, mut http) = (VecDeque::new(), VecDeque::new(), Vec::new());
        let mut history_faults = Vec::new();
        if let Some(files) = header.get("http").and_then(Value::as_object) {
            for (name, file) in files {
                http.push(
                    serde_json::json!({"match": {"method": "GET", "url": format!("${name}")},
                                             "reply": {"body_file": file}, "unordered": true}),
                );
            }
        }
        for (n, line) in lines.enumerate() {
            let step: std::collections::HashMap<&str, &RawValue> = serde_json::from_str(line)
                .map_err(|e| format_err(format!("第 {} 步不是 JSON：{e}", n + 2)))?;
            let [(kind, raw)] = step.into_iter().collect::<Vec<_>>()[..] else {
                return Err(format_err(format!("第 {} 步应只有一个键", n + 2)));
            };
            let value: Value =
                serde_json::from_str(raw.get()).map_err(|e| format_err(e.to_string()))?;
            let reason = value["reason"].as_str().unwrap_or("").to_owned();
            let source = parse_source(value.get("source"));
            match kind {
                "send" if value.get("source").is_some() => steps.push_back(Step::Expect {
                    source: source?,
                    packet: value["packet"].clone(),
                    write: WriteMode::Ok,
                }),
                "send" => sends.push_back(value),
                "http" => http.push(value),
                "history_fault" => history_faults.push((
                    value["key"].as_str().unwrap_or_default().to_owned(),
                    value["page"].as_u64().unwrap_or(1) as u32,
                    match value["fault"].as_str() {
                        Some("close_before_reply") => HistoryFault::CloseBeforeReply,
                        Some("duplicate") => HistoryFault::Duplicate,
                        Some("overlap") => {
                            HistoryFault::Overlap(value["rows"].as_i64().unwrap_or(1))
                        }
                        Some("never_ready") => HistoryFault::NeverReady,
                        Some("empty") => HistoryFault::Empty,
                        other => return Err(format_err(format!("未知的 history_fault {other:?}"))),
                    },
                )),
                "recv" => steps.push_back(parse_recv(raw)?),
                "expect" => steps.push_back(Step::Expect {
                    source: source?,
                    packet: value["packet"].clone(),
                    write: match value.get("write").and_then(Value::as_str) {
                        None | Some("ok") => WriteMode::Ok,
                        Some("fail") => WriteMode::Fail,
                        Some("drop") => WriteMode::Drop,
                        Some(other) => return Err(format_err(format!("未知的 write {other}"))),
                    },
                }),
                "clock" => steps.push_back(Step::Clock {
                    advance_ms: value["advance_ms"]
                        .as_u64()
                        .ok_or_else(|| format_err("clock 缺少 advance_ms"))?,
                }),
                "close" => steps.push_back(Step::Close {
                    source: source?,
                    reason,
                }),
                "open" => steps.push_back(Step::Open { source: source? }),
                "open_fail" => steps.push_back(Step::OpenFail {
                    source: source?,
                    reason,
                }),
                other => return Err(format_err(format!("第 {} 步的类型 {other} 未知", n + 2))),
            }
        }
        if version == 1 && steps.iter().any(|s| !matches!(s, Step::Recv { .. })) {
            return Err(format_err("第 1 版的 fixture 只有 send 与 recv 步骤"));
        }
        Ok(Self {
            version,
            id: header["id"].as_str().unwrap_or_default().to_owned(),
            start_wall_ns: header["start_wall_ns"].as_i64().unwrap_or(0),
            assume_metadata,
            rights,
            accounts,
            auth_id: header["auth_id"].as_str().map(str::to_owned),
            steps,
            sends,
            http,
            backtest: header.get("backtest").map(|b| {
                let text = |k: &str| b[k].as_str().unwrap_or_default().to_owned();
                (text("start"), text("end"))
            }),
            history_header: header.get("history").is_some().then(|| header.clone()),
            history_faults,
            history: None,
        })
    }

    pub fn backtest(&self) -> Option<(&str, &str)> {
        self.backtest
            .as_ref()
            .map(|(s, e)| (s.as_str(), e.as_str()))
    }

    pub fn load_history(&mut self, base: &std::path::Path) -> Result<()> {
        let Some(header) = &self.history_header else {
            return Ok(());
        };
        let read = |file: &str| {
            std::fs::read_to_string(base.join(file))
                .map_err(|e| format_err(format!("无法读取 {file}：{e}")))
        };
        let symbols = match header["symbols_file"].as_str() {
            Some(file) => {
                serde_json::from_str(&read(file)?).map_err(|e| format_err(e.to_string()))?
            }
            None => serde_json::Map::new(),
        };
        let mut responder = HistoryResponder::new(symbols);
        if let Some(width) = header["page_width"].as_i64() {
            responder.set_page_width(width);
        }
        for (key, spec) in header["history"].as_object().into_iter().flatten() {
            if let Some(file) = spec["rows_file"].as_str() {
                responder.add_rows(key, &read(file)?)?;
            }
            if let Some(file) = spec["binding_file"].as_str() {
                responder.add_binding(key, &read(file)?)?;
            }
        }
        for (key, page, fault) in self.history_faults.drain(..) {
            responder.add_fault(&key, page, fault);
        }
        self.history = Some(responder);
        Ok(())
    }

    pub fn http_steps(&self) -> &[Value] {
        &self.http
    }

    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn start_wall_ns(&self) -> i64 {
        self.start_wall_ns
    }
    pub fn assume_metadata(&self) -> bool {
        self.assume_metadata
    }
    pub fn rights(&self) -> &AccessRights {
        &self.rights
    }
    pub fn accounts(&self) -> &[FixtureAccount] {
        &self.accounts
    }
    pub fn auth_id(&self) -> Option<&str> {
        self.auth_id.as_deref()
    }
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| {
            a.iter()
                .filter_map(|x| x.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn parse_recv(raw: &RawValue) -> Result<Step> {
    let (source, text) = match serde_json::from_str::<Wrapped<'_>>(raw.get()) {
        Ok(w) => {
            let source = parse_source(Some(&Value::String(w.source)))?;
            (source, w.packet.get().to_owned())
        }
        Err(_) => (None, raw.get().to_owned()),
    };
    let aid: Value = serde_json::from_str(&text).map_err(|e| format_err(e.to_string()))?;
    Ok(Step::Recv {
        source,
        is_rtn_data: aid["aid"] == "rtn_data",
        text,
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LinkState {
    Idle,
    Open,
}

struct FixtureLink {
    source: Option<usize>,
    generation: ConnectionGeneration,
    state: LinkState,
    peek_outstanding: bool,
    opened: bool,
}

pub struct FixtureTransport {
    steps: VecDeque<Step>,
    sends: VecDeque<Value>,
    events: VecDeque<TransportEvent>,
    links: std::collections::BTreeMap<LinkId, FixtureLink>,
    charts: Vec<String>,
    queries: Vec<String>,
    hists: Vec<String>,
    orders: std::collections::BTreeMap<usize, String>,
    sent: Vec<Outbound>,
    trade_sent: Vec<(usize, Value)>,
    pending: VecDeque<(usize, LinkId, EffectId, Value)>,
    mismatch: Option<String>,
    clock: VirtualClock,
    history: Option<HistoryResponder>,
}

fn link_source(link: LinkId) -> Option<usize> {
    (link.0 > 0).then(|| link.0 as usize - 1)
}

impl FixtureTransport {
    pub fn from_script(script: FixtureScript) -> Result<Self> {
        Ok(Self {
            steps: script.steps,
            sends: script.sends,
            events: VecDeque::new(),
            links: std::collections::BTreeMap::new(),
            charts: Vec::new(),
            queries: Vec::new(),
            hists: Vec::new(),
            orders: std::collections::BTreeMap::new(),
            sent: Vec::new(),
            trade_sent: Vec::new(),
            pending: VecDeque::new(),
            mismatch: None,
            clock: VirtualClock::new(script.start_wall_ns),
            history: script.history,
        })
    }

    pub fn sent(&self) -> &[Outbound] {
        &self.sent
    }
    pub fn trade_sent(&self) -> &[(usize, Value)] {
        &self.trade_sent
    }
    pub fn finished(&self) -> bool {
        self.steps.is_empty() && self.events.is_empty()
    }
    pub fn mismatch(&self) -> Option<&str> {
        self.mismatch.as_deref()
    }
    pub fn clock(&self) -> VirtualClock {
        self.clock.clone()
    }

    fn mismatch_once(&mut self, m: String) {
        self.mismatch.get_or_insert(m);
    }

    fn link_of(&self, source: Option<usize>) -> Option<(LinkId, &FixtureLink)> {
        self.links
            .iter()
            .find(|(_, l)| l.source == source)
            .map(|(id, l)| (*id, l))
    }

    fn unbound(&self, text: &str) -> bool {
        [
            ("\"$query:", self.queries.len()),
            ("\"$hist:", self.hists.len()),
        ]
        .iter()
        .any(|(prefix, known)| {
            text.match_indices(prefix).any(|(at, _)| {
                let digits: String = text[at + prefix.len()..]
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect();
                digits.parse::<usize>().is_ok_and(|n| n >= *known)
            })
        })
    }

    fn substitute(&self, text: &str) -> String {
        let mut out = text.to_owned();
        for (kind, ids) in [
            ("chart", &self.charts),
            ("query", &self.queries),
            ("hist", &self.hists),
        ] {
            for (n, id) in ids.iter().enumerate() {
                out = out.replace(
                    &format!("\"${kind}:{n}\""),
                    &serde_json::to_string(id).expect("字符串"),
                );
            }
        }
        for (n, id) in self.orders.iter().rev() {
            out = out.replace(&format!("$order:{n}"), id);
        }
        out
    }

    fn written(&mut self, link: LinkId, id: EffectId, packet: &WirePacket) -> bool {
        let slot = self.links.get_mut(&link).expect("Open 时已登记");
        let (source, generation) = (slot.source, slot.generation);
        let actual: Value =
            serde_json::from_slice(packet.as_bytes()).expect("核心的出站消息是 JSON");
        if let (None, Some(responder)) = (source, self.history.as_mut()) {
            if let Err(e) = responder.send(&actual) {
                self.mismatch_once(e.to_string());
            }
            if actual["aid"] != "peek_message" {
                self.sent.push(Outbound {
                    source: ConnectionSource::Market,
                    generation,
                    packet: packet.clone(),
                });
            }
            return true;
        }
        match actual["aid"].as_str() {
            Some("peek_message") => {
                slot.peek_outstanding = true;
                return true;
            }
            Some("set_chart") => {
                let id = actual["chart_id"].as_str().unwrap_or_default().to_owned();
                if !id.starts_with("TQRS_hist_") {
                    self.charts.push(id);
                } else if !self.hists.contains(&id) {
                    self.hists.push(id);
                }
            }
            Some("ins_query") if actual["query"] != "" => self
                .queries
                .push(actual["query_id"].as_str().unwrap_or_default().to_owned()),
            _ => {}
        }
        let Some(i) = source else {
            self.sent.push(Outbound {
                source: ConnectionSource::Market,
                generation,
                packet: packet.clone(),
            });
            if let Some(expected) = self.sends.pop_front() {
                let expected: Value = serde_json::from_str(&self.substitute(&expected.to_string()))
                    .expect("替换后仍是 JSON");
                if !send_matches(&expected, &actual) {
                    self.mismatch_once(format!(
                        "出站消息与 fixture 不一致：预期 {expected}，实际 {actual}"
                    ));
                }
            }
            return true;
        };
        self.trade_sent.push((i, actual.clone()));
        self.pending.push_back((i, link, id, actual));
        self.match_expects();
        self.release_unexpected();
        false
    }

    fn release_unexpected(&mut self) {
        let expecting: Vec<usize> = self
            .steps
            .iter()
            .filter_map(|s| match s {
                Step::Expect {
                    source: Some(s), ..
                } => Some(*s),
                _ => None,
            })
            .collect();
        let (keep, done): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|(i, ..)| expecting.contains(i));
        self.pending = keep;
        for (_, _, id, _) in done {
            self.events.push_back(TransportEvent::WriteFinished {
                id,
                result: WriteResult::Written,
            });
        }
    }

    fn match_expects(&mut self) {
        while let Some(Step::Expect {
            source: Some(s),
            packet,
            write,
        }) = self.steps.front()
        {
            let (s, expected, write) = (*s, packet.clone(), *write);
            let Some(at) = self.pending.iter().position(|(i, ..)| *i == s) else {
                return;
            };
            let (_, link, id, actual) = self.pending.remove(at).expect("刚找到");
            let mut orders = std::mem::take(&mut self.orders);
            let ok = expect_matches(&expected, &actual, &mut orders);
            if !ok {
                self.orders = orders;
                if actual["aid"] == expected["aid"] {
                    self.mismatch_once(format!(
                        "出站消息与 fixture 的 expect 不一致：预期 {expected}，实际 {actual}"
                    ));
                }
                self.events.push_back(TransportEvent::WriteFinished {
                    id,
                    result: WriteResult::Written,
                });
                continue;
            }
            self.orders = orders;
            self.steps.pop_front();
            let result = match write {
                WriteMode::Ok => WriteResult::Written,
                WriteMode::Fail => WriteResult::NotWritten(TransportError::new(
                    TransportErrorKind::Io,
                    "fixture 指定写失败",
                )),
                WriteMode::Drop => {
                    let error =
                        TransportError::new(TransportErrorKind::Io, "fixture 指定写入后断开");
                    self.close_link(link, CloseReason::Error(error.clone()));
                    WriteResult::Unknown(error)
                }
            };
            self.events
                .push_back(TransportEvent::WriteFinished { id, result });
        }
    }

    fn close_link(&mut self, link: LinkId, reason: CloseReason) {
        let slot = self.links.get_mut(&link).expect("已登记");
        slot.state = LinkState::Idle;
        slot.peek_outstanding = false;
        self.events.push_back(TransportEvent::Closed {
            link,
            generation: slot.generation,
            reason,
        });
    }

    fn poll_event(&mut self) -> Option<TransportEvent> {
        if let Some(e) = self.events.pop_front() {
            return Some(e);
        }
        let md = self
            .link_of(None)
            .filter(|(_, l)| l.state == LinkState::Open)
            .map(|(link, l)| (link, l.generation));
        if let Some((link, generation)) = md
            && let Some(responder) = self.history.as_mut()
        {
            if responder.take_close() {
                let error = TransportError::new(
                    TransportErrorKind::Io,
                    "fixture 的 history_fault 要求断开",
                );
                self.close_link(link, CloseReason::Error(error));
                return self.events.pop_front();
            }
            if let Some(reply) = responder.reply() {
                let packet = WirePacket::from_json(serde_json::to_vec(&reply).expect("JSON"));
                return Some(TransportEvent::Message(Incoming {
                    link,
                    generation,
                    packet,
                }));
            }
        }
        loop {
            match self.steps.front()? {
                Step::Clock { advance_ms } => {
                    self.clock.advance(advance_ms * 1_000_000);
                    self.steps.pop_front();
                }
                Step::Close { source, reason } => {
                    let source = *source;
                    let reason = reason.clone();
                    let (link, slot) = self.link_of(source)?;
                    if slot.state != LinkState::Open {
                        return None;
                    }
                    self.steps.pop_front();
                    let error = TransportError::new(TransportErrorKind::Io, reason);
                    self.close_link(link, CloseReason::Error(error));
                    return self.events.pop_front();
                }
                Step::Recv {
                    source,
                    text,
                    is_rtn_data,
                } => {
                    let (source, is_rtn_data) = (*source, *is_rtn_data);
                    let (link, slot) = self.link_of(source)?;
                    let gated = (is_rtn_data && source != Some(STATUS_SOURCE)) || source.is_none();
                    if slot.state != LinkState::Open || (gated && !slot.peek_outstanding) {
                        return None;
                    }
                    let generation = slot.generation;
                    if self.unbound(text) {
                        return None;
                    }
                    let packet = WirePacket::from_json(self.substitute(text));
                    if is_rtn_data {
                        self.links.get_mut(&link).expect("刚找到").peek_outstanding = false;
                    }
                    self.steps.pop_front();
                    return Some(TransportEvent::Message(Incoming {
                        link,
                        generation,
                        packet,
                    }));
                }
                Step::Expect {
                    source: Some(_), ..
                } => {
                    self.match_expects();
                    self.release_unexpected();
                    if self.events.is_empty() {
                        return None;
                    }
                    return self.events.pop_front();
                }
                _ => return None,
            }
        }
    }
}

fn expect_matches(
    expected: &Value,
    actual: &Value,
    orders: &mut std::collections::BTreeMap<usize, String>,
) -> bool {
    match (expected, actual) {
        (Value::String(e), _) if e == "$any" => true,
        (Value::String(e), Value::String(a)) if e.starts_with("$order:") => {
            let Ok(n) = e["$order:".len()..].parse::<usize>() else {
                return false;
            };
            orders.entry(n).or_insert_with(|| a.clone()) == a
        }
        (Value::Object(e), Value::Object(a))
            if e.get("aid") == Some(&"subscribe_trading_status".into()) =>
        {
            fn set(v: &Value) -> Vec<&str> {
                let mut s: Vec<&str> = v.as_str().unwrap_or_default().split(',').collect();
                s.sort_unstable();
                s
            }
            a.get("aid") == e.get("aid") && set(&e["ins_list"]) == set(&a["ins_list"])
        }
        (Value::Object(e), Value::Object(a)) => {
            e.len() == a.len()
                && e.iter()
                    .all(|(k, v)| a.get(k).is_some_and(|av| expect_matches(v, av, orders)))
        }
        _ => expected == actual,
    }
}

fn send_matches(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(e), Value::Object(a)) => {
            e.len() == a.len()
                && e.iter().all(|(k, v)| {
                    let Some(av) = a.get(k) else { return false };
                    match (k.as_str(), v) {
                        ("query", Value::String(q)) if q == "$quote_query" => av.is_string(),
                        ("ins_list", Value::String(list))
                            if expected["aid"] == "subscribe_quote" =>
                        {
                            let set = |s: &str| {
                                let mut v: Vec<String> = s
                                    .split(',')
                                    .filter(|x| !x.is_empty())
                                    .map(str::to_owned)
                                    .collect();
                                v.sort();
                                v
                            };
                            av.as_str().is_some_and(|a| set(a) == set(list))
                        }
                        _ => send_matches(v, av),
                    }
                })
        }
        _ => expected == actual,
    }
}

impl Transport for FixtureTransport {
    type Next<'a> = FixtureNext<'a>;

    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>> {
        match request {
            IoRequest::Open {
                link, generation, ..
            } => {
                let source = link_source(link);
                let opened = self.links.get(&link).is_some_and(|l| l.opened);
                let slot = self.links.entry(link).or_insert(FixtureLink {
                    source,
                    generation,
                    state: LinkState::Idle,
                    peek_outstanding: false,
                    opened: false,
                });
                slot.generation = generation;
                slot.peek_outstanding = false;
                let fail = |reason: &str| TransportEvent::OpenFailed {
                    link,
                    generation,
                    reason: TransportError::new(TransportErrorKind::Connect, reason),
                };
                let event = match self.steps.front() {
                    Some(Step::Open { source: s }) if *s == source => {
                        self.steps.pop_front();
                        Some(true)
                    }
                    Some(Step::OpenFail { source: s, reason }) if *s == source => {
                        let event = fail(reason);
                        self.steps.pop_front();
                        self.events.push_back(event);
                        Some(false)
                    }
                    _ if !opened => Some(true),
                    _ if source.is_none() && self.history.is_some() => {
                        self.history.as_mut().expect("刚确认").reconnect();
                        Some(true)
                    }
                    _ => None,
                };
                let slot = self.links.get_mut(&link).expect("刚登记");
                match event {
                    Some(true) => {
                        slot.state = LinkState::Open;
                        slot.opened = true;
                        self.events
                            .push_back(TransportEvent::Opened { link, generation });
                    }
                    Some(false) => slot.state = LinkState::Idle,
                    None => {
                        slot.state = LinkState::Idle;
                        self.mismatch_once("fixture 没有预期这次建连".to_owned());
                        self.events.push_back(fail("fixture 没有预期这次建连"));
                    }
                }
            }
            IoRequest::Write {
                link,
                generation,
                id,
                packet,
            } => {
                let open = self
                    .links
                    .get(&link)
                    .is_some_and(|l| l.state == LinkState::Open && l.generation == generation);
                let not_written = || {
                    WriteResult::NotWritten(TransportError::new(
                        TransportErrorKind::Io,
                        "连接未打开",
                    ))
                };
                match open.then(|| self.written(link, id, &packet)) {
                    None => self.events.push_back(TransportEvent::WriteFinished {
                        id,
                        result: not_written(),
                    }),
                    Some(true) => self.events.push_back(TransportEvent::WriteFinished {
                        id,
                        result: WriteResult::Written,
                    }),
                    Some(false) => {}
                }
            }
            IoRequest::Close { link, generation } => {
                let queued = self.events.iter().position(|e| {
                    matches!(e, TransportEvent::Opened { link: l, generation: g } if *l == link && *g == generation)
                });
                let current = self
                    .links
                    .get(&link)
                    .filter(|l| l.generation == generation)
                    .map(|l| l.state);
                if let Some(i) = queued {
                    self.events.remove(i);
                    self.links.get_mut(&link).expect("已登记").state = LinkState::Idle;
                    let reason = TransportError::new(TransportErrorKind::Cancelled, "建连被取消");
                    self.events.push_back(TransportEvent::OpenFailed {
                        link,
                        generation,
                        reason,
                    });
                } else if current == Some(LinkState::Open) {
                    self.close_link(link, CloseReason::Requested);
                }
            }
        }
        Ok(())
    }

    fn next_event(&mut self) -> FixtureNext<'_> {
        FixtureNext(self)
    }
}

pub struct FixtureNext<'a>(&'a mut FixtureTransport);

impl Future for FixtureNext<'_> {
    type Output = Result<Option<TransportEvent>>;
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.0.poll_event() {
            Some(e) => Poll::Ready(Ok(Some(e))),
            None => Poll::Pending,
        }
    }
}

type Rows = std::collections::BTreeMap<i64, serde_json::Map<String, Value>>;
type Legs = Vec<(String, std::collections::BTreeMap<i64, i64>)>;

#[derive(Clone, Debug)]
pub struct HistoryResponder {
    series: std::collections::HashMap<String, Rows>,
    bindings: std::collections::HashMap<String, Legs>,
    symbols: serde_json::Map<String, Value>,
    pending: Vec<Value>,
    peek: bool,
    faults: Vec<(String, u32, HistoryFault)>,
    served: std::collections::HashMap<String, u32>,
    close: bool,
    page_width: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HistoryFault {
    CloseBeforeReply,
    Duplicate,
    Overlap(i64),
    NeverReady,
    Empty,
}

impl HistoryResponder {
    pub fn new(symbols: serde_json::Map<String, Value>) -> Self {
        Self {
            series: Default::default(),
            bindings: Default::default(),
            symbols,
            pending: vec![serde_json::json!({"mdhis_more_data": false})],
            peek: false,
            faults: Vec::new(),
            served: Default::default(),
            close: false,
            page_width: None,
        }
    }
    pub fn set_page_width(&mut self, width: i64) {
        self.page_width = Some(width);
    }

    pub fn add_fault(&mut self, key: &str, page: u32, fault: HistoryFault) {
        self.faults.push((key.to_owned(), page, fault));
    }

    pub fn take_close(&mut self) -> bool {
        std::mem::take(&mut self.close)
    }

    pub fn reconnect(&mut self) {
        self.pending = vec![serde_json::json!({"mdhis_more_data": false})];
        self.peek = false;
    }

    pub fn add_rows(&mut self, key: &str, csv: &str) -> Result<()> {
        let mut lines = csv.lines().filter(|l| !l.trim().is_empty());
        let header: Vec<&str> = lines
            .next()
            .ok_or_else(|| Error::InvalidRequest(format!("{key} 的行文件是空的")))?
            .split(',')
            .collect();
        let rows = self.series.entry(key.to_owned()).or_default();
        for line in lines {
            let mut row = serde_json::Map::new();
            let mut id = None;
            for (name, cell) in header.iter().zip(line.split(',')) {
                let value = if cell.is_empty() {
                    Value::String("-".into())
                } else if let Ok(v) = cell.parse::<i64>() {
                    Value::from(v)
                } else {
                    let v: f64 = cell.parse().map_err(|_| {
                        Error::InvalidRequest(format!("{key} 的行文件有非数值的格：{cell:?}"))
                    })?;
                    Value::from(v)
                };
                if *name == "id" {
                    id = value.as_i64();
                } else {
                    row.insert((*name).to_owned(), value);
                }
            }
            let id = id
                .ok_or_else(|| Error::InvalidRequest(format!("{key} 的行缺少整数 id：{line:?}")))?;
            rows.insert(id, row);
        }
        Ok(())
    }

    pub fn add_binding(&mut self, key: &str, csv: &str) -> Result<()> {
        let mut lines = csv.lines().filter(|l| !l.trim().is_empty());
        let header: Vec<&str> = lines
            .next()
            .ok_or_else(|| Error::InvalidRequest(format!("{key} 的 binding 文件是空的")))?
            .split(',')
            .collect();
        let mut legs: Vec<(String, std::collections::BTreeMap<i64, i64>)> = header[1..]
            .iter()
            .map(|s| ((*s).to_owned(), Default::default()))
            .collect();
        for line in lines {
            let cells: Vec<&str> = line.split(',').collect();
            let parse = |c: &str| {
                c.parse::<i64>().map_err(|_| {
                    Error::InvalidRequest(format!("{key} 的 binding 有非整数的格：{c:?}"))
                })
            };
            let main = parse(cells[0])?;
            for (leg, cell) in legs.iter_mut().zip(&cells[1..]) {
                if !cell.is_empty() {
                    leg.1.insert(main, parse(cell)?);
                }
            }
        }
        self.bindings.insert(key.to_owned(), legs);
        Ok(())
    }

    pub fn send(&mut self, packet: &Value) -> Result<()> {
        match packet["aid"].as_str() {
            Some("peek_message") => self.peek = true,
            Some("set_chart") if packet["ins_list"].as_str().is_some_and(|s| !s.is_empty()) => {
                let key = format!(
                    "{}|{}",
                    packet["ins_list"].as_str().unwrap_or_default(),
                    packet["duration"]
                );
                let n = self.served.entry(key.clone()).or_default();
                *n += 1;
                let n = *n;
                let fault = self
                    .faults
                    .iter()
                    .find(|f| f.0 == key && f.1 == n)
                    .map(|f| f.2.clone());
                if fault == Some(HistoryFault::CloseBeforeReply) {
                    self.close = true;
                    return Ok(());
                }
                let page = self.page(packet, fault.as_ref())?;
                if fault == Some(HistoryFault::Duplicate) {
                    self.pending.push(page.clone());
                }
                self.pending.push(page);
            }
            Some("ins_query") if packet["query"].as_str().is_some_and(|s| !s.is_empty()) => {
                let reply = self.query(packet);
                self.pending.push(reply);
            }
            Some("subscribe_quote") => {
                let list = packet["ins_list"].as_str().unwrap_or_default();
                let quotes: serde_json::Map<String, Value> = list
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        (
                            s.to_owned(),
                            serde_json::json!({"datetime": "2026-09-16 10:00:00.000000"}),
                        )
                    })
                    .collect();
                self.pending
                    .push(serde_json::json!({"ins_list": list, "quotes": quotes}));
            }
            _ => {}
        }
        Ok(())
    }

    pub fn reply(&mut self) -> Option<Value> {
        if !self.peek || self.pending.is_empty() {
            return None;
        }
        self.peek = false;
        Some(serde_json::json!({"aid": "rtn_data", "data": std::mem::take(&mut self.pending)}))
    }

    fn page(&self, req: &Value, fault: Option<&HistoryFault>) -> Result<Value> {
        let ins = req["ins_list"].as_str().unwrap_or_default();
        let dur = req["duration"].as_i64().unwrap_or(0);
        let symbols: Vec<&str> = ins.split(',').collect();
        let rows_of = |s: &str| {
            self.series
                .get(&format!("{s}|{dur}"))
                .ok_or_else(|| Error::InvalidRequest(format!("历史应答器没有 {s}|{dur} 的行")))
        };
        let empty = Rows::new();
        let main = match fault {
            Some(HistoryFault::Empty) => &empty,
            _ => rows_of(symbols[0])?,
        };
        let last_id = main.keys().next_back().copied().unwrap_or(-1);
        let width = req["view_width"].as_i64().unwrap_or(0);
        let cut = width - self.page_width.map_or(width, |w| w.min(width));
        let overlap = match fault {
            Some(HistoryFault::Overlap(n)) => *n,
            _ => 0,
        };
        let (left, right) = match req["left_kline_id"].as_i64() {
            Some(left) => (left - overlap, left - overlap + width - 1 - cut),
            None => {
                let focus = req["focus_datetime"].as_i64().unwrap_or(0);
                let focus_id = main
                    .iter()
                    .find(|(_, r)| r["datetime"].as_i64().is_some_and(|d| d >= focus))
                    .map_or(last_id + 1, |(id, _)| *id);
                let left = focus_id - req["focus_position"].as_i64().unwrap_or(0);
                (left + cut, left + width - 1)
            }
        };
        let (left, right) = if last_id == -1 {
            (-1, -1)
        } else {
            (left, right)
        };
        let window = |rows: &Rows, ids: &mut dyn Iterator<Item = i64>| {
            let data: serde_json::Map<String, Value> = ids
                .filter_map(|id| {
                    rows.get(&id)
                        .map(|r| (id.to_string(), Value::Object(r.clone())))
                })
                .collect();
            Value::Object(data)
        };
        let chart_id = req["chart_id"].as_str().unwrap_or_default();
        let mut element = serde_json::json!({
            "charts": {chart_id: {"left_id": left, "right_id": right, "more_data": false,
                                  "ready": fault != Some(&HistoryFault::NeverReady), "state": req}},
            "mdhis_more_data": false,
        });
        let main_data = window(main, &mut (left..=right));
        if dur == 0 {
            element["ticks"] =
                serde_json::json!({symbols[0]: {"last_id": last_id, "data": main_data}});
            return Ok(element);
        }
        let dur_key = dur.to_string();
        element["klines"] = serde_json::json!({symbols[0]: {dur_key.clone(): {"last_id": last_id, "data": main_data}}});
        if symbols.len() > 1 {
            let legs = self.bindings.get(&format!("{ins}|{dur}")).ok_or_else(|| {
                Error::InvalidRequest(format!("历史应答器没有 {ins}|{dur} 的 binding"))
            })?;
            let mut binding = serde_json::Map::new();
            for (other, map) in legs {
                let rows = rows_of(other)?;
                let pairs: Vec<(i64, i64)> =
                    map.range(left..=right).map(|(m, o)| (*m, *o)).collect();
                binding.insert(
                    other.clone(),
                    pairs
                        .iter()
                        .map(|(m, o)| (m.to_string(), Value::from(*o)))
                        .collect::<serde_json::Map<_, _>>()
                        .into(),
                );
                let other_last = rows.keys().next_back().copied().unwrap_or(-1);
                element["klines"][other.as_str()] = serde_json::json!({dur_key.clone(): {
                    "last_id": other_last, "data": window(rows, &mut pairs.iter().map(|p| p.1))}});
            }
            element["klines"][symbols[0]][&dur_key]["binding"] = Value::Object(binding);
        }
        Ok(element)
    }

    fn query(&self, req: &Value) -> Value {
        symbol_query(&self.symbols, req)
    }
}

pub(crate) fn symbol_query(symbols: &serde_json::Map<String, Value>, req: &Value) -> Value {
    let text = req["query"].as_str().unwrap_or_default();
    let listed: Vec<String> = match req["variables"]["instrument_id"].as_array() {
        Some(ids) => ids
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect(),
        None => text
            .split_once("instrument_id: [")
            .and_then(|(_, rest)| rest.split_once(']'))
            .map(|(list, _)| {
                list.split(',')
                    .map(|s| s.trim().trim_matches('"').to_owned())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default(),
    };
    let items: Vec<Value> = listed
        .iter()
        .filter_map(|s| symbols.get(s).cloned())
        .collect();
    let mut node = match listed.iter().find(|s| !symbols.contains_key(*s)) {
        Some(missing) => serde_json::json!({"query": text, "error": format!(
                "failed to execute graphql operation, errors: [variable instrument_id: [{missing}] contains non-existent instrument: {missing}]")}),
        None => serde_json::json!({"query": text, "result": {"multi_symbol_info": items}}),
    };
    if req.get("variables").is_some() {
        node["variables"] = req["variables"].clone();
    }
    let id = req["query_id"].as_str().unwrap_or_default();
    serde_json::json!({"symbols": {id: node}})
}
