use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::core::{CoreOptions, TqCore};
use crate::model::{
    ConnectionSource, Error, ExchangeId, InstrumentClass, Result, Symbol, TradingDay, invalid,
};
use crate::option::OptionClass;
use crate::protocol::{Node, WirePacket, json_packet};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RequestId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestKind {
    Graphql,
    Symbols,
    Options,
    Http,
    History,
    Preview,
    SettlementInfo,
    TradingStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestState {
    Pending,
    Ready,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct RequestStatus {
    pub kind: RequestKind,
    pub state: RequestState,
    pub source: Option<ConnectionSource>,
    pub resent: bool,
    pub cleanup_pending: bool,
}

#[derive(Clone, Debug)]
pub struct GraphqlRequest {
    pub query: String,
    pub variables_json: String,
    pub query_id: Option<String>,
    pub use_cache: bool,
    pub clear_after: bool,
}

struct SlotData {
    query_id: String,
    query: String,
    variables_json: String,
    variables: serde_json::Value,
    node_json: String,
    is_error: bool,
}

#[derive(Clone)]
pub struct QuerySlot {
    data: Arc<SlotData>,
    from_cache: bool,
}

impl QuerySlot {
    pub fn query_id(&self) -> &str {
        &self.data.query_id
    }
    pub fn query(&self) -> &str {
        &self.data.query
    }
    pub fn variables_json(&self) -> &str {
        &self.data.variables_json
    }
    pub fn node_json(&self) -> &str {
        &self.data.node_json
    }
    pub fn is_error(&self) -> bool {
        self.data.is_error
    }
    pub fn from_cache(&self) -> bool {
        self.from_cache
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Typed {
    Graphql,
    Symbols {
        exchange_local: Option<ExchangeId>,
    },
    Cont {
        exchange_id: Option<ExchangeId>,
        product_id: Option<String>,
    },
    Options,
    Infos {
        symbols: Vec<Symbol>,
    },
}

pub(crate) struct GraphqlState {
    query_id: String,
    query: String,
    variables_json: String,
    variables: serde_json::Value,
    send_variables: bool,
    managed_id: bool,
    clear_after: bool,
    typed: Typed,
    node: Option<Node<'static>>,
    queued: bool,
    sent: bool,
}

pub(crate) enum Payload {
    Slot(QuerySlot),
    Http(HttpResult),
    History,
    Preview(crate::trade::OrderPreview),
    SettlementInfo(Arc<str>),
}

pub(crate) enum Outcome {
    Pending,
    Ready(Payload),
    Failed(Error),
    Cancelled,
}

pub(crate) struct Entry {
    pub(crate) kind: RequestKind,
    pub(crate) source: Option<ConnectionSource>,
    pub(crate) resent: bool,
    pub(crate) resend: bool,
    pub(crate) graphql: Option<GraphqlState>,
    pub(crate) http: Option<(HttpQuery, bool)>,
    pub(crate) history: Option<crate::history::Collector>,
    pub(crate) preview: Option<crate::trade::PreviewState>,
    pub(crate) statement_day: Option<TradingDay>,
    pub(crate) outcome: Outcome,
}

impl Entry {
    fn state(&self) -> RequestState {
        match self.outcome {
            Outcome::Pending => RequestState::Pending,
            Outcome::Ready(_) => RequestState::Ready,
            Outcome::Failed(_) => RequestState::Failed,
            Outcome::Cancelled => RequestState::Cancelled,
        }
    }
}

#[derive(Default)]
pub(crate) struct RequestBook {
    next: u64,
    next_query: u64,
    pub(crate) next_chart: u64,
    pub(crate) entries: BTreeMap<RequestId, Entry>,
    completed: VecDeque<RequestId>,
    slots: Vec<Arc<SlotData>>,
    slot_bytes: usize,
    pub(crate) clears: Vec<WirePacket>,
    cleared: Vec<String>,
    pub(crate) preview_out: Vec<(crate::model::AccountKey, WirePacket)>,
    pub(crate) mirror: crate::history::Mirror,
    pub(crate) diagnostics: RequestDiagnostics,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RequestDiagnostics {
    pub(crate) completed: u64,
    pub(crate) failed: u64,
    pub(crate) cancelled: u64,
    pub(crate) resent: u64,
    pub(crate) slots_evicted: u64,
    pub(crate) cache_hits: u64,
    pub(crate) unmatched_query_nodes: u64,
}

impl RequestBook {
    pub(crate) fn alloc(&mut self) -> RequestId {
        self.next += 1;
        RequestId(self.next)
    }

    pub(crate) fn pending(&self) -> usize {
        self.entries
            .values()
            .filter(|e| matches!(e.outcome, Outcome::Pending))
            .count()
    }

    pub(crate) fn slots(&self) -> (usize, usize) {
        (self.slots.len(), self.slot_bytes)
    }

    pub(crate) fn finish(&mut self, id: RequestId, outcome: Outcome) {
        let entry = self.entries.get_mut(&id).expect("调用方已确认");
        debug_assert!(matches!(entry.outcome, Outcome::Pending), "终态不再改变");
        match &outcome {
            Outcome::Ready(_) => self.diagnostics.completed += 1,
            Outcome::Failed(_) => self.diagnostics.failed += 1,
            Outcome::Cancelled => self.diagnostics.cancelled += 1,
            Outcome::Pending => unreachable!("finish 只写终态"),
        }
        entry.outcome = outcome;
        if let Some(g) = &entry.graphql
            && g.clear_after
            && g.sent
        {
            self.clears.push(json_packet(
                &serde_json::json!({"aid": "ins_query", "query_id": g.query_id, "query": ""}),
            ));
            self.cleared.push(g.query_id.clone());
        }
        if let Some(c) = entry.history.as_mut().filter(|c| c.sent) {
            self.clears.push(c.clear_packet());
            c.sent = false;
        }
        if let Some(p) = entry.preview.as_mut().filter(|p| p.sent) {
            self.preview_out.push((p.account.clone(), p.clear_packet()));
            p.sent = false;
        }
        self.completed.push_back(id);
    }

    fn cached(
        &mut self,
        query: &str,
        variables: Option<&serde_json::Value>,
    ) -> Option<Arc<SlotData>> {
        let at = self
            .slots
            .iter()
            .rposition(|s| s.query == query && variables.is_none_or(|v| s.variables == *v))?;
        let slot = self.slots.remove(at);
        self.slots.push(slot.clone());
        self.diagnostics.cache_hits += 1;
        Some(slot)
    }

    fn store(&mut self, slot: Arc<SlotData>, options: &CoreOptions) -> Result<()> {
        let bytes = slot_bytes(&slot);
        if let Some(at) = self.slots.iter().position(|s| s.query_id == slot.query_id) {
            let old = self.slots.remove(at);
            self.slot_bytes -= slot_bytes(&old);
        }
        while self.slots.len() + 1 > options.max_query_slots
            || self.slot_bytes + bytes > options.max_query_slot_bytes
        {
            let Some(at) = self.slots.iter().position(|s| Arc::strong_count(s) == 1) else {
                return Err(Error::ResourceExhausted(format!(
                    "查询结果槽已有 {} 个、{} 字节，全部被持有",
                    self.slots.len(),
                    self.slot_bytes
                )));
            };
            let old = self.slots.remove(at);
            self.slot_bytes -= slot_bytes(&old);
            self.diagnostics.slots_evicted += 1;
        }
        self.slot_bytes += bytes;
        self.slots.push(slot);
        Ok(())
    }

    pub(crate) fn take_packets(&mut self) -> Vec<WirePacket> {
        let mut out = Vec::new();
        for entry in self.entries.values_mut() {
            let Some(g) = entry.graphql.as_mut().filter(|g| g.queued) else {
                continue;
            };
            let mut pack =
                serde_json::json!({"aid": "ins_query", "query_id": g.query_id, "query": g.query});
            if g.send_variables {
                pack["variables"] = g.variables.clone();
            }
            out.push(json_packet(&pack));
            g.queued = false;
            g.sent = true;
        }
        out.append(&mut self.clears);
        for entry in self.entries.values_mut() {
            if let Some(c) = entry.history.as_mut().filter(|c| c.queued)
                && matches!(entry.outcome, Outcome::Pending)
            {
                out.push(c.take_request());
            }
        }
        out
    }

    pub(crate) fn market_closed(&mut self) {
        let mut failed = Vec::new();
        for (id, entry) in &mut self.entries {
            if !matches!(entry.outcome, Outcome::Pending) {
                continue;
            }
            let answered = if let Some(g) = entry.graphql.as_mut().filter(|g| g.sent) {
                g.node = None;
                false
            } else if let Some(c) = entry.history.as_mut().filter(|c| c.sent) {
                c.connection_lost();
                c.answered
            } else {
                continue;
            };
            if entry.resent && !answered {
                failed.push(*id);
            } else {
                entry.resend = true;
            }
        }
        for id in failed {
            self.finish(
                id,
                Outcome::Failed(Error::Connection("请求在重发之后连接再次断开".into())),
            );
        }
        self.clears.clear();
        self.reset_mirror();
    }

    pub(crate) fn market_opened(&mut self, nonce: &str) {
        for entry in self.entries.values_mut() {
            if !entry.resend {
                continue;
            }
            entry.resend = false;
            entry.resent = true;
            self.diagnostics.resent += 1;
            if let Some(c) = entry.history.as_mut() {
                c.resend();
                continue;
            }
            let g = entry.graphql.as_mut().expect("只有查询和历史请求会重发");
            if g.managed_id {
                self.next_query += 1;
                g.query_id = managed_id(nonce, self.next_query);
            }
            g.queued = true;
            g.sent = false;
        }
    }

    pub(crate) fn close(&mut self) {
        let pending: Vec<RequestId> = self
            .entries
            .iter()
            .filter(|(_, e)| matches!(e.outcome, Outcome::Pending))
            .map(|(id, _)| *id)
            .collect();
        for id in pending {
            let entry = self.entries.get_mut(&id).expect("刚取出");
            if let Some(g) = entry.graphql.as_mut() {
                g.clear_after = false;
            }
            if let Some(c) = entry.history.as_mut() {
                c.sent = false;
            }
            if let Some(p) = entry.preview.as_mut() {
                p.sent = false;
            }
            self.finish(id, Outcome::Failed(Error::Closed));
        }
        self.clears.clear();
    }

    pub(crate) fn apply_replies(
        &mut self,
        edits: Vec<(String, Node<'static>)>,
        options: &CoreOptions,
    ) {
        let mut touched: Vec<RequestId> = Vec::new();
        for (query_id, node) in edits {
            let owner = self.entries.iter_mut().find(|(_, e)| {
                matches!(e.outcome, Outcome::Pending)
                    && e.graphql
                        .as_ref()
                        .is_some_and(|g| g.sent && g.query_id == query_id)
            });
            let Some((id, entry)) = owner else {
                if let Some(at) = self.cleared.iter().position(|q| *q == query_id) {
                    if node == Node::Null {
                        self.cleared.remove(at);
                    }
                } else {
                    self.diagnostics.unmatched_query_nodes += 1;
                }
                continue;
            };
            let g = entry.graphql.as_mut().expect("上面已确认");
            match node {
                Node::Null => g.node = None,
                node => merge(&mut g.node, node),
            }
            if !touched.contains(id) {
                touched.push(*id);
            }
        }
        for id in touched {
            let entry = self.entries.get_mut(&id).expect("刚找到");
            let g = entry.graphql.as_ref().expect("上面已确认");
            let Some(node) = &g.node else { continue };
            let is_error = node.get("error").is_some() || node.get("errors").is_some();
            if node.get("result").is_none() && !is_error {
                continue;
            }
            let slot = Arc::new(SlotData {
                query_id: g.query_id.clone(),
                query: g.query.clone(),
                variables_json: g.variables_json.clone(),
                variables: g.variables.clone(),
                node_json: to_json(node),
                is_error,
            });
            let outcome = match self.store(slot.clone(), options) {
                Ok(()) => Outcome::Ready(Payload::Slot(QuerySlot {
                    data: slot,
                    from_cache: false,
                })),
                Err(e) => Outcome::Failed(e),
            };
            self.finish(id, outcome);
        }
    }

    fn status(&self, id: RequestId) -> Option<RequestStatus> {
        let e = self.entries.get(&id)?;
        Some(RequestStatus {
            kind: e.kind,
            state: e.state(),
            source: e.source.clone(),
            resent: e.resent,
            cleanup_pending: !self.clears.is_empty() && !matches!(e.outcome, Outcome::Pending),
        })
    }

    pub(crate) fn trade_queries_closed(&mut self, account: &crate::model::AccountKey) {
        self.preview_out.retain(|(a, _)| a != account);
        let ids: Vec<RequestId> = self
            .entries
            .iter_mut()
            .filter(|(_, e)| matches!(e.outcome, Outcome::Pending))
            .filter_map(|(id, e)| {
                if let Some(p) = e.preview.as_mut().filter(|p| p.account == *account) {
                    p.sent = false;
                } else if !matches!(&e.source, Some(ConnectionSource::Trade(key)) if key == account && e.statement_day.is_some()) {
                    return None;
                }
                Some(*id)
            })
            .collect();
        for id in ids {
            self.finish(
                id,
                Outcome::Failed(Error::Connection("查询所在的交易连接已断开".into())),
            );
        }
    }

    pub(crate) fn take_ready(
        &mut self,
        id: RequestId,
        kind: RequestKind,
    ) -> Result<(Payload, Typed)> {
        let entry = self
            .entries
            .get(&id)
            .ok_or_else(|| Error::InvalidRequest(format!("请求 {id:?} 不存在或已释放")))?;
        if entry.kind != kind {
            return invalid(format!(
                "请求 {id:?} 的种类是 {:?}，不是 {kind:?}",
                entry.kind
            ));
        }
        match &entry.outcome {
            Outcome::Pending => return invalid(format!("请求 {id:?} 尚未完成")),
            Outcome::Cancelled => return invalid(format!("请求 {id:?} 已取消")),
            Outcome::Failed(_) | Outcome::Ready(_) => {}
        }
        let entry = self.entries.remove(&id).expect("上面已确认");
        let typed = entry.graphql.map_or(Typed::Graphql, |g| g.typed);
        match entry.outcome {
            Outcome::Ready(payload) => Ok((payload, typed)),
            Outcome::Failed(e) => Err(e),
            _ => unreachable!("上面已排除"),
        }
    }
}

fn slot_bytes(slot: &SlotData) -> usize {
    slot.node_json.len() + slot.query.len() + slot.variables_json.len() + slot.query_id.len()
}

fn managed_id(nonce: &str, n: u64) -> String {
    format!("TQRS_query_{nonce}_{n}")
}

pub(crate) fn merge(target: &mut Option<Node<'static>>, edit: Node<'static>) {
    match (target.as_mut(), edit) {
        (Some(Node::Obj(entries)), Node::Obj(edits)) => {
            for (key, value) in edits {
                let at = entries.iter().position(|(k, _)| *k == key);
                match (at, value) {
                    (Some(i), Node::Null) => {
                        entries.remove(i);
                    }
                    (None, Node::Null) => {}
                    (Some(i), value @ Node::Obj(_)) => {
                        let mut slot = Some(std::mem::replace(&mut entries[i].1, Node::Null));
                        merge(&mut slot, value);
                        entries[i].1 = slot.expect("合并后仍有值");
                    }
                    (Some(i), value) => entries[i].1 = value,
                    (None, value) => {
                        let mut slot = None;
                        merge(&mut slot, value);
                        entries.push((key, slot.expect("合并后仍有值")));
                    }
                }
            }
        }
        (_, Node::Obj(edits)) => {
            let mut fresh = Some(Node::Obj(Vec::new()));
            merge(&mut fresh, Node::Obj(edits));
            *target = fresh;
        }
        (_, value) => *target = Some(value),
    }
}

pub(crate) fn to_json(node: &Node<'_>) -> String {
    let mut out = String::new();
    write_json(node, &mut out);
    out
}

fn write_json(node: &Node<'_>, out: &mut String) {
    match node {
        Node::Null => out.push_str("null"),
        Node::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Node::Int(i) => out.push_str(&i.to_string()),
        Node::UInt(u) => out.push_str(&u.to_string()),
        Node::Float(f) => out.push_str(&format!("{f:?}")),
        Node::Str(s) => out.push_str(&serde_json::to_string(s.as_ref()).expect("字符串总能序列化")),
        Node::Arr(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out);
            }
            out.push(']');
        }
        Node::Obj(entries) => {
            out.push('{');
            for (i, (k, v)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k.as_ref()).expect("字符串总能序列化"));
                out.push(':');
                write_json(v, out);
            }
            out.push('}');
        }
    }
}

pub(crate) fn owned(node: &Node<'_>) -> Node<'static> {
    match node {
        Node::Null => Node::Null,
        Node::Bool(b) => Node::Bool(*b),
        Node::Int(i) => Node::Int(*i),
        Node::UInt(u) => Node::UInt(*u),
        Node::Float(f) => Node::Float(*f),
        Node::Str(s) => Node::Str(Cow::Owned(s.to_string())),
        Node::Arr(items) => Node::Arr(items.iter().map(owned).collect()),
        Node::Obj(entries) => Node::Obj(
            entries
                .iter()
                .map(|(k, v)| (Cow::Owned(k.to_string()), owned(v)))
                .collect(),
        ),
    }
}

#[derive(Clone, Debug, Default)]
pub struct SymbolFilter {
    pub ins_class: Option<Vec<InstrumentClass>>,
    pub exchange_id: Option<Vec<ExchangeId>>,
    pub product_id: Option<Vec<String>>,
    pub expired: Option<bool>,
    pub has_night: Option<bool>,
    pub exchange_local: bool,
}

const FUTURE_EXCHANGES: [&str; 6] = ["CFFEX", "SHFE", "DCE", "CZCE", "INE", "GFEX"];

impl SymbolFilter {
    pub fn normalized(mut self) -> Self {
        let class = matches!(
            self.ins_class.as_deref(),
            Some([InstrumentClass::Index | InstrumentClass::Cont])
        );
        let exchange = matches!(self.exchange_id.as_deref(), Some([e]) if FUTURE_EXCHANGES.contains(&e.as_str()));
        self.exchange_local = class && exchange;
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OptionInfo {
    pub symbol: Symbol,
    pub english_name: String,
    pub option_class: OptionClass,
    pub strike_price: f64,
    pub expired: bool,
    pub expire_datetime_ns: i64,
    pub last_exercise_datetime_ns: i64,
    pub exercise_year: i32,
    pub exercise_month: u32,
}

#[derive(Clone, Debug, Default)]
pub struct OptionFilter {
    pub option_class: Option<OptionClass>,
    pub exercise_year: Option<i32>,
    pub exercise_month: Option<u32>,
    pub strike_price: Option<f64>,
    pub expired: Option<bool>,
    pub has_a: Option<bool>,
    pub has_ms: Option<bool>,
    pub nearbys: Option<Vec<u32>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct OptionLevels {
    pub in_money: Vec<Symbol>,
    pub at_money: Vec<Symbol>,
    pub out_of_money: Vec<Symbol>,
}

enum Arg {
    Enums(Vec<String>),
    Strings(Vec<String>),
    Bool(bool),
    Int(i64),
}

fn render_arg(arg: &Arg) -> String {
    let quote = |s: &str| python_json_string(s);
    match arg {
        Arg::Enums(v) => format!("[{}]", v.join(", ")),
        Arg::Strings(v) => format!(
            "[{}]",
            v.iter().map(|s| quote(s)).collect::<Vec<_>>().join(", ")
        ),
        Arg::Bool(b) => (if *b { "true" } else { "false" }).to_owned(),
        Arg::Int(i) => i.to_string(),
    }
}

fn python_json_string(s: &str) -> String {
    let mut out = String::from('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            c if (c as u32) < 0x20 || (c as u32) > 0x7e => {
                let mut buf = [0u16; 2];
                for unit in c.encode_utf16(&mut buf) {
                    out.push_str(&format!("\\u{unit:04x}"));
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn field_open(name: &str, args: &[(&str, Arg)], indent: usize) -> String {
    let pad = " ".repeat(indent);
    match args {
        [] => format!("{pad}{name} {{\n"),
        few if few.len() <= 3 => {
            let inline: Vec<String> = few
                .iter()
                .map(|(k, v)| format!("{k}: {}", render_arg(v)))
                .collect();
            format!("{pad}{name}({}) {{\n", inline.join(", "))
        }
        many => {
            let inner = " ".repeat(indent + 4);
            let lines: Vec<String> = many
                .iter()
                .map(|(k, v)| format!("{inner}{k}: {}\n", render_arg(v)))
                .collect();
            format!(
                "{pad}{name}(\n{}{}) {{\n",
                lines.concat(),
                " ".repeat(indent + 2)
            )
        }
    }
}

fn class_names(classes: &[InstrumentClass]) -> Vec<String> {
    classes
        .iter()
        .map(|c| crate::core::class_name(c).to_owned())
        .collect()
}

fn combo_to_md(product: &str) -> String {
    let rest = product
        .strip_prefix("SPC ")
        .or_else(|| product.strip_prefix("SP "));
    if let Some((left, right)) = rest.and_then(|r| r.split_once('&'))
        && [left, right]
            .iter()
            .all(|p| p.len() == 2 && p.bytes().all(|b| b.is_ascii_lowercase()))
    {
        return format!("{left}-{right}");
    }
    product.to_owned()
}

const BASIC_ID: &str = "    __typename\n    ... on basic {\n      instrument_id\n    }\n";

pub fn symbols_query_text(filter: &SymbolFilter, at_ns: Option<i64>) -> String {
    let mut args: Vec<(&str, Arg)> = Vec::new();
    if let Some(c) = &filter.ins_class {
        args.push(("class", Arg::Enums(class_names(c))));
    }
    if let Some(e) = filter
        .exchange_id
        .as_ref()
        .filter(|_| !filter.exchange_local)
    {
        args.push((
            "exchange_id",
            Arg::Strings(e.iter().map(|x| x.as_str().to_owned()).collect()),
        ));
    }
    if let Some(products) = &filter.product_id {
        let mut all = products.clone();
        for md in products.iter().map(|p| combo_to_md(p)) {
            if !all.contains(&md) {
                all.push(md);
            }
        }
        args.push(("product_id", Arg::Strings(all)));
    }
    if let Some(b) = filter.expired {
        args.push(("expired", Arg::Bool(b)));
    }
    if let Some(b) = filter.has_night {
        args.push(("has_night", Arg::Bool(b)));
    }
    if let Some(ts) = at_ns {
        args.push(("timestamp", Arg::Int(ts)));
    }
    format!(
        "query {{\n{}{BASIC_ID}  }}\n}}",
        field_open("multi_symbol_info", &args, 2)
    )
}

pub fn cont_symbols_query_text(has_night: Option<bool>, at_ns: Option<i64>) -> String {
    let mut args: Vec<(&str, Arg)> = vec![("class", Arg::Enums(vec!["CONT".into()]))];
    if let Some(b) = has_night {
        args.push(("has_night", Arg::Bool(b)));
    }
    if let Some(ts) = at_ns {
        args.push(("timestamp", Arg::Int(ts)));
    }
    let body = concat!(
        "    ... on derivative {\n      underlying {\n        edges {\n          node {\n",
        "            __typename\n            ... on basic {\n              instrument_id\n              exchange_id\n",
        "            }\n            ... on future {\n              product_id\n            }\n          }\n        }\n",
        "      }\n    }\n"
    );
    format!(
        "query {{\n{}{BASIC_ID}{body}  }}\n}}",
        field_open("multi_symbol_info", &args, 2)
    )
}

pub fn option_chain_query_text(underlying: &Symbol, at_ns: Option<i64>) -> String {
    let mut args: Vec<(&str, Arg)> = vec![(
        "instrument_id",
        Arg::Strings(vec![underlying.as_str().into()]),
    )];
    let mut derivative: Vec<(&str, Arg)> = vec![("class", Arg::Enums(vec!["OPTION".into()]))];
    if let Some(ts) = at_ns {
        args.push(("timestamp", Arg::Int(ts)));
        derivative.push(("timestamp", Arg::Int(ts)));
    }
    let node = concat!(
        "        edges {\n          node {\n            __typename\n            ... on basic {\n",
        "              class\n              instrument_id\n              exchange_id\n              english_name\n",
        "            }\n            ... on option {\n              expired\n              expire_datetime\n",
        "              last_exercise_datetime\n              strike_price\n              call_or_put\n            }\n",
        "          }\n        }\n      }\n"
    );
    format!(
        "query {{\n{}    __typename\n    ... on basic {{\n      instrument_id\n{}{node}    }}\n  }}\n}}",
        field_open("multi_symbol_info", &args, 2),
        field_open("derivatives", &derivative, 6)
    )
}

pub fn symbol_info_query_text(symbols: &[Symbol], at_ns: Option<i64>) -> String {
    let full = crate::market::quote_query(symbols);
    match at_ns {
        None => full,
        Some(ts) => {
            let head = field_open(
                "multi_symbol_info",
                &[
                    (
                        "instrument_id",
                        Arg::Strings(symbols.iter().map(|s| s.as_str().to_owned()).collect()),
                    ),
                    ("timestamp", Arg::Int(ts)),
                ],
                2,
            );
            let tail = &full[full.find(") {\n").expect("模板含参数的右括号") + 4..];
            format!("query {{\n{head}{tail}")
        }
    }
}

fn result_items<'n>(node: &'n Node<'n>) -> &'n [Node<'n>] {
    match node.get("result").and_then(|r| r.get("multi_symbol_info")) {
        Some(Node::Arr(items)) => items,
        _ => &[],
    }
}

fn instrument_id<'n>(node: &'n Node<'n>) -> Result<&'n str> {
    node.get("instrument_id")
        .and_then(Node::as_str)
        .ok_or_else(|| Error::Protocol("查询结果缺少字符串字段 instrument_id".into()))
}

fn edges<'n>(node: &'n Node<'n>, key: &str) -> &'n [Node<'n>] {
    match node.get(key).and_then(|u| u.get("edges")) {
        Some(Node::Arr(items)) => items,
        _ => &[],
    }
}

fn symbol_of(text: &str) -> Result<Symbol> {
    Symbol::new(text).map_err(|_| Error::Protocol(format!("查询结果的合约代码不合法：{text:?}")))
}

fn parse_symbols(node: &Node<'_>, exchange_local: Option<&ExchangeId>) -> Result<Vec<Symbol>> {
    let mut out = Vec::new();
    for item in result_items(node) {
        let id = instrument_id(item)?;
        if exchange_local.is_none_or(|e| id.contains(e.as_str())) {
            out.push(symbol_of(id)?);
        }
    }
    Ok(out)
}

fn parse_cont(
    node: &Node<'_>,
    exchange_id: Option<&ExchangeId>,
    product_id: Option<&str>,
) -> Result<Vec<Symbol>> {
    let mut out = Vec::new();
    for item in result_items(node) {
        for edge in edges(item, "underlying") {
            let Some(u) = edge.get("node") else { continue };
            let exchange = u.get("exchange_id").and_then(Node::as_str);
            let product = u.get("product_id").and_then(Node::as_str);
            if exchange_id.is_some_and(|e| exchange != Some(e.as_str()))
                || product_id.is_some_and(|p| product != Some(p))
            {
                continue;
            }
            out.push(symbol_of(instrument_id(u)?)?);
        }
    }
    Ok(out)
}

fn parse_options(node: &Node<'_>) -> Result<Vec<OptionInfo>> {
    let mut out = Vec::new();
    for item in result_items(node) {
        for edge in edges(item, "derivatives") {
            let Some(o) = edge.get("node") else { continue };
            let int = |k: &str| match o.get(k) {
                Some(Node::Int(i)) => Ok(*i),
                Some(Node::UInt(u)) => Ok(*u as i64),
                _ => Err(Error::Protocol(format!("期权的 {k} 应为整数"))),
            };
            let last = int("last_exercise_datetime")?;
            let (year, month, _) = crate::protocol::civil_from_days(crate::protocol::cst_day(last));
            let option_class = match o.get("call_or_put").and_then(Node::as_str) {
                Some("CALL") => OptionClass::Call,
                Some("PUT") => OptionClass::Put,
                other => {
                    return Err(Error::Protocol(format!(
                        "期权的 call_or_put 取值未知：{other:?}"
                    )));
                }
            };
            out.push(OptionInfo {
                symbol: symbol_of(instrument_id(o)?)?,
                english_name: o
                    .get("english_name")
                    .and_then(Node::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                option_class,
                strike_price: match o.get("strike_price") {
                    Some(Node::Float(f)) => *f,
                    Some(Node::Int(i)) => *i as f64,
                    _ => return Err(Error::Protocol("期权的 strike_price 应为数值".into())),
                },
                expired: matches!(o.get("expired"), Some(Node::Bool(true))),
                expire_datetime_ns: int("expire_datetime")?,
                last_exercise_datetime_ns: last,
                exercise_year: year,
                exercise_month: month,
            });
        }
    }
    Ok(out)
}

fn has_ms(symbol: &Symbol) -> bool {
    let code = symbol.instrument_id();
    let letters = code.bytes().take_while(u8::is_ascii_alphabetic).count();
    let digits = code[letters..]
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count();
    if letters == 0 || digits == 0 {
        return false;
    }
    let rest = &code[letters + digits..];
    let tail_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    match symbol.exchange_id() {
        "CZCE" => rest
            .strip_prefix("MS")
            .and_then(|r| r.strip_prefix('C').or_else(|| r.strip_prefix('P')))
            .is_some_and(tail_digits),
        "DCE" => rest
            .strip_prefix("-MS-")
            .and_then(|r| r.strip_prefix("C-").or_else(|| r.strip_prefix("P-")))
            .is_some_and(tail_digits),
        _ => false,
    }
}

pub fn filter_options(options: &[OptionInfo], filter: &OptionFilter) -> Vec<OptionInfo> {
    let mut out: Vec<OptionInfo> = options
        .iter()
        .filter(|o| {
            filter.option_class.is_none_or(|c| o.option_class == c)
                && filter.strike_price.is_none_or(|p| o.strike_price == p)
                && filter.expired.is_none_or(|e| o.expired == e)
                && filter
                    .has_a
                    .is_none_or(|a| o.english_name.contains('A') == a)
                && filter.has_ms.is_none_or(|m| has_ms(&o.symbol) == m)
                && filter.exercise_year.is_none_or(|y| o.exercise_year == y)
                && filter.exercise_month.is_none_or(|m| o.exercise_month == m)
        })
        .cloned()
        .collect();
    if let Some(nearbys) = &filter.nearbys {
        out.retain(|o| !o.expired);
        let mut days: Vec<i64> = out.iter().map(|o| o.last_exercise_datetime_ns).collect();
        days.sort_unstable();
        days.dedup();
        let keep: Vec<i64> = days
            .iter()
            .enumerate()
            .filter(|(i, _)| nearbys.contains(&(*i as u32)))
            .map(|(_, d)| *d)
            .collect();
        out.retain(|o| keep.contains(&o.last_exercise_datetime_ns));
    }
    out
}

fn sorted_with_atm(
    options: &[OptionInfo],
    underlying_price: f64,
    class: OptionClass,
) -> Option<(Vec<OptionInfo>, usize)> {
    if options.is_empty() {
        return None;
    }
    let mut sorted = options.to_vec();
    sorted.sort_by_key(|o| o.last_exercise_datetime_ns);
    sorted.sort_by(|a, b| a.strike_price.total_cmp(&b.strike_price));
    let prices: Vec<f64> = sorted.iter().map(|o| o.strike_price).collect();
    let mid = bisect_value(&prices, underlying_price, class == OptionClass::Call);
    let mid_option = sorted[prices.iter().position(|p| *p == mid).expect("取自列表")].clone();
    if class == OptionClass::Put {
        sorted.reverse();
        let mut i = 0;
        while i < sorted.len() {
            let j = i + sorted[i..]
                .iter()
                .take_while(|o| o.strike_price == sorted[i].strike_price)
                .count();
            sorted[i..j].reverse();
            i = j;
        }
    }
    let index = sorted
        .iter()
        .position(|o| *o == mid_option)
        .expect("平值在列表里");
    Some((sorted, index))
}

fn bisect_value(a: &[f64], x: f64, right: bool) -> f64 {
    let insert = a.partition_point(|v| *v <= x);
    if insert > 0 && insert < a.len() {
        let left_dis = x - a[insert - 1];
        let right_dis = a[insert] - x;
        if left_dis == right_dis {
            a[if right { insert } else { insert - 1 }]
        } else if left_dis < right_dis {
            a[insert - 1]
        } else {
            a[insert]
        }
    } else if insert == 0 {
        a[0]
    } else {
        a[a.len() - 1]
    }
}

pub fn atm_options(
    options: &[OptionInfo],
    underlying_price: f64,
    price_levels: &[i32],
    option_class: OptionClass,
) -> Vec<Option<Symbol>> {
    let Some((sorted, atm)) = sorted_with_atm(options, underlying_price, option_class) else {
        return Vec::new();
    };
    price_levels
        .iter()
        .map(|p| {
            let at = atm as i64 - *p as i64;
            (0..sorted.len() as i64)
                .contains(&at)
                .then(|| sorted[at as usize].symbol.clone())
        })
        .collect()
}

pub fn option_levels(
    options: &[OptionInfo],
    underlying_price: f64,
    option_class: OptionClass,
) -> OptionLevels {
    let Some((sorted, atm)) = sorted_with_atm(options, underlying_price, option_class) else {
        return OptionLevels::default();
    };
    let symbols = |s: &[OptionInfo]| s.iter().map(|o| o.symbol.clone()).collect();
    OptionLevels {
        in_money: symbols(&sorted[..atm]),
        at_money: vec![sorted[atm].symbol.clone()],
        out_of_money: symbols(&sorted[atm + 1..]),
    }
}

#[derive(Clone, Debug)]
pub struct HttpEndpoints {
    pub settlement: String,
    pub ranking: String,
    pub edb: String,
    pub holidays: String,
    pub continuous_table: String,
    pub stock_dividend: String,
}

impl Default for HttpEndpoints {
    fn default() -> Self {
        Self {
            settlement: "https://md-settlement-system-fc-api.shinnytech.com/mss".into(),
            ranking: "https://symbol-ranking-system-fc-api.shinnytech.com/srs".into(),
            edb: "https://edb.shinnytech.com/data/index_data".into(),
            holidays: "https://files.shinnytech.com/shinny_chinese_holiday.json".into(),
            continuous_table: "https://files.shinnytech.com/continuous_table.json".into(),
            stock_dividend: "https://stock-dividend.shinnytech.com/query".into(),
        }
    }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum HttpQuery {
    Settlement {
        symbols: Vec<Symbol>,
        days: u32,
        start: Option<TradingDay>,
    },
    Ranking {
        symbol: Symbol,
        days: Option<u32>,
        start: Option<TradingDay>,
        broker: Option<String>,
    },
    Edb {
        ids: Vec<i64>,
        start: TradingDay,
        end: TradingDay,
    },
    Holidays,
    ContinuousTable,
    StockDividend {
        symbols: Vec<Symbol>,
        start: TradingDay,
        end: TradingDay,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Post,
}

#[derive(Clone, Debug)]
pub struct HttpRequestSpec {
    pub request: RequestId,
    pub method: HttpMethod,
    pub url: String,
    pub query: Vec<(String, String)>,
    pub json_body: Option<String>,
    pub with_auth: bool,
    pub timeout: std::time::Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SettlementRow {
    pub date: String,
    pub symbol: Symbol,
    pub settlement: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RankingRow {
    pub date: String,
    pub symbol: Symbol,
    pub broker: String,
    pub volume: Option<f64>,
    pub volume_change: Option<f64>,
    pub volume_ranking: Option<f64>,
    pub long_oi: Option<f64>,
    pub long_change: Option<f64>,
    pub long_ranking: Option<f64>,
    pub short_oi: Option<f64>,
    pub short_change: Option<f64>,
    pub short_ranking: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EdbTable {
    pub ids: Vec<i64>,
    pub dates: Vec<String>,
    pub values: Vec<Vec<Option<f64>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EdbFill {
    None,
    Forward,
    Backward,
}

#[derive(Clone, Debug)]
pub struct HolidayTable {
    days: Vec<TradingDay>,
}

impl HolidayTable {
    pub fn days(&self) -> &[TradingDay] {
        &self.days
    }

    pub fn range(&self) -> (TradingDay, TradingDay) {
        let first = self.days.first().map_or(0, |d| d.yyyymmdd() / 10000);
        let last = self.days.last().map_or(0, |d| d.yyyymmdd() / 10000);
        (
            TradingDay::from_ymd(first, 1, 1),
            TradingDay::from_ymd(last, 12, 31),
        )
    }

    pub fn is_trading_day(&self, day: TradingDay) -> bool {
        let n = day_number(day);
        (n + 3).rem_euclid(7) < 5 && self.days.binary_search(&day).is_err()
    }

    pub fn trading_days(&self, start: TradingDay, end: TradingDay) -> Result<Vec<TradingDay>> {
        let (lo, hi) = self.range();
        if start < lo || end > hi {
            return invalid(format!(
                "日期 {}～{} 超出节假日表的范围 {}～{}",
                start.yyyymmdd(),
                end.yyyymmdd(),
                lo.yyyymmdd(),
                hi.yyyymmdd()
            ));
        }
        Ok((day_number(start)..=day_number(end))
            .map(from_day_number)
            .filter(|d| self.is_trading_day(*d))
            .collect())
    }
}

fn day_number(day: TradingDay) -> i64 {
    let v = day.yyyymmdd();
    crate::protocol::days_from_civil((v / 10000) as i64, (v / 100 % 100) as i64, (v % 100) as i64)
}

fn from_day_number(n: i64) -> TradingDay {
    let (y, m, d) = crate::protocol::civil_from_days(n);
    TradingDay::from_ymd(y, m, d)
}

#[derive(Clone, Debug)]
pub struct ContinuousTable {
    table: BTreeMap<Symbol, Vec<(TradingDay, Symbol)>>,
}

impl ContinuousTable {
    pub fn entries(&self) -> impl Iterator<Item = (&Symbol, &[(TradingDay, Symbol)])> {
        self.table.iter().map(|(k, v)| (k, v.as_slice()))
    }

    pub fn contains(&self, cont: &Symbol) -> bool {
        self.table.contains_key(cont)
    }

    pub fn underlying_on(&self, cont: &Symbol, days: &[TradingDay]) -> Result<Vec<Option<Symbol>>> {
        let Some(switches) = self.table.get(cont) else {
            return invalid(format!("{cont} 不是主连合约"));
        };
        Ok(days
            .iter()
            .map(|d| {
                let at = switches.partition_point(|(s, _)| s <= d);
                (at > 0).then(|| switches[at - 1].1.clone())
            })
            .collect())
    }
}

pub fn edb_align_daily(
    table: &EdbTable,
    start: TradingDay,
    end: TradingDay,
    fill: EdbFill,
) -> EdbTable {
    let mut dates = Vec::new();
    let mut values = Vec::new();
    for n in day_number(start)..=day_number(end) {
        let d = from_day_number(n).yyyymmdd();
        let text = format!("{:04}-{:02}-{:02}", d / 10000, d / 100 % 100, d % 100);
        let row = table
            .dates
            .iter()
            .position(|x| *x == text)
            .map_or_else(|| vec![None; table.ids.len()], |i| table.values[i].clone());
        dates.push(text);
        values.push(row);
    }
    let width = table.ids.len();
    let fill_from = |rows: &mut dyn Iterator<Item = &mut Vec<Option<f64>>>| {
        let mut last: Vec<Option<f64>> = vec![None; width];
        for row in rows {
            for (c, v) in row.iter_mut().enumerate() {
                match v {
                    Some(_) => last[c] = *v,
                    None => *v = last[c],
                }
            }
        }
    };
    match fill {
        EdbFill::None => {}
        EdbFill::Forward => fill_from(&mut values.iter_mut()),
        EdbFill::Backward => fill_from(&mut values.iter_mut().rev()),
    }
    EdbTable {
        ids: table.ids.clone(),
        dates,
        values,
    }
}

fn yyyymmdd(day: TradingDay) -> String {
    format!("{:08}", day.yyyymmdd())
}

fn iso(day: TradingDay) -> String {
    let d = day.yyyymmdd();
    format!("{:04}-{:02}-{:02}", d / 10000, d / 100 % 100, d % 100)
}

fn http_spec(id: RequestId, query: &HttpQuery, endpoints: &HttpEndpoints) -> HttpRequestSpec {
    let mut spec = HttpRequestSpec {
        request: id,
        method: HttpMethod::Get,
        url: String::new(),
        query: Vec::new(),
        json_body: None,
        with_auth: true,
        timeout: std::time::Duration::from_secs(30),
    };
    match query {
        HttpQuery::Settlement {
            symbols,
            days,
            start,
        } => {
            spec.url = endpoints.settlement.clone();
            let days = if start.is_none() { days + 1 } else { *days };
            let list: Vec<&str> = symbols.iter().map(Symbol::as_str).collect();
            spec.query = vec![
                ("days".into(), days.to_string()),
                ("symbols".into(), list.join(",")),
            ];
            if let Some(s) = start {
                spec.query.push(("start_date".into(), yyyymmdd(*s)));
            }
        }
        HttpQuery::Ranking {
            symbol,
            days,
            start,
            broker,
        } => {
            spec.url = endpoints.ranking.clone();
            spec.query = vec![("symbol".into(), symbol.as_str().into())];
            if let Some(d) = days {
                spec.query.push(("days".into(), d.to_string()));
            }
            if let Some(s) = start {
                spec.query.push(("start_date".into(), yyyymmdd(*s)));
            }
            if let Some(b) = broker {
                spec.query.push(("broker".into(), b.clone()));
            }
        }
        HttpQuery::Edb { ids, start, end } => {
            spec.method = HttpMethod::Post;
            spec.url = endpoints.edb.clone();
            spec.json_body = Some(
                serde_json::json!({"ids": ids, "start": iso(*start), "end": iso(*end)}).to_string(),
            );
        }
        HttpQuery::Holidays => spec.url = endpoints.holidays.clone(),
        HttpQuery::ContinuousTable => spec.url = endpoints.continuous_table.clone(),
        HttpQuery::StockDividend {
            symbols,
            start,
            end,
        } => {
            spec.url = endpoints.stock_dividend.clone();
            let list: Vec<&str> = symbols.iter().map(Symbol::as_str).collect();
            spec.query = vec![
                ("stock_list".into(), list.join(",")),
                ("start_date".into(), yyyymmdd(*start)),
                ("end_date".into(), yyyymmdd(*end)),
            ];
        }
    }
    spec
}

fn number_of(node: &Node<'_>, what: &str) -> Result<Option<f64>> {
    match node {
        Node::Null => Ok(None),
        Node::Int(i) => Ok(Some(*i as f64)),
        Node::UInt(u) => Ok(Some(*u as f64)),
        Node::Float(f) => Ok(Some(*f)),
        other => Err(Error::Protocol(format!(
            "{what} 应为数值，实际是{}",
            other.kind()
        ))),
    }
}

fn entries<'n>(node: &'n Node<'n>, what: &str) -> Result<&'n [(Cow<'n, str>, Node<'n>)]> {
    node.as_obj()
        .ok_or_else(|| Error::Protocol(format!("{what} 应为对象")))
}

fn parse_settlement(body: &Node<'_>, days: u32) -> Result<Vec<SettlementRow>> {
    let mut dates: Vec<&(Cow<'_, str>, Node<'_>)> = entries(body, "结算价应答")?.iter().collect();
    dates.sort_by(|a, b| b.0.cmp(&a.0));
    let mut out = Vec::new();
    for (date, symbols) in dates.into_iter().take(days as usize) {
        for (symbol, value) in entries(symbols, &format!("结算价应答中日期 {date} 的值"))?
        {
            if let Some(v) = number_of(value, "结算价")? {
                out.push(SettlementRow {
                    date: date.to_string(),
                    symbol: symbol_of(symbol)?,
                    settlement: v,
                });
            }
        }
    }
    Ok(out)
}

fn parse_ranking(body: &Node<'_>) -> Result<Vec<RankingRow>> {
    let mut rows: Vec<RankingRow> = Vec::new();
    for (date, symbols) in entries(body, "持仓排名应答")? {
        for (symbol, kinds) in entries(symbols, "持仓排名的日期")? {
            if *kinds == Node::Null {
                continue;
            }
            for (kind, brokers) in entries(kinds, "持仓排名的合约")? {
                for (broker, item) in entries(brokers, "持仓排名的类型")? {
                    let at = match rows.iter().position(|r| {
                        r.date == *date && r.symbol.as_str() == symbol && r.broker == *broker
                    }) {
                        Some(i) => i,
                        None => {
                            rows.push(RankingRow {
                                date: date.to_string(),
                                symbol: symbol_of(symbol)?,
                                broker: broker.to_string(),
                                volume: None,
                                volume_change: None,
                                volume_ranking: None,
                                long_oi: None,
                                long_change: None,
                                long_ranking: None,
                                short_oi: None,
                                short_change: None,
                                short_ranking: None,
                            });
                            rows.len() - 1
                        }
                    };
                    let field = |k: &str| item.get(k).map_or(Ok(None), |n| number_of(n, k));
                    let (v, c, r) = (field("volume")?, field("varvolume")?, field("ranking")?);
                    let row = &mut rows[at];
                    match kind.as_ref() {
                        "volume_ranking" => {
                            (row.volume, row.volume_change, row.volume_ranking) = (v, c, r)
                        }
                        "long_ranking" => {
                            (row.long_oi, row.long_change, row.long_ranking) = (v, c, r)
                        }
                        "short_ranking" => {
                            (row.short_oi, row.short_change, row.short_ranking) = (v, c, r)
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    Ok(rows)
}

fn parse_edb(body: &Node<'_>, ids: &[i64]) -> Result<EdbTable> {
    match body.get("error_code") {
        None | Some(Node::Int(0)) => {}
        Some(_) => {
            let msg = body
                .get("error_msg")
                .and_then(Node::as_str)
                .unwrap_or_default();
            return Err(Error::Rejected(format!("edb 指标取值查询失败: {msg}")));
        }
    }
    let data = body.get("data").filter(|d| **d != Node::Null);
    let server: Vec<i64> = match data.and_then(|d| d.get("ids")) {
        Some(Node::Arr(items)) => items
            .iter()
            .map(|n| match n {
                Node::Int(i) => Ok(*i),
                _ => Err(Error::Protocol("edb 应答的 ids 应为整数".into())),
            })
            .collect::<Result<_>>()?,
        _ => ids.to_vec(),
    };
    let mut dates: Vec<(&str, &[Node<'_>])> = Vec::new();
    if let Some(Node::Obj(values)) = data.and_then(|d| d.get("values")) {
        for (date, row) in values {
            match row {
                Node::Null => {}
                Node::Arr(items) => dates.push((date, items)),
                _ => {
                    return Err(Error::Protocol(format!(
                        "edb 应答中日期 {date} 的值应为数组"
                    )));
                }
            }
        }
    }
    dates.sort_by(|a, b| a.0.cmp(b.0));
    let mut values = Vec::new();
    for (_, row) in &dates {
        let mut out = Vec::new();
        for id in ids {
            let v = match server
                .iter()
                .position(|s| s == id)
                .filter(|p| *p < row.len())
            {
                Some(p) => number_of(&row[p], "edb 指标值")?,
                None => None,
            };
            out.push(v);
        }
        values.push(out);
    }
    Ok(EdbTable {
        ids: ids.to_vec(),
        dates: dates.iter().map(|(d, _)| d.to_string()).collect(),
        values,
    })
}

fn parse_day(text: &str, iso: bool) -> Result<TradingDay> {
    let digits: String = text.chars().filter(|c| *c != '-').collect();
    let well_formed = if iso {
        text.len() == 10
    } else {
        text.len() == 8
    };
    match digits.parse::<i32>() {
        Ok(v) if well_formed => {
            TradingDay::try_from(v).map_err(|_| Error::Protocol(format!("日期不合法：{text}")))
        }
        _ => Err(Error::Protocol(format!("日期不合法：{text}"))),
    }
}

pub(crate) fn parse_holidays(body: &Node<'_>) -> Result<HolidayTable> {
    let Node::Arr(items) = body else {
        return Err(Error::Protocol("节假日表应为数组".into()));
    };
    let mut days = items
        .iter()
        .map(|n| {
            n.as_str()
                .ok_or_else(|| Error::Protocol("节假日应为字符串".into()))
                .and_then(|s| parse_day(s, true))
        })
        .collect::<Result<Vec<_>>>()?;
    if days.is_empty() {
        return Err(Error::Protocol("节假日表为空".into()));
    }
    days.sort();
    Ok(HolidayTable { days })
}

#[derive(Clone, Debug, PartialEq)]
pub struct DividendRecord {
    pub symbol: Symbol,
    pub record_date: String,
    pub ex_date: String,
    pub cash: f64,
    pub share: f64,
}

fn parse_dividend(body: &Node<'_>) -> Result<Vec<DividendRecord>> {
    let Some(Node::Arr(items)) = body.get("result") else {
        return Err(Error::Protocol("分红应答缺少数组字段 result".into()));
    };
    let text = |item: &Node<'_>, key: &str| {
        item.get(key)
            .and_then(Node::as_str)
            .map(str::to_owned)
            .ok_or_else(|| Error::Protocol(format!("分红记录的 {key} 应为字符串")))
    };
    let number = |item: &Node<'_>, key: &str| {
        item.get(key)
            .ok_or_else(|| Error::Protocol(format!("分红记录缺少 {key}")))
            .and_then(|n| crate::protocol::wire::number(n, key))
    };
    items
        .iter()
        .map(|item| {
            Ok(DividendRecord {
                symbol: symbol_of(&format!(
                    "{}.{}",
                    text(item, "marketcode")?,
                    text(item, "stockcode")?
                ))?,
                record_date: text(item, "recorddate")?,
                ex_date: text(item, "drdate")?,
                cash: number(item, "cash")?,
                share: number(item, "share")?,
            })
        })
        .collect()
}

pub(crate) fn parse_continuous(body: &Node<'_>) -> Result<ContinuousTable> {
    let mut table = BTreeMap::new();
    for (key, list) in entries(body, "历史主连表")? {
        let Node::Arr(items) = list else {
            return Err(Error::Protocol(format!("历史主连表 {key} 应为数组")));
        };
        let mut switches = Vec::new();
        for item in items {
            match item {
                Node::Arr(pair) if pair.len() == 2 => {
                    let day = pair[0]
                        .as_str()
                        .ok_or_else(|| Error::Protocol("切换日应为字符串".into()))?;
                    let underlying = pair[1]
                        .as_str()
                        .ok_or_else(|| Error::Protocol("标的应为字符串".into()))?;
                    switches.push((parse_day(day, false)?, symbol_of(underlying)?));
                }
                _ => {
                    return Err(Error::Protocol(format!(
                        "历史主连表 {key} 的元素应为二元数组"
                    )));
                }
            }
        }
        switches.sort_by_key(|s| s.0);
        table.insert(symbol_of(&format!("KQ.m@{key}"))?, switches);
    }
    Ok(ContinuousTable { table })
}

pub(crate) enum HttpResult {
    Settlement(Vec<SettlementRow>),
    Ranking(Vec<RankingRow>),
    Edb(EdbTable),
    Holidays(HolidayTable),
    Continuous(ContinuousTable),
    Dividend(Vec<DividendRecord>),
}

fn parse_http(query: &HttpQuery, body: &Node<'_>) -> Result<HttpResult> {
    Ok(match query {
        HttpQuery::Settlement { days, .. } => {
            HttpResult::Settlement(parse_settlement(body, *days)?)
        }
        HttpQuery::Ranking { .. } => HttpResult::Ranking(parse_ranking(body)?),
        HttpQuery::Edb { ids, .. } => HttpResult::Edb(parse_edb(body, ids)?),
        HttpQuery::Holidays => HttpResult::Holidays(parse_holidays(body)?),
        HttpQuery::ContinuousTable => HttpResult::Continuous(parse_continuous(body)?),
        HttpQuery::StockDividend { .. } => HttpResult::Dividend(parse_dividend(body)?),
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct InstrumentInfo {
    pub ins_class: InstrumentClass,
    pub instrument_id: Symbol,
    pub instrument_name: String,
    pub price_tick: Option<f64>,
    pub price_decs: Option<i32>,
    pub volume_multiple: Option<f64>,
    pub open_limit: Option<f64>,
    pub max_limit_order_volume: Option<i64>,
    pub max_market_order_volume: Option<i64>,
    pub min_limit_order_volume: Option<i64>,
    pub min_market_order_volume: Option<i64>,
    pub open_max_market_order_volume: Option<i64>,
    pub open_max_limit_order_volume: Option<i64>,
    pub open_min_market_order_volume: Option<i64>,
    pub open_min_limit_order_volume: Option<i64>,
    pub underlying_symbol: Option<Symbol>,
    pub strike_price: Option<f64>,
    pub exchange_id: ExchangeId,
    pub product_id: String,
    pub expired: bool,
    pub expire_datetime_ns: Option<i64>,
    pub expire_rest_days: Option<i64>,
    pub delivery_year: Option<i32>,
    pub delivery_month: Option<u32>,
    pub last_exercise_datetime_ns: Option<i64>,
    pub exercise_year: Option<i32>,
    pub exercise_month: Option<u32>,
    pub option_class: Option<OptionClass>,
    pub upper_limit: Option<f64>,
    pub lower_limit: Option<f64>,
    pub pre_settlement: Option<f64>,
    pub pre_open_interest: Option<f64>,
    pub pre_close: Option<f64>,
    pub trading_time_day: Vec<[String; 2]>,
    pub trading_time_night: Vec<[String; 2]>,
    pub null_fields: Vec<&'static str>,
}

fn build_info(
    symbol: &Symbol,
    q: &crate::model::Quote,
    snapshot: Option<&crate::market::InfoSnapshot>,
    wall: Option<i64>,
) -> InstrumentInfo {
    let null = |key: &str| snapshot.is_some_and(|s| s.null_keys.contains(&key));
    let keep = |key: &str, v: Option<f64>| if null(key) { None } else { v };
    let market = |key: &str, v: Option<f64>| match snapshot
        .and_then(|s| s.market_fields.iter().find(|(k, _)| *k == key))
    {
        Some((_, value)) => *value,
        None => keep(key, v),
    };
    let int = |key: &str, v: Option<i64>| if null(key) { None } else { v };
    let expire = int("expire_datetime", q.expire_datetime_ns);
    InstrumentInfo {
        ins_class: q.ins_class.clone(),
        instrument_id: symbol.clone(),
        instrument_name: q.instrument_name.clone(),
        price_tick: keep("price_tick", q.price_tick),
        price_decs: int("price_decs", q.price_decs).map(|v| v as i32),
        volume_multiple: int("volume_multiple", q.volume_multiple).map(|v| v as f64),
        open_limit: int("open_limit", q.open_limit).map(|v| v as f64),
        max_limit_order_volume: int("max_limit_order_volume", q.max_limit_order_volume),
        max_market_order_volume: int("max_market_order_volume", q.max_market_order_volume),
        min_limit_order_volume: int("min_limit_order_volume", q.min_limit_order_volume),
        min_market_order_volume: int("min_market_order_volume", q.min_market_order_volume),
        open_max_market_order_volume: int(
            "open_max_market_order_volume",
            q.open_max_market_order_volume,
        ),
        open_max_limit_order_volume: int(
            "open_max_limit_order_volume",
            q.open_max_limit_order_volume,
        ),
        open_min_market_order_volume: int(
            "open_min_market_order_volume",
            q.open_min_market_order_volume,
        ),
        open_min_limit_order_volume: int(
            "open_min_limit_order_volume",
            q.open_min_limit_order_volume,
        ),
        underlying_symbol: (!null("underlying_symbol"))
            .then(|| Symbol::new(&q.underlying_symbol).ok())
            .flatten(),
        strike_price: keep("strike_price", q.strike_price),
        exchange_id: ExchangeId::from(symbol.exchange_id()),
        product_id: q.product_id.clone(),
        expired: q.expired.unwrap_or(false),
        expire_datetime_ns: expire,
        expire_rest_days: expire
            .zip(wall)
            .map(|(e, w)| crate::protocol::cst_day(e) - crate::protocol::cst_day(w)),
        delivery_year: int("delivery_year", q.delivery_year).map(|v| v as i32),
        delivery_month: int("delivery_month", q.delivery_month).map(|v| v as u32),
        last_exercise_datetime_ns: int("last_exercise_datetime", q.last_exercise_datetime_ns),
        exercise_year: int("exercise_year", q.exercise_year).map(|v| v as i32),
        exercise_month: int("exercise_month", q.exercise_month).map(|v| v as u32),
        option_class: match q.option_class.as_str() {
            "CALL" => Some(OptionClass::Call),
            "PUT" => Some(OptionClass::Put),
            _ => None,
        },
        upper_limit: market("upper_limit", q.upper_limit),
        lower_limit: market("lower_limit", q.lower_limit),
        pre_settlement: market("pre_settlement", q.pre_settlement),
        pre_open_interest: market("pre_open_interest", q.pre_open_interest),
        pre_close: market("pre_close", q.pre_close),
        trading_time_day: q.trading_time.day.clone(),
        trading_time_night: q.trading_time.night.clone(),
        null_fields: snapshot.map(|s| s.null_keys.clone()).unwrap_or_default(),
    }
}

fn check_variables(text: &str) -> Result<serde_json::Value> {
    let value: serde_json::Value = serde_json::from_str(text)
        .map_err(|e| Error::InvalidRequest(format!("variables 不是 JSON：{e}")))?;
    let Some(map) = value.as_object() else {
        return invalid("variables 必须是 JSON 对象");
    };
    let bad = map.values().any(|v| match v {
        serde_json::Value::String(s) => s.is_empty(),
        serde_json::Value::Array(items) => items.is_empty() || items.iter().any(|s| s == ""),
        _ => false,
    });
    if bad {
        return invalid("variables 中变量值不支持空字符串、空列表或者列表中包括空字符串。");
    }
    Ok(value)
}

impl TqCore {
    pub fn instrument_info(&self, symbol: &Symbol) -> Result<InstrumentInfo> {
        self.ensure_open()?;
        if self.market.metadata_readiness(symbol)? != crate::model::Readiness::Ready {
            return invalid(format!("{symbol} 的合约信息尚未就绪"));
        }
        let q = self
            .published_quote(symbol)
            .unwrap_or_else(|| crate::model::Quote::placeholder(symbol.clone()));
        Ok(build_info(
            symbol,
            &q,
            self.market.info_snapshot(symbol),
            self.now_ns(),
        ))
    }

    pub fn metadata_margin(&self, symbol: &Symbol) -> Option<f64> {
        self.market.metadata_margin(symbol)
    }

    pub fn request_status(&self, id: RequestId) -> Option<RequestStatus> {
        self.requests.status(id)
    }

    pub fn cancel_request(&mut self, id: RequestId) -> Result<()> {
        self.ensure_open()?;
        if self
            .requests
            .entries
            .get(&id)
            .is_some_and(|e| matches!(e.outcome, Outcome::Pending))
        {
            self.requests.finish(id, Outcome::Cancelled);
        }
        Ok(())
    }

    pub fn release_request(&mut self, id: RequestId) {
        let _ = self.cancel_request(id);
        self.requests.entries.remove(&id);
    }

    pub fn take_request_error(&mut self, id: RequestId) -> Option<Error> {
        let entry = self.requests.entries.get(&id)?;
        if !matches!(entry.outcome, Outcome::Failed(_)) {
            return None;
        }
        match self.requests.entries.remove(&id)?.outcome {
            Outcome::Failed(e) => Some(e),
            _ => unreachable!("上面已确认"),
        }
    }

    pub fn pending_requests(&self) -> usize {
        self.requests.pending()
    }

    pub fn take_completed_requests(&mut self) -> Vec<RequestId> {
        self.requests.completed.drain(..).collect()
    }

    fn begin_query(
        &mut self,
        kind: RequestKind,
        mut g: GraphqlState,
        use_cache: Option<Option<serde_json::Value>>,
    ) -> Result<RequestId> {
        self.ensure_open()?;
        if self.requests.pending() >= self.options.max_pending_requests {
            return Err(Error::ResourceExhausted(format!(
                "在途请求已有 {} 个",
                self.options.max_pending_requests
            )));
        }
        if g.query.len() > self.options.max_query_text_bytes {
            return invalid(format!("查询文本有 {} 字节，超过上限", g.query.len()));
        }
        let id = self.requests.alloc();
        if let Some(variables) = use_cache
            && let Some(slot) = self.requests.cached(&g.query, variables.as_ref())
        {
            self.requests.entries.insert(
                id,
                Entry {
                    kind,
                    source: Some(ConnectionSource::Market),
                    resent: false,
                    resend: false,
                    graphql: Some(GraphqlState {
                        clear_after: false,
                        ..g
                    }),
                    http: None,
                    history: None,
                    preview: None,
                    statement_day: None,
                    outcome: Outcome::Pending,
                },
            );
            self.requests.finish(
                id,
                Outcome::Ready(Payload::Slot(QuerySlot {
                    data: slot,
                    from_cache: true,
                })),
            );
            return Ok(id);
        }
        if g.managed_id {
            self.requests.next_query += 1;
            g.query_id = managed_id(&self.options.session_nonce, self.requests.next_query);
        } else if self.requests.entries.values().any(|e| {
            matches!(e.outcome, Outcome::Pending)
                && e.graphql.as_ref().is_some_and(|x| x.query_id == g.query_id)
        }) {
            return invalid(format!("query_id {} 与在途的请求相同", g.query_id));
        }
        self.requests.entries.insert(
            id,
            Entry {
                kind,
                source: Some(ConnectionSource::Market),
                resent: false,
                resend: false,
                graphql: Some(GraphqlState { queued: true, ..g }),
                http: None,
                history: None,
                preview: None,
                statement_day: None,
                outcome: Outcome::Pending,
            },
        );
        Ok(id)
    }

    pub fn begin_graphql(&mut self, request: GraphqlRequest) -> Result<RequestId> {
        let variables = check_variables(&request.variables_json)?;
        let managed = request.query_id.is_none();
        let state = GraphqlState {
            query_id: request.query_id.unwrap_or_default(),
            query: request.query,
            variables_json: request.variables_json,
            variables: variables.clone(),
            send_variables: true,
            managed_id: managed,
            clear_after: request.clear_after || self.backtest.is_some(),
            typed: Typed::Graphql,
            node: None,
            queued: false,
            sent: false,
        };
        self.begin_query(
            RequestKind::Graphql,
            state,
            request.use_cache.then_some(Some(variables)),
        )
    }

    pub fn take_graphql(&mut self, id: RequestId) -> Result<QuerySlot> {
        match self.requests.take_ready(id, RequestKind::Graphql)?.0 {
            Payload::Slot(slot) => Ok(slot),
            _ => unreachable!("种类已核对"),
        }
    }

    fn begin_typed(&mut self, kind: RequestKind, query: String, typed: Typed) -> Result<RequestId> {
        let compat = self.options.compat_queries;
        let state = GraphqlState {
            query_id: String::new(),
            query,
            variables_json: "{}".into(),
            variables: serde_json::json!({}),
            send_variables: false,
            managed_id: true,
            clear_after: !compat || self.backtest.is_some(),
            typed,
            node: None,
            queued: false,
            sent: false,
        };
        self.begin_query(kind, state, compat.then_some(None))
    }

    pub fn begin_symbols(
        &mut self,
        filter: &SymbolFilter,
        at_ns: Option<i64>,
    ) -> Result<RequestId> {
        let local = filter
            .exchange_local
            .then(|| filter.exchange_id.as_ref().and_then(|e| e.first().cloned()))
            .flatten();
        let at_ns = at_ns.or(self.backtest_now());
        self.begin_typed(
            RequestKind::Symbols,
            symbols_query_text(filter, at_ns),
            Typed::Symbols {
                exchange_local: local,
            },
        )
    }

    pub fn begin_cont_symbols(
        &mut self,
        exchange_id: Option<&ExchangeId>,
        product_id: Option<&str>,
        has_night: Option<bool>,
        at_ns: Option<i64>,
    ) -> Result<RequestId> {
        let typed = Typed::Cont {
            exchange_id: exchange_id.cloned(),
            product_id: product_id.map(str::to_owned),
        };
        let at_ns = at_ns.or(self.backtest_now());
        self.begin_typed(
            RequestKind::Symbols,
            cont_symbols_query_text(has_night, at_ns),
            typed,
        )
    }

    fn typed_node(&mut self, id: RequestId, kind: RequestKind) -> Result<(Node<'static>, Typed)> {
        let (Payload::Slot(slot), typed) = self.requests.take_ready(id, kind)? else {
            unreachable!("种类已核对")
        };
        let node = crate::protocol::parse(slot.node_json().as_bytes(), &self.limits())
            .map(|n| owned(&n))?;
        if slot.is_error() && !self.options.compat_queries {
            let text = node
                .get("error")
                .map(to_json)
                .or_else(|| node.get("errors").map(to_json))
                .unwrap_or_default();
            return Err(Error::Rejected(text));
        }
        Ok((node, typed))
    }

    pub fn take_symbols(&mut self, id: RequestId) -> Result<Vec<Symbol>> {
        let (node, typed) = self.typed_node(id, RequestKind::Symbols)?;
        match typed {
            Typed::Symbols { exchange_local } => parse_symbols(&node, exchange_local.as_ref()),
            Typed::Cont {
                exchange_id,
                product_id,
            } => parse_cont(&node, exchange_id.as_ref(), product_id.as_deref()),
            _ => unreachable!("种类已核对"),
        }
    }

    pub fn begin_symbol_infos(
        &mut self,
        symbols: &[Symbol],
        timestamp_ns: i64,
    ) -> Result<RequestId> {
        let text = crate::market::quote_query(symbols).replacen(
            "]) {",
            &format!("], timestamp: {timestamp_ns}) {{"),
            1,
        );
        let state = GraphqlState {
            query_id: String::new(),
            query: text,
            variables_json: "{}".into(),
            variables: serde_json::json!({}),
            send_variables: false,
            managed_id: true,
            clear_after: true,
            typed: Typed::Infos {
                symbols: symbols.to_vec(),
            },
            node: None,
            queued: false,
            sent: false,
        };
        self.begin_query(RequestKind::Symbols, state, None)
    }

    pub fn take_symbol_infos(&mut self, id: RequestId) -> Result<Vec<InstrumentInfo>> {
        let (node, typed) = self.typed_node(id, RequestKind::Symbols)?;
        let Typed::Infos { symbols } = typed else {
            return invalid(format!("请求 {id:?} 不是合约信息快照查询"));
        };
        let quotes = crate::market::quotes_of_result(&node)?;
        let wall = self.now_ns();
        symbols
            .iter()
            .map(|s| {
                let (_, q, snapshot) = quotes
                    .iter()
                    .find(|(symbol, ..)| symbol == s)
                    .ok_or_else(|| Error::Rejected(format!("'{s}'")))?;
                Ok(build_info(s, q, Some(snapshot), wall))
            })
            .collect()
    }

    pub fn begin_option_chain(
        &mut self,
        underlying: &Symbol,
        at_ns: Option<i64>,
    ) -> Result<RequestId> {
        let at_ns = at_ns.or(self.backtest_now());
        self.begin_typed(
            RequestKind::Options,
            option_chain_query_text(underlying, at_ns),
            Typed::Options,
        )
    }

    pub fn take_option_chain(&mut self, id: RequestId) -> Result<Vec<OptionInfo>> {
        let (node, _) = self.typed_node(id, RequestKind::Options)?;
        parse_options(&node)
    }

    pub fn begin_http(&mut self, query: HttpQuery) -> Result<RequestId> {
        self.ensure_open()?;
        if self.requests.pending() >= self.options.max_pending_requests {
            return Err(Error::ResourceExhausted(format!(
                "在途请求已有 {} 个",
                self.options.max_pending_requests
            )));
        }
        if self.backtest.is_some()
            && matches!(
                query,
                HttpQuery::Settlement { .. } | HttpQuery::Ranking { .. } | HttpQuery::Edb { .. }
            )
        {
            return invalid("回测模式下不支持这一查询");
        }
        match &query {
            HttpQuery::Settlement { symbols, days, .. } if symbols.is_empty() || *days == 0 => {
                return invalid("结算价查询需要至少一个合约，天数大于 0");
            }
            HttpQuery::Edb { ids, start, end } if ids.is_empty() || start > end => {
                return invalid("EDB 查询需要至少一个指标，起始日不晚于结束日");
            }
            _ => {}
        }
        let id = self.requests.alloc();
        self.requests.entries.insert(
            id,
            Entry {
                kind: RequestKind::Http,
                source: None,
                resent: false,
                resend: false,
                graphql: None,
                http: Some((query, false)),
                history: None,
                preview: None,
                statement_day: None,
                outcome: Outcome::Pending,
            },
        );
        Ok(id)
    }

    pub fn take_http_requests(&mut self) -> Vec<HttpRequestSpec> {
        let endpoints = &self.options.http_endpoints;
        let mut out = Vec::new();
        for (id, entry) in &mut self.requests.entries {
            if let (Some((query, taken @ false)), Outcome::Pending) =
                (entry.http.as_mut(), &entry.outcome)
            {
                *taken = true;
                out.push(http_spec(*id, query, endpoints));
            }
        }
        out
    }

    pub fn complete_http(&mut self, id: RequestId, status: u16, body: &[u8]) -> Result<()> {
        let Some((query, _)) = self
            .requests
            .entries
            .get(&id)
            .filter(|e| matches!(e.outcome, Outcome::Pending))
            .and_then(|e| e.http.as_ref())
        else {
            return Ok(());
        };
        let outcome = if !(200..300).contains(&status) {
            let spec = http_spec(id, query, &self.options.http_endpoints);
            Outcome::Failed(Error::Rejected(status_error(status, &spec)))
        } else {
            let limits = crate::protocol::Limits {
                max_packet_bytes: usize::MAX,
                ..self.limits()
            };
            match crate::protocol::parse(body, &limits).and_then(|n| parse_http(query, &n)) {
                Ok(r) => Outcome::Ready(Payload::Http(r)),
                Err(e) => Outcome::Failed(e),
            }
        };
        self.requests.finish(id, outcome);
        Ok(())
    }

    pub fn fail_http(&mut self, id: RequestId, error: Error) {
        if self
            .requests
            .entries
            .get(&id)
            .is_some_and(|e| e.http.is_some() && matches!(e.outcome, Outcome::Pending))
        {
            self.requests.finish(id, Outcome::Failed(error));
        }
    }

    fn take_http(&mut self, id: RequestId) -> Result<HttpResult> {
        match self.requests.take_ready(id, RequestKind::Http)?.0 {
            Payload::Http(r) => Ok(r),
            _ => unreachable!("种类已核对"),
        }
    }

    pub fn take_settlement(&mut self, id: RequestId) -> Result<Vec<SettlementRow>> {
        match self.take_http(id)? {
            HttpResult::Settlement(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是结算价查询")),
        }
    }

    pub fn take_ranking(&mut self, id: RequestId) -> Result<Vec<RankingRow>> {
        match self.take_http(id)? {
            HttpResult::Ranking(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是持仓排名查询")),
        }
    }

    pub fn take_edb(&mut self, id: RequestId) -> Result<EdbTable> {
        match self.take_http(id)? {
            HttpResult::Edb(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是 EDB 查询")),
        }
    }

    pub fn take_holidays(&mut self, id: RequestId) -> Result<HolidayTable> {
        match self.take_http(id)? {
            HttpResult::Holidays(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是节假日表")),
        }
    }

    pub fn take_stock_dividend(&mut self, id: RequestId) -> Result<Vec<DividendRecord>> {
        match self.take_http(id)? {
            HttpResult::Dividend(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是股票分红查询")),
        }
    }
    pub fn take_continuous_table(&mut self, id: RequestId) -> Result<ContinuousTable> {
        match self.take_http(id)? {
            HttpResult::Continuous(v) => Ok(v),
            _ => invalid(format!("请求 {id:?} 不是历史主连表")),
        }
    }
}

fn status_error(status: u16, spec: &HttpRequestSpec) -> String {
    fn repr(s: &str) -> String {
        format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
    }
    fn quote(s: &str) -> String {
        s.bytes()
            .map(|b| match b {
                b'A'..=b'Z'
                | b'a'..=b'z'
                | b'0'..=b'9'
                | b'-'
                | b'.'
                | b'_'
                | b'~'
                | b'!'
                | b'$'
                | b'\''
                | b'('
                | b')'
                | b'*'
                | b','
                | b':'
                | b'@'
                | b'/'
                | b'?' => (b as char).to_string(),
                b' ' => "+".to_owned(),
                _ => format!("%{b:02X}"),
            })
            .collect()
    }
    let mut url = spec.url.clone();
    if !spec.query.is_empty() {
        let pairs: Vec<String> = spec
            .query
            .iter()
            .map(|(k, v)| format!("{}={}", quote(k), quote(v)))
            .collect();
        url = format!("{url}?{}", pairs.join("&"));
    }
    let reason = match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        413 => "Request Entity Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    };
    format!("{status}, message={}, url={}", repr(reason), repr(&url))
}
