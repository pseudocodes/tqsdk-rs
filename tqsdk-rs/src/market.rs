use crate::auth::AccessRights;
use crate::core::{DataChange, ElementScope, Layer, Table, Tables};
use crate::history::{Mirror, SeriesEdit, is_history_chart};
use crate::model::{
    ColumnKind, Error, FieldMask, Kline, KlineKey, MultiKlineSpec, Quote, QuoteField, Readiness,
    Result, Schema, SeriesSchema, Symbol, Tick, TickKey, UpdateId, is_interest_field,
};
use crate::protocol::{Node, WirePacket, civil_from_days, cst_day, protocol, wire};
use crate::store::{
    MultiChange, MultiHandle, MultiKlines, MultiRows, Partition, RowChange, RowImage, SeriesChange,
    SeriesKey, SeriesRef, SeriesStore, WindowHandle,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock, RwLockReadGuard};

pub(crate) type ChartId = usize;

struct Chart {
    symbols: Vec<Symbol>,
    partitions: Vec<usize>,
    duration: i64,
    view_width: usize,
    released: bool,
    state: ChartState,
    ever_ready: bool,
    windows: Vec<usize>,
}

impl Chart {
    fn ins_list(&self) -> String {
        let list: Vec<&str> = self.symbols.iter().map(Symbol::as_str).collect();
        list.join(",")
    }
}

#[derive(Clone, Default)]
pub(crate) struct SeriesOverlay {
    pub(crate) last_id: Option<Option<i64>>,
    pub(crate) reset: bool,
    pub(crate) rows: BTreeMap<i64, StagedRow>,
    pub(crate) binding: BTreeMap<Symbol, BTreeMap<i64, Option<i64>>>,
    pub(crate) binding_reset: bool,
}

#[derive(Clone)]
pub(crate) struct StagedRow {
    pub(crate) image: RowImage,
    pub(crate) changed: u64,
    pub(crate) row_changed: bool,
}

struct Multi {
    chart: ChartId,
    shrunk: bool,
    view: MultiKlines,
}

pub(crate) struct Market {
    store: Arc<RwLock<SeriesStore>>,
    nonce: String,
    margin: usize,
    mode: MetadataMode,
    rights: AccessRights,
    max_metas: usize,
    metas: HashMap<Symbol, Meta>,
    etf_options: HashSet<Symbol>,
    pending_batch: Vec<Symbol>,
    pending_table: Vec<Symbol>,
    backtest: bool,
    pending_single: Vec<Symbol>,
    queries: Vec<InfoQuery>,
    query_seq: u64,
    clears_out: Vec<String>,
    queries_sent: u64,
    waiting_quotes: Vec<Symbol>,
    waiting_charts: Vec<ChartId>,
    charts: Vec<Chart>,
    window_charts: Vec<ChartId>,
    multis: Vec<Multi>,
    multi_ids: HashMap<MultiKlineSpec, usize>,
    multi_init_width: usize,
    multi_span: usize,
    unready: Vec<Symbol>,
    ins_list_echo: Option<String>,
    ins_list_sent: Option<String>,
    quotes: Vec<Symbol>,
    quotes_sent: usize,
    charts_out: Vec<ChartId>,
    chart_ids: HashMap<String, ChartId>,
    partitions: HashMap<SeriesKey, usize>,
    windows: HashMap<(SeriesKey, usize), Arc<WindowHandle>>,
    handles: Vec<Arc<WindowHandle>>,
    peek_pending: bool,
    peek_queued: bool,
    pub(crate) tick_watch: HashSet<usize>,
}

impl Market {
    pub(crate) fn new(options: &crate::core::CoreOptions) -> Self {
        let store = SeriesStore::new(options.block_rows, options.retention_margin_rows);
        Self {
            store: Arc::new(RwLock::new(store)),
            nonce: options.session_nonce.clone(),
            margin: options.retention_margin_rows,
            mode: options.metadata_mode,
            rights: options.rights.clone(),
            max_metas: options.max_metadata_symbols,
            metas: HashMap::new(),
            etf_options: HashSet::new(),
            pending_batch: Vec::new(),
            pending_table: Vec::new(),
            backtest: options.backtest.is_some(),
            pending_single: Vec::new(),
            queries: Vec::new(),
            query_seq: 0,
            clears_out: Vec::new(),
            queries_sent: 0,
            waiting_quotes: Vec::new(),
            waiting_charts: Vec::new(),
            charts: Vec::new(),
            window_charts: Vec::new(),
            multis: Vec::new(),
            multi_ids: HashMap::new(),
            multi_init_width: options.multi_init_view_width,
            multi_span: options.multi_max_span_rows,
            unready: Vec::new(),
            ins_list_echo: None,
            ins_list_sent: None,
            quotes: Vec::new(),
            quotes_sent: 0,
            charts_out: Vec::new(),
            chart_ids: HashMap::new(),
            partitions: HashMap::new(),
            windows: HashMap::new(),
            handles: Vec::new(),
            peek_pending: false,
            peek_queued: false,
            tick_watch: HashSet::new(),
        }
    }

    pub(crate) fn read(&self) -> RwLockReadGuard<'_, SeriesStore> {
        self.store.read().expect("序列存储的锁未被毒化")
    }

    pub(crate) fn write(&self) -> std::sync::RwLockWriteGuard<'_, SeriesStore> {
        self.store.write().expect("序列存储的锁未被毒化")
    }

    pub(crate) fn want_quote(&mut self, symbol: &Symbol, has_info: bool) -> Result<()> {
        self.ensure_meta(symbol, has_info)?;
        if !self.quotes.contains(symbol) && !self.waiting_quotes.contains(symbol) {
            self.waiting_quotes.push(symbol.clone());
            self.release();
        }
        Ok(())
    }

    pub(crate) fn klines(&mut self, key: &KlineKey, width: usize) -> SeriesRef<Kline> {
        SeriesRef::new(self.window(SeriesKey::Kline(key.clone()), width, Kline::KINDS))
    }

    pub(crate) fn ticks(&mut self, key: &TickKey, width: usize) -> SeriesRef<Tick> {
        SeriesRef::new(self.window(SeriesKey::Tick(key.clone()), width, Tick::KINDS))
    }

    fn window(
        &mut self,
        key: SeriesKey,
        width: usize,
        kinds: &'static [ColumnKind],
    ) -> Arc<WindowHandle> {
        if let Some(handle) = self.windows.get(&(key.clone(), width)) {
            return handle.clone();
        }
        let chart = self.charts.len();
        let handle = self.add_window(key.clone(), width, kinds, chart);
        let duration = match &key {
            SeriesKey::Kline(k) => k.duration_ns,
            SeriesKey::Tick(_) => 0,
        };
        self.add_chart(Chart {
            symbols: vec![key.symbol().clone()],
            partitions: vec![handle.partition],
            duration,
            view_width: width,
            released: false,
            state: ChartState::default(),
            ever_ready: false,
            windows: vec![handle.window],
        });
        self.windows.insert((key, width), handle.clone());
        handle
    }

    pub(crate) fn multi_klines(&mut self, spec: &MultiKlineSpec) -> MultiKlines {
        if let Some(&index) = self.multi_ids.get(spec) {
            return self.multis[index].view.clone();
        }
        let index = self.multis.len();
        let chart = self.charts.len();
        let members: Vec<SeriesRef<Kline>> = spec
            .symbols
            .iter()
            .map(|symbol| {
                let key = SeriesKey::Kline(KlineKey {
                    symbol: symbol.clone(),
                    duration_ns: spec.duration_ns,
                });
                SeriesRef::new(self.add_window(key, spec.width, Kline::KINDS, chart))
            })
            .collect();
        let partitions: Vec<usize> = members.iter().map(|m| m.inner.partition).collect();
        let mut store = self.write();
        for p in &partitions {
            store.partitions[*p].multi_span = Some(self.multi_span);
        }
        store.multis.push(MultiRows {
            partitions: partitions.clone(),
            width: spec.width,
            ready: false,
            rows: VecDeque::new(),
            total_appended: 0,
        });
        drop(store);
        let view = MultiKlines {
            inner: Arc::new(MultiHandle {
                shared: self.store.clone(),
                index,
                spec: spec.clone(),
                members: members.clone(),
            }),
        };
        self.multis.push(Multi {
            chart,
            shrunk: false,
            view: view.clone(),
        });
        self.multi_ids.insert(spec.clone(), index);
        self.add_chart(Chart {
            symbols: spec.symbols.clone(),
            partitions,
            duration: spec.duration_ns,
            view_width: self.multi_init_width,
            released: false,
            state: ChartState::default(),
            ever_ready: false,
            windows: members.iter().map(|m| m.inner.window).collect(),
        });
        view
    }

    pub(crate) fn multi_readiness(&self, view: &MultiKlines) -> Result<Readiness> {
        if self.read().multis[view.index()].ready {
            return Ok(Readiness::Ready);
        }
        for symbol in &view.spec().symbols {
            self.check_request(symbol)?;
        }
        Ok(Readiness::Pending)
    }

    pub(crate) fn single_windows(&self) -> impl Iterator<Item = &Arc<WindowHandle>> {
        self.handles.iter().filter(|h| {
            self.windows
                .get(&(h.key.clone(), h.width))
                .is_some_and(|w| Arc::ptr_eq(w, h))
        })
    }
    pub(crate) fn window_of(&self, key: &SeriesKey, width: usize) -> Option<&Arc<WindowHandle>> {
        self.windows.get(&(key.clone(), width))
    }
    pub(crate) fn subscriptions(&self, out: &mut Vec<crate::core::SubscriptionSpec>) {
        use crate::core::SubscriptionSpec as S;
        let quotes = self.quotes.iter().chain(&self.waiting_quotes);
        out.extend(quotes.map(|symbol| S::Quote {
            symbol: symbol.clone(),
        }));
        out.extend(self.single_windows().map(|h| match &h.key {
            SeriesKey::Kline(key) => S::Klines {
                key: key.clone(),
                width: h.width,
            },
            SeriesKey::Tick(key) => S::Ticks {
                key: key.clone(),
                width: h.width,
            },
        }));
        out.extend(self.multis.iter().map(|m| S::MultiKlines {
            spec: m.view.spec().clone(),
        }));
    }
    fn add_window(
        &mut self,
        key: SeriesKey,
        width: usize,
        kinds: &'static [ColumnKind],
        chart: ChartId,
    ) -> Arc<WindowHandle> {
        let mut store = self.store.write().expect("序列存储的锁未被毒化");
        let partition = *self
            .partitions
            .entry(key.clone())
            .or_insert_with(|| store.add_partition(kinds));
        let window = store.add_window(partition, width);
        drop(store);
        let handle = Arc::new(WindowHandle {
            shared: self.store.clone(),
            window,
            partition,
            width,
            key,
        });
        debug_assert_eq!(window, self.handles.len());
        self.handles.push(handle.clone());
        self.window_charts.push(chart);
        handle
    }

    fn add_chart(&mut self, chart: Chart) {
        let id = self.charts.len();
        self.chart_ids.insert(self.chart_name(id), id);
        self.charts.push(chart);
        self.waiting_charts.push(id);
        self.release();
    }

    fn chart_name(&self, chart: ChartId) -> String {
        format!("TQRS_{}_{chart}", self.nonce)
    }

    pub(crate) fn request_peek(&mut self) {
        if !self.peek_pending {
            self.peek_queued = true;
        }
    }

    pub(crate) fn peek_answered(&mut self) {
        self.peek_pending = false;
    }

    pub(crate) fn requeue(&mut self) {
        self.quotes_sent = 0;
        let mut batch = Vec::new();
        let mut single = Vec::new();
        let mut table = Vec::new();
        for query in self.queries.iter_mut().filter(|q| !q.answered) {
            query.answered = true;
            let target = if query.variables {
                &mut table
            } else if query.single {
                &mut single
            } else {
                &mut batch
            };
            target.extend(query.symbols.iter().cloned());
        }
        table.append(&mut self.pending_table);
        self.pending_table = table;
        batch.append(&mut self.pending_batch);
        single.append(&mut self.pending_single);
        self.pending_batch = batch;
        self.pending_single = single;
        self.clears_out.clear();
        self.ins_list_echo = None;
        self.ins_list_sent = None;
        self.charts_out = (0..self.charts.len())
            .filter(|c| self.charts[*c].released)
            .collect();
        self.peek_pending = false;
        self.peek_queued = true;
    }

    pub(crate) fn drop_outbound(&mut self) {
        self.quotes_sent = self.quotes.len();
        self.clears_out.clear();
        self.charts_out.clear();
        self.peek_pending = false;
        self.peek_queued = false;
    }

    pub(crate) fn take_packets_and_peek(&mut self) -> (Vec<WirePacket>, bool) {
        let mut out = Vec::new();
        if self.quotes.len() != self.quotes_sent {
            let list: Vec<&str> = self.quotes.iter().map(Symbol::as_str).collect();
            let list = list.join(",");
            out.push(json(
                &serde_json::json!({"aid": "subscribe_quote", "ins_list": list}),
            ));
            self.ins_list_sent = Some(list);
        }
        self.take_queries(&mut out);
        for id in &self.charts_out {
            let chart = &self.charts[*id];
            out.push(json(&serde_json::json!({
                "aid": "set_chart",
                "chart_id": self.chart_name(*id),
                "ins_list": chart.ins_list(),
                "duration": chart.duration,
                "view_width": chart.view_width,
            })));
        }
        self.quotes_sent = self.quotes.len();
        self.charts_out.clear();
        let peek = std::mem::take(&mut self.peek_queued);
        self.peek_pending |= peek;
        (out, peek)
    }

    pub(crate) fn admit_quotes(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        tables: &Tables,
        node: &Node<'_>,
        scope: &mut ElementScope,
    ) -> Result<()> {
        let Some(entries) = node.as_obj() else {
            return if *node == Node::Null {
                Ok(())
            } else {
                protocol("quotes 应为对象")
            };
        };
        for (key, fields) in entries {
            let Some(fields) = fields.as_obj() else {
                if *fields == Node::Null {
                    continue;
                }
                return protocol(format!("quotes.{key} 应为对象"));
            };
            let symbol = Symbol::new(key.as_ref())
                .or_else(|_| protocol(format!("quotes 的键不是合约代码：{key:?}")))?;
            let staged = txn
                .quotes
                .touch(&symbol, &candidate.quotes, &tables.quotes, || {
                    Quote::placeholder(symbol.clone())
                });
            let mut next = staged.value.clone();
            let mut assigned = FieldMask::EMPTY;
            let mut extras = Vec::new();
            for (name, value) in fields {
                if name.as_ref() == "_backtest_no_kline" {
                    txn.meta.no_kline.push(symbol.clone());
                    continue;
                }
                if let key @ ("margin" | "commission") = name.as_ref() {
                    if *value != Node::Null {
                        let key = if key == "margin" {
                            "margin"
                        } else {
                            "commission"
                        };
                        let v = wire::number(value, key)?;
                        txn.meta.margins.push((symbol.clone(), key, v));
                    }
                }
                let Some(field) = QuoteField::from_name(name) else {
                    match crate::trade::extra_value(value) {
                        Some(v) => extras.push((name.to_string(), v)),
                        None => txn.counters.unknown_fields += 1,
                    }
                    continue;
                };
                if *value == Node::Null {
                    continue;
                }
                if field == QuoteField::PreSettlement
                    && (self.etf_options.contains(&symbol) || txn.meta.etf.contains(&symbol))
                {
                    continue;
                }
                next.decode_field(field, value)?;
                assigned.insert(field as u16);
            }
            if assigned.is_empty() && extras.is_empty() {
                continue;
            }
            let created = staged.ensure_present(&mut txn.next_seq);
            staged.assign(next, assigned, created);
            crate::trade::apply_extras(staged, extras, &mut txn.counters.unknown_fields);
            scope.quotes.insert(symbol);
        }
        Ok(())
    }

    pub(crate) fn finish_element(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        tables: &Tables,
        scope: &ElementScope,
        wall_ns: Option<i64>,
    ) {
        let Some(wall) = wall_ns else { return };
        for symbol in &scope.quotes {
            let staged = txn
                .quotes
                .touch(symbol, &candidate.quotes, &tables.quotes, || {
                    unreachable!("本元素已暂存")
                });
            let Some(expire) = staged.value.expire_datetime_ns.filter(|e| *e != 0) else {
                continue;
            };
            staged.assign_field(
                QuoteField::ExpireRestDays,
                |q| &mut q.expire_rest_days,
                Some(cst_day(expire) - cst_day(wall)),
                false,
            );
        }
    }

    pub(crate) fn admit_klines(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        node: &Node<'_>,
        history: &Mirror,
    ) -> Result<()> {
        let Some(symbols) = node.as_obj() else {
            return protocol("klines 应为对象");
        };
        for (symbol, durations) in symbols {
            let symbol = Symbol::new(symbol.as_ref())
                .or_else(|_| protocol(format!("klines 的键不是合约代码：{symbol:?}")))?;
            match durations {
                Node::Null => self.reset_matching(
                    txn,
                    candidate,
                    history,
                    |k| matches!(k, SeriesKey::Kline(k) if k.symbol == symbol),
                ),
                Node::Obj(entries) => {
                    for (duration, part) in entries {
                        let Ok(duration_ns) = duration.parse::<i64>() else {
                            return protocol(format!(
                                "klines.{symbol} 的周期不是整数：{duration:?}"
                            ));
                        };
                        let key = KlineKey {
                            symbol: symbol.clone(),
                            duration_ns,
                        };
                        self.admit_partition::<Kline>(
                            txn,
                            candidate,
                            SeriesKey::Kline(key),
                            part,
                            history,
                        )?;
                    }
                }
                _ => return protocol(format!("klines.{symbol} 应为对象")),
            }
        }
        Ok(())
    }

    pub(crate) fn admit_ticks(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        node: &Node<'_>,
        history: &Mirror,
    ) -> Result<()> {
        let Some(symbols) = node.as_obj() else {
            return protocol("ticks 应为对象");
        };
        for (symbol, part) in symbols {
            let symbol = Symbol::new(symbol.as_ref())
                .or_else(|_| protocol(format!("ticks 的键不是合约代码：{symbol:?}")))?;
            self.admit_partition::<Tick>(
                txn,
                candidate,
                SeriesKey::Tick(TickKey { symbol }),
                part,
                history,
            )?;
        }
        Ok(())
    }

    fn reset_matching(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        history: &Mirror,
        matches: impl Fn(&SeriesKey) -> bool,
    ) {
        for (key, partition) in &self.partitions {
            if matches(key) {
                reset(overlay(txn, candidate, *partition));
                self.tick_break(txn, *partition, "分区被复位");
            }
        }
        for key in history.keys().filter(|k| matches(k)) {
            txn.history.series.push((key.clone(), SeriesEdit::Reset));
        }
    }

    fn admit_partition<T: SeriesSchema>(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        key: SeriesKey,
        node: &Node<'_>,
        history: &Mirror,
    ) -> Result<()> {
        if *node == Node::Null {
            self.stage_partition(txn, candidate, key, SeriesEdit::Reset, history);
            return Ok(());
        }
        let Some(entries) = node.as_obj() else {
            return protocol(format!("{key:?} 应为对象"));
        };
        let mut last_id = None;
        if let Some(value) = node.get("last_id") {
            last_id = Some(match wire::integer(value, "last_id")? {
                -1 => None,
                id => Some(id),
            });
        }
        let mut rows = Vec::new();
        let mut binding = None;
        for (name, value) in entries {
            match name.as_ref() {
                "last_id" => {}
                "binding" => binding = Some(parse_binding(value)?),
                "data" => match value {
                    Node::Obj(data) => {
                        for (id, row) in data {
                            rows.push((
                                row_id(id)?,
                                decode_row::<T>(row, &mut txn.counters.unknown_fields)?,
                            ));
                        }
                    }
                    Node::Null => {}
                    _ => return protocol("序列的 data 应为对象"),
                },
                _ => txn.counters.unknown_fields += 1,
            }
        }
        self.stage_partition(
            txn,
            candidate,
            key,
            SeriesEdit::Rows {
                last_id,
                rows,
                binding,
            },
            history,
        );
        Ok(())
    }

    fn stage_partition(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        key: SeriesKey,
        edit: SeriesEdit,
        history: &Mirror,
    ) {
        let partition = self.partitions.get(&key).copied();
        let tracked = history.tracks(&key);
        let SeriesEdit::Rows {
            last_id,
            rows,
            binding,
        } = edit
        else {
            if let Some(p) = partition {
                reset(overlay(txn, candidate, p));
                self.tick_break(txn, p, "分区被复位");
            }
            if tracked {
                txn.history.series.push((key, SeriesEdit::Reset));
            }
            return;
        };
        let store = self.read();
        let margin = if tracked { 0 } else { self.margin };
        let lower = partition.map(|p| {
            let effective = last_id
                .or_else(|| txn_last_id(txn, candidate, p))
                .unwrap_or(store.partitions[p].last_id);
            store.partitions[p].retention_lower(effective, store.widths(p), margin)
        });
        if tracked {
            txn.history.series.push((
                key.clone(),
                SeriesEdit::Rows {
                    last_id,
                    rows: rows.clone(),
                    binding: binding.clone(),
                },
            ));
        }
        let (Some(p), Some(lower)) = (partition, lower) else {
            if !tracked {
                txn.counters.rows_outside_retention += rows.len() as u64;
            }
            return;
        };
        let published = &store.partitions[p];
        let watched = self.tick_watch.contains(&p) && !candidate.fresh;
        let staged = overlay(txn, candidate, p);
        if let Some(last) = last_id {
            staged.last_id = Some(last);
        }
        match binding {
            Some(None) => {
                staged.binding.clear();
                staged.binding_reset = true;
            }
            Some(Some(edits)) => apply_binding(staged, published, edits),
            None => {}
        }
        let mut outside = 0;
        let mut records = Vec::new();
        let mut lost = None;
        for (id, edit) in rows {
            if id < lower {
                outside += u64::from(!tracked);
                if watched && edit.is_some() {
                    lost.get_or_insert(id);
                }
                continue;
            }
            let before = watched.then(|| row_image(staged, published, id));
            apply_row(staged, published, id, edit);
            if let Some(before) = before {
                let after = &staged.rows[&id].image;
                if let Some(record) = tick_record(published.kinds, before, after) {
                    records.push((p, id, record));
                }
            }
        }
        drop(store);
        txn.ticks.records.extend(records);
        if let Some(id) = lost {
            self.tick_break(txn, p, &format!("修订指向本地已不保留的行 {id}"));
        }
        txn.counters.rows_outside_retention += outside;
    }

    pub(crate) fn admit_minute_row(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        symbol: &Symbol,
        event: &crate::backtest::minute::Minute,
        history: &Mirror,
    ) -> Result<()> {
        use crate::model::KlineField as K;
        let row = event.row;
        let fields = vec![
            (K::Datetime as usize, Some(row.datetime as u64)),
            (K::Open as usize, Some(row.open.value().to_bits())),
            (K::High as usize, Some(row.high.value().to_bits())),
            (K::Low as usize, Some(row.low.value().to_bits())),
            (K::Close as usize, Some(row.close.value().to_bits())),
            (K::Volume as usize, Some(row.volume as u64)),
            (K::OpenOi as usize, Some((row.open_oi as f64).to_bits())),
            (K::CloseOi as usize, Some((row.close_oi as f64).to_bits())),
        ];
        if let Some(chart) = event.chart.as_deref() {
            self.admit_charts(
                txn,
                candidate,
                &Node::Obj(vec![(
                    chart.into(),
                    Node::Obj(vec![
                        ("left_id".into(), Node::Int(event.left)),
                        ("right_id".into(), Node::Int(event.id)),
                    ]),
                )]),
            )?;
        }
        let key = KlineKey::new(symbol.clone(), event.duration)?;
        self.stage_partition(
            txn,
            candidate,
            SeriesKey::Kline(key),
            SeriesEdit::Rows {
                last_id: event.opening.then_some(Some(event.id)),
                rows: vec![(event.id, Some(fields))],
                binding: event.opening.then(|| Some(Vec::new())),
            },
            history,
        );
        Ok(())
    }

    pub(crate) fn minute_quote(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        tables: &Tables,
        symbol: &Symbol,
        book: (f64, f64),
        first: Option<(i64, f64, i64)>,
    ) {
        use QuoteField as Q;
        let q = txn
            .quotes
            .touch(symbol, &candidate.quotes, &tables.quotes, || {
                Quote::placeholder(symbol.clone())
            });
        let created = q.ensure_present(&mut txn.next_seq);
        q.assign_field(Q::AskPrice1, |v| &mut v.ask_price1, Some(book.0), created);
        q.assign_field(Q::BidPrice1, |v| &mut v.bid_price1, Some(book.1), created);
        if let Some((dt, last, oi)) = first {
            q.assign_field(Q::Datetime, |v| &mut v.datetime_ns, Some(dt), created);
            q.assign_field(Q::LastPrice, |v| &mut v.last_price, Some(last), created);
            q.assign_field(Q::AskVolume1, |v| &mut v.ask_volume1, Some(1), created);
            q.assign_field(Q::BidVolume1, |v| &mut v.bid_volume1, Some(1), created);
            q.assign_field(Q::Highest, |v| &mut v.highest, None, created);
            q.assign_field(Q::Lowest, |v| &mut v.lowest, None, created);
            q.assign_field(Q::Average, |v| &mut v.average, None, created);
            q.assign_field(Q::Amount, |v| &mut v.amount, None, created);
            q.assign_field(Q::Volume, |v| &mut v.volume, Some(0), created);
            q.assign_field(
                Q::OpenInterest,
                |v| &mut v.open_interest,
                Some(oi as f64),
                created,
            );
        }
    }

    fn tick_break(&self, txn: &mut Layer, partition: usize, reason: &str) {
        if self.tick_watch.contains(&partition) {
            txn.ticks
                .broken
                .entry(partition)
                .or_insert_with(|| reason.to_owned());
        }
    }

    pub(crate) fn partition_of(&self, key: &SeriesKey) -> Option<usize> {
        self.partitions.get(key).copied()
    }

    pub(crate) fn key_of(&self, partition: usize) -> &SeriesKey {
        self.partitions
            .iter()
            .find_map(|(k, p)| (*p == partition).then_some(k))
            .expect("分区有键")
    }

    pub(crate) fn widest(&self, partition: usize) -> usize {
        self.read().widths(partition).max().unwrap_or(0)
    }

    pub(crate) fn tick_baseline(
        &self,
        partition: usize,
        rows: usize,
    ) -> (crate::history::Rows, Option<i64>) {
        let store = self.read();
        let p = &store.partitions[partition];
        let mut out = crate::history::Rows::new(p.kinds.len());
        if let Some(last) = p.last_id {
            for id in (last - rows as i64 + 1).max(0)..=last {
                if let Some(row) = p.row(id).filter(|r| r.present) {
                    out.push(id, row.valid, &row.values);
                }
            }
        }
        (out, p.last_id)
    }

    pub(crate) fn admit_charts(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        node: &Node<'_>,
    ) -> Result<()> {
        let Some(entries) = node.as_obj() else {
            return protocol("charts 应为对象");
        };
        for (name, chart) in entries {
            let Some(&id) = self.chart_ids.get(name.as_ref()) else {
                if is_history_chart(name, &self.nonce) {
                    txn.history
                        .charts
                        .push((name.to_string(), crate::query::owned(chart)));
                } else {
                    txn.counters.unknown_fields += 1;
                }
                continue;
            };
            let published = (!candidate.fresh).then(|| &self.charts[id].state);
            let mut state = txn
                .charts
                .get(&id)
                .or_else(|| candidate.charts.get(&id))
                .or(published)
                .cloned()
                .unwrap_or_default();
            match chart {
                Node::Null => state = ChartState::default(),
                Node::Obj(fields) => {
                    for (key, value) in fields {
                        let path = format!("charts.{name}.{key}");
                        match key.as_ref() {
                            "ready" => state.ready = opt_bool(value, &path)?,
                            "more_data" => state.more_data = opt_bool(value, &path)?,
                            "left_id" => state.left_id = opt_int(value, &path)?,
                            "right_id" => state.right_id = opt_int(value, &path)?,
                            "state" => state.echo.merge(value, &path)?,
                            _ => {}
                        }
                    }
                }
                _ => return protocol(format!("charts.{name} 应为对象")),
            }
            txn.charts.insert(id, state);
        }
        Ok(())
    }

    pub(crate) fn live_row(
        &self,
        candidate: &Layer,
        key: &SeriesKey,
        id: i64,
    ) -> Option<(u64, Vec<u64>)> {
        let p = *self.partitions.get(key)?;
        if let Some(staged) = candidate.series.get(&p) {
            if let Some(row) = staged.rows.get(&id) {
                return row
                    .image
                    .present
                    .then(|| (row.image.valid, row.image.values.clone()));
            }
            if staged.reset {
                return None;
            }
        }
        self.read().partitions[p]
            .row(id)
            .map(|row| (row.valid, row.values))
    }

    pub(crate) fn live_last_id(&self, candidate: &Layer, key: &SeriesKey) -> Option<Option<i64>> {
        let p = *self.partitions.get(key)?;
        Some(
            candidate
                .series
                .get(&p)
                .and_then(|s| s.last_id)
                .unwrap_or(self.read().partitions[p].last_id),
        )
    }

    fn echo_matches(&self, id: ChartId, echo: &ChartEcho) -> bool {
        let chart = &self.charts[id];
        echo.aid.as_deref() == Some("set_chart")
            && echo.chart_id.as_deref() == Some(self.chart_name(id).as_str())
            && echo.ins_list.as_deref() == Some(chart.ins_list().as_str())
            && echo.duration == Some(chart.duration)
            && echo.view_width == Some(chart.view_width as i64)
    }

    pub(crate) fn barrier_met(&self, recovery: &Layer) -> bool {
        let charts = (0..self.charts.len())
            .filter(|c| self.charts[*c].released)
            .all(|c| {
                let located = |id: Option<i64>| id.is_some_and(|id| id != -1);
                let state = recovery.charts.get(&c);
                state.is_some_and(|s| {
                    self.echo_matches(c, &s.echo) && (located(s.left_id) || located(s.right_id))
                }) && recovery.mdhis_done
                    && self.charts[c].partitions.iter().all(|p| {
                        recovery
                            .series
                            .get(p)
                            .is_some_and(|o| matches!(o.last_id, Some(Some(id)) if id != -1))
                    })
            });
        charts
            && self.ins_list_echo.as_deref().unwrap_or("")
                == self.ins_list_sent.as_deref().unwrap_or("")
    }

    pub(crate) fn series_readiness(&self, window: usize) -> Result<Readiness> {
        let chart = &self.charts[self.window_charts[window]];
        if chart.ever_ready {
            return Ok(Readiness::Ready);
        }
        for symbol in &chart.symbols {
            self.check_request(symbol)?;
        }
        Ok(Readiness::Pending)
    }

    pub(crate) fn install(
        &mut self,
        update: UpdateId,
        series: BTreeMap<usize, SeriesOverlay>,
        charts: BTreeMap<ChartId, ChartState>,
        changes: &mut Vec<DataChange>,
    ) -> Vec<(usize, bool)> {
        let mut store = self.store.write().expect("序列存储的锁未被毒化");
        store.update = update;
        let charts_changed: BTreeSet<ChartId> = charts.keys().copied().collect();
        let mut row_changes: HashMap<usize, Vec<RowChange>> = HashMap::new();
        let mut rebuilt = BTreeSet::new();
        let mut bindings = BTreeSet::new();
        for (id, state) in charts {
            let chart = &mut self.charts[id];
            let ready = state.ready == Some(true);
            for window in &chart.windows {
                store.windows[*window].ready = ready;
            }
            chart.ever_ready |= ready;
            chart.state = state;
        }
        let mut touched = Vec::new();
        for (partition, overlay) in series {
            install_binding(
                &mut store.partitions[partition],
                partition,
                &overlay,
                &mut bindings,
            );
            let before = store.partitions[partition].last_id;
            let rows: BTreeMap<i64, RowImage> = overlay
                .rows
                .iter()
                .filter(|(_, r)| r.row_changed || r.changed != 0)
                .map(|(id, r)| (*id, r.image.clone()))
                .collect();
            store.install_partition(partition, overlay.reset, &rows, overlay.last_id);
            let after = store.partitions[partition].last_id;
            let row_fields: Vec<RowChange> = overlay
                .rows
                .iter()
                .filter(|(_, r)| r.row_changed || r.changed != 0)
                .map(|(id, r)| RowChange {
                    id: *id,
                    fields: if r.image.present { r.changed } else { 0 },
                })
                .collect();
            if overlay.reset {
                rebuilt.insert(partition);
            }
            if !overlay.reset && before == after && row_fields.is_empty() {
                continue;
            }
            touched.push((partition, overlay.reset));
            row_changes.insert(partition, row_fields.clone());
            for window in store.partitions[partition].windows.clone() {
                let width = store.windows[window].width;
                let first = store.partitions[partition].window_first(width);
                let inside: Vec<usize> = row_fields
                    .iter()
                    .filter(|r| first <= r.id && r.id < first + width as i64)
                    .map(|r| (r.id - first) as usize)
                    .collect();
                let rows = match (inside.first(), inside.last()) {
                    (Some(lo), Some(hi)) => *lo..*hi + 1,
                    _ => 0..0,
                };
                let change = SeriesChange {
                    shifted: before != after,
                    rows,
                    row_fields: row_fields.clone(),
                    reset: overlay.reset,
                };
                let handle = self.handles[window].clone();
                changes.push(match handle.key {
                    SeriesKey::Kline(_) => DataChange::Klines {
                        value: SeriesRef::new(handle),
                        change,
                    },
                    SeriesKey::Tick(_) => DataChange::Ticks {
                        value: SeriesRef::new(handle),
                        change,
                    },
                });
            }
        }
        let mut shrink = Vec::new();
        for (index, multi) in self.multis.iter_mut().enumerate() {
            let chart = &self.charts[multi.chart];
            let partitions = &chart.partitions;
            let input = ViewInput {
                chart: &chart.state,
                symbols: &chart.symbols,
                rebuilt: partitions.iter().any(|p| rebuilt.contains(p)),
                binding_changed: chart.symbols[1..]
                    .iter()
                    .any(|s| bindings.contains(&(partitions[0], s.clone()))),
                row_changes: &row_changes,
                span: self.multi_span,
            };
            let relevant = charts_changed.contains(&multi.chart)
                || input.rebuilt
                || input.binding_changed
                || partitions.iter().any(|p| row_changes.contains_key(p));
            if !relevant {
                continue;
            }
            let (change, attempted) = update_view(&mut store, index, &input);
            if attempted && !multi.shrunk {
                multi.shrunk = true;
                shrink.push((multi.chart, store.multis[index].width));
            }
            if let Some(change) = change {
                changes.push(DataChange::MultiKlines {
                    value: multi.view.clone(),
                    change,
                });
            }
        }
        for (chart, width) in shrink {
            self.charts[chart].view_width = width.max(30);
            self.charts_out.push(chart);
        }
        touched
    }

    pub(crate) fn set_update(&self, update: UpdateId) {
        self.write().update = update;
    }

    pub(crate) fn allocated_bytes(&self) -> (usize, usize) {
        self.read().allocated_bytes()
    }

    pub(crate) fn close(&mut self) {
        self.write().close();
        self.pending_batch.clear();
        self.pending_single.clear();
        self.clears_out.clear();
        self.charts_out.clear();
        self.peek_queued = false;
    }

    pub(crate) fn store(&self) -> &Arc<RwLock<SeriesStore>> {
        &self.store
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataMode {
    Query,
    Assume,
}

const QUOTE_QUERY_HEAD: &str = r#"query {
  multi_symbol_info(instrument_id: "#;
const QUOTE_QUERY_TAIL: &str = r#") {
    __typename
    ...basic
    ...stock
    ...fund
    ...bond
    ...tradeable
    ...index
    ...securities
    ...future
    ...option
    ...combine
    ...derivative
  }
}
fragment basic on basic {
  instrument_id
  exchange_id
  instrument_name
  english_name
  class
  price_tick
  price_decs
  trading_day
  trading_time {
    day
    night
  }
}
fragment stock on stock {
  stock_dividend_ratio
  cash_dividend_ratio
}
fragment fund on fund {
  cash_dividend_ratio
}
fragment bond on bond {
  maturity_datetime
}
fragment tradeable on tradeable {
  pre_close
  volume_multiple
  quote_multiple
  upper_limit
  lower_limit
}
fragment index on index {
  index_multiple
}
fragment securities on securities {
  currency
  face_value
  first_trading_datetime
  buy_volume_unit
  sell_volume_unit
  status
  public_float_share_quantity
}
fragment future on future {
  pre_open_interest
  expired
  product_id
  product_short_name
  delivery_year
  delivery_month
  expire_datetime
  settlement_price
  max_market_order_volume
  max_limit_order_volume
  min_market_order_volume
  min_limit_order_volume
  open_limit
  open_max_market_order_volume
  open_max_limit_order_volume
  open_min_market_order_volume
  open_min_limit_order_volume
  margin
  commission
  mmsa
  categories {
    id
    name
  }
  position_limit
}
fragment option on option {
  pre_open_interest
  expired
  product_short_name
  expire_datetime
  last_exercise_datetime
  settlement_price
  max_market_order_volume
  max_limit_order_volume
  min_market_order_volume
  min_limit_order_volume
  open_max_market_order_volume
  open_max_limit_order_volume
  open_min_market_order_volume
  open_min_limit_order_volume
  strike_price
  call_or_put
  exercise_type
  position_limit
}
fragment combine on combine {
  expired
  product_id
  expire_datetime
  max_market_order_volume
  max_limit_order_volume
  min_market_order_volume
  min_limit_order_volume
  open_max_market_order_volume
  open_max_limit_order_volume
  open_min_market_order_volume
  open_min_limit_order_volume
  leg1 {
    __typename
    ... on basic {
      instrument_id
    }
  }
  leg2 {
    __typename
    ... on basic {
      instrument_id
    }
  }
}
fragment derivative on derivative {
  underlying {
    count
    edges {
      underlying_multiple
      node {
        __typename
        ...basic
        ...stock
        ...fund
        ...bond
        ...tradeable
        ...index
        ...securities
        ...future
      }
    }
  }
}"#;

const MAX_QUERY_CHARS: usize = 50_000;

const MARKET_OWNED: [&str; 5] = [
    "pre_open_interest",
    "pre_close",
    "pre_settlement",
    "upper_limit",
    "lower_limit",
];

const DELIVERY_FROM_UNDERLYING: [&str; 4] = ["DCE", "CZCE", "SHFE", "GFEX"];

#[derive(Clone, Debug, PartialEq)]
enum MetaState {
    Unrequested,
    Querying,
    Ready,
    Failed(String),
}

struct Meta {
    state: MetaState,
    underlying: Option<Symbol>,
    margin: Option<Option<f64>>,
    commission: Option<Option<f64>>,
    snapshot: Option<InfoSnapshot>,
    quote_ready: bool,
}

impl Meta {
    fn new(state: MetaState) -> Self {
        Self {
            state,
            underlying: None,
            margin: None,
            commission: None,
            snapshot: None,
            quote_ready: false,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct InfoSnapshot {
    pub(crate) instrument_name: Option<String>,
    pub(crate) open_limit: Option<i64>,
    pub(crate) open_order_volumes: [Option<i64>; 4],
    pub(crate) exercise_year: Option<i64>,
    pub(crate) exercise_month: Option<i64>,
    pub(crate) market_fields: Vec<(&'static str, Option<f64>)>,
    pub(crate) null_keys: Vec<&'static str>,
}

struct InfoQuery {
    id: String,
    symbols: Vec<Symbol>,
    single: bool,
    variables: bool,
    answered: bool,
}

#[derive(Default)]
pub(crate) struct MetaTxn {
    replies: Vec<(usize, Option<String>)>,
    infos: Vec<InfoFact>,
    margins: Vec<(Symbol, &'static str, f64)>,
    etf: BTreeSet<Symbol>,
    pub(crate) ins_list: Option<String>,
    pub(crate) query_edits: Vec<(String, Node<'static>)>,
    no_kline: Vec<Symbol>,
}

struct InfoFact {
    symbol: Symbol,
    ready: bool,
    underlying: Option<Symbol>,
    margin: Option<Option<f64>>,
    commission: Option<Option<f64>>,
    snapshot: InfoSnapshot,
}

#[derive(Clone)]
pub(crate) enum Val<'n> {
    Node(&'n Node<'n>),
    Int(i64),
    Text(String),
}

impl Val<'_> {
    fn text(&self) -> Option<&str> {
        match self {
            Val::Node(n) => n.as_str(),
            Val::Text(t) => Some(t),
            Val::Int(_) => None,
        }
    }
    fn number(&self, key: &str) -> Result<Option<f64>> {
        match self {
            Val::Node(Node::Null) => Ok(None),
            Val::Node(n) => wire::number(n, key).map(Some),
            Val::Int(i) => Ok(Some(*i as f64)),
            Val::Text(_) => protocol(format!("合约信息的 {key} 应为数值")),
        }
    }
    fn integer(&self, key: &str) -> Result<Option<i64>> {
        match self {
            Val::Node(Node::Null) => Ok(None),
            Val::Node(n) => wire::integer(n, key).map(Some),
            Val::Int(i) => Ok(Some(*i)),
            Val::Text(_) => protocol(format!("合约信息的 {key} 应为整数")),
        }
    }
}

#[derive(Default)]
pub(crate) struct Converted<'n>(Vec<(&'static str, Val<'n>)>);

impl<'n> Converted<'n> {
    fn put(&mut self, key: &'static str, value: Val<'n>) {
        match self.0.iter_mut().find(|(k, _)| *k == key) {
            Some(slot) => slot.1 = value,
            None => self.0.push((key, value)),
        }
    }
    fn get(&self, key: &str) -> Option<&Val<'n>> {
        self.0.iter().find(|(k, _)| *k == key).map(|(_, v)| v)
    }
    fn text(&self, key: &str) -> Option<&str> {
        self.get(key).and_then(Val::text)
    }
    fn take(&mut self, key: &str) -> Option<Val<'n>> {
        let i = self.0.iter().position(|(k, _)| *k == key)?;
        Some(self.0.remove(i).1)
    }
    fn is_etf_option(&self) -> bool {
        self.text("ins_class") == Some("OPTION")
            && matches!(self.text("exchange_id"), Some("SSE" | "SZSE"))
    }
}

impl Market {
    pub(crate) fn ensure_meta(&mut self, symbol: &Symbol, has_info: bool) -> Result<()> {
        if !self.metas.contains_key(symbol) && self.metas.len() >= self.max_metas {
            return Err(Error::ResourceExhausted(format!(
                "合约信息已有 {} 个合约，达到上限",
                self.metas.len()
            )));
        }
        self.request_meta(symbol, has_info);
        Ok(())
    }

    fn request_meta(&mut self, symbol: &Symbol, has_info: bool) {
        let meta = self
            .metas
            .entry(symbol.clone())
            .or_insert_with(|| Meta::new(MetaState::Unrequested));
        if meta.state != MetaState::Unrequested {
            return;
        }
        meta.state = if self.mode == MetadataMode::Assume || has_info {
            MetaState::Ready
        } else {
            match expired_table().find(symbol.as_str()) {
                Some(_) => self.pending_table.push(symbol.clone()),
                None => self.pending_batch.push(symbol.clone()),
            }
            MetaState::Querying
        };
    }

    pub(crate) fn metadata_margin(&self, symbol: &Symbol) -> Option<f64> {
        self.metas.get(symbol).and_then(|m| m.margin.flatten())
    }

    pub(crate) fn info_snapshot(&self, symbol: &Symbol) -> Option<&InfoSnapshot> {
        self.metas.get(symbol).and_then(|m| m.snapshot.as_ref())
    }

    fn meta_state(&self, symbol: &Symbol) -> Option<&MetaState> {
        self.metas.get(symbol).map(|m| &m.state)
    }

    fn release(&mut self) {
        let mut i = 0;
        while i < self.waiting_quotes.len() {
            let symbol = self.waiting_quotes[i].clone();
            match self.meta_state(&symbol) {
                Some(MetaState::Querying) => i += 1,
                Some(MetaState::Ready) => {
                    self.waiting_quotes.remove(i);
                    if self.backtest || self.rights.check_market(&symbol).is_ok() {
                        self.subscribe(symbol);
                    }
                }
                _ => {
                    self.waiting_quotes.remove(i);
                }
            }
        }
        for id in std::mem::take(&mut self.waiting_charts) {
            let symbols = &self.charts[id].symbols;
            let states: Vec<_> = symbols.iter().map(|s| self.meta_state(s)).collect();
            if states.contains(&Some(&MetaState::Querying)) {
                self.waiting_charts.push(id);
            } else if states.iter().all(|s| *s == Some(&MetaState::Ready))
                && symbols
                    .iter()
                    .all(|s| self.backtest || self.rights.check_market(s).is_ok())
            {
                self.charts[id].released = true;
                self.charts_out.push(id);
            }
        }
    }

    fn subscribe(&mut self, symbol: Symbol) {
        let underlying = self.metas[&symbol].underlying.clone();
        self.quotes.push(symbol.clone());
        self.unready.push(symbol);
        if let Some(u) = underlying
            && !self.quotes.contains(&u)
            && !self.waiting_quotes.contains(&u)
        {
            self.request_meta(&u, false);
            self.waiting_quotes.push(u);
        }
    }

    pub(crate) fn set_rights(&mut self, rights: AccessRights) {
        self.rights = rights;
    }

    pub(crate) fn rights(&self) -> &AccessRights {
        &self.rights
    }

    pub(crate) fn costs(
        &self,
        txn: &Layer,
        symbol: &Symbol,
    ) -> (Option<Option<f64>>, Option<Option<f64>>) {
        let meta = self.metas.get(symbol);
        let mut margin = meta.and_then(|m| m.margin);
        let mut commission = meta.and_then(|m| m.commission);
        for (s, key, value) in &txn.meta.margins {
            if s == symbol {
                match *key {
                    "margin" => margin = Some(Some(*value)),
                    _ => commission = Some(Some(*value)),
                }
            }
        }
        for fact in txn.meta.infos.iter().filter(|f| &f.symbol == symbol) {
            margin = fact.margin.or(margin);
            commission = fact.commission.or(commission);
        }
        (margin, commission)
    }

    pub(crate) fn queries_sent(&self) -> u64 {
        self.queries_sent
    }

    fn check_request(&self, symbol: &Symbol) -> Result<()> {
        match self.meta_state(symbol) {
            Some(MetaState::Failed(text)) => Err(Error::Rejected(text.clone())),
            Some(MetaState::Ready) if self.mode == MetadataMode::Query && !self.backtest => {
                self.rights.check_market(symbol)
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn quote_readiness(&self, symbol: &Symbol) -> Result<Readiness> {
        let Some(meta) = self.metas.get(symbol) else {
            return Err(Error::InvalidRequest(format!(
                "{symbol} 的 Quote 不是由本会话请求的"
            )));
        };
        if meta.quote_ready {
            return Ok(Readiness::Ready);
        }
        self.check_request(symbol)?;
        if let Some(u) = &meta.underlying {
            self.check_request(u)?;
        }
        Ok(Readiness::Pending)
    }

    pub(crate) fn metadata_readiness(&self, symbol: &Symbol) -> Result<Readiness> {
        if self.mode == MetadataMode::Assume {
            return Ok(Readiness::Ready);
        }
        match self.meta_state(symbol) {
            None | Some(MetaState::Unrequested) => Err(Error::InvalidRequest(format!(
                "没有请求过 {symbol} 的合约信息"
            ))),
            Some(MetaState::Querying) => Ok(Readiness::Pending),
            Some(MetaState::Ready) => Ok(Readiness::Ready),
            Some(MetaState::Failed(text)) => Err(Error::Rejected(text.clone())),
        }
    }

    pub(crate) fn settle_readiness(&mut self, quotes: &Table<Symbol, Quote>) {
        let assume = self.mode == MetadataMode::Assume;
        let arrived = |symbol: &Symbol| {
            quotes.entries.get(symbol).is_some_and(|p| {
                let image = p.cell.load();
                image.present
                    && image.value.datetime_ns.is_some()
                    && (assume || image.value.price_tick.is_some_and(|t| t > 0.0))
            })
        };
        let mut unready = std::mem::take(&mut self.unready);
        unready.retain(|symbol| {
            let underlying = quotes.entries.get(symbol).map(|p| p.cell.load());
            let underlying = underlying
                .as_ref()
                .map_or("", |i| &i.value.underlying_symbol);
            let ready = arrived(symbol)
                && (underlying.is_empty() || Symbol::new(underlying).is_ok_and(|u| arrived(&u)));
            if ready {
                self.metas
                    .get_mut(symbol)
                    .expect("订阅的合约有条目")
                    .quote_ready = true;
            }
            !ready
        });
        self.unready = unready;
    }

    fn take_queries(&mut self, out: &mut Vec<WirePacket>) {
        let base = QUOTE_QUERY_HEAD.chars().count() + QUOTE_QUERY_TAIL.chars().count() + 2;
        let mut chunk: Vec<Symbol> = Vec::new();
        let mut chars = base;
        for symbol in std::mem::take(&mut self.pending_batch) {
            let more = symbol.as_str().chars().count() + if chunk.is_empty() { 2 } else { 4 };
            if !chunk.is_empty() && chars + more > MAX_QUERY_CHARS {
                self.issue(std::mem::take(&mut chunk), false, out);
                chars = base;
                chars += symbol.as_str().chars().count() + 2;
            } else {
                chars += more;
            }
            chunk.push(symbol);
        }
        if !chunk.is_empty() {
            self.issue(chunk, false, out);
        }
        for symbol in std::mem::take(&mut self.pending_table) {
            let id = format!("TQRS_quote_{}_{}", self.nonce, self.query_seq);
            self.query_seq += 1;
            out.push(json(&serde_json::json!({
                "aid": "ins_query",
                "query_id": id,
                "query": quote_query_variables(),
                "variables": {"instrument_id": [symbol.as_str()]},
            })));
            self.queries_sent += 1;
            self.queries.push(InfoQuery {
                id,
                symbols: vec![symbol],
                single: true,
                variables: true,
                answered: false,
            });
        }
        for symbol in std::mem::take(&mut self.pending_single) {
            self.issue(vec![symbol], true, out);
        }
        for id in std::mem::take(&mut self.clears_out) {
            out.push(json(
                &serde_json::json!({"aid": "ins_query", "query_id": id, "query": ""}),
            ));
        }
    }

    fn issue(&mut self, symbols: Vec<Symbol>, single: bool, out: &mut Vec<WirePacket>) {
        let id = format!("TQRS_quote_{}_{}", self.nonce, self.query_seq);
        self.query_seq += 1;
        out.push(json(&serde_json::json!({
            "aid": "ins_query",
            "query_id": id,
            "query": quote_query(&symbols),
        })));
        self.queries_sent += 1;
        self.queries.push(InfoQuery {
            id,
            symbols,
            single,
            variables: false,
            answered: false,
        });
    }

    fn collect_replies<'n>(
        &self,
        txn: &mut Layer,
        data: &'n [Node<'n>],
        table: &mut Vec<Symbol>,
    ) -> Result<(Vec<&'n Node<'n>>, bool)> {
        let mut reduced: Vec<(&str, &Node<'_>)> = Vec::new();
        let mut other_content = false;
        for element in data {
            for (key, value) in element.as_obj().unwrap_or_default() {
                if key != "symbols" {
                    other_content = true;
                    continue;
                }
                let entries = match value {
                    Node::Obj(entries) => entries,
                    Node::Null => continue,
                    _ => return protocol("symbols 应为对象"),
                };
                for (id, reply) in entries {
                    if !matches!(reply, Node::Obj(_) | Node::Null) {
                        return protocol(format!("symbols.{id} 应为对象"));
                    }
                    if !self.queries.iter().any(|q| q.id == *id) {
                        txn.meta
                            .query_edits
                            .push((id.to_string(), crate::query::owned(reply)));
                        continue;
                    }
                    match reduced.iter_mut().find(|(k, _)| k == id) {
                        Some(slot) => slot.1 = reply,
                        None => reduced.push((id, reply)),
                    }
                }
            }
        }
        let mut results = Vec::new();
        let mut cleared = false;
        for (id, reply) in reduced {
            let index = self
                .queries
                .iter()
                .position(|q| q.id == id)
                .expect("上面只收合约信息查询");
            if self.queries[index].answered {
                cleared = true;
                continue;
            }
            other_content = true;
            if *reply == Node::Null {
                continue;
            }
            match reply.get("error") {
                Some(Node::Null | Node::Bool(false)) | None => {
                    txn.meta.replies.push((index, None));
                    results.push(reply);
                }
                Some(Node::Str(text)) if text.is_empty() => {
                    txn.meta.replies.push((index, None));
                    results.push(reply);
                }
                Some(Node::Str(_))
                    if self.queries[index].variables
                        && self.queries[index]
                            .symbols
                            .iter()
                            .all(|s| expired_table().find(s.as_str()).is_some()) =>
                {
                    txn.meta.replies.push((index, None));
                    table.extend(self.queries[index].symbols.iter().cloned());
                }
                Some(Node::Str(text)) => txn.meta.replies.push((index, Some(text.to_string()))),
                Some(_) => return protocol(format!("symbols.{id}.error 应为字符串")),
            }
        }
        let requests_only = cleared || !txn.meta.query_edits.is_empty();
        Ok((results, requests_only && !other_content))
    }

    pub(crate) fn prepare_infos<'n>(
        &self,
        txn: &mut Layer,
        data: &'n [Node<'n>],
        arena: &'n mut Vec<Node<'static>>,
    ) -> Result<(Vec<(Symbol, Converted<'n>)>, bool)> {
        let mut table = Vec::new();
        let (mut results, clear_only) = self.collect_replies(txn, data, &mut table)?;
        arena.extend(
            table
                .iter()
                .map(|s| expired_table().reply(s.as_str(), self.backtest)),
        );
        let arena: &'n Vec<Node<'static>> = arena;
        results.extend(arena.iter());
        let mut converted = Self::convert_results(&results)?;
        for (symbol, conv) in converted.iter_mut().filter(|(s, _)| table.contains(s)) {
            if conv.text("ins_class") == Some("FUTURE_OPTION")
                && let Some(Val::Node(Node::Int(ns))) = conv.get("expire_datetime")
            {
                let (y, m) = year_month(*ns);
                debug_assert!(table.contains(symbol));
                conv.put("exercise_year", Val::Int(y));
                conv.put("exercise_month", Val::Int(m));
            }
        }
        txn.meta.etf = converted
            .iter()
            .filter(|(_, c)| c.is_etf_option())
            .map(|(s, _)| s.clone())
            .collect();
        Ok((converted, clear_only))
    }

    fn convert_results<'n>(results: &[&'n Node<'n>]) -> Result<Vec<(Symbol, Converted<'n>)>> {
        let mut out: Vec<(Symbol, Converted<'n>)> = Vec::new();
        fn slot<'a, 'n>(
            out: &'a mut Vec<(Symbol, Converted<'n>)>,
            symbol: &Symbol,
        ) -> &'a mut Converted<'n> {
            let i = match out.iter().position(|(s, _)| s == symbol) {
                Some(i) => i,
                None => {
                    out.push((symbol.clone(), Converted::default()));
                    out.len() - 1
                }
            };
            &mut out[i].1
        }
        for reply in results {
            let lists = match reply.get("result") {
                Some(Node::Obj(lists)) => lists,
                None | Some(Node::Null) => continue,
                Some(_) => return protocol("合约信息的 result 应为对象"),
            };
            for (_, list) in lists {
                let items = match list {
                    Node::Arr(items) => items,
                    Node::Null => continue,
                    _ => return protocol("合约信息的列表应为数组"),
                };
                for item in items {
                    let symbol = instrument(item)?;
                    let converted = convert_symbol(item)?;
                    for (k, v) in converted.0 {
                        slot(&mut out, &symbol).put(k, v);
                    }
                    for node in underlying_nodes(item) {
                        let u = instrument(node)?;
                        slot(&mut out, &symbol).put("underlying_symbol", Val::Text(u.to_string()));
                        for (k, v) in convert_symbol(node)?.0 {
                            slot(&mut out, &u).put(k, v);
                        }
                        if item.get("class").and_then(Node::as_str) != Some("OPTION") {
                            continue;
                        }
                        let exchange = item.get("exchange_id").and_then(Node::as_str);
                        let delivery: Vec<(&'static str, Val<'n>)> = match exchange {
                            Some(e) if DELIVERY_FROM_UNDERLYING.contains(&e) => {
                                let uq = slot(&mut out, &u);
                                ["delivery_year", "delivery_month"]
                                    .into_iter()
                                    .filter_map(|k| uq.get(k).map(|v| (k, v.clone())))
                                    .collect()
                            }
                            Some("CFFEX") => match item.get("last_exercise_datetime") {
                                Some(Node::Int(ns)) => {
                                    let (y, m) = year_month(*ns);
                                    vec![
                                        ("delivery_year", Val::Int(y)),
                                        ("delivery_month", Val::Int(m)),
                                    ]
                                }
                                _ => Vec::new(),
                            },
                            _ => Vec::new(),
                        };
                        let quote = slot(&mut out, &symbol);
                        for (k, v) in delivery {
                            quote.put(k, v);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    pub(crate) fn write_infos(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        tables: &Tables,
        converted: Vec<(Symbol, Converted<'_>)>,
        wall_ns: Option<i64>,
        backtest_day_start: Option<i64>,
    ) -> Result<()> {
        let mut scope = ElementScope::default();
        for (symbol, mut conv) in converted {
            let snapshot = snapshot(&conv)?;
            for key in MARKET_OWNED {
                if key != "pre_settlement" || !conv.is_etf_option() || backtest_day_start.is_some()
                {
                    conv.take(key);
                }
            }
            if backtest_day_start.is_some() {
                for key in ["cash_dividend_ratio", "stock_dividend_ratio", "expired"] {
                    conv.take(key);
                }
                if symbol.as_str().starts_with("KQ.m") {
                    conv.take("underlying_symbol");
                }
            }
            let margin = conv
                .take("margin")
                .map(|v| v.number("margin"))
                .transpose()?;
            let commission = conv
                .take("commission")
                .map(|v| v.number("commission"))
                .transpose()?;
            let underlying = conv
                .text("underlying_symbol")
                .map(Symbol::new)
                .transpose()?;
            let staged = txn
                .quotes
                .touch(&symbol, &candidate.quotes, &tables.quotes, || {
                    Quote::placeholder(symbol.clone())
                });
            let mut next = staged.value.clone();
            let mut assigned = FieldMask::EMPTY;
            apply_converted(&mut next, &conv, &mut assigned)?;
            if let (Some(start), Some(expire)) = (
                backtest_day_start,
                next.expire_datetime_ns.filter(|e| *e != 0),
            ) {
                next.expired = Some(expire <= start);
                assigned.insert(QuoteField::Expired as u16);
            }
            let ready = next.price_tick.is_some_and(|t| t > 0.0);
            if !assigned.is_empty() {
                let created = staged.ensure_present(&mut txn.next_seq);
                staged.assign(next, assigned, created);
                scope.quotes.insert(symbol.clone());
            }
            txn.meta.infos.push(InfoFact {
                symbol,
                ready,
                underlying,
                margin,
                commission,
                snapshot,
            });
        }
        self.finish_element(txn, candidate, tables, &scope, wall_ns);
        Ok(())
    }

    pub(crate) fn apply_meta(&mut self, meta: MetaTxn) {
        for (symbol, key, value) in meta.margins {
            let entry = self
                .metas
                .entry(symbol)
                .or_insert_with(|| Meta::new(MetaState::Unrequested));
            match key {
                "margin" => entry.margin = Some(Some(value)),
                _ => entry.commission = Some(Some(value)),
            }
        }
        self.etf_options.extend(meta.etf);
        for symbol in meta.no_kline {
            if let Some(entry) = self.metas.get_mut(&symbol) {
                entry.quote_ready = true;
            }
            self.unready.retain(|s| *s != symbol);
        }
        if meta.ins_list.is_some() {
            self.ins_list_echo = meta.ins_list;
        }
        for fact in meta.infos {
            let entry = self
                .metas
                .entry(fact.symbol)
                .or_insert_with(|| Meta::new(MetaState::Unrequested));
            if fact.ready {
                entry.state = MetaState::Ready;
            }
            if fact.underlying.is_some() {
                entry.underlying = fact.underlying;
            }
            if fact.margin.is_some() {
                entry.margin = fact.margin;
            }
            if fact.commission.is_some() {
                entry.commission = fact.commission;
            }
            entry.snapshot = Some(fact.snapshot);
        }
        for (index, error) in meta.replies {
            let query = &mut self.queries[index];
            query.answered = true;
            match error {
                None => self.clears_out.push(query.id.clone()),
                Some(_) if query.symbols.len() > 1 => {
                    self.pending_single.extend(query.symbols.iter().cloned())
                }
                Some(text) => {
                    for symbol in &query.symbols {
                        if let Some(entry) = self.metas.get_mut(symbol) {
                            entry.state = MetaState::Failed(format!("查询合约服务报错 {text}"));
                        }
                    }
                }
            }
        }
        self.release();
    }
}

pub(crate) fn quote_query_variables() -> String {
    let tail = QUOTE_QUERY_TAIL
        .strip_prefix(") {")
        .expect("查询尾部以 ') {' 开始");
    format!(
        "query rootQuery($instrument_id: [String]) {{\n  multi_symbol_info(instrument_id: $instrument_id) {{{tail}"
    )
}

static EXPIRED_BIN: &[u8] = include_bytes!("../data/expired_instruments.bin");
const EXPIRED_RECORD: usize = 6 * 4 + 2 * 2 + 3 * 8 + 6 * 4 + 8 + 1 + 8 + 2 * 4;

pub(crate) struct ExpiredTable {
    strings: Vec<&'static str>,
    times: Vec<&'static str>,
    records: &'static [u8],
}

pub(crate) fn expired_table() -> &'static ExpiredTable {
    static TABLE: std::sync::OnceLock<ExpiredTable> = std::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        let mut at = 8;
        let u32_at = |at: &mut usize| {
            let v = u32::from_le_bytes(EXPIRED_BIN[*at..*at + 4].try_into().expect("4 字节"));
            *at += 4;
            v as usize
        };
        assert_eq!(&EXPIRED_BIN[..4], b"TQEX", "内置下市合约表的格式");
        let texts = |at: &mut usize| -> Vec<&'static str> {
            let n = u32_at(at);
            (0..n)
                .map(|_| {
                    let len = u32_at(at);
                    let text = std::str::from_utf8(&EXPIRED_BIN[*at..*at + len]).expect("UTF-8");
                    *at += len;
                    text
                })
                .collect()
        };
        let strings = texts(&mut at);
        let times = texts(&mut at);
        let count = u32_at(&mut at);
        let records = &EXPIRED_BIN[at..];
        assert_eq!(
            records.len(),
            count * EXPIRED_RECORD,
            "内置下市合约表的记录长度"
        );
        ExpiredTable {
            strings,
            times,
            records,
        }
    })
}

impl ExpiredTable {
    fn record(&self, i: usize) -> &'static [u8] {
        &self.records[i * EXPIRED_RECORD..(i + 1) * EXPIRED_RECORD]
    }

    fn text(&self, record: &[u8], field: usize) -> &'static str {
        let at = field * 4;
        self.strings[u32::from_le_bytes(record[at..at + 4].try_into().expect("4 字节")) as usize]
    }

    pub(crate) fn find(&self, symbol: &str) -> Option<usize> {
        let n = self.records.len() / EXPIRED_RECORD;
        let (mut lo, mut hi) = (0, n);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.text(self.record(mid), 0).cmp(symbol) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    pub(crate) fn item(&self, symbol: &str, backtest: bool) -> Option<serde_json::Value> {
        let r = self.record(self.find(symbol)?);
        let f64_at = |at: usize| f64::from_le_bytes(r[at..at + 8].try_into().expect("8 字节"));
        let i32_at = |at: usize| i32::from_le_bytes(r[at..at + 4].try_into().expect("4 字节"));
        let u16_at =
            |at: usize| u16::from_le_bytes(r[at..at + 2].try_into().expect("2 字节")) as usize;
        let times = if backtest { u16_at(26) } else { u16_at(24) };
        let trading_time: serde_json::Value =
            serde_json::from_str(self.times[times]).expect("交易时段是 JSON");
        let mut item = serde_json::json!({
            "instrument_id": self.text(r, 0), "class": self.text(r, 1), "exchange_id": self.text(r, 2),
            "call_or_put": self.text(r, 4), "product_id": self.text(r, 5),
            "trading_time": trading_time, "margin": f64_at(28), "commission": f64_at(36), "price_tick": f64_at(44),
            "price_decs": i32_at(52), "volume_multiple": i32_at(56), "max_limit_order_volume": i32_at(60),
            "max_market_order_volume": i32_at(64), "min_limit_order_volume": i32_at(68),
            "min_market_order_volume": i32_at(72), "expired": r[84] == 1,
            "expire_datetime": (f64_at(85) * 1e9).round() as i64,
        });
        if !self.text(r, 3).is_empty() {
            item["underlying_symbol"] = self.text(r, 3).into();
        }
        let strike = f64_at(76);
        if !strike.is_nan() {
            item["strike_price"] = strike.into();
        }
        for (key, at) in [("delivery_month", 93), ("delivery_year", 97)] {
            if i32_at(at) >= 0 {
                item[key] = i32_at(at).into();
            }
        }
        Some(item)
    }

    fn reply(&self, symbol: &str, backtest: bool) -> Node<'static> {
        let reply = serde_json::json!({"result": {"multi_symbol_info": [self.item(symbol, backtest).expect("调用方已确认在表里")]}});
        let bytes = serde_json::to_vec(&reply).expect("JSON");
        let limits = crate::protocol::Limits {
            max_packet_bytes: usize::MAX,
            max_json_depth: 16,
            max_string_bytes: usize::MAX,
        };
        crate::query::owned(
            &crate::protocol::parse(&bytes, &limits).expect("内置表的条目是合法 JSON"),
        )
    }
}

pub(crate) fn quote_query(symbols: &[Symbol]) -> String {
    let list: Vec<String> = symbols
        .iter()
        .map(|s| serde_json::to_string(s.as_str()).expect("字符串总能序列化"))
        .collect();
    format!("{QUOTE_QUERY_HEAD}[{}]{QUOTE_QUERY_TAIL}", list.join(", "))
}

fn instrument(node: &Node<'_>) -> Result<Symbol> {
    match node.get("instrument_id").and_then(Node::as_str) {
        Some(id) => {
            Symbol::new(id).or_else(|_| protocol(format!("合约信息的合约代码不合法：{id:?}")))
        }
        None => protocol("合约信息缺少 instrument_id"),
    }
}

fn underlying_nodes<'a, 'n>(item: &'a Node<'n>) -> impl Iterator<Item = &'a Node<'n>> {
    let edges = match item.get("underlying").and_then(|u| u.get("edges")) {
        Some(Node::Arr(edges)) => edges.as_slice(),
        _ => &[],
    };
    edges.iter().filter_map(|e| e.get("node"))
}

fn year_month(ns: i64) -> (i64, i64) {
    let (y, m, _) = civil_from_days(cst_day(ns));
    (y as i64, m as i64)
}

fn convert_symbol<'n>(item: &'n Node<'n>) -> Result<Converted<'n>> {
    let has = |key| item.get(key).is_some();
    let mut out = Converted::default();
    for (key, value) in item.as_obj().unwrap_or_default() {
        let value = Val::Node(value);
        match key.as_ref() {
            "class" => out.put("ins_class", value),
            "call_or_put" => out.put("option_class", value),
            "settlement_price" => out.put("pre_settlement", value),
            "index_multiple" => out.put("volume_multiple", value),
            "margin" => out.put("margin", value),
            "commission" => out.put("commission", value),
            "ins_class" if has("class") => {}
            "option_class" if has("call_or_put") => {}
            "pre_settlement" if has("settlement_price") => {}
            "volume_multiple" if has("index_multiple") => {}
            name => {
                if let Some(field) = QuoteField::from_name(name) {
                    out.put(field.name(), value);
                }
            }
        }
    }
    if let Some(Node::Int(ns)) = item.get("last_exercise_datetime")
        && *ns != 0
    {
        let (y, m) = year_month(*ns);
        out.put("exercise_year", Val::Int(y));
        out.put("exercise_month", Val::Int(m));
    }
    Ok(out)
}

fn apply_converted(next: &mut Quote, conv: &Converted<'_>, assigned: &mut FieldMask) -> Result<()> {
    for (key, value) in &conv.0 {
        let field = QuoteField::from_name(key).expect("转换只产生 Quote 的键");
        match value {
            Val::Node(Node::Null) => continue,
            Val::Node(node) => match field {
                QuoteField::ExpireDatetime => {
                    next.expire_datetime_ns = Some(wire::integer(node, key)?)
                }
                QuoteField::LastExerciseDatetime => {
                    next.last_exercise_datetime_ns = Some(wire::integer(node, key)?)
                }
                _ => next.decode_field(field, node)?,
            },
            Val::Int(v) => match field {
                QuoteField::ExerciseYear => next.exercise_year = Some(*v),
                QuoteField::ExerciseMonth => next.exercise_month = Some(*v),
                QuoteField::DeliveryYear => next.delivery_year = Some(*v),
                QuoteField::DeliveryMonth => next.delivery_month = Some(*v),
                _ => unreachable!("只有年月是算出的整数"),
            },
            Val::Text(text) => next.underlying_symbol = text.clone(),
        }
        assigned.insert(field as u16);
    }
    Ok(())
}

pub(crate) fn quotes_of_result(node: &Node<'_>) -> Result<Vec<(Symbol, Quote, InfoSnapshot)>> {
    Market::convert_results(&[node])?
        .into_iter()
        .map(|(symbol, mut conv)| {
            let snapshot = snapshot(&conv)?;
            for key in ["margin", "commission"] {
                conv.take(key);
            }
            let mut q = Quote::placeholder(symbol.clone());
            let mut assigned = FieldMask::EMPTY;
            apply_converted(&mut q, &conv, &mut assigned)?;
            Ok((symbol, q, snapshot))
        })
        .collect()
}
fn snapshot(conv: &Converted<'_>) -> Result<InfoSnapshot> {
    let int = |key: &str| {
        conv.get(key)
            .map(|v| v.integer(key))
            .transpose()
            .map(Option::flatten)
    };
    Ok(InfoSnapshot {
        instrument_name: conv.text("instrument_name").map(str::to_owned),
        open_limit: int("open_limit")?,
        open_order_volumes: [
            int("open_max_market_order_volume")?,
            int("open_max_limit_order_volume")?,
            int("open_min_market_order_volume")?,
            int("open_min_limit_order_volume")?,
        ],
        exercise_year: int("exercise_year")?,
        exercise_month: int("exercise_month")?,
        market_fields: MARKET_OWNED
            .iter()
            .filter_map(|k| conv.get(k).map(|v| v.number(k).map(|n| (*k, n))))
            .collect::<Result<_>>()?,
        null_keys: conv
            .0
            .iter()
            .filter(|(_, v)| matches!(v, Val::Node(Node::Null)))
            .map(|(k, _)| *k)
            .collect(),
    })
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ChartState {
    pub(crate) echo: ChartEcho,
    pub(crate) ready: Option<bool>,
    pub(crate) left_id: Option<i64>,
    pub(crate) right_id: Option<i64>,
    pub(crate) more_data: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ChartEcho {
    pub(crate) aid: Option<String>,
    pub(crate) chart_id: Option<String>,
    pub(crate) ins_list: Option<String>,
    pub(crate) duration: Option<i64>,
    pub(crate) view_width: Option<i64>,
}

impl ChartEcho {
    fn merge(&mut self, node: &Node<'_>, path: &str) -> Result<()> {
        let entries = match node {
            Node::Null => {
                *self = Self::default();
                return Ok(());
            }
            Node::Obj(entries) => entries,
            _ => return protocol(format!("{path} 应为对象")),
        };
        for (key, value) in entries {
            let path = format!("{path}.{key}");
            match key.as_ref() {
                "aid" => self.aid = opt_str(value, &path)?,
                "chart_id" => self.chart_id = opt_str(value, &path)?,
                "ins_list" => self.ins_list = opt_str(value, &path)?,
                "duration" => self.duration = opt_int(value, &path)?,
                "view_width" => self.view_width = opt_int(value, &path)?,
                _ => {}
            }
        }
        Ok(())
    }
}

fn opt_bool(node: &Node<'_>, path: &str) -> Result<Option<bool>> {
    match node {
        Node::Null => Ok(None),
        Node::Bool(v) => Ok(Some(*v)),
        other => protocol(format!("{path} 的值是{}，类型不符", other.kind())),
    }
}

fn opt_int(node: &Node<'_>, path: &str) -> Result<Option<i64>> {
    match node {
        Node::Null => Ok(None),
        other => wire::integer(other, path).map(Some),
    }
}

fn opt_str(node: &Node<'_>, path: &str) -> Result<Option<String>> {
    match node {
        Node::Null => Ok(None),
        Node::Str(s) => Ok(Some(s.to_string())),
        other => protocol(format!("{path} 的值是{}，类型不符", other.kind())),
    }
}

fn json(value: &serde_json::Value) -> WirePacket {
    crate::protocol::json_packet(value)
}

fn txn_last_id(txn: &Layer, candidate: &Layer, partition: usize) -> Option<Option<i64>> {
    let Some(staged) = txn
        .series
        .get(&partition)
        .or_else(|| candidate.series.get(&partition))
    else {
        return candidate.fresh.then_some(None);
    };
    if staged.reset && staged.last_id.is_none() {
        return Some(None);
    }
    staged.last_id
}

fn overlay<'a>(txn: &'a mut Layer, candidate: &Layer, partition: usize) -> &'a mut SeriesOverlay {
    txn.series
        .entry(partition)
        .or_insert_with(|| match candidate.series.get(&partition) {
            Some(staged) => staged.clone(),
            None if candidate.fresh => fresh_overlay(),
            None => SeriesOverlay::default(),
        })
}

fn fresh_overlay() -> SeriesOverlay {
    let mut overlay = SeriesOverlay::default();
    reset(&mut overlay);
    overlay
}

fn reset(staged: &mut SeriesOverlay) {
    staged.reset = true;
    staged.last_id = Some(None);
    staged.rows.clear();
    staged.binding.clear();
    staged.binding_reset = true;
}

pub(crate) type BindingEdit = (Symbol, Option<Vec<(i64, Option<i64>)>>);

fn parse_binding(node: &Node<'_>) -> Result<Option<Vec<BindingEdit>>> {
    let entries = match node {
        Node::Null => return Ok(None),
        Node::Obj(entries) => entries,
        _ => return protocol("binding 应为对象"),
    };
    let mut edits = Vec::with_capacity(entries.len());
    for (sub, map) in entries {
        let symbol = Symbol::new(sub.as_ref())
            .or_else(|_| protocol(format!("binding 的键不是合约代码：{sub:?}")))?;
        let list = match map {
            Node::Null => None,
            Node::Obj(items) => Some(
                items
                    .iter()
                    .map(|(id, value)| {
                        let target = match value {
                            Node::Null => None,
                            v => Some(wire::integer(v, "binding")?).filter(|t| *t != -1),
                        };
                        Ok((row_id(id)?, target))
                    })
                    .collect::<Result<_>>()?,
            ),
            _ => return protocol(format!("binding.{sub} 应为对象")),
        };
        edits.push((symbol, list));
    }
    Ok(Some(edits))
}

fn apply_binding(staged: &mut SeriesOverlay, published: &Partition, edits: Vec<BindingEdit>) {
    for (sub, list) in edits {
        let ids: Vec<i64> = match &list {
            Some(_) => Vec::new(),
            None => published
                .binding
                .get(&sub)
                .into_iter()
                .flat_map(|m| m.keys())
                .chain(staged.binding.get(&sub).into_iter().flat_map(|m| m.keys()))
                .copied()
                .collect(),
        };
        let map = staged.binding.entry(sub).or_default();
        match list {
            Some(list) => map.extend(list),
            None => map.extend(ids.into_iter().map(|id| (id, None))),
        }
    }
}

fn install_binding(
    partition: &mut Partition,
    index: usize,
    overlay: &SeriesOverlay,
    changed: &mut BTreeSet<(usize, Symbol)>,
) {
    if overlay.binding_reset {
        for (sub, map) in partition.binding.drain() {
            if !map.is_empty() {
                changed.insert((index, sub));
            }
        }
    }
    for (sub, edits) in &overlay.binding {
        let map = partition.binding.entry(sub.clone()).or_default();
        for (id, target) in edits {
            let old = match target {
                Some(t) => map.insert(*id, *t),
                None => map.remove(id),
            };
            if old != *target {
                changed.insert((index, sub.clone()));
            }
        }
    }
}

struct ViewInput<'a> {
    chart: &'a ChartState,
    symbols: &'a [Symbol],
    rebuilt: bool,
    binding_changed: bool,
    row_changes: &'a HashMap<usize, Vec<RowChange>>,
    span: usize,
}

enum Match {
    Complete(Box<[i64]>),
    Skip,
    Wait,
}

fn match_row(store: &SeriesStore, partitions: &[usize], symbols: &[Symbol], id: i64) -> Match {
    let master = &store.partitions[partitions[0]];
    if !master.state(id).0 {
        return Match::Skip;
    }
    let mut ids = vec![id];
    for (sub, symbol) in partitions[1..].iter().zip(&symbols[1..]) {
        let Some(&target) = master.binding.get(symbol).and_then(|b| b.get(&id)) else {
            return Match::Skip;
        };
        if !store.partitions[*sub].state(target).0 {
            return Match::Wait;
        }
        ids.push(target);
    }
    Match::Complete(ids.into())
}

fn update_view(
    store: &mut SeriesStore,
    index: usize,
    input: &ViewInput<'_>,
) -> (Option<MultiChange>, bool) {
    let view = &mut store.multis[index];
    let partitions = view.partitions.clone();
    let width = view.width;
    let mut rows = std::mem::take(&mut view.rows);
    let mut ready = view.ready;
    let mut total = view.total_appended;
    let mut reset = false;
    if input.rebuilt {
        rows.clear();
        ready = false;
        total = 0;
        reset = true;
    }
    let mut attempted = false;
    let mut appended = 0;
    let mut first_appended = None;
    if input.chart.ready == Some(true) {
        let left = input.chart.left_id.unwrap_or(-1);
        let master_last = store.partitions[partitions[0]].last_id;
        match (ready, master_last) {
            (false, None) => {
                ready = true;
                reset = true;
            }
            (false, Some(_)) => {
                attempted = true;
                let mut id = input.chart.right_id.unwrap_or(-1);
                while id >= left.max(0) && rows.len() < width {
                    if let Match::Complete(ids) = match_row(store, &partitions, input.symbols, id) {
                        rows.push_front(ids);
                    }
                    id -= 1;
                }
                if !rows.is_empty() {
                    ready = true;
                    reset = true;
                }
            }
            (true, Some(last)) => {
                let selected_last = rows.back().map(|r| r[0]);
                let start = left.max(selected_last.map_or(-1, |s| s + 1));
                for id in start..=last {
                    match match_row(store, &partitions, input.symbols, id) {
                        Match::Complete(ids) => {
                            first_appended.get_or_insert(id);
                            rows.push_back(ids);
                            appended += 1;
                            if rows.len() > width {
                                rows.pop_front();
                            }
                        }
                        Match::Skip => {}
                        Match::Wait => break,
                    }
                }
            }
            (true, None) => {}
        }
    }
    let mut dropped = 0;
    while let Some(front) = rows.front() {
        let over = partitions.iter().zip(front.iter()).any(|(p, id)| {
            store.partitions[*p]
                .last_id
                .is_some_and(|l| l - id + 1 > input.span as i64)
        });
        if !over {
            break;
        }
        rows.pop_front();
        dropped += 1;
    }
    total += appended as u64;
    let offset = width - rows.len();
    let mut positions = BTreeSet::new();
    let mut members = vec![Vec::new(); partitions.len()];
    for (m, p) in partitions.iter().enumerate() {
        let Some(changed) = input.row_changes.get(p) else {
            continue;
        };
        for (i, row) in rows.iter().enumerate() {
            if let Ok(k) = changed.binary_search_by_key(&row[m], |r| r.id) {
                members[m].push(changed[k]);
                positions.insert(offset + i);
            }
        }
        members[m].sort_by_key(|r| r.id);
        members[m].dedup_by_key(|r| r.id);
    }
    positions.extend(width - appended.min(rows.len())..width);
    positions.extend(offset.saturating_sub(dropped)..offset);
    let changed_rows = if reset {
        0..width
    } else {
        match (positions.first(), positions.last()) {
            (Some(lo), Some(hi)) => *lo..*hi + 1,
            _ => 0..0,
        }
    };
    let appended_master = first_appended.map(|first| first..rows.back().expect("刚追加")[0] + 1);
    let change = (reset || appended > 0 || !changed_rows.is_empty() || input.binding_changed)
        .then_some(MultiChange {
            appended,
            rows: changed_rows,
            reset,
            binding_changed: input.binding_changed,
            members,
            appended_master,
        });
    let view = &mut store.multis[index];
    view.rows = rows;
    view.ready = ready;
    view.total_appended = total;
    (change, attempted)
}

fn row_id(key: &str) -> Result<i64> {
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_digit()) {
        return protocol(format!("序列的行键不是非负整数：{key:?}"));
    }
    key.parse()
        .or_else(|_| protocol(format!("序列的行键超出范围：{key:?}")))
}

pub(crate) type RowEdit = Option<Vec<(usize, Option<u64>)>>;

fn decode_row<T: SeriesSchema>(node: &Node<'_>, unknown: &mut u64) -> Result<RowEdit> {
    let entries = match node {
        Node::Null => return Ok(None),
        Node::Obj(entries) => entries,
        _ => return protocol("序列行应为对象"),
    };
    let mut edits = Vec::with_capacity(entries.len());
    for (name, value) in entries {
        let Some(field) = T::field_from_name(name) else {
            *unknown += 1;
            continue;
        };
        let code = T::field_code(field) as usize;
        edits.push((code, series_value(T::KINDS[code], value, name)?));
    }
    Ok(Some(edits))
}

fn series_value(kind: ColumnKind, node: &Node<'_>, name: &str) -> Result<Option<u64>> {
    if matches!(node, Node::Null) || matches!(node.as_str(), Some("-" | "")) {
        return Ok(None);
    }
    Ok(Some(match kind {
        ColumnKind::I64(_) => wire::integer(node, name)? as u64,
        ColumnKind::F64(_) if is_interest_field(name) => {
            wire::interest_value(node, name)?.to_bits()
        }
        ColumnKind::F64(_) => wire::number(node, name)?.to_bits(),
    }))
}

fn row_image(
    staged: &SeriesOverlay,
    published: &crate::store::Partition,
    id: i64,
) -> Option<RowImage> {
    match staged.rows.get(&id) {
        Some(row) => Some(row.image.clone()),
        None if staged.reset => None,
        None => published.row(id),
    }
    .filter(|r| r.present)
}

fn tick_record(
    kinds: &[ColumnKind],
    before: Option<RowImage>,
    after: &RowImage,
) -> Option<Option<RowImage>> {
    match (before, after.present) {
        (None, false) => None,
        (Some(_), false) => Some(None),
        (None, true) => Some(Some(after.clone())),
        (Some(b), true) => {
            let field = |r: &RowImage, c: usize| (r.valid & (1 << c) != 0).then_some(r.values[c]);
            let changed =
                (0..kinds.len()).any(|c| !same_bits(kinds[c], field(&b, c), field(after, c)));
            changed.then(|| Some(after.clone()))
        }
    }
}

fn apply_row(
    staged: &mut SeriesOverlay,
    published: &crate::store::Partition,
    id: i64,
    edit: RowEdit,
) {
    let reset = staged.reset;
    let row = staged.rows.entry(id).or_insert_with(|| {
        let image = (!reset)
            .then(|| published.row(id))
            .flatten()
            .unwrap_or_else(|| RowImage {
                present: false,
                valid: 0,
                values: published
                    .kinds
                    .iter()
                    .map(|k| crate::store::default_bits(*k))
                    .collect(),
            });
        StagedRow {
            image,
            changed: 0,
            row_changed: false,
        }
    });
    let Some(fields) = edit else {
        if row.image.present {
            row.image.present = false;
            row.image.valid = 0;
            row.row_changed = true;
        }
        return;
    };
    let created = !row.image.present;
    if created {
        row.image = RowImage {
            present: true,
            valid: 0,
            values: published
                .kinds
                .iter()
                .map(|k| crate::store::default_bits(*k))
                .collect(),
        };
        row.row_changed = true;
    }
    for (code, value) in fields {
        let bit = 1u64 << code;
        let before = (row.image.valid & bit != 0).then_some(row.image.values[code]);
        match value {
            Some(bits) => {
                row.image.values[code] = bits;
                row.image.valid |= bit;
            }
            None => {
                row.image.values[code] = crate::store::default_bits(published.kinds[code]);
                row.image.valid &= !bit;
            }
        }
        let after = (row.image.valid & bit != 0).then_some(row.image.values[code]);
        let kind = published.kinds[code];
        let changed = if created {
            after.is_some_and(|a| !same_bits(kind, Some(crate::store::default_bits(kind)), Some(a)))
        } else {
            !same_bits(kind, before, after)
        };
        if changed {
            row.changed |= bit;
        }
    }
}

fn same_bits(kind: ColumnKind, a: Option<u64>, b: Option<u64>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => match kind {
            ColumnKind::F64(_) => crate::model::Same::same(&f64::from_bits(a), &f64::from_bits(b)),
            ColumnKind::I64(_) => a == b,
        },
        (a, b) => a.is_none() && b.is_none(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AdjustKind {
    Forward,
    Back,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DividendTable {
    rows: Vec<(i64, f64, f64)>,
}

impl DividendTable {
    pub fn parse(
        stock_dividend_ratio: &[String],
        cash_dividend_ratio: &[String],
    ) -> crate::model::Result<Self> {
        fn entries(list: &[String]) -> crate::model::Result<Vec<(i64, f64)>> {
            list.iter()
                .map(|item| {
                    let bad =
                        || crate::model::Error::Protocol(format!("分红记录格式不符：{item:?}"));
                    let (date, value) = item.split_once(',').ok_or_else(bad)?;
                    let text = format!(
                        "{}-{}-{} 00:00:00.000000",
                        date.get(0..4).ok_or_else(bad)?,
                        date.get(4..6).ok_or_else(bad)?,
                        date.get(6..8).ok_or_else(bad)?
                    );
                    let ns = crate::protocol::parse_cst_datetime(&text)
                        .filter(|_| date.len() == 8)
                        .ok_or_else(bad)?;
                    Ok((ns, value.parse::<f64>().map_err(|_| bad())?))
                })
                .collect()
        }
        let (stock, cash) = (
            entries(stock_dividend_ratio)?,
            entries(cash_dividend_ratio)?,
        );
        let mut dates: Vec<i64> = stock.iter().chain(&cash).map(|(d, _)| *d).collect();
        dates.sort_unstable();
        dates.dedup();
        let find = |list: &[(i64, f64)], d: i64| {
            list.iter().find(|(x, _)| *x == d).map_or(0.0, |(_, v)| *v)
        };
        Ok(Self {
            rows: dates
                .into_iter()
                .map(|d| (d, find(&stock, d), find(&cash, d)))
                .collect(),
        })
    }

    pub(crate) fn rows(&self) -> &[(i64, f64, f64)] {
        &self.rows
    }

    pub fn factor_between(&self, prev_datetime_ns: i64, prev_price: f64, datetime_ns: i64) -> f64 {
        if prev_datetime_ns == 0 || datetime_ns == 0 {
            return 1.0;
        }
        match self.rows.iter().find(|(d, _, _)| *d > prev_datetime_ns) {
            Some(&(date, stock, cash)) if datetime_ns as f64 >= date as f64 => {
                (1.0 - cash / prev_price) / (1.0 + stock)
            }
            _ => 1.0,
        }
    }
}
