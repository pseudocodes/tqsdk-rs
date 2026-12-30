use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll, Waker};

use crate::auth::AccessRights;
use crate::export::Exports;
use crate::market::{ChartId, ChartState, Market, MetaTxn, MetadataMode, SeriesOverlay};
use crate::model::{
    Account, AccountKey, AccountSetup, ConnectionEvent, ConnectionGeneration, ConnectionInput,
    ConnectionSource, ConnectionState, ConnectionStatus, Error, ExchangeId, ExchangeRiskRule,
    ExtraValue, FieldMask, FlowSeq, Kline, KlineField, KlineKey, LiveModel, MultiKlineSpec, Notify,
    Order, OrderId, Position, PublishedNotify, PulseClock, Quote, Readiness, Result, Schema,
    SeriesModel, Symbol, SymbolRiskState, Tick, TickField, TickKey, Trade, TradeId, TradingAccount,
    TradingDay, TradingStatus, UpdateId, WaitState, invalid,
};
use crate::model::{ClientAction, CommandId, EffectKind, OutboundNotice, OutboundStage};
use crate::protocol::{self, Limits, Node, WirePacket, civil_from_days, cst_day, protocol};
use crate::sim::{
    SimCommand, SimControl, SimCosts, SimDriver, SimLedger, SimOrderEvent, SimOutput, SimQuote,
    sim_stat,
};
use crate::store::{
    CellImage, LiveCell, LiveRef, MultiChange, MultiKlines, SeriesChange, SeriesKey, SeriesRef,
    SeriesSnapshot, VersionRef, WindowHandle,
};
use crate::trade::{NotifyBook, TradeBook};
use crate::transport::{EffectId, Outbound, WriteResult};

#[derive(Clone, Copy, Debug)]
pub struct ClockSample {
    pub monotonic_ns: u64,
    pub wall_ns: i64,
}

#[derive(Clone, Debug)]
pub struct CoreOptions {
    pub session_nonce: String,
    pub max_packet_bytes: usize,
    pub max_json_depth: usize,
    pub max_string_bytes: usize,
    pub max_staged_envelopes: usize,
    pub max_staged_bytes: usize,
    pub max_series_width: usize,
    pub block_rows: usize,
    pub retention_margin_rows: usize,
    pub export_headroom_rows: usize,
    pub max_retired_bytes: usize,
    pub max_connection_events: usize,
    pub metadata_mode: MetadataMode,
    pub rights: AccessRights,
    pub max_metadata_symbols: usize,
    pub max_recovery_bytes: usize,
    pub multi_init_view_width: usize,
    pub multi_max_span_rows: usize,
    pub max_sim_events: usize,
    pub sim_deterministic: bool,
    pub max_outbox_entries: usize,
    pub max_outbox_bytes: usize,
    pub max_outbound_notices: usize,
    pub max_prepared_trades: usize,
    pub max_recovery_objects: usize,
    pub max_recent_notifies: usize,
    pub max_recent_notify_bytes: usize,
    pub max_notify_dedup_entries: usize,
    pub max_pending_requests: usize,
    pub max_query_slots: usize,
    pub max_query_slot_bytes: usize,
    pub max_query_text_bytes: usize,
    pub compat_queries: bool,
    pub http_endpoints: crate::query::HttpEndpoints,
    pub max_history_requests: usize,
    pub max_history_rows: usize,
    pub history_view_width: usize,
    pub preview_unique_ids: bool,
    pub backtest: Option<crate::backtest::BacktestSpec>,
    pub max_backtest_cursors: usize,
    pub max_backtest_batch_rows: usize,
    pub backtest_view_width: usize,
    pub max_receivers: usize,
    pub max_tick_streams_per_key: usize,
}

impl Default for CoreOptions {
    fn default() -> Self {
        Self {
            session_nonce: String::new(),
            max_packet_bytes: 8 << 20,
            max_json_depth: 64,
            max_string_bytes: 1 << 20,
            max_staged_envelopes: 64,
            max_staged_bytes: 32 << 20,
            max_series_width: 10_000,
            block_rows: 1024,
            retention_margin_rows: 1024,
            export_headroom_rows: 0,
            max_retired_bytes: 64 << 20,
            max_connection_events: 256,
            metadata_mode: MetadataMode::Query,
            rights: AccessRights::Unrestricted,
            max_metadata_symbols: 100_000,
            max_recovery_bytes: 64 << 20,
            multi_init_view_width: 10_000,
            multi_max_span_rows: 12_000,
            max_sim_events: 4096,
            sim_deterministic: false,
            max_outbox_entries: 1024,
            max_outbox_bytes: 4 << 20,
            max_outbound_notices: 4096,
            max_prepared_trades: 64,
            max_recovery_objects: 100_000,
            max_recent_notifies: 256,
            max_recent_notify_bytes: 1 << 20,
            max_notify_dedup_entries: 4096,
            max_pending_requests: 256,
            max_query_slots: 256,
            max_query_slot_bytes: 64 << 20,
            max_query_text_bytes: 1 << 20,
            compat_queries: false,
            http_endpoints: crate::query::HttpEndpoints::default(),
            max_history_requests: 8,
            max_history_rows: 20_000_000,
            history_view_width: 2000,
            preview_unique_ids: false,
            backtest: None,
            max_backtest_cursors: 256,
            max_backtest_batch_rows: 40_000,
            backtest_view_width: 10_000,
            max_receivers: 64,
            max_tick_streams_per_key: 8,
        }
    }
}

#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct CoreDiagnostics {
    pub packets_admitted: u64,
    pub packets_rejected: u64,
    pub control_packets: u64,
    pub unknown_fields_skipped: u64,
    pub unimplemented_subtrees_skipped: u64,
    pub series_rows_outside_retention: u64,
    pub staged_bytes: usize,
    pub series_allocated_bytes: usize,
    pub retired_bytes: usize,
    pub consolidations: u64,
    pub consolidated_rows: u64,
    pub export_windows: usize,
    pub export_pending: bool,
    pub publishes_blocked: u64,
    pub stale_generation_packets: u64,
    pub connection_events_dropped: u64,
    pub metadata_queries_sent: u64,
    pub recoveries_completed: u64,
    pub recoveries_abandoned: u64,
    pub recovery_bytes: usize,
    pub sim_commands_parked: usize,
    pub sim_facts_rejected: u64,
    pub sim_events_dropped: u64,
    pub baseline_installs: u64,
    pub recovery_failures: u64,
    pub commands_written: u64,
    pub commands_not_sent: u64,
    pub commands_unknown: u64,
    pub outbound_notices_dropped: u64,
    pub trade_conflicts: u64,
    pub order_request_mismatches: u64,
    pub notify_identity_mismatches: u64,
    pub notifies_evicted: u64,
    pub trade_more_data_after_ready: u64,
    pub requests_pending: usize,
    pub requests_completed: u64,
    pub requests_failed: u64,
    pub requests_cancelled: u64,
    pub requests_resent: u64,
    pub query_slots: usize,
    pub query_slot_bytes: usize,
    pub query_slots_evicted: u64,
    pub query_cache_hits: u64,
    pub unmatched_query_nodes: u64,
    pub status_keys_unrequested: u64,
    pub late_preview_replies: u64,
    pub history_rows_buffered: usize,
    pub history_charts_open: usize,
    pub history_mirror_rows: usize,
    pub backtest_pages_received: u64,
    pub backtest_events_generated: u64,
    pub backtest_batches_rejected: u64,
    pub backtest_stale_pages: u64,
    pub receivers: usize,
    pub receivers_lagged: u64,
    pub flow_sequence: u64,
    pub tick_batches_built: u64,
    pub tick_batch_bytes: usize,
    pub snapshot_bytes_peak: usize,
}

#[derive(Clone)]
pub struct DataPulse {
    inner: Arc<PulseBody>,
}

struct PulseBody {
    id: UpdateId,
    state: WaitState,
    clock: PulseClock,
    changes: Box<[DataChange]>,
    written: Box<[Written]>,
}

#[derive(Clone)]
#[non_exhaustive]
pub enum DataChange {
    Quote {
        value: VersionRef<Quote>,
        fields: Vec<crate::QuoteField>,
    },
    Klines {
        value: SeriesRef<Kline>,
        change: SeriesChange,
    },
    Ticks {
        value: SeriesRef<Tick>,
        change: SeriesChange,
    },
    MultiKlines {
        value: MultiKlines,
        change: MultiChange,
    },
    Account {
        value: VersionRef<Account>,
        fields: Vec<crate::AccountField>,
    },
    Position {
        value: VersionRef<Position>,
        fields: Vec<crate::PositionField>,
    },
    Order {
        value: VersionRef<Order>,
        fields: Vec<crate::OrderField>,
    },
    Trade {
        value: VersionRef<Trade>,
        fields: Vec<crate::TradeField>,
    },
    ExchangeRisk {
        value: VersionRef<ExchangeRiskRule>,
        fields: Vec<crate::ExchangeRiskField>,
    },
    SymbolRisk {
        value: VersionRef<SymbolRiskState>,
        fields: Vec<crate::SymbolRiskField>,
    },
    TradingStatus {
        value: VersionRef<TradingStatus>,
        fields: Vec<crate::TradingStatusField>,
    },
    Notify {
        source: ConnectionSource,
        value: Arc<Notify>,
    },
}

impl fmt::Debug for DataChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataChange::Quote { value, fields } => {
                write!(f, "Quote({} {fields:?})", value.value().symbol)
            }
            DataChange::Klines { value, change } => {
                write!(f, "Klines({:?} {change:?})", value.key())
            }
            DataChange::Ticks { value, change } => write!(f, "Ticks({:?} {change:?})", value.key()),
            DataChange::MultiKlines { value, change } => {
                write!(f, "MultiKlines({:?} {change:?})", value.spec())
            }
            DataChange::Account { value, fields } => {
                write!(f, "Account({} {fields:?})", value.value().currency)
            }
            DataChange::Position { value, fields } => {
                write!(f, "Position({} {fields:?})", value.value().symbol)
            }
            DataChange::Order { value, fields } => {
                write!(f, "Order({} {fields:?})", value.value().order_id)
            }
            DataChange::Trade { value, fields } => {
                write!(f, "Trade({} {fields:?})", value.value().trade_id)
            }
            DataChange::ExchangeRisk { value, fields } => {
                write!(f, "ExchangeRisk({} {fields:?})", value.value().exchange_id)
            }
            DataChange::SymbolRisk { value, fields } => {
                write!(f, "SymbolRisk({} {fields:?})", value.value().symbol)
            }
            DataChange::TradingStatus { value, fields } => {
                write!(f, "TradingStatus({} {fields:?})", value.value().symbol)
            }
            DataChange::Notify { source, value } => write!(f, "Notify({source:?} {})", value.id),
        }
    }
}

impl DataPulse {
    fn new(
        id: UpdateId,
        state: WaitState,
        clock: PulseClock,
        changes: Vec<DataChange>,
        written: Vec<Written>,
    ) -> Self {
        Self {
            inner: Arc::new(PulseBody {
                id,
                state,
                clock,
                changes: changes.into(),
                written: written.into(),
            }),
        }
    }
    pub fn id(&self) -> UpdateId {
        self.inner.id
    }
    pub fn state(&self) -> WaitState {
        self.inner.state
    }
    pub fn clock(&self) -> PulseClock {
        self.inner.clock
    }
    pub fn changes(&self) -> &[DataChange] {
        &self.inner.changes
    }
    pub fn is_updated(&self) -> bool {
        self.inner.state == WaitState::Updated
    }
    pub fn changed<T: LiveModel>(&self, value: &LiveRef<T>) -> bool {
        self.version_of(value).is_some()
    }
    pub fn field_changed<T: LiveModel>(&self, value: &LiveRef<T>, field: T::Field) -> bool {
        self.version_of(value)
            .is_some_and(|v| v.fields().contains(T::field_code(field)))
    }
    pub fn series_change<T: SeriesModel>(&self, series: &SeriesRef<T>) -> Option<SeriesChange> {
        self.inner.changes.iter().find_map(|c| {
            T::series_of(c)
                .filter(|(s, _)| *s == series)
                .map(|(_, c)| c.clone())
        })
    }
    pub fn multi_change(&self, view: &MultiKlines) -> Option<MultiChange> {
        self.inner.changes.iter().find_map(|c| match c {
            DataChange::MultiKlines { value, change } if value == view => Some(change.clone()),
            _ => None,
        })
    }
    pub fn field_written<T: LiveModel>(&self, value: &LiveRef<T>, field: T::Field) -> bool {
        self.written_of(value)
            .is_some_and(|w| w.fields.contains(T::field_code(field)))
    }
    pub fn extra_written<T: LiveModel>(&self, value: &LiveRef<T>, name: &str) -> bool {
        self.written_of(value)
            .is_some_and(|w| w.extras.iter().any(|n| n == name))
    }
    fn written_of<T: LiveModel>(&self, value: &LiveRef<T>) -> Option<&Written> {
        let cell = Arc::as_ptr(&value.cell).cast::<()>();
        self.inner
            .written
            .iter()
            .find(|w| Arc::as_ptr(&w.cell).cast::<()>() == cell)
    }
    pub(crate) fn version_of<T: LiveModel>(&self, value: &LiveRef<T>) -> Option<&VersionRef<T>> {
        self.inner
            .changes
            .iter()
            .find_map(|c| T::version_of(c).filter(|v| v.live() == value))
    }
}

impl fmt::Debug for DataPulse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataPulse")
            .field("id", &self.inner.id)
            .field("state", &self.inner.state)
            .field("clock", &self.inner.clock)
            .field("changes", &self.inner.changes)
            .finish()
    }
}

pub(crate) struct Published<T> {
    pub(crate) cell: Arc<LiveCell<T>>,
    pub(crate) incarnation: u64,
    pub(crate) seq: u64,
}

pub(crate) struct Table<K, T> {
    pub(crate) entries: HashMap<K, Published<T>>,
}

impl<K, T> Default for Table<K, T> {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Staged<T> {
    pub(crate) cell: Arc<LiveCell<T>>,
    pub(crate) value: T,
    pub(crate) present: bool,
    pub(crate) incarnation: u64,
    pub(crate) seq: u64,
    pub(crate) changed: FieldMask,
    pub(crate) written: FieldMask,
    pub(crate) extra_written: Vec<String>,
    pub(crate) lifecycle: bool,
    pub(crate) extra: Vec<(String, ExtraValue)>,
    pub(crate) extra_changed: Vec<String>,
    pub(crate) start_present: bool,
    pub(crate) start_incarnation: u64,
}

impl<T: Clone> Staged<T> {
    pub(crate) fn fresh(cell: Arc<LiveCell<T>>) -> Self {
        Self {
            value: cell.load().value.clone(),
            cell,
            present: false,
            incarnation: 0,
            seq: 0,
            changed: FieldMask::EMPTY,
            written: FieldMask::EMPTY,
            extra_written: Vec::new(),
            lifecycle: false,
            extra: Vec::new(),
            extra_changed: Vec::new(),
            start_present: false,
            start_incarnation: 0,
        }
    }
}

impl<T: Schema> Staged<T> {
    pub(crate) fn remove(&mut self) {
        if !self.present {
            return;
        }
        let blank = self.value.blank();
        self.mark_differences(&blank);
        self.value = blank;
        self.present = false;
        self.lifecycle = true;
        for (name, _) in std::mem::take(&mut self.extra) {
            self.note_extra(name);
        }
    }

    pub(crate) fn note_extra(&mut self, name: String) {
        if !self.extra_changed.contains(&name) {
            self.extra_changed.push(name);
        }
    }

    pub(crate) fn set_extra(&mut self, name: &str, value: Option<ExtraValue>) {
        if !self.extra_written.iter().any(|n| n == name) {
            self.extra_written.push(name.to_owned());
        }
        let at = self.extra.iter().position(|(k, _)| k == name);
        let changed = match (at, value) {
            (Some(i), Some(v)) if self.extra[i].1.same(&v) => false,
            (Some(i), Some(v)) => {
                self.extra[i].1 = v;
                true
            }
            (None, Some(v)) => {
                self.extra.push((name.to_owned(), v));
                true
            }
            (Some(i), None) => {
                self.extra.remove(i);
                true
            }
            (None, None) => false,
        };
        if changed {
            self.note_extra(name.to_owned());
        }
    }

    pub(crate) fn ensure_present(&mut self, next_seq: &mut u64) -> bool {
        if self.present {
            return false;
        }
        self.value = self.value.blank();
        self.present = true;
        self.lifecycle = true;
        self.incarnation += 1;
        self.seq = *next_seq;
        *next_seq += 1;
        true
    }

    pub(crate) fn assign(&mut self, next: T, assigned: FieldMask, created: bool) {
        self.written.union(assigned);
        for code in assigned.codes() {
            let field = T::field_from_code(code);
            if created || !next.same_field(&self.value, field) {
                self.changed.insert(code);
            }
        }
        self.value = next;
    }

    pub(crate) fn assign_field<V: crate::model::Same>(
        &mut self,
        field: T::Field,
        get: impl FnOnce(&mut T) -> &mut V,
        value: V,
        created: bool,
    ) {
        let code = T::field_code(field);
        let slot = get(&mut self.value);
        self.written.insert(code);
        if created || !slot.same(&value) {
            self.changed.insert(code);
        }
        *slot = value;
    }

    fn mark_differences(&mut self, next: &T) {
        for field in T::FIELDS {
            if !next.same_field(&self.value, *field) {
                self.changed.insert(T::field_code(*field));
            }
        }
    }
}

pub(crate) struct Overlay<K, T> {
    pub(crate) entries: BTreeMap<K, Staged<T>>,
}

impl<K, T> Default for Overlay<K, T> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone + std::hash::Hash, T: Schema> Overlay<K, T> {
    pub(crate) fn touch(
        &mut self,
        key: &K,
        candidate: &Overlay<K, T>,
        table: &Table<K, T>,
        placeholder: impl FnOnce() -> T,
    ) -> &mut Staged<T> {
        self.entries.entry(key.clone()).or_insert_with(|| {
            if let Some(staged) = candidate.entries.get(key) {
                return staged.clone();
            }
            match table.entries.get(key) {
                Some(p) => {
                    let image = p.cell.load();
                    Staged {
                        cell: p.cell.clone(),
                        value: image.value.clone(),
                        present: image.present,
                        incarnation: p.incarnation,
                        seq: p.seq,
                        changed: FieldMask::EMPTY,
                        written: FieldMask::EMPTY,
                        extra_written: Vec::new(),
                        lifecycle: false,
                        extra: image.extra.to_vec(),
                        extra_changed: Vec::new(),
                        start_present: image.present,
                        start_incarnation: p.incarnation,
                    }
                }
                None => Staged::fresh(LiveCell::placeholder(placeholder())),
            }
        })
    }

    pub(crate) fn effective<'a>(
        &'a self,
        key: &K,
        candidate: &'a Overlay<K, T>,
        table: &Table<K, T>,
    ) -> Option<Effective<'a, T>> {
        if let Some(s) = self.entries.get(key).or_else(|| candidate.entries.get(key)) {
            return Some(Effective::Staged(s));
        }
        table
            .entries
            .get(key)
            .map(|p| Effective::Published(p.cell.load(), p.seq))
    }

    fn merge(&mut self, txn: Overlay<K, T>) {
        merge_entries(&mut self.entries, txn.entries);
    }

    fn install(
        &mut self,
        table: &mut Table<K, T>,
        update: UpdateId,
        wrap: impl Fn(VersionRef<T>, Vec<T::Field>) -> DataChange,
        changes: &mut Vec<DataChange>,
        written: &mut Vec<Written>,
    ) {
        for (key, staged) in std::mem::take(&mut self.entries) {
            if !staged.written.is_empty() || !staged.extra_written.is_empty() {
                written.push(Written {
                    cell: staged.cell.clone(),
                    fields: staged.written,
                    extras: staged.extra_written.clone().into(),
                });
            }
            let entry = table.entries.entry(key).or_insert_with(|| Published {
                cell: staged.cell.clone(),
                incarnation: 0,
                seq: 0,
            });
            debug_assert!(Arc::ptr_eq(&entry.cell, &staged.cell));
            entry.incarnation = staged.incarnation;
            entry.seq = staged.seq;
            if !staged.lifecycle && staged.changed.is_empty() && staged.extra_changed.is_empty() {
                continue;
            }
            let recreated = staged.incarnation != staged.start_incarnation;
            let image = Arc::new(CellImage {
                value: staged.value,
                present: staged.present,
                update,
                fields: staged.changed,
                extra: staged.extra.into(),
                extra_changed: staged.extra_changed.into(),
                born: staged.present && (!staged.start_present || recreated),
                died: staged.start_present && (!staged.present || recreated),
            });
            staged.cell.publish(image.clone());
            let fields = staged.changed.codes().map(T::field_from_code).collect();
            changes.push(wrap(
                VersionRef::new(LiveRef::new(staged.cell), image),
                fields,
            ));
        }
    }
}

struct Written {
    cell: Arc<dyn std::any::Any + Send + Sync>,
    fields: FieldMask,
    extras: Box<[String]>,
}

pub(crate) enum Effective<'a, T> {
    Staged(&'a Staged<T>),
    Published(Arc<CellImage<T>>, u64),
}

impl<T> Effective<'_, T> {
    pub(crate) fn with<R>(&self, read: impl FnOnce(&T, bool) -> R) -> R {
        match self {
            Effective::Staged(s) => read(&s.value, s.present),
            Effective::Published(image, _) => read(&image.value, image.present),
        }
    }
    pub(crate) fn seq(&self) -> u64 {
        match self {
            Effective::Staged(s) => s.seq,
            Effective::Published(_, seq) => *seq,
        }
    }
}

pub(crate) type AccountKeyOf = (AccountKey, String);
pub(crate) type PositionKeyOf = (AccountKey, Symbol);
pub(crate) type OrderKeyOf = (AccountKey, OrderId);
pub(crate) type TradeKeyOf = (AccountKey, TradeId);
pub(crate) type ExchangeRiskKeyOf = (AccountKey, ExchangeId);
pub(crate) type SymbolRiskKeyOf = (AccountKey, Symbol);

#[derive(Default)]
pub(crate) struct Tables {
    pub(crate) quotes: Table<Symbol, Quote>,
    pub(crate) accounts: Table<AccountKeyOf, Account>,
    pub(crate) positions: Table<PositionKeyOf, Position>,
    pub(crate) orders: Table<OrderKeyOf, Order>,
    pub(crate) trades: Table<TradeKeyOf, Trade>,
    pub(crate) exchange_risks: Table<ExchangeRiskKeyOf, ExchangeRiskRule>,
    pub(crate) symbol_risks: Table<SymbolRiskKeyOf, SymbolRiskState>,
    pub(crate) trading_statuses: Table<Symbol, TradingStatus>,
    pub(crate) alive_orders: HashMap<PositionKeyOf, Vec<(u64, OrderId)>>,
    pub(crate) trades_of_order: HashMap<OrderKeyOf, Vec<TradeKeyOf>>,
}

impl Tables {
    fn index_trade(&mut self, key: &TradeKeyOf, staged: &Staged<Trade>) {
        if let Some(p) = self.trades.entries.get(key) {
            let old = (key.0.clone(), p.cell.load().value.order_id.clone());
            if let Some(list) = self.trades_of_order.get_mut(&old) {
                list.retain(|k| k != key);
            }
        }
        if staged.present {
            self.trades_of_order
                .entry((key.0.clone(), staged.value.order_id.clone()))
                .or_default()
                .push(key.clone());
        }
    }

    fn index_order(&mut self, key: &OrderKeyOf, staged: &Staged<Order>) {
        if let Some(p) = self.orders.entries.get(key) {
            let old = (key.0.clone(), p.cell.load().value.symbol.clone());
            if let Some(list) = self.alive_orders.get_mut(&old) {
                list.retain(|(_, o)| *o != key.1);
            }
        }
        if staged.present && staged.value.status != crate::model::OrderStatus::Finished {
            let list = self
                .alive_orders
                .entry((key.0.clone(), staged.value.symbol.clone()))
                .or_default();
            let at = list.partition_point(|(seq, _)| *seq < staged.seq);
            list.insert(at, (staged.seq, key.1.clone()));
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Counters {
    pub(crate) unknown_fields: u64,
    pub(crate) unimplemented_subtrees: u64,
    pub(crate) rows_outside_retention: u64,
    pub(crate) trade_conflicts: u64,
    pub(crate) order_request_mismatches: u64,
    pub(crate) notify_identity_mismatches: u64,
    pub(crate) unrequested_status_keys: u64,
}

#[derive(Default)]
pub(crate) struct FillIndex {
    groups: Option<HashMap<OrderKeyOf, BTreeSet<TradeKeyOf>>>,
}

impl FillIndex {
    pub(crate) fn build_if_large(&mut self, trades: &Overlay<TradeKeyOf, Trade>) {
        if self.groups.is_none() && trades.entries.len() > 8 {
            self.groups = Some(HashMap::new());
            for (key, staged) in &trades.entries {
                if staged.present {
                    self.insert(key, &staged.value.order_id);
                }
            }
        }
    }

    pub(crate) fn insert(&mut self, key: &TradeKeyOf, order: &OrderId) {
        if let Some(groups) = &mut self.groups {
            groups
                .entry((key.0.clone(), order.clone()))
                .or_default()
                .insert(key.clone());
        }
    }

    pub(crate) fn remove(&mut self, key: &TradeKeyOf, order: &OrderId) {
        if let Some(groups) = &mut self.groups {
            let owner = (key.0.clone(), order.clone());
            if let Some(keys) = groups.get_mut(&owner) {
                keys.remove(key);
                if keys.is_empty() {
                    groups.remove(&owner);
                }
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Layer {
    pub(crate) quotes: Overlay<Symbol, Quote>,
    pub(crate) accounts: Overlay<AccountKeyOf, Account>,
    pub(crate) positions: Overlay<PositionKeyOf, Position>,
    pub(crate) orders: Overlay<OrderKeyOf, Order>,
    pub(crate) trades: Overlay<TradeKeyOf, Trade>,
    pub(crate) fill_index: FillIndex,
    pub(crate) exchange_risks: Overlay<ExchangeRiskKeyOf, ExchangeRiskRule>,
    pub(crate) symbol_risks: Overlay<SymbolRiskKeyOf, SymbolRiskState>,
    pub(crate) trading_statuses: Overlay<Symbol, TradingStatus>,
    pub(crate) series: BTreeMap<usize, SeriesOverlay>,
    pub(crate) charts: BTreeMap<ChartId, ChartState>,
    pub(crate) users: BTreeMap<AccountKey, String>,
    pub(crate) days: BTreeMap<AccountKey, String>,
    pub(crate) more_data: BTreeMap<AccountKey, bool>,
    pub(crate) notifies: Vec<crate::trade::NotifyEdit>,
    pub(crate) notify_out: Vec<(ConnectionSource, Arc<Notify>)>,
    pub(crate) counters: Counters,
    pub(crate) mdhis_done: bool,
    pub(crate) meta: MetaTxn,
    pub(crate) history: crate::history::HistoryTxn,
    pub(crate) previews: Vec<(AccountKey, String, Node<'static>)>,
    pub(crate) fresh: bool,
    pub(crate) next_seq: u64,
    pub(crate) ticks: TickLog,
}

#[derive(Default)]
pub(crate) struct TickLog {
    pub(crate) records: Vec<(usize, i64, Option<crate::store::RowImage>)>,
    pub(crate) broken: BTreeMap<usize, String>,
}

impl TickLog {
    fn bytes(&self) -> usize {
        self.records
            .iter()
            .map(|r| size_of_val(r) + r.2.as_ref().map_or(0, |i| size_of_val(&i.values[..])))
            .sum()
    }
}

fn merge_entries<K: Ord, V>(candidate: &mut BTreeMap<K, V>, txn: BTreeMap<K, V>) {
    if candidate.is_empty() {
        *candidate = txn;
    } else {
        candidate.extend(txn);
    }
}

impl Layer {
    pub(crate) fn fill_keys<'a>(
        &'a self,
        order: &'a OrderKeyOf,
    ) -> impl Iterator<Item = &'a TradeKeyOf> {
        let indexed = self.fill_index.groups.as_ref();
        let small = indexed.is_none().then_some(&self.trades.entries);
        indexed
            .and_then(|g| g.get(order))
            .into_iter()
            .flatten()
            .chain(
                small
                    .into_iter()
                    .flatten()
                    .filter_map(move |(key, staged)| {
                        (staged.present && key.0 == order.0 && staged.value.order_id == order.1)
                            .then_some(key)
                    }),
            )
    }

    fn merge_trades(&mut self, trades: Overlay<TradeKeyOf, Trade>, index: FillIndex) {
        if trades.entries.is_empty() {
            return;
        }
        if self.trades.entries.is_empty() {
            self.trades = trades;
            self.fill_index = index;
            return;
        }
        if self.fill_index.groups.is_some() {
            for (key, new) in &trades.entries {
                if let Some(old) = self.trades.entries.get(key).filter(|old| old.present) {
                    self.fill_index.remove(key, &old.value.order_id);
                }
                if new.present {
                    self.fill_index.insert(key, &new.value.order_id);
                }
            }
        }
        self.trades.merge(trades);
        self.fill_index.build_if_large(&self.trades);
    }

    fn merge(&mut self, txn: Layer) {
        self.quotes.merge(txn.quotes);
        self.accounts.merge(txn.accounts);
        self.positions.merge(txn.positions);
        self.orders.merge(txn.orders);
        self.merge_trades(txn.trades, txn.fill_index);
        self.exchange_risks.merge(txn.exchange_risks);
        self.symbol_risks.merge(txn.symbol_risks);
        self.trading_statuses.merge(txn.trading_statuses);
        merge_entries(&mut self.series, txn.series);
        merge_entries(&mut self.charts, txn.charts);
        merge_entries(&mut self.users, txn.users);
        merge_entries(&mut self.days, txn.days);
        merge_entries(&mut self.more_data, txn.more_data);
        self.notify_out.extend(txn.notify_out);
        debug_assert!(
            txn.notifies.is_empty(),
            "通知的编辑在并入候选前已写入去重表"
        );
        debug_assert!(txn.history.is_empty(), "历史部分在并入候选前已取出");
        debug_assert!(txn.previews.is_empty(), "预估应答在并入候选前已取出");
        self.mdhis_done |= txn.mdhis_done;
        self.next_seq = txn.next_seq;
        self.ticks.records.extend(txn.ticks.records);
        for (p, reason) in txn.ticks.broken {
            self.ticks.broken.entry(p).or_insert(reason);
        }
    }
}

#[derive(Default)]
pub(crate) struct ElementScope {
    pub(crate) quotes: BTreeSet<Symbol>,
    pub(crate) positions: BTreeMap<PositionKeyOf, (bool, [i64; 3])>,
    pub(crate) orders: BTreeMap<OrderKeyOf, (bool, [bool; 3])>,
    pub(crate) price_orders: BTreeSet<OrderKeyOf>,
}

pub(crate) struct Link {
    pub(crate) state: ConnectionState,
    opened: Option<ConnectionGeneration>,
    pub(crate) open: Option<ConnectionGeneration>,
    pub(crate) ever_ready: bool,
    pub(crate) attempt: u32,
    pub(crate) last_failure: Option<String>,
    retry_at_monotonic_ns: Option<u64>,
}

impl Default for Link {
    fn default() -> Self {
        Self {
            state: ConnectionState::Offline,
            opened: None,
            open: None,
            ever_ready: false,
            attempt: 0,
            last_failure: None,
            retry_at_monotonic_ns: None,
        }
    }
}

impl Link {
    fn lost(&mut self, reason: String) {
        self.state = if self.ever_ready {
            ConnectionState::Stale
        } else {
            ConnectionState::Offline
        };
        self.last_failure = Some(reason);
    }
}

struct Recovery {
    layer: Layer,
    packets: Vec<Node<'static>>,
    bytes: usize,
    abandoned: bool,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum SubscriptionSpec {
    Quote { symbol: Symbol },
    Klines { key: KlineKey, width: usize },
    Ticks { key: TickKey, width: usize },
    MultiKlines { spec: MultiKlineSpec },
    TradingStatus { symbol: Symbol },
}

#[derive(Clone)]
#[non_exhaustive]
pub enum SnapshotItem {
    Quote(VersionRef<Quote>),
    Account(VersionRef<Account>),
    Position(VersionRef<Position>),
    Order(VersionRef<Order>),
    Trade(VersionRef<Trade>),
    ExchangeRisk(VersionRef<ExchangeRiskRule>),
    SymbolRisk(VersionRef<SymbolRiskState>),
    TradingStatus(VersionRef<TradingStatus>),
    Klines {
        series: SeriesRef<Kline>,
        last_id: Option<i64>,
        baseline: Option<SeriesSnapshot<Kline>>,
    },
    Ticks {
        series: SeriesRef<Tick>,
        last_id: Option<i64>,
        baseline: Option<SeriesSnapshot<Tick>>,
    },
}

#[derive(Clone, Debug)]
pub enum BaselineSpec {
    Klines {
        key: KlineKey,
        width: usize,
        rows: std::ops::Range<usize>,
        fields: Vec<KlineField>,
    },
    Ticks {
        key: TickKey,
        width: usize,
        rows: std::ops::Range<usize>,
        fields: Vec<TickField>,
    },
}

enum Fixed {
    Klines(SeriesSnapshot<Kline>),
    Ticks(SeriesSnapshot<Tick>),
}

impl Fixed {
    fn bytes(&self) -> usize {
        match self {
            Fixed::Klines(s) => s.bytes(),
            Fixed::Ticks(s) => s.bytes(),
        }
    }
}

#[derive(Clone)]
pub struct SessionSnapshot(Arc<SnapshotBody>);

struct SnapshotBody {
    sequence: FlowSeq,
    update: Option<UpdateId>,
    connections: Vec<(ConnectionSource, ConnectionState)>,
    subscriptions: Vec<SubscriptionSpec>,
    items: Vec<SnapshotItem>,
    notifications: Vec<PublishedNotify>,
    notifications_truncated: bool,
}

impl SessionSnapshot {
    pub fn sequence(&self) -> FlowSeq {
        self.0.sequence
    }
    pub fn update(&self) -> Option<UpdateId> {
        self.0.update
    }
    pub fn connections(&self) -> &[(ConnectionSource, ConnectionState)] {
        &self.0.connections
    }
    pub fn subscriptions(&self) -> &[SubscriptionSpec] {
        &self.0.subscriptions
    }
    pub fn items(&self) -> &[SnapshotItem] {
        &self.0.items
    }
    pub fn notifications(&self) -> &[PublishedNotify] {
        &self.0.notifications
    }
    pub fn notifications_truncated(&self) -> bool {
        self.0.notifications_truncated
    }
}

impl fmt::Debug for SessionSnapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionSnapshot")
            .field("sequence", &self.0.sequence)
            .field("update", &self.0.update)
            .field("connections", &self.0.connections)
            .field("subscriptions", &self.0.subscriptions)
            .field("items", &self.0.items.len())
            .field("notifications", &self.0.notifications.len())
            .finish()
    }
}

fn published_items<K, T: LiveModel>(
    table: &Table<K, T>,
    wrap: fn(VersionRef<T>) -> SnapshotItem,
    out: &mut Vec<SnapshotItem>,
) {
    let mut entries: Vec<&Published<T>> = table.entries.values().collect();
    entries.sort_by_key(|p| p.seq);
    for p in entries {
        let image = p.cell.load();
        if image.present {
            out.push(wrap(VersionRef::new(LiveRef::new(p.cell.clone()), image)));
        }
    }
}

fn source_order(source: &ConnectionSource) -> (u8, Option<&AccountKey>) {
    match source {
        ConnectionSource::Market => (0, None),
        ConnectionSource::TradingStatus => (1, None),
        ConnectionSource::Trade(key) => (2, Some(key)),
    }
}

#[derive(Default)]
struct Receivers {
    live: Arc<()>,
    lagged: Arc<AtomicU64>,
}

impl Receivers {
    fn count(&self) -> usize {
        Arc::strong_count(&self.live) - 1
    }
}

struct FeedState<T> {
    queue: VecDeque<(T, usize)>,
    bytes: usize,
    max_events: usize,
    max_bytes: usize,
    delivered: FlowSeq,
    end: FeedEnd,
    waker: Option<Waker>,
    lag_event: Option<fn(FlowSeq) -> T>,
}

enum FeedEnd {
    Open,
    Lagged(FlowSeq),
    Failed(Error),
    Closed,
    Stalled,
}

impl<T> FeedState<T> {
    fn fits(&self, events: usize, bytes: usize) -> bool {
        self.queue.len() + events <= self.max_events && self.bytes + bytes <= self.max_bytes
    }
    fn wake(&mut self) {
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }
}

pub(crate) struct FeedSender<T> {
    state: Arc<Mutex<FeedState<T>>>,
    lagged: Arc<AtomicU64>,
}

impl<T: Clone> FeedSender<T> {
    pub(crate) fn push_round(&self, round: &[(T, usize)], sequence: FlowSeq) -> bool {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if Arc::strong_count(&self.state) == 1 || !matches!(s.end, FeedEnd::Open) {
            return false;
        }
        let bytes: usize = round.iter().map(|r| r.1).sum();
        if !s.fits(round.len(), bytes) {
            s.end = FeedEnd::Lagged(sequence);
            self.lagged.fetch_add(1, Ordering::Relaxed);
            s.wake();
            return false;
        }
        s.queue.extend(round.iter().cloned());
        s.bytes += bytes;
        s.delivered = sequence;
        s.wake();
        true
    }
}

impl<T> FeedSender<T> {
    fn push_evicting(&self, item: T, bytes: usize, sequence: FlowSeq, evictable: fn(&T) -> bool) {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if !matches!(s.end, FeedEnd::Open) {
            return;
        }
        while !s.fits(1, bytes) {
            let Some(at) = s.queue.iter().position(|(e, _)| evictable(e)) else {
                s.end = FeedEnd::Lagged(sequence);
                self.lagged.fetch_add(1, Ordering::Relaxed);
                s.wake();
                return;
            };
            let (_, freed) = s.queue.remove(at).expect("位置有效");
            s.bytes -= freed;
        }
        s.queue.push_back((item, bytes));
        s.bytes += bytes;
        s.delivered = sequence;
        s.wake();
    }
    fn reset(&self, start: FlowSeq) {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        s.queue.clear();
        s.bytes = 0;
        s.delivered = start;
        s.end = FeedEnd::Open;
    }
    pub(crate) fn is_alive(&self) -> bool {
        Arc::strong_count(&self.state) > 1
    }
    pub(crate) fn fail(&self, error: Error) {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if matches!(s.end, FeedEnd::Open) {
            s.end = FeedEnd::Failed(error);
        }
        s.wake();
    }
}

impl<T> Drop for FeedSender<T> {
    fn drop(&mut self) {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if matches!(s.end, FeedEnd::Open) {
            s.end = FeedEnd::Closed;
        }
        s.wake();
    }
}

pub(crate) struct Feed<T> {
    state: Arc<Mutex<FeedState<T>>>,
    stream_mode: Option<bool>,
    _slot: Arc<()>,
}

impl<T> Feed<T> {
    pub(crate) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
        stream: bool,
    ) -> Poll<Result<Option<T>>> {
        if *self.stream_mode.get_or_insert(stream) != stream {
            return Poll::Ready(invalid(
                "同一个接收器不能同时用 next_event 和 Stream 两种方式消费",
            ));
        }
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if let Some((item, bytes)) = s.queue.pop_front() {
            s.bytes -= bytes;
            return Poll::Ready(Ok(Some(item)));
        }
        Poll::Ready(match std::mem::replace(&mut s.end, FeedEnd::Closed) {
            FeedEnd::Open => {
                s.end = FeedEnd::Open;
                s.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            FeedEnd::Lagged(latest) => match s.lag_event {
                Some(event) => {
                    s.end = FeedEnd::Stalled;
                    Ok(Some(event(latest)))
                }
                None => Err(Error::Lagged {
                    delivered: s.delivered,
                    latest,
                }),
            },
            FeedEnd::Stalled => {
                s.end = FeedEnd::Stalled;
                Ok(None)
            }
            FeedEnd::Failed(e) => Err(e),
            FeedEnd::Closed => Ok(None),
        })
    }

    fn try_pop(&mut self) -> Option<T> {
        let mut s = self.state.lock().expect("队列的锁未被毒化");
        if let Some((item, bytes)) = s.queue.pop_front() {
            s.bytes -= bytes;
            return Some(item);
        }
        match (&s.end, s.lag_event) {
            (FeedEnd::Lagged(latest), Some(event)) => {
                let item = event(*latest);
                s.end = FeedEnd::Stalled;
                Some(item)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ObservationSpec {
    pub max_events: usize,
    pub max_bytes: usize,
    pub include_published: bool,
    pub include_connection: bool,
    pub include_outbound: bool,
    pub latest_only: bool,
    pub max_snapshot_bytes: usize,
}

impl Default for ObservationSpec {
    fn default() -> Self {
        Self {
            max_events: 4096,
            max_bytes: 16 << 20,
            include_published: true,
            include_connection: true,
            include_outbound: true,
            latest_only: false,
            max_snapshot_bytes: 64 << 20,
        }
    }
}

#[derive(Clone)]
#[non_exhaustive]
pub enum FlowEvent {
    Outbound(OutboundNotice),
    Published {
        sequence: FlowSeq,
        pulse: DataPulse,
    },
    Connection {
        sequence: FlowSeq,
        source: ConnectionSource,
        event: ConnectionEvent,
    },
    Lagged {
        latest: FlowSeq,
    },
}

impl FlowEvent {
    fn sequence(&self) -> FlowSeq {
        match self {
            FlowEvent::Outbound(n) => n.sequence,
            FlowEvent::Published { sequence, .. } | FlowEvent::Connection { sequence, .. } => {
                *sequence
            }
            FlowEvent::Lagged { latest } => *latest,
        }
    }
    fn bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                FlowEvent::Published { pulse, .. } => size_of_val(pulse.changes()),
                _ => 0,
            }
    }
}

impl fmt::Debug for FlowEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FlowEvent::Outbound(n) => f.debug_tuple("Outbound").field(n).finish(),
            FlowEvent::Published { sequence, pulse } => f
                .debug_struct("Published")
                .field("sequence", sequence)
                .field("update", &pulse.id())
                .field("changes", &pulse.changes().len())
                .finish(),
            FlowEvent::Connection {
                sequence,
                source,
                event,
            } => f
                .debug_struct("Connection")
                .field("sequence", sequence)
                .field("source", source)
                .field("event", event)
                .finish(),
            FlowEvent::Lagged { latest } => {
                f.debug_struct("Lagged").field("latest", latest).finish()
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Flow {
    pub(crate) seq: FlowSeq,
    observers: Vec<Observer>,
    held: Option<Vec<FlowEvent>>,
}

impl Flow {
    pub(crate) fn next(&mut self) -> FlowSeq {
        self.seq.0 += 1;
        self.seq
    }

    pub(crate) fn observe(&mut self, event: impl FnOnce() -> FlowEvent) {
        if self.observers.is_empty() {
            return;
        }
        let event = event();
        match &mut self.held {
            Some(held) => held.push(event),
            None => self.deliver(event),
        }
    }

    fn hold(&mut self) {
        self.held = Some(Vec::new());
    }

    fn release(&mut self, published: impl FnOnce() -> FlowEvent) {
        let held = self.held.take().unwrap_or_default();
        if self.observers.is_empty() {
            return;
        }
        self.deliver(published());
        for event in held {
            self.deliver(event);
        }
    }

    fn deliver(&mut self, event: FlowEvent) {
        let sequence = event.sequence();
        let bytes = event.bytes();
        self.observers.retain(|o| {
            if o.wants(&event) {
                if o.spec.latest_only {
                    let published = |e: &FlowEvent| matches!(e, FlowEvent::Published { .. });
                    o.sender
                        .push_evicting(event.clone(), bytes, sequence, published);
                } else {
                    o.sender.push_round(&[(event.clone(), bytes)], sequence);
                }
            }
            o.sender.is_alive()
        });
    }
}

struct Observer {
    sender: FeedSender<FlowEvent>,
    spec: ObservationSpec,
    resync: Arc<Mutex<Resync>>,
}

impl Observer {
    fn wants(&self, event: &FlowEvent) -> bool {
        match event {
            FlowEvent::Published { .. } => self.spec.include_published,
            FlowEvent::Connection { .. } => self.spec.include_connection,
            FlowEvent::Outbound(_) => self.spec.include_outbound,
            FlowEvent::Lagged { .. } => false,
        }
    }
}

#[derive(Default)]
struct Resync {
    requested: bool,
    done: Option<Result<SessionSnapshot>>,
    waker: Option<Waker>,
    wake_owner: Option<Arc<dyn Fn() + Send + Sync>>,
}

pub struct ObservationWindow {
    snapshot: SessionSnapshot,
    inner: Feed<FlowEvent>,
    resync: Arc<Mutex<Resync>>,
}

impl ObservationWindow {
    pub fn snapshot(&self) -> &SessionSnapshot {
        &self.snapshot
    }
    pub fn start(&self) -> FlowSeq {
        self.snapshot.sequence()
    }
    pub async fn next_event(&mut self) -> Result<Option<FlowEvent>> {
        std::future::poll_fn(|cx| self.inner.poll_next(cx, false)).await
    }
    pub fn try_next(&mut self) -> Option<FlowEvent> {
        self.inner.try_pop()
    }
    pub async fn resync(&mut self) -> Result<()> {
        let snapshot = std::future::poll_fn(|cx| {
            let mut r = self.resync.lock().expect("锁未被毒化");
            if let Some(done) = r.done.take() {
                return Poll::Ready(done);
            }
            if !r.requested {
                r.requested = true;
                if let Some(wake) = &r.wake_owner {
                    wake();
                }
            }
            r.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await?;
        self.snapshot = snapshot;
        Ok(())
    }
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn set_owner_wake(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.resync.lock().expect("锁未被毒化").wake_owner = Some(wake);
    }
}

#[derive(Clone, Debug)]
pub struct TickStreamSpec {
    pub baseline_rows: Option<usize>,
    pub max_batches: usize,
    pub max_bytes: usize,
    pub max_batch_changes: usize,
}

impl Default for TickStreamSpec {
    fn default() -> Self {
        Self {
            baseline_rows: None,
            max_batches: 4096,
            max_bytes: 32 << 20,
            max_batch_changes: 1024,
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum TickRecordChange {
    Upsert { id: i64, value: Tick },
    Remove { id: i64 },
}

#[derive(Clone, Debug)]
pub struct TickBatch {
    pub key: TickKey,
    pub update: UpdateId,
    pub sequence: u64,
    pub changes: Arc<[TickRecordChange]>,
}

struct TickSink {
    partition: usize,
    sender: FeedSender<TickBatch>,
    max_batch_changes: usize,
    pending: Option<(usize, usize, TickBaseline)>,
}

type TickBaseline = Arc<OnceLock<(crate::history::HistorySlice<Tick>, u64)>>;

pub struct TickStream {
    key: TickKey,
    baseline: TickBaseline,
    inner: Feed<TickBatch>,
}

impl TickStream {
    pub fn key(&self) -> &TickKey {
        &self.key
    }
    pub fn snapshot(&self) -> Option<&crate::history::HistorySlice<Tick>> {
        self.baseline.get().map(|b| &b.0)
    }
    pub fn baseline_sequence(&self) -> Option<u64> {
        self.baseline.get().map(|b| b.1)
    }
    pub async fn next_event(&mut self) -> Result<Option<TickBatch>> {
        std::future::poll_fn(|cx| self.inner.poll_next(cx, false)).await
    }
}

#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
impl futures_core::Stream for TickStream {
    type Item = Result<TickBatch>;
    fn poll_next(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .inner
            .poll_next(cx, true)
            .map(Result::transpose)
    }
}

pub struct TqCore {
    pub(crate) options: CoreOptions,
    pub(crate) closed: bool,
    pub(crate) last_update: UpdateId,
    pub(crate) clock: Option<ClockSample>,
    pub(crate) tables: Tables,
    pub(crate) candidate: Layer,
    pub(crate) market: Market,
    pub(crate) trade: TradeBook,
    pub(crate) exports: Exports,
    staged_envelopes: usize,
    staged_bytes: usize,
    pub(crate) links: HashMap<ConnectionSource, Link>,
    connection_events: VecDeque<(ConnectionSource, ConnectionEvent)>,
    recovery: Option<Recovery>,
    recovered: bool,
    pub(crate) sims: BTreeMap<AccountKey, SimDriver>,
    pub(crate) tasks: crate::task::TaskBook,
    sim_events: VecDeque<SimOrderEvent>,
    symbol_errors: Vec<String>,
    market_dead: bool,
    connection_events_total: u64,
    pub(crate) insert_seq: u64,
    pub(crate) diagnostics: CoreDiagnostics,
    pub(crate) outbox: Outbox,
    pub(crate) notify: NotifyBook,
    pub(crate) guards: crate::risk::Guards,
    pub(crate) sets: crate::trade::Sets,
    pub(crate) requests: crate::query::RequestBook,
    pub(crate) status: crate::status::StatusBook,
    pub(crate) owner: u64,
    pub(crate) prepared: Arc<std::sync::atomic::AtomicUsize>,
    connecting: bool,
    pub(crate) backtest: Option<crate::backtest::BacktestDriver>,
    backtest_tables: Option<(crate::query::RequestId, crate::query::RequestId)>,
    backtest_report: bool,
    backtest_dividends: Vec<(crate::query::RequestId, Vec<String>)>,
    pub(crate) flow: Flow,
    receivers: Receivers,
    snapshot_bytes_peak: Cell<usize>,
    tick_streams: Vec<TickSink>,
    tick_sequences: HashMap<usize, u64>,
    _not_sync: PhantomData<Cell<()>>,
}

impl TqCore {
    pub fn new(options: CoreOptions) -> Result<Self> {
        if !options.block_rows.is_power_of_two() {
            return invalid(format!("block_rows 必须是 2 的幂：{}", options.block_rows));
        }
        if options.max_series_width == 0 {
            return invalid("max_series_width 不能为 0");
        }
        let nonce = &options.session_nonce;
        if nonce.len() > 16 || !nonce.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return invalid(format!(
                "session_nonce 只能含字母、数字和下划线，最长 16 个字符：{nonce:?}"
            ));
        }
        let mut options = options;
        if options.backtest.is_some() {
            options.sim_deterministic = true;
        }
        let market = Market::new(&options);
        let next_seq = 1;
        let mut core = Self {
            options,
            closed: false,
            last_update: UpdateId(0),
            clock: None,
            tables: Tables::default(),
            candidate: Layer {
                next_seq,
                ..Layer::default()
            },
            market,
            trade: TradeBook::default(),
            exports: Exports::default(),
            staged_envelopes: 0,
            staged_bytes: 0,
            links: HashMap::new(),
            connection_events: VecDeque::new(),
            recovery: None,
            recovered: false,
            sims: BTreeMap::new(),
            tasks: Default::default(),
            sim_events: VecDeque::new(),
            symbol_errors: Vec::new(),
            market_dead: false,
            connection_events_total: 0,
            insert_seq: 0,
            diagnostics: CoreDiagnostics::default(),
            outbox: Outbox::default(),
            notify: NotifyBook::default(),
            guards: crate::risk::Guards::default(),
            sets: crate::trade::Sets::default(),
            requests: crate::query::RequestBook::default(),
            status: crate::status::StatusBook::default(),
            owner: {
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
                NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            },
            prepared: Arc::default(),
            connecting: false,
            backtest: None,
            backtest_tables: None,
            backtest_report: false,
            backtest_dividends: Vec::new(),
            flow: Flow::default(),
            receivers: Receivers::default(),
            snapshot_bytes_peak: Cell::new(0),
            tick_streams: Vec::new(),
            tick_sequences: HashMap::new(),
            _not_sync: PhantomData,
        };
        if let Some(spec) = core.options.backtest {
            let o = &core.options;
            core.backtest = Some(crate::backtest::BacktestDriver::new(
                spec,
                &o.session_nonce,
                o.backtest_view_width,
                o.max_backtest_cursors,
                o.max_backtest_batch_rows,
            ));
            let holidays = core.begin_http(crate::query::HttpQuery::Holidays)?;
            let cont = core.begin_http(crate::query::HttpQuery::ContinuousTable)?;
            core.backtest_tables = Some((holidays, cont));
        }
        Ok(core)
    }

    pub(crate) fn limits(&self) -> crate::protocol::Limits {
        crate::protocol::Limits {
            max_packet_bytes: self.options.max_packet_bytes,
            max_json_depth: self.options.max_json_depth,
            max_string_bytes: self.options.max_string_bytes,
        }
    }

    pub(crate) fn ensure_open(&self) -> Result<()> {
        if self.closed {
            Err(Error::Closed)
        } else {
            Ok(())
        }
    }

    pub fn register_account(&mut self, account: &TradingAccount) -> Result<()> {
        self.ensure_open()?;
        if self.connecting {
            return invalid("会话已开始连接，不能再登记账户");
        }
        self.trade.register(account)?;
        if let AccountSetup::LocalSim {
            account_id,
            init_balance,
        } = &*account.setup
        {
            let ledger =
                SimLedger::new(account.key().clone(), account_id.to_string(), *init_balance);
            self.sims
                .insert(account.key().clone(), SimDriver::new(ledger));
        }
        Ok(())
    }

    pub fn quote(&mut self, symbol: &Symbol) -> Result<LiveRef<Quote>> {
        self.ensure_open()?;
        if let Some(driver) = &mut self.backtest {
            driver.reserve_quote(symbol.as_str())?;
        }
        let has_info = self.has_info(symbol);
        self.market.want_quote(symbol, has_info)?;
        if self.backtest.is_some() {
            self.market.settle_readiness(&self.tables.quotes);
        }
        let cell = getter_cell(
            &mut self.tables.quotes,
            &self.candidate.quotes,
            symbol,
            || Quote::placeholder(symbol.clone()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn account(&mut self, account: &AccountKey, currency: &str) -> Result<LiveRef<Account>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), currency.to_owned());
        let cell = getter_cell(
            &mut self.tables.accounts,
            &self.candidate.accounts,
            &key,
            || Account::placeholder(account.clone(), currency.to_owned()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn position(&mut self, account: &AccountKey, symbol: &Symbol) -> Result<LiveRef<Position>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), symbol.clone());
        let cell = getter_cell(
            &mut self.tables.positions,
            &self.candidate.positions,
            &key,
            || Position::placeholder(account.clone(), symbol.clone()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn order(&mut self, account: &AccountKey, order_id: &OrderId) -> Result<LiveRef<Order>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), order_id.clone());
        let cell = getter_cell(
            &mut self.tables.orders,
            &self.candidate.orders,
            &key,
            || Order::placeholder(account.clone(), order_id.clone(), Symbol::empty()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn trade(&mut self, account: &AccountKey, trade_id: &TradeId) -> Result<LiveRef<Trade>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), trade_id.clone());
        let cell = getter_cell(
            &mut self.tables.trades,
            &self.candidate.trades,
            &key,
            || {
                Trade::placeholder(
                    account.clone(),
                    trade_id.clone(),
                    OrderId::from(""),
                    Symbol::empty(),
                )
            },
        );
        Ok(LiveRef::new(cell))
    }

    pub fn klines(&mut self, key: &crate::KlineKey, width: usize) -> Result<SeriesRef<Kline>> {
        self.ensure_open()?;
        self.check_width(width)?;
        if let Some(driver) = &mut self.backtest {
            driver.reserve(key.symbol.as_str(), key.duration_ns)?;
        }
        self.ensure_metadata(std::slice::from_ref(&key.symbol))?;
        Ok(self.market.klines(key, width))
    }

    pub fn ticks(&mut self, key: &crate::TickKey, width: usize) -> Result<SeriesRef<Tick>> {
        self.ensure_open()?;
        self.check_width(width)?;
        if let Some(driver) = &mut self.backtest {
            driver.reserve(key.symbol.as_str(), 0)?;
        }
        self.ensure_metadata(std::slice::from_ref(&key.symbol))?;
        Ok(self.market.ticks(key, width))
    }

    pub fn multi_klines(&mut self, spec: &MultiKlineSpec) -> Result<MultiKlines> {
        self.ensure_open()?;
        spec.validate()?;
        self.check_width(spec.width)?;
        if let Some(driver) = &mut self.backtest {
            let ins: Vec<&str> = spec.symbols.iter().map(Symbol::as_str).collect();
            driver.reserve(&ins.join(","), spec.duration_ns)?;
        }
        self.ensure_metadata(&spec.symbols)?;
        Ok(self.market.multi_klines(spec))
    }

    pub fn multi_readiness(&self, view: &MultiKlines) -> Result<Readiness> {
        self.ensure_open()?;
        self.market.multi_readiness(view)
    }

    pub fn ensure_metadata(&mut self, symbols: &[Symbol]) -> Result<()> {
        self.ensure_open()?;
        for symbol in symbols {
            let has_info = self.has_info(symbol);
            self.market.ensure_meta(symbol, has_info)?;
        }
        Ok(())
    }

    pub fn metadata_readiness(&self, symbol: &Symbol) -> Result<Readiness> {
        self.ensure_open()?;
        self.market.metadata_readiness(symbol)
    }

    pub fn quote_readiness(&self, quote: &LiveRef<Quote>) -> Result<Readiness> {
        self.ensure_open()?;
        self.market
            .quote_readiness(&quote.with(|q| q.symbol.clone()))
    }

    pub fn set_rights(&mut self, rights: AccessRights) {
        self.market.set_rights(rights);
    }

    pub fn rights(&self) -> &AccessRights {
        self.market.rights()
    }

    pub(crate) fn has_info(&self, symbol: &Symbol) -> bool {
        let price_tick = match self.candidate.quotes.entries.get(symbol) {
            Some(staged) => staged.value.price_tick,
            None => self
                .tables
                .quotes
                .entries
                .get(symbol)
                .and_then(|p| p.cell.load().value.price_tick),
        };
        price_tick.is_some_and(|t| t > 0.0)
    }

    fn check_width(&self, width: usize) -> Result<()> {
        if width == 0 || width > self.options.max_series_width {
            return invalid(format!(
                "序列宽度 {width} 超出 1..={}",
                self.options.max_series_width
            ));
        }
        Ok(())
    }

    pub fn series_ready<T: SeriesModel>(&self, series: &SeriesRef<T>) -> Result<bool> {
        series.ready()
    }

    pub fn series_readiness<T: SeriesModel>(&self, series: &SeriesRef<T>) -> Result<Readiness> {
        self.ensure_open()?;
        self.market.series_readiness(series.window())
    }

    pub fn set_clock(&mut self, sample: ClockSample) {
        self.clock = Some(sample);
    }

    pub fn request_updates(&mut self) {
        self.market.request_peek();
        for (key, s) in &mut self.trade.sources {
            if s.account.kind() == crate::model::AccountKind::LocalSim || s.peek_pending {
                continue;
            }
            let source = ConnectionSource::Trade(key.clone());
            if self
                .links
                .get(&source)
                .is_some_and(|link| link.open.is_none())
            {
                continue;
            }
            s.peek_pending = true;
            self.outbox
                .push(&source, EffectKind::Peek, protocol::peek_packet(), None);
        }
    }

    pub fn take_packets(&mut self) -> Result<Vec<WirePacket>> {
        Ok(self
            .take_outbound()?
            .into_iter()
            .map(|o| o.packet)
            .collect())
    }

    pub fn feed(&mut self, packet: WirePacket) -> Result<()> {
        self.feed_from_source(
            &ConnectionSource::Market,
            ConnectionGeneration::INITIAL,
            packet,
        )
    }

    pub fn feed_from_source(
        &mut self,
        source: &ConnectionSource,
        generation: ConnectionGeneration,
        packet: WirePacket,
    ) -> Result<()> {
        self.ensure_open()?;
        self.check_link_source(source)?;
        match self.links.get(source) {
            None if generation == ConnectionGeneration::INITIAL => {}
            Some(link) if link.open == Some(generation) => {}
            Some(link) if link.opened.is_some_and(|g| generation <= g) => {
                self.diagnostics.stale_generation_packets += 1;
                return Ok(());
            }
            _ => return invalid(format!("{source:?} 的代次 {generation:?} 没有打开过")),
        }
        if *source == ConnectionSource::Market && self.backtest.is_some() {
            let mut node = protocol::parse(packet.as_bytes(), &self.limits())?;
            if packet.as_bytes().contains(&b'-') {
                crate::combination::inbound(&mut node)?;
            }
            let synced = matches!(node.get("data"), Some(Node::Arr(data))
                if data.iter().any(|e| e.get("mdhis_more_data") == Some(&Node::Bool(false))));
            let driver = self.backtest.as_mut().expect("已确认回测");
            let result = driver.on_md_packet(node);
            match &result {
                Ok(()) => self.diagnostics.packets_admitted += 1,
                Err(_) => self.diagnostics.packets_rejected += 1,
            }
            if synced && self.links.get(source).is_some_and(|l| l.ever_ready) {
                self.market_synchronized(true);
            }
            return result;
        }
        let result = self.admit(source, packet.as_bytes());
        match &result {
            Ok(()) => self.diagnostics.packets_admitted += 1,
            Err(_) => self.diagnostics.packets_rejected += 1,
        }
        result
    }

    fn admit(&mut self, source: &ConnectionSource, bytes: &[u8]) -> Result<()> {
        let limits = Limits {
            max_packet_bytes: self.options.max_packet_bytes,
            max_json_depth: self.options.max_json_depth,
            max_string_bytes: self.options.max_string_bytes,
        };
        let mut node = protocol::parse(bytes, &limits)?;
        if *source == ConnectionSource::Market && bytes.contains(&b'-') {
            crate::combination::inbound(&mut node)?;
        }
        let aid = node.get("aid").and_then(Node::as_str);
        let Some(aid) = aid.filter(|_| node.as_obj().is_some()) else {
            return protocol("消息应为带字符串字段 aid 的对象");
        };
        if aid != "rtn_data" {
            if let (ConnectionSource::Trade(key), "rtn_brokers") = (source, aid) {
                let capabilities = crate::trade::capabilities(&node)?;
                let s = self.trade.source_mut(key);
                s.capabilities = capabilities;
                s.capabilities_version += 1;
            }
            if let (ConnectionSource::Trade(key), "qry_settlement_info") = (source, aid) {
                self.receive_statement(key, &node)?;
            }
            self.diagnostics.control_packets += 1;
            return Ok(());
        }
        let Some(Node::Arr(data)) = node.get("data") else {
            return protocol("rtn_data 缺少数组字段 data");
        };
        if data.iter().any(|d| d.as_obj().is_none()) {
            return protocol("rtn_data.data 的元素应为对象");
        }
        if *source == ConnectionSource::Market && self.options.compat_queries {
            if self.market_dead {
                self.market.peek_answered();
                return Ok(());
            }
            if let Some(text) = symbol_error(data) {
                self.symbol_errors.push(text);
                self.market_dead = true;
                self.market.peek_answered();
                return Ok(());
            }
        }
        let recovering_trade = match source {
            ConnectionSource::Trade(key) => self.trade.source(key)?.recovery.is_some(),
            _ => false,
        };
        if data.is_empty() {
            if *source == ConnectionSource::Market && self.recovery.is_none() {
                self.staged_envelopes += 1;
            }
        } else if *source == ConnectionSource::Market && self.recovery.is_some() {
            self.admit_recovery(data, bytes.len())?;
        } else if recovering_trade {
            let ConnectionSource::Trade(key) = source else {
                unreachable!("上面已匹配")
            };
            self.admit_trade_recovery(key, data, bytes.len())?;
        } else {
            self.admit_business(source, bytes.len(), BusinessInput::Packet(data))?;
        }
        match source {
            ConnectionSource::Market => self.market.peek_answered(),
            ConnectionSource::Trade(key) => self.trade.source_mut(key).peek_pending = false,
            ConnectionSource::TradingStatus => {}
        }
        Ok(())
    }

    fn admit_business(
        &mut self,
        source: &ConnectionSource,
        len: usize,
        input: BusinessInput<'_>,
    ) -> Result<()> {
        if self.staged_envelopes + 1 > self.options.max_staged_envelopes
            || self.staged_bytes + len > self.options.max_staged_bytes
        {
            return Err(Error::ResourceExhausted(format!(
                "候选已有 {} 条消息、{} 字节，超过预算",
                self.staged_envelopes, self.staged_bytes
            )));
        }
        let simulated = *source == ConnectionSource::Market && !self.sims.is_empty();
        let mut sims = std::mem::take(&mut self.sims);
        let (result, outcome) = {
            let mut run = simulated.then(|| SimRun::start(&mut sims, self.sim_clock()));
            let result = match input {
                BusinessInput::Packet(data) => {
                    self.interpret(source, data, &self.candidate, &self.tables, run.as_mut())
                }
                BusinessInput::Minute(m) => self
                    .interpret_minute(m, run.as_mut())
                    .map(|txn| (txn, false)),
            }
            .and_then(|(txn, clear_only)| {
                let ticks = txn.ticks.bytes();
                if self.staged_bytes + len + ticks > self.options.max_staged_bytes {
                    return Err(Error::ResourceExhausted(format!(
                        "候选已有 {} 字节，放不下这条报文的逐 Tick 增量 {ticks} 字节",
                        self.staged_bytes
                    )));
                }
                Ok((txn, clear_only))
            });
            (result, run.map(SimRun::finish))
        };
        self.finish_sims(sims, outcome, result.is_ok());
        let (mut txn, clear_only) = result?;
        let tick_bytes = txn.ticks.bytes();
        self.count(&txn);
        self.apply_notifies(&mut txn);
        if let ConnectionSource::Trade(key) = source
            && txn.more_data.get(key) == Some(&true)
            && self.trade.source(key)?.ready
        {
            self.diagnostics.trade_more_data_after_ready += 1;
        }
        let mut meta = std::mem::take(&mut txn.meta);
        let edits = std::mem::take(&mut meta.query_edits);
        let history = std::mem::take(&mut txn.history);
        let previews = std::mem::take(&mut txn.previews);
        self.candidate.merge(txn);
        self.apply_previews(previews);
        self.market.apply_meta(meta);
        self.requests.apply_replies(edits, &self.options);
        self.apply_history(history);
        if !clear_only {
            self.staged_envelopes += 1;
        }
        if !clear_only || tick_bytes > 0 {
            self.staged_bytes += len * usize::from(!clear_only) + tick_bytes;
            self.diagnostics.staged_bytes = self.staged_bytes;
        }
        Ok(())
    }

    fn admit_minute(&mut self, minute: &crate::backtest::minute::MinuteBatch) -> Result<()> {
        let size = minute.byte_len();
        if self.recovery.is_some()
            || self.market_dead
            || self.options.max_string_bytes < 64
            || self.options.max_json_depth < 12
            || size > self.options.max_packet_bytes
        {
            let bytes = serde_json::to_vec(&minute.packet()).expect("驱动合成的报文是 JSON");
            return self.admit(&ConnectionSource::Market, &bytes);
        }
        self.admit_business(
            &ConnectionSource::Market,
            size,
            BusinessInput::Minute(minute),
        )?;
        self.market.peek_answered();
        Ok(())
    }

    fn interpret_minute(
        &self,
        batch: &crate::backtest::minute::MinuteBatch,
        mut sims: Option<&mut SimRun<'_>>,
    ) -> Result<Layer> {
        let base = &self.candidate;
        let tables = &self.tables;
        let mut txn = Layer {
            next_seq: base.next_seq,
            fresh: base.fresh,
            ..Layer::default()
        };
        let rows = batch.rows();
        let symbol = Symbol::new(rows[0].symbol.as_str())?;
        for m in rows {
            self.market
                .admit_minute_row(&mut txn, base, &symbol, m, &self.requests.mirror)?;
            if let Some(run) = sims.as_deref_mut() {
                self.sim_step(&mut txn, base, tables, &[], false, run)?;
            }
        }
        let mut scope = ElementScope::default();
        scope.quotes.insert(symbol.clone());
        for m in rows {
            let mut changes = [(symbol.clone(), Some(m.time))];
            let mut previous_fully_applied = false;
            for (i, book) in m.books().enumerate() {
                let first = (i == 0).then_some((m.time, m.row.close.value(), m.row.close_oi));
                self.market
                    .minute_quote(&mut txn, base, tables, &symbol, book, first);
                self.market
                    .finish_element(&mut txn, base, tables, &scope, self.now_ns());
                if let Some(run) = sims.as_deref_mut() {
                    if previous_fully_applied
                        && let Some(driver) = run.sims.values_mut().next()
                        && driver.update_book_only(&symbol, m.time, m.row.close.value(), book)
                    {
                        continue;
                    }
                    previous_fully_applied = run.sims.len() == 1
                        && run.sims.values().next().is_some_and(|driver| {
                            !driver.state.closed
                                && matches!(driver.state.entries.as_slice(),
                            [entry] if entry.ready && entry.symbol == symbol)
                        });
                    self.sim_step(&mut txn, base, tables, &changes, false, run)?;
                    changes[0].1 = None;
                }
            }
        }
        if let Some(run) = sims {
            for driver in run.sims.values_mut() {
                driver.set_current(rows[0].time);
            }
            self.sim_step(&mut txn, base, tables, &[], false, run)?;
            self.sim_ready_entries(&mut txn, base, tables, run)?;
        }
        Ok(txn)
    }

    fn apply_notifies(&mut self, txn: &mut Layer) {
        let edits = std::mem::take(&mut txn.notifies);
        let published = self
            .notify
            .apply(edits, self.options.max_notify_dedup_entries);
        txn.notify_out.extend(published);
    }

    fn admit_trade_recovery(
        &mut self,
        key: &AccountKey,
        data: &[Node<'_>],
        len: usize,
    ) -> Result<()> {
        let source = ConnectionSource::Trade(key.clone());
        let recovery = self
            .trade
            .source(key)?
            .recovery
            .as_ref()
            .expect("调用方已确认");
        if recovery.abandoned {
            return Err(Error::ResourceExhausted("恢复候选已作废".into()));
        }
        if recovery.bytes + len > self.options.max_recovery_bytes {
            return Err(self.abandon_trade_recovery(key));
        }
        let empty = Tables::default();
        let (mut txn, _) = self.interpret(&source, data, &recovery.layer, &empty, None)?;
        self.count(&txn);
        let mut notified = Layer::default();
        std::mem::swap(&mut notified.notifies, &mut txn.notifies);
        self.apply_notifies(&mut notified);
        if !notified.notify_out.is_empty() {
            self.candidate.notify_out.append(&mut notified.notify_out);
            self.staged_envelopes += 1;
        }
        let history = std::mem::take(&mut txn.history);
        self.apply_history(history);
        let previews = std::mem::take(&mut txn.previews);
        self.apply_previews(previews);
        let recovery = self
            .trade
            .source_mut(key)
            .recovery
            .as_mut()
            .expect("调用方已确认");
        let complete = txn.more_data.get(key) == Some(&false);
        recovery.layer.merge(txn);
        recovery
            .packets
            .push(data.iter().map(crate::query::owned).collect());
        recovery.bytes += len;
        if recovery.objects() > self.options.max_recovery_objects {
            return Err(self.abandon_trade_recovery(key));
        }
        if complete {
            self.install_trade_baseline(key);
            self.staged_envelopes += 1;
        }
        Ok(())
    }

    fn abandon_trade_recovery(&mut self, key: &AccountKey) -> Error {
        let recovery = self
            .trade
            .source_mut(key)
            .recovery
            .as_mut()
            .expect("调用方已确认");
        *recovery = crate::trade::TradeRecovery::new(0);
        recovery.abandoned = true;
        self.diagnostics.recovery_failures += 1;
        Error::ResourceExhausted("交易恢复候选超过预算".into())
    }

    fn install_trade_baseline(&mut self, key: &AccountKey) {
        let s = self.trade.source_mut(key);
        let recovery = s.recovery.take().expect("调用方已确认有候选");
        s.ready_pending = true;
        let source = ConnectionSource::Trade(key.clone());
        for data in &recovery.packets {
            match self.interpret(&source, data, &self.candidate, &self.tables, None) {
                Ok((mut txn, _)) => {
                    txn.notifies.clear();
                    txn.history = Default::default();
                    txn.previews.clear();
                    self.candidate.merge(txn);
                }
                Err(_) => self.diagnostics.packets_rejected += 1,
            }
        }
        let fresh = &recovery.layer.positions.entries;
        let gone: Vec<PositionKeyOf> = self
            .tables
            .positions
            .entries
            .keys()
            .chain(self.candidate.positions.entries.keys())
            .filter(|k| k.0 == *key && !fresh.get(*k).is_some_and(|s| s.present))
            .cloned()
            .collect();
        let empty = Overlay::default();
        for k in gone {
            let staged = self
                .candidate
                .positions
                .touch(&k, &empty, &self.tables.positions, || {
                    unreachable!("键来自已有对象")
                });
            if staged.present {
                staged.remove();
            }
        }
    }

    fn interpret(
        &self,
        source: &ConnectionSource,
        data: &[Node<'_>],
        base: &Layer,
        tables: &Tables,
        mut sims: Option<&mut SimRun<'_>>,
    ) -> Result<(Layer, bool)> {
        let mut txn = Layer {
            next_seq: base.next_seq,
            fresh: base.fresh,
            ..Layer::default()
        };
        let mut arena = Vec::new();
        let (infos, clear_only) = match source {
            ConnectionSource::Market => self.market.prepare_infos(&mut txn, data, &mut arena)?,
            _ => (Vec::new(), false),
        };
        for element in data {
            self.admit_element(&mut txn, base, tables, source, element)?;
            if let Some(run) = sims.as_deref_mut() {
                if let Some(Node::Int(now)) = element
                    .get("_tqsdk_backtest")
                    .and_then(|b| b.get("current_dt"))
                {
                    for driver in run.sims.values_mut() {
                        driver.set_current(*now);
                    }
                }
                let quotes = element_quotes(element);
                let mdhis_done = element.get("mdhis_more_data") == Some(&Node::Bool(false));
                self.sim_step(&mut txn, base, tables, &quotes, mdhis_done, run)?;
            }
        }
        let wall = self.now_ns();
        let day_start = self.backtest.as_ref().map(|d| d.trading_day_start());
        self.market
            .write_infos(&mut txn, base, tables, infos, wall, day_start)?;
        if let Some(run) = sims {
            self.sim_ready_entries(&mut txn, base, tables, run)?;
            if self.backtest_report {
                self.sim_report(&mut txn, base, tables, run)?;
            }
        }
        Ok((txn, clear_only))
    }

    fn count(&mut self, txn: &Layer) {
        let counters = txn.counters;
        self.diagnostics.unknown_fields_skipped += counters.unknown_fields;
        self.diagnostics.unimplemented_subtrees_skipped += counters.unimplemented_subtrees;
        self.diagnostics.series_rows_outside_retention += counters.rows_outside_retention;
        self.diagnostics.trade_conflicts += counters.trade_conflicts;
        self.diagnostics.order_request_mismatches += counters.order_request_mismatches;
        self.diagnostics.notify_identity_mismatches += counters.notify_identity_mismatches;
        self.diagnostics.status_keys_unrequested += counters.unrequested_status_keys;
    }

    fn admit_recovery(&mut self, data: &[Node<'_>], len: usize) -> Result<()> {
        let recovery = self.recovery.as_mut().expect("调用方已确认");
        if recovery.abandoned {
            return Err(Error::ResourceExhausted("恢复候选已作废".into()));
        }
        if recovery.bytes + len > self.options.max_recovery_bytes {
            recovery.abandoned = true;
            self.diagnostics.recoveries_abandoned += 1;
            self.diagnostics.recovery_bytes = 0;
            return Err(Error::ResourceExhausted(format!(
                "恢复候选已有 {} 字节，超过预算",
                recovery.bytes
            )));
        }
        let empty = Tables::default();
        let base = &self.recovery.as_ref().expect("调用方已确认").layer;
        let (mut txn, _) = self.interpret(&ConnectionSource::Market, data, base, &empty, None)?;
        self.count(&txn);
        let mut notified = Layer::default();
        std::mem::swap(&mut notified.notifies, &mut txn.notifies);
        self.apply_notifies(&mut notified);
        if !notified.notify_out.is_empty() {
            self.candidate.notify_out.append(&mut notified.notify_out);
            self.staged_envelopes += 1;
        }
        let mut meta = std::mem::take(&mut txn.meta);
        let edits = std::mem::take(&mut meta.query_edits);
        let history = std::mem::take(&mut txn.history);
        let recovery = self.recovery.as_mut().expect("调用方已确认");
        recovery.layer.merge(txn);
        recovery
            .packets
            .extend(data.iter().map(crate::query::owned));
        recovery.bytes += len;
        self.diagnostics.recovery_bytes = recovery.bytes;
        self.market.apply_meta(meta);
        self.requests.apply_replies(edits, &self.options);
        self.apply_history(history);
        let recovery = self.recovery.as_ref().expect("调用方已确认");
        if self.market.barrier_met(&recovery.layer) {
            let recovery = self.recovery.take().expect("调用方已确认");
            self.replay_market(&recovery.packets);
            self.recovered = true;
            self.staged_envelopes += 1;
            self.diagnostics.recovery_bytes = 0;
        }
        Ok(())
    }

    fn replay_market(&mut self, data: &[Node<'static>]) {
        let mut sims = std::mem::take(&mut self.sims);
        let simulated = !sims.is_empty();
        let (result, outcome) = {
            let mut run = simulated.then(|| SimRun::start(&mut sims, self.sim_clock()));
            let result = self.interpret(
                &ConnectionSource::Market,
                data,
                &self.candidate,
                &self.tables,
                run.as_mut(),
            );
            (result, run.map(SimRun::finish))
        };
        self.finish_sims(sims, outcome, result.is_ok());
        match result {
            Ok((mut txn, _)) => {
                txn.notifies.clear();
                txn.history = Default::default();
                txn.meta = Default::default();
                self.candidate.merge(txn);
            }
            Err(_) => self.diagnostics.packets_rejected += 1,
        }
    }

    fn apply_history(&mut self, history: crate::history::HistoryTxn) {
        if !history.is_empty() {
            self.requests
                .apply_history(history, &self.market, &self.candidate, &self.options);
        }
    }

    fn drop_recovery(&mut self) {
        if let Some(recovery) = self.recovery.take()
            && !recovery.abandoned
        {
            self.diagnostics.recoveries_abandoned += 1;
        }
        self.diagnostics.recovery_bytes = 0;
    }

    fn admit_element(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        source: &ConnectionSource,
        element: &Node<'_>,
    ) -> Result<()> {
        if *source == ConnectionSource::TradingStatus {
            for (key, value) in element.as_obj().unwrap_or_default() {
                match key.as_ref() {
                    "trading_status" => self.admit_trading_status(txn, base, tables, value)?,
                    _ => txn.counters.unimplemented_subtrees += 1,
                }
            }
            return Ok(());
        }
        let mut scope = ElementScope::default();
        for (key, value) in element.as_obj().unwrap_or_default() {
            match key.as_ref() {
                "quotes" => self
                    .market
                    .admit_quotes(txn, base, tables, value, &mut scope)?,
                "klines" => self
                    .market
                    .admit_klines(txn, base, value, &self.requests.mirror)?,
                "ticks" => self
                    .market
                    .admit_ticks(txn, base, value, &self.requests.mirror)?,
                "charts" => self.market.admit_charts(txn, base, value)?,
                "trade" => match source {
                    ConnectionSource::Trade(account) => self
                        .trade
                        .admit(txn, base, tables, account, value, &mut scope)?,
                    _ => return protocol("行情来源的消息不能含 trade 子树"),
                },
                "mdhis_more_data" => match value {
                    Node::Bool(more) => txn.mdhis_done |= !more,
                    Node::Null => {}
                    _ => return protocol("mdhis_more_data 应为布尔值"),
                },
                "ins_list" if *source == ConnectionSource::Market => match value {
                    Node::Str(list) => txn.meta.ins_list = Some(list.to_string()),
                    Node::Null => {}
                    _ => return protocol("ins_list 应为字符串"),
                },
                "symbols" if *source == ConnectionSource::Market => {}
                "_tqsdk_backtest" if self.backtest.is_some() => {}
                "notify" => {
                    let identity = self.trade.notify_identity(source);
                    let identity = identity.as_ref().map(|(u, b)| (u.as_str(), b.as_str()));
                    self.notify.admit(txn, source, value, identity)?
                }
                _ => txn.counters.unimplemented_subtrees += 1,
            }
        }
        let wall = self.now_ns();
        self.market.finish_element(txn, base, tables, &scope, wall);
        self.trade.finish_element(txn, base, tables, &scope);
        Ok(())
    }

    pub fn connection_input(
        &mut self,
        source: &ConnectionSource,
        input: ConnectionInput,
    ) -> Result<()> {
        self.ensure_open()?;
        self.check_link_source(source)?;
        let login = match (source, &input) {
            (ConnectionSource::Trade(key), ConnectionInput::Opened { .. }) => {
                Some(self.trade.login_packets(key)?)
            }
            _ => None,
        };
        self.connecting = true;
        let link = self.links.entry(source.clone()).or_default();
        if link.state == ConnectionState::Closed {
            return invalid(format!("{source:?} 已终止"));
        }
        let mut events = Vec::new();
        match input {
            ConnectionInput::Connecting { .. } => {
                link.state = ConnectionState::Connecting;
                events.push(ConnectionEvent::Connecting);
            }
            ConnectionInput::Authenticating { .. } => {
                link.state = ConnectionState::Authenticating;
                events.push(ConnectionEvent::Authenticating);
            }
            ConnectionInput::Opened { generation } => {
                if link.opened.is_some_and(|g| generation <= g) {
                    return invalid(format!("{source:?} 的代次 {generation:?} 没有递增"));
                }
                let reconnect = link.opened.is_some();
                link.opened = Some(generation);
                link.open = Some(generation);
                link.state = ConnectionState::Synchronizing;
                link.retry_at_monotonic_ns = None;
                if reconnect {
                    events.push(ConnectionEvent::Reconnected);
                }
                if *source == ConnectionSource::TradingStatus {
                    self.status.requeue();
                    link.state = ConnectionState::Ready;
                    link.last_failure = None;
                    link.ever_ready = true;
                    link.attempt = 0;
                    events.push(ConnectionEvent::Ready);
                }
                if let (ConnectionSource::Trade(key), Some(login)) = (source, login) {
                    self.trade_opened(key, login);
                }
                if *source == ConnectionSource::Market
                    && let Some(driver) = &mut self.backtest
                {
                    driver.connection_opened();
                } else if *source == ConnectionSource::Market {
                    self.market.requeue();
                    self.requests.market_opened(&self.options.session_nonce);
                    if reconnect {
                        self.recovery = Some(Recovery {
                            layer: Layer {
                                fresh: true,
                                next_seq: self.candidate.next_seq,
                                ..Layer::default()
                            },
                            packets: Vec::new(),
                            bytes: 0,
                            abandoned: false,
                        });
                    }
                }
            }
            ConnectionInput::OpenFailed {
                reason, retrying, ..
            } => {
                link.lost(reason);
                events.push(ConnectionEvent::Disconnected { retrying });
                if let ConnectionSource::Trade(key) = source {
                    self.trade_closed(key, None);
                }
            }
            ConnectionInput::Closed {
                generation,
                reason,
                retrying,
            } => {
                if link.open != Some(generation) {
                    return Ok(());
                }
                link.open = None;
                link.lost(reason);
                events.push(ConnectionEvent::Disconnected { retrying });
                if *source == ConnectionSource::TradingStatus {
                    self.status.drop_outbound();
                }
                if *source == ConnectionSource::Market
                    && let Some(driver) = &mut self.backtest
                {
                    driver.connection_closed();
                } else if *source == ConnectionSource::Market {
                    self.market.drop_outbound();
                    self.requests.market_closed();
                    self.drop_recovery();
                }
                if let ConnectionSource::Trade(key) = source {
                    self.trade_closed(key, Some(generation));
                }
            }
            ConnectionInput::BackingOff {
                attempt,
                retry_at_monotonic_ns,
            } => {
                link.state = ConnectionState::BackingOff;
                link.attempt = attempt;
                link.retry_at_monotonic_ns = Some(retry_at_monotonic_ns);
                events.push(ConnectionEvent::BackingOff { attempt });
            }
            ConnectionInput::Terminated => {
                link.state = ConnectionState::Closed;
                link.open = None;
                link.retry_at_monotonic_ns = None;
                events.push(ConnectionEvent::Closed);
                if *source == ConnectionSource::Market {
                    self.drop_recovery();
                }
                if let ConnectionSource::Trade(key) = source {
                    self.trade_closed(key, None);
                }
            }
        }
        for event in events {
            self.push_event(source.clone(), event);
        }
        Ok(())
    }

    fn check_link_source(&self, source: &ConnectionSource) -> Result<()> {
        if let ConnectionSource::Trade(key) = source {
            self.trade.check_remote(key)?;
        }
        Ok(())
    }

    pub(crate) fn push_event(&mut self, source: ConnectionSource, event: ConnectionEvent) {
        let sequence = self.flow.next();
        self.flow.observe(|| FlowEvent::Connection {
            sequence,
            source: source.clone(),
            event: event.clone(),
        });
        self.connection_events_total += 1;
        if self.connection_events.len() >= self.options.max_connection_events {
            self.connection_events.pop_front();
            self.diagnostics.connection_events_dropped += 1;
        }
        self.connection_events.push_back((source, event));
    }

    fn market_synchronized(&mut self, recovered: bool) {
        let Some(link) = self.links.get_mut(&ConnectionSource::Market) else {
            return;
        };
        if link.state == ConnectionState::Synchronizing && (recovered || !link.ever_ready) {
            link.state = ConnectionState::Ready;
            link.last_failure = None;
            link.ever_ready = true;
            link.attempt = 0;
            self.push_event(ConnectionSource::Market, ConnectionEvent::Ready);
        }
    }

    pub fn connection_status(&self, source: &ConnectionSource) -> Result<ConnectionStatus> {
        self.check_link_source(source)?;
        let link = self.links.get(source);
        let default = Link::default();
        let link = link.unwrap_or(&default);
        Ok(ConnectionStatus {
            state: link.state,
            generation: link.opened,
            attempt: link.attempt,
            last_failure: link.last_failure.clone(),
            retry_at_monotonic_ns: link.retry_at_monotonic_ns,
        })
    }

    pub fn take_connection_events(&mut self) -> Vec<(ConnectionSource, ConnectionEvent)> {
        self.connection_events.drain(..).collect()
    }

    pub fn take_outbound(&mut self) -> Result<Vec<Outbound>> {
        self.ensure_open()?;
        let open = |links: &HashMap<ConnectionSource, Link>, source| match links.get(source) {
            None => Some(ConnectionGeneration::INITIAL),
            Some(link) => link.open,
        };
        let mut out = Vec::new();
        self.settle_status();
        if let Some(generation) = open(&self.links, &ConnectionSource::TradingStatus)
            && let Some(packet) = self.status.take_packet()
        {
            out.push(Outbound {
                source: ConnectionSource::TradingStatus,
                generation,
                packet,
            });
        }
        let Some(generation) = open(&self.links, &ConnectionSource::Market) else {
            return Ok(out);
        };
        let (mut packets, peek) = self.market.take_packets_and_peek();
        packets.extend(self.requests.take_packets());
        if let Some(driver) = &mut self.backtest {
            for packet in packets {
                let value: serde_json::Value =
                    serde_json::from_slice(packet.as_bytes()).expect("核心的出站消息是 JSON");
                driver.on_api_packet(value);
            }
            if peek {
                driver.on_peek();
            }
            packets = driver
                .take_md_packets()
                .iter()
                .map(crate::protocol::json_packet)
                .collect();
        } else if peek {
            packets.push(protocol::peek_packet());
        }
        out.extend(packets.into_iter().map(|packet| Outbound {
            source: ConnectionSource::Market,
            generation,
            packet: crate::combination::outbound(packet),
        }));
        Ok(out)
    }

    pub fn next_effect(&mut self, source: &ConnectionSource) -> Result<Option<EffectLease>> {
        self.ensure_open()?;
        let ConnectionSource::Trade(key) = source else {
            return Ok(None);
        };
        self.trade.check_remote(key)?;
        let generation = match self.links.get(source) {
            None => ConnectionGeneration::INITIAL,
            Some(Link { open: Some(g), .. }) => *g,
            Some(_) => return Ok(None),
        };
        self.pump_previews();
        let s = self.trade.source(key)?;
        let ready = !s.gated || s.ready;
        let lease = self.outbox.next(source, generation, ready);
        if s.account.is_read_only()
            && let Some(ref entry) = lease
        {
            let allowed = match entry.kind {
                EffectKind::Login => "req_login",
                EffectKind::Peek => "peek_message",
                _ => return invalid("只读账户禁止发送交易请求"),
            };
            let packet: serde_json::Value = serde_json::from_slice(entry.packet.as_bytes())
                .map_err(|_| Error::Protocol("只读请求无法验证".into()))?;
            if packet["aid"] != allowed {
                return invalid("只读账户只允许登录和拉取更新");
            }
        }
        Ok(lease)
    }

    pub fn release_effect(&mut self, lease: EffectLease) {
        drop(lease);
    }

    pub fn effect_submitted(&mut self, lease: EffectLease) -> EffectId {
        self.outbox.submitted(lease)
    }

    pub fn effect_finished(&mut self, id: EffectId, result: WriteResult) -> Result<()> {
        self.outbox.finished(
            id,
            &result,
            &self.options,
            &mut self.diagnostics,
            &mut self.flow,
        );
        Ok(())
    }

    pub fn take_outbound_notices(&mut self) -> Vec<OutboundNotice> {
        self.outbox.take_notices()
    }

    pub fn command_stage(&self, command: CommandId) -> Option<OutboundStage> {
        self.outbox.stage(command)
    }

    pub fn order_command(
        &self,
        account: &AccountKey,
        order_id: &OrderId,
    ) -> Option<(CommandId, OutboundStage)> {
        self.outbox.order_command(account, order_id)
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn alloc_effect_id(&mut self) -> EffectId {
        self.outbox.alloc_effect()
    }

    pub fn take_symbol_errors(&mut self) -> Vec<String> {
        std::mem::take(&mut self.symbol_errors)
    }
    pub fn staged_envelopes(&self) -> usize {
        self.staged_envelopes
    }

    pub fn finish_update(&mut self, state: WaitState) -> DataPulse {
        if self.closed {
            return self.empty_pulse(state);
        }
        if self.exports.pending() {
            self.diagnostics.publishes_blocked += 1;
            return self.empty_pulse(state);
        }
        let update = UpdateId(self.last_update.0 + 1);
        let recovered = self.recovered;
        let ticks = match state {
            WaitState::Updated => std::mem::take(&mut self.candidate.ticks),
            WaitState::TimedOut => TickLog::default(),
        };
        let sequence = self.flow.next();
        self.flow.hold();
        let mut changes = Vec::new();
        let mut written = Vec::new();
        if state == WaitState::Updated {
            tracing::debug!(
                envelopes = self.staged_envelopes,
                bytes = self.staged_bytes,
                "安装候选"
            );
            let moves = self.sets.before_install(&self.candidate, &self.tables);
            let candidate = &mut self.candidate;
            let tables = &mut self.tables;
            candidate.quotes.install(
                &mut tables.quotes,
                update,
                |value, fields| DataChange::Quote { value, fields },
                &mut changes,
                &mut written,
            );
            let series = std::mem::take(&mut candidate.series);
            let charts = std::mem::take(&mut candidate.charts);
            let touched = self.market.install(update, series, charts, &mut changes);
            self.market.settle_readiness(&tables.quotes);
            candidate.accounts.install(
                &mut tables.accounts,
                update,
                |value, fields| DataChange::Account { value, fields },
                &mut changes,
                &mut written,
            );
            candidate.positions.install(
                &mut tables.positions,
                update,
                |value, fields| DataChange::Position { value, fields },
                &mut changes,
                &mut written,
            );
            for (key, staged) in &candidate.orders.entries {
                tables.index_order(key, staged);
            }
            candidate.orders.install(
                &mut tables.orders,
                update,
                |value, fields| DataChange::Order { value, fields },
                &mut changes,
                &mut written,
            );
            for (key, staged) in &candidate.trades.entries {
                tables.index_trade(key, staged);
            }
            candidate.fill_index = FillIndex::default();
            candidate.trades.install(
                &mut tables.trades,
                update,
                |value, fields| DataChange::Trade { value, fields },
                &mut changes,
                &mut written,
            );
            candidate.exchange_risks.install(
                &mut tables.exchange_risks,
                update,
                |value, fields| DataChange::ExchangeRisk { value, fields },
                &mut changes,
                &mut written,
            );
            candidate.symbol_risks.install(
                &mut tables.symbol_risks,
                update,
                |value, fields| DataChange::SymbolRisk { value, fields },
                &mut changes,
                &mut written,
            );
            candidate.trading_statuses.install(
                &mut tables.trading_statuses,
                update,
                |value, fields| DataChange::TradingStatus { value, fields },
                &mut changes,
                &mut written,
            );
            for (source, value) in std::mem::take(&mut candidate.notify_out) {
                let published = crate::trade::published(update, source.clone(), value.clone());
                self.diagnostics.notifies_evicted += self.notify.remember(
                    published,
                    self.options.max_recent_notifies,
                    self.options.max_recent_notify_bytes,
                );
                changes.push(DataChange::Notify { source, value });
            }
            self.trade.install_round(
                std::mem::take(&mut candidate.users),
                std::mem::take(&mut candidate.days),
            );
            candidate.more_data.clear();
            self.exports.after_publish(&touched);
            if std::mem::take(&mut candidate.mdhis_done) {
                self.market_synchronized(false);
            }
            if std::mem::take(&mut self.recovered) {
                self.diagnostics.recoveries_completed += 1;
                self.market_synchronized(true);
            }
            self.staged_envelopes = 0;
            self.staged_bytes = 0;
            self.diagnostics.staged_bytes = 0;
            self.trade_ready_installed();
            self.sets.after_install(moves, &self.tables);
        }
        let clock = self.pulse_clock();
        if state == WaitState::Updated
            && let Some(day) = clock.trading_day
        {
            self.check_guard_day(day);
        }
        self.market.set_update(update);
        self.last_update = update;
        self.publish_ticks(update, ticks, recovered);
        let pulse = DataPulse::new(update, state, clock, changes, written);
        self.flow.release(|| FlowEvent::Published {
            sequence,
            pulse: pulse.clone(),
        });
        self.serve_resyncs();
        tracing::debug!(update = update.0, changes = pulse.changes().len(), "发布");
        pulse
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn connection_events_total(&self) -> u64 {
        self.connection_events_total
    }

    pub(crate) fn empty_pulse(&self, state: WaitState) -> DataPulse {
        DataPulse::new(
            self.last_update,
            state,
            self.pulse_clock(),
            Vec::new(),
            Vec::new(),
        )
    }

    pub(crate) fn driver(&self) -> Result<&crate::backtest::BacktestDriver> {
        self.backtest
            .as_ref()
            .ok_or_else(|| Error::InvalidRequest("会话不处于回测模式".into()))
    }

    pub fn backtest_status(&self) -> Result<crate::backtest::BacktestStatus> {
        Ok(self.driver()?.status())
    }

    pub fn backtest_report(&self, account: &AccountKey) -> Result<Option<crate::sim::SimStat>> {
        self.driver()?;
        let Some(driver) = self.sims.get(account) else {
            return invalid(format!("账户 {account} 不是本地模拟账户"));
        };
        Ok(driver.state.stat.clone())
    }

    pub fn backtest_advance(&mut self) -> Result<crate::backtest::BacktestStep> {
        let prepared = self.prepare_backtest(false)?;
        self.admit_backtest(prepared)
    }

    pub(crate) fn prepare_backtest(&mut self, prefetch: bool) -> Result<crate::backtest::Prepared> {
        use crate::backtest::{BacktestPhase, Prepared};
        self.ensure_open()?;
        match self.driver()?.phase {
            BacktestPhase::Finished => return Ok(Prepared::Finished),
            BacktestPhase::Failed => return invalid("回测已经失败"),
            BacktestPhase::Finalizing => {
                self.backtest.as_mut().expect("上面已确认").phase = BacktestPhase::Finished;
                return Ok(Prepared::Finished);
            }
            BacktestPhase::Preparing | BacktestPhase::Running => {}
        }
        if !self.backtest_tables_ready()? {
            return Ok(Prepared::NeedData);
        }
        self.backtest_dividends()?;
        let host_pending = self.staged_envelopes > 0;
        let driver = self.backtest.as_mut().expect("上面已确认");
        driver
            .prepare(host_pending, prefetch)
            .map_err(|e| self.backtest_failed(e))
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn take_history_prefetch(&mut self) -> Vec<Outbound> {
        let Some(driver) = self.backtest.as_mut().filter(|d| d.can_prefetch()) else {
            return Vec::new();
        };
        let Some(generation) = self
            .links
            .get(&ConnectionSource::Market)
            .and_then(|l| l.open)
        else {
            return Vec::new();
        };
        driver
            .take_md_packets()
            .iter()
            .map(|p| Outbound {
                source: ConnectionSource::Market,
                generation,
                packet: crate::combination::outbound(crate::protocol::json_packet(p)),
            })
            .collect()
    }

    pub(crate) fn admit_backtest(
        &mut self,
        prepared: crate::backtest::Prepared,
    ) -> Result<crate::backtest::BacktestStep> {
        use crate::backtest::{BacktestPhase, BacktestStep, Prepared};
        let (result, finishing) = match prepared {
            Prepared::Finished => return Ok(BacktestStep::Finished),
            Prepared::Prefetch => unreachable!("预取后须继续准备同一批"),
            Prepared::NeedData => return Ok(BacktestStep::NeedData),
            Prepared::Idle => return Ok(BacktestStep::Idle),
            Prepared::Minute(m) => (self.admit_minute(&m), false),
            Prepared::Batch {
                packet,
                report,
                finishing,
            } => {
                self.backtest_report = report;
                let bytes = serde_json::to_vec(&packet).expect("驱动合成的报文是 JSON");
                let result = self.admit(&ConnectionSource::Market, &bytes);
                self.backtest_report = false;
                (result, finishing)
            }
        };
        if let Err(e) = result {
            return Err(self.backtest_failed(e));
        }
        let driver = self.backtest.as_mut().expect("上面已确认");
        driver.committed();
        if finishing {
            driver.phase = BacktestPhase::Finalizing;
        }
        Ok(BacktestStep::Admitted)
    }

    fn backtest_dividends(&mut self) -> Result<()> {
        let driver = self.backtest.as_mut().expect("调用方已确认");
        let requests = driver.take_dividend_requests();
        let spec = driver.spec();
        let (start, end) = (trading_day(spec.start_ns), trading_day(spec.end_ns));
        for list in requests {
            let symbols = list.iter().map(Symbol::new).collect::<Result<Vec<_>>>()?;
            let id = self.begin_http(crate::query::HttpQuery::StockDividend {
                symbols,
                start,
                end,
            })?;
            self.backtest_dividends.push((id, list));
        }
        let pending = std::mem::take(&mut self.backtest_dividends);
        for (id, list) in pending {
            let done = self
                .request_status(id)
                .is_some_and(|s| s.state != crate::query::RequestState::Pending);
            if !done {
                self.backtest_dividends.push((id, list));
                continue;
            }
            let records = match self.take_stock_dividend(id) {
                Ok(records) => Some(records),
                Err(Error::Rejected(_)) => None,
                Err(e) => return Err(self.backtest_failed(e)),
            };
            self.backtest
                .as_mut()
                .expect("调用方已确认")
                .dividends_ready(&list, records);
        }
        Ok(())
    }

    fn backtest_failed(&mut self, error: Error) -> Error {
        let driver = self.backtest.as_mut().expect("调用方已确认");
        driver.rollback();
        driver.phase = crate::backtest::BacktestPhase::Failed;
        self.diagnostics.backtest_batches_rejected += 1;
        error
    }

    fn backtest_tables_ready(&mut self) -> Result<bool> {
        let Some((holidays, cont)) = self.backtest_tables else {
            return Ok(true);
        };
        let done = |id| {
            self.request_status(id)
                .is_some_and(|s| s.state != crate::query::RequestState::Pending)
        };
        if !(done(holidays) && done(cont)) {
            return Ok(false);
        }
        self.backtest_tables = None;
        let tables = self
            .take_holidays(holidays)
            .and_then(|h| Ok((h, self.take_continuous_table(cont)?)));
        let (holidays, table) = match tables {
            Ok(t) => t,
            Err(e) => {
                self.backtest.as_mut().expect("回测模式").phase =
                    crate::backtest::BacktestPhase::Failed;
                return Err(e);
            }
        };
        let spec = self.driver()?.spec();
        let days = match crate::backtest::calendar_days(&holidays, spec) {
            Ok(d) => d,
            Err(e) => {
                self.backtest.as_mut().expect("回测模式").phase =
                    crate::backtest::BacktestPhase::Failed;
                return Err(e);
            }
        };
        self.backtest
            .as_mut()
            .expect("回测模式")
            .set_continuous(days, table);
        Ok(true)
    }

    pub(crate) fn backtest_now(&self) -> Option<i64> {
        self.backtest.as_ref().map(|d| d.current_ns())
    }

    pub(crate) fn now_ns(&self) -> Option<i64> {
        match &self.backtest {
            Some(driver) => Some(driver.current_ns()),
            None => self.clock.map(|c| c.wall_ns),
        }
    }

    pub(crate) fn pulse_clock(&self) -> PulseClock {
        let wall = self.now_ns();
        PulseClock {
            exchange_time_ns: wall,
            trading_day: wall.map(trading_day),
        }
    }

    pub fn last_update(&self) -> UpdateId {
        self.last_update
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn requests_finished(&self) -> u64 {
        let r = &self.requests.diagnostics;
        r.completed + r.failed + r.cancelled
    }

    pub fn diagnostics(&self) -> CoreDiagnostics {
        let mut d = self.diagnostics.clone();
        let (allocated, retired) = self.market.allocated_bytes();
        d.series_allocated_bytes = allocated;
        d.retired_bytes = retired;
        d.export_windows = self.exports.window_count();
        d.export_pending = self.exports.pending();
        d.metadata_queries_sent = self.market.queries_sent();
        d.sim_commands_parked = self.sims.values().map(SimDriver::parked).sum();
        let r = &self.requests.diagnostics;
        d.requests_pending = self.requests.pending();
        (
            d.requests_completed,
            d.requests_failed,
            d.requests_cancelled,
        ) = (r.completed, r.failed, r.cancelled);
        (d.requests_resent, d.query_slots_evicted, d.query_cache_hits) =
            (r.resent, r.slots_evicted, r.cache_hits);
        d.unmatched_query_nodes = r.unmatched_query_nodes;
        (d.query_slots, d.query_slot_bytes) = self.requests.slots();
        (
            d.history_rows_buffered,
            d.history_charts_open,
            d.history_mirror_rows,
        ) = self.requests.history_diagnostics();
        if let Some(b) = &self.backtest {
            (
                d.backtest_pages_received,
                d.backtest_events_generated,
                d.backtest_stale_pages,
            ) = (b.pages_received, b.events_generated, b.stale_pages);
        }
        d.receivers = self.receivers.count();
        d.receivers_lagged = self.receivers.lagged.load(Ordering::Relaxed);
        d.flow_sequence = self.flow.seq.0;
        d.snapshot_bytes_peak = self.snapshot_bytes_peak.get();
        d
    }

    pub(crate) fn flow_sequence(&self) -> FlowSeq {
        self.flow.seq
    }

    pub fn open_observation(&mut self, spec: ObservationSpec) -> Result<ObservationWindow> {
        let snapshot = self.session_snapshot(spec.max_snapshot_bytes)?;
        let (sender, inner) = self.open_feed(
            spec.max_events,
            spec.max_bytes,
            snapshot.sequence(),
            Some(|latest| FlowEvent::Lagged { latest }),
        )?;
        let resync = Arc::new(Mutex::new(Resync::default()));
        self.flow.observers.push(Observer {
            sender,
            spec,
            resync: resync.clone(),
        });
        Ok(ObservationWindow {
            snapshot,
            inner,
            resync,
        })
    }

    pub(crate) fn serve_resyncs(&mut self) {
        for i in 0..self.flow.observers.len() {
            let observer = &self.flow.observers[i];
            let slot = observer.resync.clone();
            let mut r = slot.lock().expect("锁未被毒化");
            if !r.requested {
                continue;
            }
            r.requested = false;
            let result = self.session_snapshot(observer.spec.max_snapshot_bytes);
            if let Ok(snapshot) = &result {
                observer.sender.reset(snapshot.sequence());
            }
            r.done = Some(result);
            if let Some(w) = r.waker.take() {
                w.wake();
            }
        }
    }

    pub fn session_snapshot(&self, max_bytes: usize) -> Result<SessionSnapshot> {
        self.snapshot_with(max_bytes, &[])
    }

    pub(crate) fn snapshot_with(
        &self,
        max_bytes: usize,
        baselines: &[BaselineSpec],
    ) -> Result<SessionSnapshot> {
        self.ensure_open()?;
        let mut fixed = Vec::with_capacity(baselines.len());
        for spec in baselines {
            fixed.push(self.baseline(spec)?);
        }
        let mut items = Vec::new();
        let t = &self.tables;
        published_items(&t.quotes, SnapshotItem::Quote, &mut items);
        published_items(&t.accounts, SnapshotItem::Account, &mut items);
        published_items(&t.positions, SnapshotItem::Position, &mut items);
        published_items(&t.orders, SnapshotItem::Order, &mut items);
        published_items(&t.trades, SnapshotItem::Trade, &mut items);
        published_items(&t.exchange_risks, SnapshotItem::ExchangeRisk, &mut items);
        published_items(&t.symbol_risks, SnapshotItem::SymbolRisk, &mut items);
        published_items(&t.trading_statuses, SnapshotItem::TradingStatus, &mut items);
        let mut baseline_bytes = 0;
        for handle in self.market.single_windows() {
            let at = fixed.iter().position(|(h, _)| Arc::ptr_eq(h, handle));
            let baseline = at.map(|i| &fixed[i].1);
            baseline_bytes += baseline.map_or(0, Fixed::bytes);
            items.push(match handle.key {
                SeriesKey::Kline(_) => {
                    let series = SeriesRef::<Kline>::new(handle.clone());
                    let last_id = series.with_columns(|r| r.last_id())?;
                    let baseline = baseline.map(|f| match f {
                        Fixed::Klines(s) => s.clone(),
                        Fixed::Ticks(_) => unreachable!("K 线窗口的基线"),
                    });
                    SnapshotItem::Klines {
                        series,
                        last_id,
                        baseline,
                    }
                }
                SeriesKey::Tick(_) => {
                    let series = SeriesRef::<Tick>::new(handle.clone());
                    let last_id = series.with_columns(|r| r.last_id())?;
                    let baseline = baseline.map(|f| match f {
                        Fixed::Ticks(s) => s.clone(),
                        Fixed::Klines(_) => unreachable!("Tick 窗口的基线"),
                    });
                    SnapshotItem::Ticks {
                        series,
                        last_id,
                        baseline,
                    }
                }
            });
        }
        let mut subscriptions = Vec::new();
        self.market.subscriptions(&mut subscriptions);
        subscriptions.extend(self.status.requested().iter().map(|symbol| {
            SubscriptionSpec::TradingStatus {
                symbol: symbol.clone(),
            }
        }));
        let mut connections: Vec<_> = self
            .links
            .iter()
            .map(|(source, link)| (source.clone(), link.state))
            .collect();
        connections.sort_by(|a, b| source_order(&a.0).cmp(&source_order(&b.0)));
        let recent = self.recent_notifications();
        let notify_bytes: usize = recent
            .items
            .iter()
            .map(|n| size_of::<PublishedNotify>() + n.value.bytes())
            .sum();
        let bytes = size_of::<SnapshotBody>()
            + items.len() * size_of::<SnapshotItem>()
            + subscriptions.len() * size_of::<SubscriptionSpec>()
            + connections.len() * size_of::<(ConnectionSource, ConnectionState)>()
            + notify_bytes
            + baseline_bytes;
        if bytes > max_bytes {
            return Err(Error::ResourceExhausted(format!(
                "会话截面 {bytes} 字节，超过上限 {max_bytes}"
            )));
        }
        self.snapshot_bytes_peak
            .set(self.snapshot_bytes_peak.get().max(bytes));
        Ok(SessionSnapshot(Arc::new(SnapshotBody {
            sequence: self.flow.seq,
            update: (self.last_update.0 > 0).then_some(self.last_update),
            connections,
            subscriptions,
            items,
            notifications: recent.items,
            notifications_truncated: recent.truncated,
        })))
    }

    fn baseline(&self, spec: &BaselineSpec) -> Result<(Arc<WindowHandle>, Fixed)> {
        let missing = |what: String| Error::InvalidRequest(format!("没有要固定基线的序列：{what}"));
        match spec {
            BaselineSpec::Klines {
                key,
                width,
                rows,
                fields,
            } => {
                let handle = self
                    .market
                    .window_of(&SeriesKey::Kline(key.clone()), *width)
                    .ok_or_else(|| missing(format!("{key:?} 宽度 {width}")))?;
                let snapshot =
                    SeriesRef::<Kline>::new(handle.clone()).snapshot(rows.clone(), fields)?;
                Ok((handle.clone(), Fixed::Klines(snapshot)))
            }
            BaselineSpec::Ticks {
                key,
                width,
                rows,
                fields,
            } => {
                let handle = self
                    .market
                    .window_of(&SeriesKey::Tick(key.clone()), *width)
                    .ok_or_else(|| missing(format!("{key:?} 宽度 {width}")))?;
                let snapshot =
                    SeriesRef::<Tick>::new(handle.clone()).snapshot(rows.clone(), fields)?;
                Ok((handle.clone(), Fixed::Ticks(snapshot)))
            }
        }
    }

    pub fn open_tick_stream(&mut self, key: &TickKey, spec: TickStreamSpec) -> Result<TickStream> {
        self.ensure_open()?;
        if self.backtest.is_some() {
            return invalid("回测不支持逐 Tick 流");
        }
        let series_key = SeriesKey::Tick(key.clone());
        let rows = match (spec.baseline_rows, self.market.partition_of(&series_key)) {
            (Some(rows), _) => rows,
            (None, Some(p)) if self.market.widest(p) > 0 => self.market.widest(p),
            (None, _) => return invalid(format!("{key:?} 没有窗口，需要给出 baseline_rows")),
        };
        self.check_width(rows)?;
        let partition = match self.market.partition_of(&series_key) {
            Some(p) => p,
            None => {
                self.ticks(key, rows)?;
                self.market.partition_of(&series_key).expect("刚建立")
            }
        };
        let limit = self.options.max_tick_streams_per_key;
        let same_key = self
            .tick_streams
            .iter()
            .filter(|s| s.partition == partition && s.sender.is_alive())
            .count();
        if same_key >= limit {
            return Err(Error::ResourceExhausted(format!(
                "{key:?} 的 TickStream 已达上限 {limit} 个"
            )));
        }
        let (sender, inner) =
            self.open_feed(spec.max_batches, spec.max_bytes, self.flow.seq, None)?;
        let baseline = Arc::new(OnceLock::new());
        let mut sink = TickSink {
            partition,
            sender,
            max_batch_changes: spec.max_batch_changes.max(1),
            pending: Some((rows, spec.max_bytes, baseline.clone())),
        };
        if self.staged_envelopes == 0 {
            self.fill_baseline(&mut sink)?;
        }
        self.tick_streams.push(sink);
        self.market.tick_watch.insert(partition);
        Ok(TickStream {
            key: key.clone(),
            baseline,
            inner,
        })
    }

    fn fill_baseline(&mut self, sink: &mut TickSink) -> Result<()> {
        let (rows, max_bytes, cell) = sink.pending.take().expect("等待基线的流");
        let (baseline, _) = self.market.tick_baseline(sink.partition, rows);
        let bytes = baseline.bytes();
        if bytes > max_bytes {
            return Err(Error::ResourceExhausted(format!(
                "逐 Tick 基线 {bytes} 字节，超过上限 {max_bytes}"
            )));
        }
        let sequence = *self.tick_sequences.entry(sink.partition).or_default();
        let _ = cell.set((crate::history::HistorySlice::new(baseline), sequence));
        Ok(())
    }

    fn publish_ticks(&mut self, update: UpdateId, log: TickLog, recovered: bool) {
        use crate::model::SeriesSchema;
        if self.tick_streams.is_empty() {
            return;
        }
        self.tick_streams.retain(|s| s.sender.is_alive());
        let mut changes: BTreeMap<usize, Vec<TickRecordChange>> = BTreeMap::new();
        for (p, id, image) in log.records {
            changes.entry(p).or_default().push(match image {
                Some(row) => TickRecordChange::Upsert {
                    id,
                    value: Tick::build(id, |c| crate::store::scalar(Tick::KINDS[c], row.values[c])),
                },
                None => TickRecordChange::Remove { id },
            });
        }
        let mut built = 0;
        let partitions: BTreeSet<usize> = self.tick_streams.iter().map(|s| s.partition).collect();
        for p in partitions {
            let lost = if recovered {
                Some("行情重连后基线被替换".to_owned())
            } else {
                log.broken.get(&p).cloned()
            };
            if let Some(reason) = lost {
                self.tick_streams.retain(|s| {
                    let keep = s.partition != p || s.pending.is_some();
                    if !keep {
                        s.sender.fail(Error::ContinuityLost(reason.clone()));
                    }
                    keep
                });
                continue;
            }
            let Some(changes) = changes.remove(&p) else {
                continue;
            };
            let active = || {
                self.tick_streams
                    .iter()
                    .filter(|s| s.partition == p && s.pending.is_none())
            };
            let Some(chunk) = active().map(|s| s.max_batch_changes).min() else {
                continue;
            };
            let key = match &self.market.key_of(p) {
                SeriesKey::Tick(k) => k.clone(),
                SeriesKey::Kline(_) => unreachable!("Tick 分区"),
            };
            let next = self.tick_sequences.entry(p).or_default();
            let round: Vec<(TickBatch, usize)> = changes
                .chunks(chunk)
                .map(|part| {
                    *next += 1;
                    let batch = TickBatch {
                        key: key.clone(),
                        update,
                        sequence: *next,
                        changes: part.into(),
                    };
                    let bytes = size_of::<TickBatch>() + size_of_val(part);
                    (batch, bytes)
                })
                .collect();
            self.diagnostics.tick_batches_built += round.len() as u64;
            built += round.iter().map(|r| r.1).sum::<usize>();
            let flow = self.flow.seq;
            self.tick_streams.retain(|s| {
                s.partition != p || s.pending.is_some() || s.sender.push_round(&round, flow)
            });
        }
        self.diagnostics.tick_batch_bytes = built;
        let mut pending = std::mem::take(&mut self.tick_streams);
        pending.retain_mut(|s| {
            if s.pending.is_none() {
                return true;
            }
            match self.fill_baseline(s) {
                Ok(()) => true,
                Err(e) => {
                    s.sender.fail(e);
                    false
                }
            }
        });
        self.tick_streams = pending;
        self.market.tick_watch = self.tick_streams.iter().map(|s| s.partition).collect();
    }

    pub(crate) fn open_feed<T>(
        &self,
        max_events: usize,
        max_bytes: usize,
        start: FlowSeq,
        lag_event: Option<fn(FlowSeq) -> T>,
    ) -> Result<(FeedSender<T>, Feed<T>)> {
        let limit = self.options.max_receivers;
        if self.receivers.count() >= limit {
            return Err(Error::ResourceExhausted(format!(
                "接收器已达上限 {limit} 个"
            )));
        }
        let state = Arc::new(Mutex::new(FeedState {
            queue: VecDeque::new(),
            bytes: 0,
            max_events,
            max_bytes,
            delivered: start,
            end: FeedEnd::Open,
            waker: None,
            lag_event,
        }));
        let sender = FeedSender {
            state: state.clone(),
            lagged: self.receivers.lagged.clone(),
        };
        let feed = Feed {
            state,
            stream_mode: None,
            _slot: self.receivers.live.clone(),
        };
        Ok((sender, feed))
    }

    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.close_sims();
        self.requests.close();
        for source in self.outbox.sources() {
            self.outbox.close_source(
                &source,
                None,
                false,
                &self.options,
                &mut self.diagnostics,
                &mut self.flow,
            );
        }
        self.outbox
            .close_flights(&self.options, &mut self.diagnostics, &mut self.flow);
        self.closed = true;
        self.candidate = Layer::default();
        self.recovery = None;
        self.recovered = false;
        self.staged_envelopes = 0;
        self.staged_bytes = 0;
        self.diagnostics.staged_bytes = 0;
        self.market.close();
        self.flow = Flow {
            seq: self.flow.seq,
            ..Flow::default()
        };
        self.tick_streams.clear();
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }
}

enum BusinessInput<'a> {
    Packet(&'a [Node<'a>]),
    Minute(&'a crate::backtest::minute::MinuteBatch),
}

pub(crate) struct SimRun<'a> {
    sims: &'a mut BTreeMap<AccountKey, SimDriver>,
    monotonic_ns: Option<i64>,
    events: Vec<SimOrderEvent>,
    demands: Vec<Symbol>,
    failed: bool,
}

struct SimOutcome {
    events: Vec<SimOrderEvent>,
    demands: Vec<Symbol>,
    failed: bool,
}

impl<'a> SimRun<'a> {
    fn start(sims: &'a mut BTreeMap<AccountKey, SimDriver>, monotonic_ns: Option<i64>) -> Self {
        for driver in sims.values_mut() {
            driver.checkpoint();
        }
        Self {
            sims,
            monotonic_ns,
            events: Vec::new(),
            demands: Vec::new(),
            failed: false,
        }
    }
    fn finish(self) -> SimOutcome {
        SimOutcome {
            events: self.events,
            demands: self.demands,
            failed: self.failed,
        }
    }
}

fn element_quotes(element: &Node<'_>) -> Vec<(Symbol, Option<i64>)> {
    let Some(Node::Obj(quotes)) = element.get("quotes") else {
        return Vec::new();
    };
    quotes
        .iter()
        .filter(|(_, q)| *q != Node::Null)
        .filter_map(|(key, q)| {
            let datetime = q
                .get("datetime")
                .and_then(Node::as_str)
                .and_then(protocol::parse_cst_datetime);
            Symbol::new(key.as_ref()).ok().map(|s| (s, datetime))
        })
        .collect()
}

fn apply_command(
    ledger: &mut SimLedger,
    symbol: &Symbol,
    command: &SimCommand,
    time: crate::sim::SimTime,
) -> SimOutput {
    match command {
        SimCommand::Insert(input) => ledger.insert_order(input, time),
        SimCommand::Cancel(order_id) => ledger.cancel_order(symbol, order_id),
        SimCommand::Revalue => ledger.update_quotes(symbol, &[], time),
    }
}

impl TqCore {
    fn sim_clock(&self) -> Option<i64> {
        if self.options.sim_deterministic {
            None
        } else {
            self.clock.map(|c| c.monotonic_ns as i64)
        }
    }

    fn finish_sims(
        &mut self,
        mut sims: BTreeMap<AccountKey, SimDriver>,
        outcome: Option<SimOutcome>,
        ok: bool,
    ) {
        if let Some(outcome) = outcome {
            for driver in sims.values_mut() {
                if ok {
                    driver.commit();
                } else {
                    driver.rollback();
                }
            }
            if ok {
                self.push_sim_events(outcome.events);
                for symbol in outcome.demands {
                    let has_info = self.has_info(&symbol);
                    let _ = self.market.ensure_meta(&symbol, has_info);
                }
            } else if outcome.failed {
                self.diagnostics.sim_facts_rejected += 1;
            }
        }
        self.sims = sims;
    }

    fn push_sim_events(&mut self, events: Vec<SimOrderEvent>) {
        for event in events {
            if self.sim_events.len() >= self.options.max_sim_events {
                self.sim_events.pop_front();
                self.diagnostics.sim_events_dropped += 1;
            }
            self.sim_events.push_back(event);
        }
    }

    pub(crate) fn quote_value(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
    ) -> Option<Quote> {
        txn.quotes
            .effective(symbol, &base.quotes, &tables.quotes)?
            .with(|q, present| present.then(|| q.clone()))
    }

    fn sim_costs(&self, txn: &Layer, symbol: &Symbol) -> SimCosts {
        let (margin, commission) = self.market.costs(txn, symbol);
        (margin.flatten(), commission.flatten())
    }

    fn index_costs(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
    ) -> Option<SimCosts> {
        if self.market.costs(txn, symbol).0.is_some() {
            return None;
        }
        let u = self.index_underlying(txn, base, tables, symbol, &mut Vec::new())?;
        Some(self.sim_costs(txn, &u))
    }

    fn index_underlying(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
        demands: &mut Vec<Symbol>,
    ) -> Option<Symbol> {
        let q = self.quote_value(txn, base, tables, symbol)?;
        if symbol.exchange_id() != "KQ" || !class_name(&q.ins_class).ends_with("INDEX") {
            return None;
        }
        let main = Symbol::new(symbol.as_str().replace("KQ.i", "KQ.m")).ok()?;
        demands.push(main.clone());
        let mq = self
            .quote_value(txn, base, tables, &main)
            .filter(|q| q.price_tick.is_some())?;
        let u = Symbol::new(mq.underlying_symbol).ok()?;
        demands.push(u.clone());
        self.quote_value(txn, base, tables, &u)
            .filter(|q| q.price_tick.is_some())
            .map(|_| u)
    }

    fn sim_quote(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
        fixed: Option<SimCosts>,
    ) -> Option<SimQuote> {
        let q = self.quote_value(txn, base, tables, symbol)?;
        let (margin, commission) = fixed.unwrap_or_else(|| self.sim_costs(txn, symbol));
        let nan = |v: Option<f64>| v.unwrap_or(f64::NAN);
        let exchange = if q.exchange_id.is_empty() {
            symbol.exchange_id().to_owned()
        } else {
            q.exchange_id.clone()
        };
        Some(SimQuote {
            symbol: symbol.clone(),
            datetime_ns: q.datetime_ns,
            last_price: nan(q.last_price),
            ask_price1: nan(q.ask_price1),
            bid_price1: nan(q.bid_price1),
            ins_class: q.ins_class,
            exchange_id: ExchangeId::from(exchange),
            product_id: q.product_id,
            price_tick: nan(q.price_tick),
            volume_multiple: q.volume_multiple.unwrap_or(0),
            trading_time: q.trading_time,
            underlying_symbol: q.underlying_symbol,
            strike_price: nan(q.strike_price),
            option_class: q.option_class,
            margin,
            commission,
        })
    }

    fn sim_quotes(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
        fixed: Option<SimCosts>,
    ) -> Vec<SimQuote> {
        let Some(q) = self.sim_quote(txn, base, tables, symbol, fixed) else {
            return Vec::new();
        };
        let underlying = class_name(&q.ins_class)
            .ends_with("OPTION")
            .then(|| Symbol::new(q.underlying_symbol.as_str()).ok())
            .flatten()
            .and_then(|u| self.sim_quote(txn, base, tables, &u, None));
        std::iter::once(q).chain(underlying).collect()
    }

    pub fn published_quote(&self, symbol: &Symbol) -> Option<Quote> {
        let empty = Layer::default();
        self.quote_value(&empty, &empty, &self.tables, symbol)
    }

    pub(crate) fn sim_quote_published(
        &self,
        symbol: &Symbol,
        fixed: Option<SimCosts>,
    ) -> Option<SimQuote> {
        let empty = Layer::default();
        self.sim_quote(&empty, &empty, &self.tables, symbol, fixed)
    }

    fn entry_ready(
        &self,
        txn: &Layer,
        base: &Layer,
        tables: &Tables,
        symbol: &Symbol,
        demands: &mut Vec<Symbol>,
    ) -> bool {
        let quoted = |s: &Symbol| {
            self.quote_value(txn, base, tables, s)
                .is_some_and(|q| q.price_tick.is_some() && q.datetime_ns.is_some())
        };
        let Some(q) = self
            .quote_value(txn, base, tables, symbol)
            .filter(|_| quoted(symbol))
        else {
            return false;
        };
        let class = class_name(&q.ins_class);
        if symbol.exchange_id() == "KQ"
            && class.ends_with("INDEX")
            && self.market.costs(txn, symbol).0.is_none()
        {
            let Some(u) = self.index_underlying(txn, base, tables, symbol, demands) else {
                return false;
            };
            if self.market.costs(txn, &u).0.is_none() {
                return false;
            }
        }
        if class.ends_with("OPTION") {
            return Symbol::new(q.underlying_symbol.as_str()).is_ok_and(|u| quoted(&u));
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn emit(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        key: &AccountKey,
        driver: &mut SimDriver,
        output: SimOutput,
        events: &mut Vec<SimOrderEvent>,
    ) -> Result<()> {
        let user = driver.ledger.account_id();
        for fact in &output.facts {
            self.trade
                .admit_sim_fact(txn, base, tables, key, user, fact)?;
        }
        driver.remember(&output);
        events.extend(output.order_events);
        Ok(())
    }

    fn sim_step(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        quotes: &[(Symbol, Option<i64>)],
        mdhis_done: bool,
        run: &mut SimRun<'_>,
    ) -> Result<()> {
        let SimRun {
            sims,
            monotonic_ns,
            events,
            failed,
            ..
        } = run;
        for (key, driver) in sims.iter_mut() {
            if driver.state.closed {
                continue;
            }
            let mut emit = |txn: &mut Layer, driver: &mut SimDriver, output| {
                self.emit(txn, base, tables, key, driver, output, events)
                    .inspect_err(|_| *failed = true)
            };
            if !driver.state.ready && mdhis_done {
                let output = driver.ledger.init_snapshot();
                emit(txn, driver, output)?;
                driver.state.ready = true;
            }
            for (_, datetime) in quotes {
                if let Some(datetime) = datetime {
                    driver.observe_datetime(*datetime, *monotonic_ns);
                }
                if let Some(output) = driver.roll_day() {
                    emit(txn, driver, output)?;
                }
            }
            if quotes.is_empty() {
                continue;
            }
            let changed = |symbol: &Symbol| quotes.iter().any(|(s, _)| s == symbol);
            for i in 0..driver.state.entries.len() {
                let entry = &driver.state.entries[i];
                if !entry.ready {
                    continue;
                }
                let symbol = &entry.symbol;
                let own = changed(symbol);
                if !own
                    && !txn
                        .quotes
                        .effective(symbol, &base.quotes, &tables.quotes)
                        .is_some_and(|e| {
                            e.with(|q, present| {
                                present && class_name(&q.ins_class).ends_with("OPTION")
                            })
                        })
                {
                    continue;
                }
                let time = driver.time(*monotonic_ns);
                let reused = self.backtest.is_some()
                    && own
                    && txn.quotes.entries.get(symbol).is_some_and(|q| {
                        q.present
                            && driver.ledger.refresh_book(
                                symbol,
                                &q.value,
                                entry
                                    .index_costs
                                    .unwrap_or_else(|| self.sim_costs(txn, symbol)),
                            )
                    });
                let output = if reused {
                    driver.ledger.update_quotes(symbol, &[], time)
                } else {
                    let sq = self.sim_quotes(txn, base, tables, symbol, entry.index_costs);
                    if !sq.iter().any(|q| changed(&q.symbol)) {
                        continue;
                    }
                    driver.ledger.update_quotes(symbol, &sq, time)
                };
                emit(txn, driver, output)?;
            }
        }
        self.sim_ready_entries(txn, base, tables, run)
    }

    fn sim_ready_entries(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        run: &mut SimRun<'_>,
    ) -> Result<()> {
        let SimRun {
            sims,
            monotonic_ns,
            events,
            demands,
            failed,
        } = run;
        for (key, driver) in sims.iter_mut() {
            if driver.state.closed {
                continue;
            }
            for i in 0..driver.state.entries.len() {
                let symbol = driver.state.entries[i].symbol.clone();
                if driver.state.entries[i].ready
                    || !self.entry_ready(txn, base, tables, &symbol, demands)
                {
                    continue;
                }
                let costs = self.index_costs(txn, base, tables, &symbol);
                driver.state.entries[i].ready = true;
                driver.state.entries[i].index_costs = costs;
                let time = driver.time(*monotonic_ns);
                let sq = self.sim_quotes(txn, base, tables, &symbol, costs);
                driver.ledger.update_quotes(&symbol, &sq, time);
                while let Some(command) = driver.state.entries[i].queue.pop_front() {
                    let time = driver.time(*monotonic_ns);
                    let output = apply_command(&mut driver.ledger, &symbol, &command, time);
                    self.emit(txn, base, tables, key, driver, output, events)
                        .inspect_err(|_| *failed = true)?;
                }
            }
        }
        Ok(())
    }

    pub fn run_local(&mut self) -> Result<usize> {
        self.ensure_open()?;
        let mut sims = std::mem::take(&mut self.sims);
        let result = self.run_sims(&mut sims);
        self.sims = sims;
        result
    }

    fn run_sims(&mut self, sims: &mut BTreeMap<AccountKey, SimDriver>) -> Result<usize> {
        let monotonic = self.sim_clock();
        let mut facts = 0;
        for (key, driver) in sims.iter_mut() {
            if driver.state.closed {
                continue;
            }
            let empty = Layer::default();
            let mut demands = Vec::new();
            for i in 0..driver.state.entries.len() {
                let symbol = driver.state.entries[i].symbol.clone();
                if driver.state.entries[i].ready
                    || !self.entry_ready(
                        &empty,
                        &self.candidate,
                        &self.tables,
                        &symbol,
                        &mut demands,
                    )
                {
                    continue;
                }
                let costs = self.index_costs(&empty, &self.candidate, &self.tables, &symbol);
                driver.state.entries[i].ready = true;
                driver.state.entries[i].index_costs = costs;
                let sq = self.sim_quotes(&empty, &self.candidate, &self.tables, &symbol, costs);
                driver
                    .ledger
                    .update_quotes(&symbol, &sq, driver.time(monotonic));
            }
            for symbol in demands {
                let has_info = self.has_info(&symbol);
                let _ = self.market.ensure_meta(&symbol, has_info);
            }
            for i in 0..driver.state.entries.len() {
                if !driver.state.entries[i].ready {
                    continue;
                }
                while let Some(command) = driver.state.entries[i].queue.front() {
                    if self.staged_envelopes + 1 > self.options.max_staged_envelopes {
                        self.diagnostics.sim_facts_rejected += 1;
                        return Err(Error::ResourceExhausted(format!(
                            "候选已有 {} 项业务输入，超过预算",
                            self.staged_envelopes
                        )));
                    }
                    let time = driver.time(monotonic);
                    driver.ledger.checkpoint();
                    let output = apply_command(
                        &mut driver.ledger,
                        &driver.state.entries[i].symbol,
                        command,
                        time,
                    );
                    let count = output.facts.len();
                    let mut txn = Layer {
                        next_seq: self.candidate.next_seq,
                        ..Layer::default()
                    };
                    let mut events = Vec::new();
                    let result = self.emit(
                        &mut txn,
                        &self.candidate,
                        &self.tables,
                        key,
                        driver,
                        output,
                        &mut events,
                    );
                    if let Err(e) = result {
                        driver.ledger.rollback();
                        self.diagnostics.sim_facts_rejected += 1;
                        return Err(e);
                    }
                    driver.ledger.commit();
                    driver.state.entries[i].queue.pop_front();
                    self.candidate.merge(txn);
                    self.staged_envelopes += 1;
                    self.push_sim_events(events);
                    facts += count;
                }
            }
        }
        Ok(facts)
    }

    fn sim_report(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        run: &mut SimRun<'_>,
    ) -> Result<()> {
        let SimRun {
            sims,
            events,
            failed,
            ..
        } = run;
        for (key, driver) in sims.iter_mut() {
            if driver.state.closed || driver.state.stat.is_some() {
                continue;
            }
            if let Some(output) = driver.settle() {
                self.emit(txn, base, tables, key, driver, output, events)
                    .inspect_err(|_| *failed = true)?;
            }
            let ledger = &driver.ledger;
            driver.state.stat = sim_stat(&driver.records.trade_log, &|s| {
                ledger.quote(s).map_or(0, |q| q.volume_multiple)
            });
        }
        Ok(())
    }

    fn close_sims(&mut self) {
        let mut events = Vec::new();
        for driver in self.sims.values_mut() {
            if driver.state.closed {
                continue;
            }
            if driver.state.stat.is_some() {
                driver.state.closed = true;
                continue;
            }
            if let Some(output) = driver.settle() {
                events.extend(output.order_events);
            }
            let ledger = &driver.ledger;
            driver.state.stat = sim_stat(&driver.records.trade_log, &|s| {
                ledger.quote(s).map_or(0, |q| q.volume_multiple)
            });
            driver.state.closed = true;
        }
        self.push_sim_events(events);
    }

    pub fn sim(&mut self, account: &AccountKey) -> Result<SimControl<'_>> {
        if !self.sims.contains_key(account) {
            return invalid(format!("账户 {account} 不是本地模拟账户"));
        }
        Ok(SimControl {
            core: self,
            account: account.clone(),
        })
    }

    pub fn take_sim_events(&mut self) -> Vec<SimOrderEvent> {
        self.sim_events.drain(..).collect()
    }

    pub(crate) fn set_sim_commission(
        &mut self,
        account: &AccountKey,
        symbol: &Symbol,
        commission: f64,
    ) -> Result<()> {
        self.ensure_open()?;
        if commission.is_nan() {
            return invalid("合约手续费不可以设置为 float('nan')");
        }
        let driver = self
            .sims
            .get_mut(account)
            .expect("SimControl 只为本地模拟账户建立");
        driver.ledger.set_user_commission(symbol, commission);
        if let Some(entry) = driver.entry_mut(symbol).filter(|e| e.ready) {
            entry.queue.push_back(SimCommand::Revalue);
        }
        Ok(())
    }

    pub(crate) fn set_sim_margin(
        &mut self,
        account: &AccountKey,
        symbol: &Symbol,
        margin: f64,
    ) -> Result<Option<DataPulse>> {
        self.ensure_open()?;
        if margin.is_nan() {
            return invalid("合约保证金不可以设置为 float('nan')");
        }
        if self.exports.pending() {
            return invalid("导出未完成，不能设置保证金");
        }
        let mut sims = std::mem::take(&mut self.sims);
        let result = self.apply_margin(&mut sims, account, symbol, margin);
        self.sims = sims;
        result
    }

    fn apply_margin(
        &mut self,
        sims: &mut BTreeMap<AccountKey, SimDriver>,
        account: &AccountKey,
        symbol: &Symbol,
        margin: f64,
    ) -> Result<Option<DataPulse>> {
        let driver = sims
            .get_mut(account)
            .expect("SimControl 只为本地模拟账户建立");
        driver.ledger.set_user_margin(symbol, margin);
        let ready = driver.entry(symbol).is_some_and(|e| e.ready);
        let priced = driver
            .ledger
            .quote(symbol)
            .is_some_and(|q| !q.last_price.is_nan());
        if !ready || !priced {
            return Ok(None);
        }
        driver.checkpoint();
        let output = driver
            .ledger
            .update_quotes(symbol, &[], driver.time(self.sim_clock()));
        let mut txn = Layer {
            next_seq: self.candidate.next_seq,
            ..Layer::default()
        };
        let mut events = Vec::new();
        let result = self.emit(
            &mut txn,
            &self.candidate,
            &self.tables,
            account,
            driver,
            output,
            &mut events,
        );
        if let Err(e) = result {
            driver.rollback();
            self.diagnostics.sim_facts_rejected += 1;
            return Err(e);
        }
        driver.commit();
        self.candidate.merge(txn);
        self.push_sim_events(events);
        Ok(Some(self.finish_update(WaitState::Updated)))
    }
}

pub(crate) fn class_name(class: &crate::model::InstrumentClass) -> &str {
    match class {
        crate::model::InstrumentClass::Other(s) => s,
        known => protocol::INSTRUMENT_CLASS
            .iter()
            .find(|(c, _)| c == known)
            .map(|(_, s)| *s)
            .expect("取值表覆盖全部已知变体"),
    }
}

pub(crate) fn getter_cell<K: Ord + Clone + std::hash::Hash, T: Schema>(
    table: &mut Table<K, T>,
    candidate: &Overlay<K, T>,
    key: &K,
    placeholder: impl FnOnce() -> T,
) -> Arc<LiveCell<T>> {
    if let Some(p) = table.entries.get(key) {
        return p.cell.clone();
    }
    let cell = match candidate.entries.get(key) {
        Some(staged) => staged.cell.clone(),
        None => LiveCell::placeholder(placeholder()),
    };
    table.entries.insert(
        key.clone(),
        Published {
            cell: cell.clone(),
            incarnation: 0,
            seq: 0,
        },
    );
    cell
}

const DAY_NS: i64 = 86_400_000_000_000;
const TRADING_DAY_ORIGIN_NS: i64 = 631_123_200_000_000_000;

pub(crate) fn trading_day(wall_ns: i64) -> TradingDay {
    let (y, m, d) = civil_from_days(cst_day(trading_day_start_ns(wall_ns)));
    TradingDay::from_ymd(y, m, d)
}

pub(crate) fn trading_day_start_ns(wall_ns: i64) -> i64 {
    let since = wall_ns - TRADING_DAY_ORIGIN_NS;
    let mut days = since.div_euclid(DAY_NS);
    if since.rem_euclid(DAY_NS) >= 18 * 3600 * 1_000_000_000 {
        days += 1;
    }
    let weekday = days.rem_euclid(7);
    if weekday >= 5 {
        days += 7 - weekday;
    }
    TRADING_DAY_ORIGIN_NS + days * DAY_NS
}

struct OutboxEntry {
    id: EffectId,
    kind: EffectKind,
    packet: WirePacket,
    command: Option<CommandId>,
}

struct Flight {
    source: ConnectionSource,
    generation: ConnectionGeneration,
    command: Option<CommandId>,
}

struct CommandRecord {
    action: ClientAction,
    source: ConnectionSource,
    generation: ConnectionGeneration,
    stage: OutboundStage,
}

pub struct EffectLease {
    id: EffectId,
    source: ConnectionSource,
    generation: ConnectionGeneration,
    kind: EffectKind,
    packet: WirePacket,
}

impl EffectLease {
    pub fn id(&self) -> EffectId {
        self.id
    }
    pub fn source(&self) -> &ConnectionSource {
        &self.source
    }
    pub fn generation(&self) -> ConnectionGeneration {
        self.generation
    }
    pub fn kind(&self) -> EffectKind {
        self.kind
    }
    pub fn packet(&self) -> &WirePacket {
        &self.packet
    }
}

impl fmt::Debug for EffectLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EffectLease")
            .field("id", &self.id)
            .field("source", &self.source)
            .field("generation", &self.generation)
            .field("kind", &self.kind)
            .field("packet", &self.packet)
            .finish()
    }
}

#[derive(Default)]
pub(crate) struct Outbox {
    queues: HashMap<ConnectionSource, VecDeque<OutboxEntry>>,
    flights: HashMap<EffectId, Flight>,
    next_effect: u64,
    next_command: u64,
    commands: HashMap<CommandId, CommandRecord>,
    finished: VecDeque<CommandId>,
    order_commands: HashMap<(AccountKey, OrderId), CommandId>,
    notices: VecDeque<OutboundNotice>,
    entries: usize,
    bytes: usize,
}

impl Outbox {
    pub(crate) fn alloc_effect(&mut self) -> EffectId {
        self.next_effect += 1;
        EffectId::new(self.next_effect)
    }

    pub(crate) fn would_exceed(&self, options: &CoreOptions, bytes: usize) -> bool {
        self.entries + 1 > options.max_outbox_entries
            || self.bytes + bytes > options.max_outbox_bytes
    }

    pub(crate) fn push(
        &mut self,
        source: &ConnectionSource,
        kind: EffectKind,
        packet: WirePacket,
        command: Option<CommandId>,
    ) {
        let id = self.alloc_effect();
        self.entries += 1;
        self.bytes += packet.as_bytes().len();
        let entry = OutboxEntry {
            id,
            kind,
            packet,
            command,
        };
        let queue = self.queues.entry(source.clone()).or_default();
        if kind == EffectKind::Login {
            let at = queue
                .iter()
                .position(|e| e.kind != EffectKind::Login)
                .unwrap_or(queue.len());
            queue.insert(at, entry);
        } else {
            queue.push_back(entry);
        }
    }

    fn remove_entry(&mut self, entry: &OutboxEntry) {
        self.entries -= 1;
        self.bytes -= entry.packet.as_bytes().len();
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_command(
        &mut self,
        action: ClientAction,
        source: &ConnectionSource,
        generation: ConnectionGeneration,
        stage: OutboundStage,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) -> CommandId {
        self.next_command += 1;
        let id = CommandId(self.next_command);
        if let ClientAction::InsertOrder { account, order_id } = &action {
            self.order_commands
                .insert((account.clone(), order_id.clone()), id);
        }
        let record = CommandRecord {
            action,
            source: source.clone(),
            generation,
            stage: OutboundStage::Queued,
        };
        self.commands.insert(id, record);
        self.notice(id, options, diagnostics, flow);
        if stage != OutboundStage::Queued {
            self.set_stage(id, stage, options, diagnostics, flow);
        }
        id
    }

    fn notice(
        &mut self,
        id: CommandId,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) {
        let record = &self.commands[&id];
        if self.notices.len() >= options.max_outbound_notices {
            self.notices.pop_front();
            diagnostics.outbound_notices_dropped += 1;
        }
        let notice = OutboundNotice {
            command: id,
            action: record.action.clone(),
            stage: record.stage,
            source: record.source.clone(),
            generation: record.generation,
            sequence: flow.next(),
        };
        flow.observe(|| FlowEvent::Outbound(notice.clone()));
        self.notices.push_back(notice);
    }

    fn set_stage(
        &mut self,
        id: CommandId,
        stage: OutboundStage,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) {
        let Some(record) = self.commands.get_mut(&id) else {
            return;
        };
        if record.stage == stage {
            return;
        }
        let was_terminal = record.stage != OutboundStage::Queued;
        record.stage = stage;
        match stage {
            OutboundStage::Written => diagnostics.commands_written += 1,
            OutboundStage::NotSent => diagnostics.commands_not_sent += 1,
            OutboundStage::Unknown => diagnostics.commands_unknown += 1,
            OutboundStage::WriteFailed | OutboundStage::Queued => {}
        }
        self.notice(id, options, diagnostics, flow);
        if !was_terminal {
            self.finished.push_back(id);
            while self.finished.len() > options.max_outbound_notices {
                let old = self.finished.pop_front().expect("非空");
                if let Some(ClientAction::InsertOrder { account, order_id }) =
                    self.commands.remove(&old).map(|r| r.action)
                {
                    self.order_commands.remove(&(account, order_id));
                }
            }
        }
    }

    pub(crate) fn next(
        &self,
        source: &ConnectionSource,
        generation: ConnectionGeneration,
        ready: bool,
    ) -> Option<EffectLease> {
        let entry = self
            .queues
            .get(source)?
            .iter()
            .find(|e| ready || e.kind != EffectKind::Command)?;
        Some(EffectLease {
            id: entry.id,
            source: source.clone(),
            generation,
            kind: entry.kind,
            packet: entry.packet.clone(),
        })
    }

    pub(crate) fn submitted(&mut self, lease: EffectLease) -> EffectId {
        let queue = self.queues.get_mut(&lease.source);
        let at = queue.and_then(|q| q.iter().position(|e| e.id == lease.id));
        if let Some(at) = at {
            let entry = self
                .queues
                .get_mut(&lease.source)
                .and_then(|q| q.remove(at))
                .expect("刚找到");
            self.remove_entry(&entry);
            self.flights.insert(
                lease.id,
                Flight {
                    source: lease.source,
                    generation: lease.generation,
                    command: entry.command,
                },
            );
        }
        lease.id
    }

    pub(crate) fn finished(
        &mut self,
        id: EffectId,
        result: &WriteResult,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) {
        let Some(flight) = self.flights.remove(&id) else {
            return;
        };
        if let Some(command) = flight.command {
            let stage = match result {
                WriteResult::Written => OutboundStage::Written,
                WriteResult::NotWritten(_) => OutboundStage::WriteFailed,
                WriteResult::Unknown(_) => OutboundStage::Unknown,
            };
            self.set_stage(command, stage, options, diagnostics, flow);
        }
    }

    pub(crate) fn close_source(
        &mut self,
        source: &ConnectionSource,
        generation: Option<ConnectionGeneration>,
        keep_commands: bool,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) {
        let unknown: Vec<CommandId> = self
            .flights
            .values()
            .filter(|f| f.source == *source && generation.is_none_or(|g| f.generation == g))
            .filter_map(|f| f.command)
            .collect();
        for command in unknown {
            if self
                .commands
                .get(&command)
                .is_some_and(|r| r.stage == OutboundStage::Queued)
            {
                self.set_stage(command, OutboundStage::Unknown, options, diagnostics, flow);
            }
        }
        let queue = self.queues.remove(source).unwrap_or_default();
        let (kept, dropped): (VecDeque<_>, VecDeque<_>) = queue
            .into_iter()
            .partition(|e| keep_commands && e.kind == EffectKind::Command);
        for entry in dropped {
            self.remove_entry(&entry);
            if let Some(command) = entry.command {
                self.set_stage(command, OutboundStage::NotSent, options, diagnostics, flow);
            }
        }
        if !kept.is_empty() {
            self.queues.insert(source.clone(), kept);
        }
    }

    pub(crate) fn close_flights(
        &mut self,
        options: &CoreOptions,
        diagnostics: &mut CoreDiagnostics,
        flow: &mut Flow,
    ) {
        let commands: Vec<CommandId> = self
            .flights
            .drain()
            .filter_map(|(_, f)| f.command)
            .collect();
        for command in commands {
            if self.stage(command) == Some(OutboundStage::Queued) {
                self.set_stage(command, OutboundStage::Unknown, options, diagnostics, flow);
            }
        }
    }

    pub(crate) fn sources(&self) -> Vec<ConnectionSource> {
        self.queues.keys().cloned().collect()
    }

    pub(crate) fn take_notices(&mut self) -> Vec<OutboundNotice> {
        self.notices.drain(..).collect()
    }

    pub(crate) fn stage(&self, command: CommandId) -> Option<OutboundStage> {
        self.commands.get(&command).map(|r| r.stage)
    }

    pub(crate) fn order_command(
        &self,
        account: &AccountKey,
        order_id: &OrderId,
    ) -> Option<(CommandId, OutboundStage)> {
        let id = *self
            .order_commands
            .get(&(account.clone(), order_id.clone()))?;
        Some((id, self.commands[&id].stage))
    }
}

fn symbol_error(data: &[Node<'_>]) -> Option<String> {
    for d in data {
        let Some(Node::Obj(symbols)) = d.get("symbols") else {
            continue;
        };
        for (_, node) in symbols.iter() {
            let error = match node.get("error") {
                Some(Node::Str(t)) if !t.is_empty() => t.to_string(),
                Some(Node::Null | Node::Bool(false)) | None => continue,
                Some(Node::Str(_)) => continue,
                Some(other) => crate::query::to_json(other),
            };
            let covered = match node.get("variables").and_then(|v| v.get("instrument_id")) {
                Some(Node::Arr(ids)) => ids.iter().all(|i| {
                    i.as_str()
                        .is_some_and(|s| crate::market::expired_table().find(s).is_some())
                }),
                _ => false,
            };
            if !covered {
                return Some(format!("查询合约服务报错 {error}"));
            }
        }
    }
    None
}
