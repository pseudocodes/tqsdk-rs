use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::hash::Hash;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, RwLock};

use crate::core::{
    DataChange, DataPulse, Effective, ElementScope, ExchangeRiskKeyOf, Layer, OrderKeyOf, Overlay,
    PositionKeyOf, Staged, SymbolRiskKeyOf, Table, Tables, TqCore, TradeKeyOf, class_name,
    getter_cell,
};
use crate::market::MetadataMode;
use crate::model::{
    Account, AccountId, AccountKey, AccountKind, AccountSetup, ClientAction, CommandId,
    ConnectionEvent, ConnectionGeneration, ConnectionSource, ConnectionState, Direction,
    EffectKind, Error, ExchangeId, ExchangeRiskRule, ExchangeRiskUpdate, ExtraValue, FieldMask,
    KQ_BROKER, LiveModel, Notify, Offset, Order, OrderField, OrderId, OrderStatus, OutboundStage,
    Position, PositionField, PriceType, PublishedNotify, Readiness, Result, Schema, SecretString,
    SetMember, Symbol, SymbolRiskState, TimeCondition, Trade, TradeField, TradeId, TradingAccount,
    TradingDay, UpdateId, VolumeCondition, invalid,
};
use crate::protocol::{
    DIRECTION, Node, OFFSET, PRICE_TYPE, TIME_CONDITION, VOLUME_CONDITION, WirePacket, json_packet,
    protocol, wire, wire_name,
};
use crate::query::{Entry, Outcome, Payload, RequestId, RequestKind};
use crate::risk::{GuardId, OrderGuard, RiskContext, TradeAttempt, TradeStateView};
use crate::sim::{SimCommand, SimFact, SimOrder, SimOrderInput, SimTrade};
use crate::store::{CellImage, LiveRef, VersionRef};

const ORDER_REQUIRED: &[OrderField] = &[
    OrderField::Direction,
    OrderField::Offset,
    OrderField::VolumeOrign,
    OrderField::VolumeLeft,
    OrderField::PriceType,
    OrderField::VolumeCondition,
    OrderField::TimeCondition,
    OrderField::Status,
];
const TRADE_REQUIRED: &[TradeField] = &[
    TradeField::Direction,
    TradeField::Offset,
    TradeField::Price,
    TradeField::Volume,
    TradeField::TradeDateTime,
];

const POSITION_DERIVED: [PositionField; 3] = [
    PositionField::PosLong,
    PositionField::PosShort,
    PositionField::Net,
];
const POSITION_VOLUMES: [PositionField; 4] = [
    PositionField::PosLongHis,
    PositionField::PosLongToday,
    PositionField::PosShortHis,
    PositionField::PosShortToday,
];
const ORDER_DERIVED: [OrderField; 3] = [
    OrderField::IsDead,
    OrderField::IsOnline,
    OrderField::IsError,
];

const MAX_EXTRA_KEYS: usize = 64;
const MAX_EXTRA_BYTES: usize = 4096;

pub(crate) struct Source {
    pub(crate) account: TradingAccount,
    pub(crate) wire_user: Option<String>,
    pub(crate) server_day: Option<String>,
    pub(crate) gated: bool,
    pub(crate) ready: bool,
    pub(crate) recovery: Option<TradeRecovery>,
    pub(crate) ready_pending: bool,
    pub(crate) capabilities: Vec<(String, bool)>,
    pub(crate) capabilities_version: u64,
    pub(crate) baseline_installs: u64,
    pub(crate) peek_pending: bool,
    statements: BTreeMap<TradingDay, Arc<str>>,
    pub(crate) index: usize,
}

pub(crate) struct TradeRecovery {
    pub(crate) layer: Layer,
    pub(crate) packets: Vec<Vec<Node<'static>>>,
    pub(crate) bytes: usize,
    pub(crate) abandoned: bool,
}

impl TradeRecovery {
    pub(crate) fn new(next_seq: u64) -> Self {
        Self {
            layer: Layer {
                fresh: true,
                next_seq,
                ..Layer::default()
            },
            packets: Vec::new(),
            bytes: 0,
            abandoned: false,
        }
    }
    pub(crate) fn objects(&self) -> usize {
        let l = &self.layer;
        l.accounts.entries.len()
            + l.positions.entries.len()
            + l.orders.entries.len()
            + l.trades.entries.len()
            + l.exchange_risks.entries.len()
            + l.symbol_risks.entries.len()
    }
}

#[derive(Default)]
pub(crate) struct TradeBook {
    pub(crate) sources: BTreeMap<AccountKey, Source>,
    pub(crate) auth_id: Option<SecretString>,
}

impl TradeBook {
    pub(crate) fn register(&mut self, account: &TradingAccount) -> Result<()> {
        if self.sources.contains_key(account.key()) {
            return invalid(format!("账户 {} 已登记", account.key()));
        }
        let source = Source {
            account: account.clone(),
            wire_user: None,
            server_day: None,
            gated: false,
            ready: false,
            recovery: None,
            ready_pending: false,
            capabilities: Vec::new(),
            capabilities_version: 0,
            baseline_installs: 0,
            peek_pending: false,
            statements: BTreeMap::new(),
            index: self.sources.len(),
        };
        self.sources.insert(account.key().clone(), source);
        Ok(())
    }

    pub(crate) fn source(&self, account: &AccountKey) -> Result<&Source> {
        match self.sources.get(account) {
            Some(s) => Ok(s),
            None => invalid(format!("账户 {account} 未登记")),
        }
    }

    pub(crate) fn source_mut(&mut self, account: &AccountKey) -> &mut Source {
        self.sources
            .get_mut(account)
            .expect("调用方已确认账户已登记")
    }

    fn check_writable(&self, account: &AccountKey) -> Result<()> {
        if self.source(account)?.account.is_read_only() {
            return invalid("只读账户不能发送交易命令");
        }
        Ok(())
    }

    pub(crate) fn check_remote(&self, account: &AccountKey) -> Result<()> {
        if self.source(account)?.account.kind() == AccountKind::LocalSim {
            return invalid(format!("本地模拟账户 {account} 没有连接来源"));
        }
        Ok(())
    }

    pub(crate) fn check_registered(&self, account: &AccountKey) -> Result<()> {
        self.source(account).map(|_| ())
    }

    pub(crate) fn login(&self, account: &AccountKey) -> Result<(AccountId, SecretString)> {
        match &*self.source(account)?.account.setup {
            AccountSetup::Broker(b) => Ok((b.login_id.clone(), b.password.clone())),
            AccountSetup::KqSim { number, .. } => {
                let Some(auth_id) = &self.auth_id else {
                    return invalid("快期模拟账户登录需要快期账户的 auth_id，宿主尚未给出");
                };
                let auth_id = auth_id.expose();
                Ok(match number {
                    None => (AccountId::from(auth_id), SecretString::new(auth_id)),
                    Some(n) => (
                        AccountId::from(format!("{auth_id}{n:03}")),
                        SecretString::new(format!("shinnytech{n:03}")),
                    ),
                })
            }
            AccountSetup::LocalSim { .. } => invalid(format!("本地模拟账户 {account} 不登录")),
        }
    }

    pub(crate) fn login_packets(&self, account: &AccountKey) -> Result<Vec<WirePacket>> {
        let (login, password) = self.login(account)?;
        let setup = &self.source(account)?.account.setup;
        let bid = match &**setup {
            AccountSetup::Broker(b) => b.broker_id.as_str(),
            _ => KQ_BROKER,
        };
        let mut req = serde_json::json!({
            "aid": "req_login",
            "bid": bid,
            "user_name": login.as_str(),
            "password": password.expose(),
        });
        let AccountSetup::Broker(b) = &**setup else {
            return Ok(vec![json_packet(&req)]);
        };
        let fresh = b.provider.as_ref().map(|f| f()).transpose()?;
        let info = fresh.as_ref().unwrap_or(&b.client_info);
        info.validate()?;
        if let Some(mac) = &info.mac_address {
            req["client_mac_address"] = mac.as_str().into();
        }
        if let Some(app) = &info.app_id {
            req["client_app_id"] = app.as_str().into();
        }
        if let Some(system) = &info.system_info {
            req["client_system_info"] = system.as_str().into();
        }
        if let Some((front_broker, front_url)) = &b.front {
            req["broker_id"] = front_broker.as_str().into();
            req["front"] = front_url.as_str().into();
        }
        if b.read_only {
            return Ok(vec![json_packet(&req)]);
        }
        let confirm = serde_json::json!({"aid": "confirm_settlement"});
        Ok(vec![json_packet(&req), json_packet(&confirm)])
    }

    pub(crate) fn wire_user(&self, account: &AccountKey) -> Option<String> {
        let source = self.sources.get(account)?;
        if source.gated {
            return self.login(account).ok().map(|(l, _)| l.to_string());
        }
        source.wire_user.clone()
    }

    pub(crate) fn install_round(
        &mut self,
        users: BTreeMap<AccountKey, String>,
        days: BTreeMap<AccountKey, String>,
    ) {
        for (account, user) in users {
            if let Some(s) = self.sources.get_mut(&account) {
                s.wire_user = Some(user);
            }
        }
        for (account, day) in days {
            if let Some(s) = self.sources.get_mut(&account) {
                s.server_day = Some(day);
            }
        }
    }

    pub(crate) fn admit(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        account: &AccountKey,
        node: &Node<'_>,
        scope: &mut ElementScope,
    ) -> Result<()> {
        let Some(users) = node.as_obj() else {
            return protocol("trade 应为对象");
        };
        for (user, tree) in users {
            self.check_user(txn, base, account, user)?;
            let Some(branches) = tree.as_obj() else {
                txn.counters.unimplemented_subtrees += 1;
                continue;
            };
            for (branch, value) in branches {
                match branch.as_ref() {
                    "session" => {
                        if let Some(day) = value.get("trading_day") {
                            observe_day(txn, account, day)?;
                        }
                    }
                    "trading_day" => observe_day(txn, account, value)?,
                    "trade_more_data" => match value {
                        Node::Bool(more) => {
                            txn.more_data.insert(account.clone(), *more);
                        }
                        Node::Null => {}
                        _ => return protocol("trade_more_data 应为布尔值"),
                    },
                    _ => {}
                }
            }
            for (branch, objects) in branches {
                match branch.as_ref() {
                    "pre_insert_orders" => match objects {
                        Node::Obj(entries) => {
                            txn.previews.extend(entries.iter().map(|(id, node)| {
                                (account.clone(), id.to_string(), crate::query::owned(node))
                            }))
                        }
                        Node::Null => {}
                        _ => return protocol("pre_insert_orders 应为对象"),
                    },
                    "accounts" => each(objects, branch, |currency, obj| {
                        admit_account(txn, base, tables, account, currency, obj)
                    })?,
                    "positions" => each(objects, branch, |symbol, obj| {
                        admit_position(txn, base, tables, account, symbol, obj, scope)
                    })?,
                    "orders" => each(objects, branch, |order_id, obj| {
                        let k = (account.clone(), OrderId::from(order_id));
                        admit_order(txn, base, tables, k, Report::Wire(obj), scope)
                    })?,
                    "trades" => each(objects, branch, |trade_id, obj| {
                        let k = (account.clone(), TradeId::from(trade_id));
                        admit_trade(txn, base, tables, k, Report::Wire(obj), scope)
                    })?,
                    "risk_management_rule" => each(objects, branch, |exchange, obj| {
                        admit_exchange_risk(txn, base, tables, account, exchange, obj)
                    })?,
                    "risk_management_data" => each(objects, branch, |symbol, obj| {
                        admit_symbol_risk(txn, base, tables, account, symbol, obj)
                    })?,
                    "session" | "trading_day" | "trade_more_data" | "position_ready"
                    | "user_id" => {}
                    _ => txn.counters.unimplemented_subtrees += 1,
                }
            }
        }
        Ok(())
    }

    fn check_user(
        &self,
        txn: &mut Layer,
        base: &Layer,
        account: &AccountKey,
        user: &str,
    ) -> Result<()> {
        if self.sources.get(account).is_some_and(|s| s.gated) {
            return match self.wire_user(account) {
                Some(login) if login == user => Ok(()),
                _ => protocol(format!(
                    "交易来源的 trade 下出现了登录账号以外的键 {user:?}"
                )),
            };
        }
        let known = txn
            .users
            .get(account)
            .or_else(|| base.users.get(account))
            .or_else(|| self.sources.get(account).and_then(|s| s.wire_user.as_ref()));
        match known {
            Some(existing) if existing != user => protocol("同一交易来源出现了第二个 user_id"),
            Some(_) => Ok(()),
            None => {
                txn.users.insert(account.clone(), user.to_owned());
                Ok(())
            }
        }
    }

    pub(crate) fn admit_sim_fact(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        account: &AccountKey,
        user: &str,
        fact: &SimFact,
    ) -> Result<()> {
        self.check_user(txn, base, account, user)?;
        let mut scope = ElementScope::default();
        match fact {
            SimFact::Account(a) => {
                let key = (account.clone(), "CNY".to_owned());
                let staged = txn
                    .accounts
                    .touch(&key, &base.accounts, &tables.accounts, || {
                        Account::placeholder(account.clone(), key.1.clone())
                    });
                let created = staged.ensure_present(&mut txn.next_seq);
                staged
                    .value
                    .project_sim(a, created, &mut staged.written, &mut staged.changed);
                return Ok(());
            }
            SimFact::Position(p) => {
                let symbol = position_symbol(&format!("{}.{}", p.exchange_id, p.instrument_id))?;
                if symbol.exchange_id() != p.exchange_id {
                    return protocol(format!("持仓 {symbol} 的 exchange_id 与键不一致"));
                }
                if symbol.instrument_id() != p.instrument_id {
                    return protocol(format!("持仓 {symbol} 的 instrument_id 与键不一致"));
                }
                let key = (account.clone(), symbol.clone());
                let staged = txn
                    .positions
                    .touch(&key, &base.positions, &tables.positions, || {
                        Position::placeholder(account.clone(), symbol)
                    });
                let before = position_derived(&staged.value);
                let created = staged.ensure_present(&mut txn.next_seq);
                staged
                    .value
                    .project_sim(p, created, &mut staged.written, &mut staged.changed);
                finish_position(staged, !created, &before);
                return Ok(());
            }
            SimFact::Order(order) => {
                let key = (account.clone(), order.order_id.clone());
                admit_order(txn, base, tables, key, Report::Local(order), &mut scope)?;
            }
            SimFact::Trade(trade) => {
                let key = (account.clone(), TradeId::from(trade.trade_id.as_str()));
                admit_trade(txn, base, tables, key, Report::Local(trade), &mut scope)?;
            }
        }
        self.finish_element(txn, base, tables, &scope);
        Ok(())
    }

    pub(crate) fn finish_element(
        &self,
        txn: &mut Layer,
        candidate: &Layer,
        tables: &Tables,
        scope: &ElementScope,
    ) {
        for (key, (was_present, before)) in &scope.positions {
            let staged = txn.positions.entries.get_mut(key).expect("本元素已暂存");
            finish_position(staged, *was_present, before);
        }
        for (key, (was_present, before)) in &scope.orders {
            let staged = txn.orders.entries.get_mut(key).expect("本元素已暂存");
            finish_order(staged, *was_present, before);
        }
        for key in &scope.price_orders {
            let present = txn
                .orders
                .effective(key, &candidate.orders, &tables.orders)
                .is_some_and(|e| e.with(|_, present| present));
            if !present {
                continue;
            }
            let price = trade_price(txn, candidate, tables, key);
            let staged = txn
                .orders
                .touch(key, &candidate.orders, &tables.orders, || {
                    unreachable!("委托存在")
                });
            let written = staged.written;
            staged.assign_field(OrderField::TradePrice, |o| &mut o.trade_price, price, false);
            if price.is_none() {
                staged.written = written;
            }
        }
    }
}

fn observe_day(txn: &mut Layer, account: &AccountKey, node: &Node<'_>) -> Result<()> {
    match node {
        Node::Str(day) => {
            txn.days.insert(account.clone(), day.to_string());
            Ok(())
        }
        Node::Null => Ok(()),
        _ => protocol("trading_day 应为字符串"),
    }
}

fn each(
    objects: &Node<'_>,
    branch: &str,
    mut admit: impl FnMut(&str, &Node<'_>) -> Result<()>,
) -> Result<()> {
    match objects {
        Node::Obj(entries) => entries.iter().try_for_each(|(k, v)| admit(k, v)),
        Node::Null => Ok(()),
        _ => protocol(format!("trade 下的 {branch} 应为对象")),
    }
}

pub(crate) type ExtraEdits = Vec<(String, Option<ExtraValue>)>;

fn decode_fields<T: Schema>(
    branch: &str,
    next: &mut T,
    node: &Node<'_>,
    required: &[T::Field],
    unknown: &mut u64,
    mut extras: Option<&mut ExtraEdits>,
    mut identity: impl FnMut(&str, &Node<'_>) -> Result<bool>,
) -> Result<FieldMask> {
    let Some(entries) = node.as_obj() else {
        return protocol(format!("交易对象应为对象，实际是{}", node.kind()));
    };
    let blank = next.blank();
    let mut assigned = FieldMask::EMPTY;
    for (name, value) in entries {
        if identity(name, value)? {
            continue;
        }
        let Some(field) = T::field_by_name(name).filter(|f| !T::is_derived(*f)) else {
            match (extras.as_deref_mut(), extra_value(value)) {
                (Some(edits), Some(v)) => edits.push((name.to_string(), v)),
                _ => *unknown += 1,
            }
            continue;
        };
        if *value == Node::Null {
            if required.contains(&field) {
                return protocol(format!("trade.*.{branch}.*.{name} 不能为 null"));
            }
            next.copy_field(&blank, field);
        } else {
            next.decode_field(field, value).map_err(|_| {
                Error::Protocol(format!(
                    "trade.*.{branch}.*.{name} 的值是{}，类型或取值不符",
                    value.kind()
                ))
            })?;
        }
        assigned.insert(T::field_code(field));
    }
    Ok(assigned)
}

pub(crate) fn extra_value(node: &Node<'_>) -> Option<Option<ExtraValue>> {
    Some(Some(match node {
        Node::Null => return Some(None),
        Node::Bool(b) => ExtraValue::Bool(*b),
        Node::Int(v) => ExtraValue::Int(*v),
        Node::UInt(v) => ExtraValue::Float(*v as f64),
        Node::Float(v) => ExtraValue::Float(*v),
        Node::Str(s) => ExtraValue::Str(s.to_string()),
        Node::Arr(_) | Node::Obj(_) => ExtraValue::Json(crate::query::to_json(node)),
    }))
}

fn merge_extra(existing: Option<&ExtraValue>, next: ExtraValue) -> ExtraValue {
    let ExtraValue::Json(text) = &next else {
        return next;
    };
    if !text.starts_with('{') {
        return next;
    }
    let limits = crate::protocol::Limits {
        max_packet_bytes: usize::MAX,
        max_json_depth: usize::MAX,
        max_string_bytes: usize::MAX,
    };
    let parse = |t: &str| {
        crate::query::owned(
            &crate::protocol::parse(t.as_bytes(), &limits).expect("自己写出的 JSON"),
        )
    };
    let base = match existing {
        Some(ExtraValue::Json(old)) if old.starts_with('{') => parse(old),
        _ => Node::Obj(Vec::new()),
    };
    ExtraValue::Json(crate::query::to_json(&merge_node(base, &parse(text))))
}

fn merge_node(base: Node<'static>, diff: &Node<'static>) -> Node<'static> {
    let (Node::Obj(mut entries), Node::Obj(edits)) = (base, diff) else {
        unreachable!("调用方只传对象")
    };
    for (key, value) in edits {
        let at = entries.iter().position(|(k, _)| k == key);
        match value {
            Node::Null => {
                if let Some(i) = at {
                    entries.remove(i);
                }
            }
            Node::Obj(_) => {
                let child = match at.map(|i| std::mem::replace(&mut entries[i].1, Node::Null)) {
                    Some(old @ Node::Obj(_)) => old,
                    _ => Node::Obj(Vec::new()),
                };
                let merged = merge_node(child, value);
                match at {
                    Some(i) => entries[i].1 = merged,
                    None => entries.push((key.clone(), merged)),
                }
            }
            _ => match at {
                Some(i) => entries[i].1 = crate::query::owned(value),
                None => entries.push((key.clone(), crate::query::owned(value))),
            },
        }
    }
    Node::Obj(entries)
}

pub(crate) fn apply_extras<T: Schema>(
    staged: &mut Staged<T>,
    edits: ExtraEdits,
    skipped: &mut u64,
) {
    for (name, value) in edits {
        let current = staged
            .extra
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v);
        let exists = current.is_some();
        let value = value.map(|v| merge_extra(current, v));
        if let (false, Some(v)) = (exists, &value) {
            let bytes: usize = staged.extra.iter().map(|(k, v)| k.len() + v.bytes()).sum();
            if staged.extra.len() >= MAX_EXTRA_KEYS
                || bytes + name.len() + v.bytes() > MAX_EXTRA_BYTES
            {
                *skipped += 1;
                continue;
            }
        }
        staged.set_extra(&name, value);
    }
}

fn update<T: Schema>(
    staged: &mut Staged<T>,
    next_seq: &mut u64,
    next: T,
    assigned: FieldMask,
) -> bool {
    if assigned.is_empty() && staged.present {
        return false;
    }
    let created = staged.ensure_present(next_seq);
    staged.assign(next, assigned, created);
    created
}

fn admit_account(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    account: &AccountKey,
    currency: &str,
    node: &Node<'_>,
) -> Result<()> {
    let key = (account.clone(), currency.to_owned());
    let staged = txn
        .accounts
        .touch(&key, &base.accounts, &tables.accounts, || {
            Account::placeholder(account.clone(), currency.to_owned())
        });
    if *node == Node::Null {
        staged.remove();
        return Ok(());
    }
    let mut next = staged.value.clone();
    let mut extras = Vec::new();
    let assigned = decode_fields(
        "accounts",
        &mut next,
        node,
        &[],
        &mut txn.counters.unknown_fields,
        Some(&mut extras),
        |_, _| Ok(false),
    )?;
    update(staged, &mut txn.next_seq, next, assigned);
    apply_extras(staged, extras, &mut txn.counters.unknown_fields);
    Ok(())
}

fn position_symbol(key: &str) -> Result<Symbol> {
    Symbol::new(key).or_else(|_| protocol(format!("持仓的键不是合约代码：{key:?}")))
}

fn admit_position(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    account: &AccountKey,
    key: &str,
    node: &Node<'_>,
    scope: &mut ElementScope,
) -> Result<()> {
    let symbol = position_symbol(key)?;
    let pkey = (account.clone(), symbol.clone());
    let staged = txn
        .positions
        .touch(&pkey, &base.positions, &tables.positions, || {
            Position::placeholder(account.clone(), symbol.clone())
        });
    scope
        .positions
        .entry(pkey)
        .or_insert((staged.present, position_derived(&staged.value)));
    if *node == Node::Null {
        staged.remove();
        return Ok(());
    }
    let mut next = staged.value.clone();
    let mut extras = Vec::new();
    let assigned = decode_fields(
        "positions",
        &mut next,
        node,
        &[],
        &mut txn.counters.unknown_fields,
        Some(&mut extras),
        |name, value| {
            let expected = match name {
                "exchange_id" => symbol.exchange_id(),
                "instrument_id" => symbol.instrument_id(),
                _ => return Ok(false),
            };
            match value.as_str() {
                Some(v) if v == expected => Ok(true),
                _ if *value == Node::Null => Ok(true),
                _ => protocol(format!("持仓 {symbol} 的 {name} 与键不一致")),
            }
        },
    )?;
    update(staged, &mut txn.next_seq, next, assigned);
    apply_extras(staged, extras, &mut txn.counters.unknown_fields);
    Ok(())
}

#[derive(Default)]
struct SymbolParts {
    exchange: Option<String>,
    instrument: Option<String>,
}

impl SymbolParts {
    fn take(&mut self, name: &str, value: &Node<'_>) -> Result<bool> {
        let slot = match name {
            "exchange_id" => &mut self.exchange,
            "instrument_id" => &mut self.instrument,
            _ => return Ok(false),
        };
        match value.as_str() {
            Some(v) => *slot = Some(v.to_owned()),
            None => return protocol(format!("交易对象的 {name} 应为字符串")),
        }
        Ok(true)
    }

    fn resolve(self, current: &Symbol, created: bool) -> Result<Option<Symbol>> {
        match (self.exchange, self.instrument) {
            (Some(e), Some(i)) => {
                let symbol = Symbol::new(format!("{e}.{i}"))
                    .or_else(|_| protocol("交易对象的合约代码无效"))?;
                if !created && symbol != *current {
                    return protocol(format!("交易对象的合约不能从 {current} 变为 {symbol}"));
                }
                Ok(Some(symbol))
            }
            (None, None) if !created => Ok(None),
            _ if created => protocol("交易对象首次出现时缺少 exchange_id 或 instrument_id"),
            (e, i) => {
                let same = e.is_none_or(|e| e == current.exchange_id())
                    && i.is_none_or(|i| i == current.instrument_id());
                if same {
                    Ok(None)
                } else {
                    protocol("交易对象的合约不能改变")
                }
            }
        }
    }
}

fn require_all<T: Schema>(assigned: FieldMask, required: &[T::Field], what: &str) -> Result<()> {
    match required
        .iter()
        .find(|f| !assigned.contains(T::field_code(**f)))
    {
        Some(missing) => protocol(format!("{what}首次出现时缺少要素字段 {missing:?}")),
        None => Ok(()),
    }
}

enum Report<'a, T> {
    Wire(&'a Node<'a>),
    Local(&'a T),
}

fn project_order(next: &mut Order, source: &SimOrder) -> FieldMask {
    use OrderField as F;
    let mut assigned = FieldMask::EMPTY;
    macro_rules! set {
        ($field:ident, $name:ident, $value:expr) => {{
            next.$name = $value;
            assigned.insert(F::$field as u16);
            next.repr.record(F::$field, false, false);
        }};
    }
    set!(Direction, direction, source.direction);
    set!(Offset, offset, source.offset);
    set!(PriceType, price_type, source.price_type);
    set!(TimeCondition, time_condition, source.time_condition);
    set!(VolumeCondition, volume_condition, source.volume_condition);
    set!(
        ExchangeOrderId,
        exchange_order_id,
        source.exchange_order_id.clone()
    );
    set!(VolumeOrign, volume_orign, source.volume_orign);
    set!(VolumeLeft, volume_left, source.volume_left);
    set!(LastMsg, last_msg, source.last_msg.clone());
    set!(Status, status, source.status);
    set!(
        InsertDateTime,
        insert_date_time_ns,
        Some(source.insert_date_time)
    );
    if source.is_swap_order {
        set!(IsSwapOrder, is_swap_order, true);
    }
    if source.offset_leg2.is_some() {
        set!(OffsetLeg2, offset_leg2, source.offset_leg2);
    }
    if let Some(price) = source.limit_price {
        set!(LimitPrice, limit_price, (!price.is_nan()).then_some(price));
        if price.is_nan() {
            next.repr.record(F::LimitPrice, true, false);
        }
    }
    assigned
}

fn project_trade(next: &mut Trade, source: &SimTrade) -> Result<FieldMask> {
    if source.price.is_nan() {
        return protocol("trade.*.trades.*.price 不能为 null");
    }
    next.exchange_trade_id.clone_from(&source.exchange_trade_id);
    for (field, value) in [
        (TradeField::Direction, source.direction.as_str()),
        (TradeField::Offset, source.offset.as_str()),
    ] {
        let node = Node::Str(value.into());
        next.decode_field(field, &node).map_err(|_| {
            Error::Protocol(format!(
                "trade.*.trades.*.{} 的值是{}，类型或取值不符",
                field.name(),
                node.kind()
            ))
        })?;
    }
    next.price = source.price;
    next.volume = source.volume;
    next.trade_date_time_ns = source.trade_date_time;
    let mut assigned = FieldMask::EMPTY;
    for field in [
        TradeField::ExchangeTradeId,
        TradeField::Direction,
        TradeField::Offset,
        TradeField::Price,
        TradeField::Volume,
        TradeField::TradeDateTime,
    ] {
        assigned.insert(field as u16);
    }
    Ok(assigned)
}

fn admit_order(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    key: OrderKeyOf,
    report: Report<'_, SimOrder>,
    scope: &mut ElementScope,
) -> Result<()> {
    let (account, order_id) = &key;
    let staged = txn.orders.touch(&key, &base.orders, &tables.orders, || {
        Order::placeholder(account.clone(), order_id.clone(), Symbol::empty())
    });
    let before = (staged.present, order_derived(&staged.value));
    let local = matches!(&report, Report::Local(_));
    if !local {
        scope.orders.entry(key.clone()).or_insert(before);
    }
    if matches!(&report, Report::Wire(Node::Null)) {
        staged.remove();
        return Ok(());
    }
    let was_pending = staged.present && staged.value.status == crate::model::OrderStatus::Pending;
    let request = was_pending.then(|| {
        let o = &staged.value;
        (o.direction, o.offset, o.volume_orign)
    });
    let mut parts = SymbolParts::default();
    let mut next = staged.value.clone();
    let mut extras = Vec::new();
    let assigned = match report {
        Report::Local(o) => {
            if !staged.present || o.symbol != next.symbol || o.symbol.as_str().is_empty() {
                parts.exchange = Some(o.symbol.exchange_id().to_owned());
                parts.instrument = Some(o.symbol.instrument_id().to_owned());
            }
            project_order(&mut next, o)
        }
        Report::Wire(node) => {
            let assigned = decode_fields(
                "orders",
                &mut next,
                node,
                ORDER_REQUIRED,
                &mut txn.counters.unknown_fields,
                Some(&mut extras),
                |name, value| {
                    if name == "order_id" {
                        return match value.as_str() {
                            Some(v) if v == order_id.as_str() => Ok(true),
                            _ => protocol(format!("委托 {order_id} 的 order_id 与键不一致")),
                        };
                    }
                    parts.take(name, value)
                },
            )?;
            next.repr.apply(node);
            if node.get("hedge_flag_leg2") == Some(&Node::Null) {
                staged.note_extra("hedge_flag_leg2".into());
            }
            assigned
        }
    };
    let creating = !staged.present;
    if creating {
        require_all::<Order>(assigned, ORDER_REQUIRED, "委托")?;
    }
    if let Some(symbol) = parts.resolve(&staged.value.symbol, creating)? {
        next.symbol = symbol;
    }
    if request.is_some_and(|r| r != (next.direction, next.offset, next.volume_orign)) {
        txn.counters.order_request_mismatches += 1;
    }
    if update(staged, &mut txn.next_seq, next, assigned) {
        scope.price_orders.insert(key.clone());
    }
    apply_extras(staged, extras, &mut txn.counters.unknown_fields);
    if local {
        finish_order(staged, before.0, &before.1);
    }
    Ok(())
}

fn admit_trade(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    key: TradeKeyOf,
    report: Report<'_, SimTrade>,
    scope: &mut ElementScope,
) -> Result<()> {
    let (account, trade_id) = &key;
    let staged = txn.trades.touch(&key, &base.trades, &tables.trades, || {
        Trade::placeholder(
            account.clone(),
            trade_id.clone(),
            OrderId::from(""),
            Symbol::empty(),
        )
    });
    let order_key = |id: &OrderId| (account.clone(), id.clone());
    if staged.present {
        scope.price_orders.insert(order_key(&staged.value.order_id));
    }
    if matches!(&report, Report::Wire(Node::Null)) {
        if staged.present {
            txn.fill_index.remove(&key, &staged.value.order_id);
        }
        staged.remove();
        txn.fill_index.build_if_large(&txn.trades);
        return Ok(());
    }
    let mut parts = SymbolParts::default();
    let mut order_id = None;
    let mut next = staged.value.clone();
    let mut extras = Vec::new();
    let assigned = match report {
        Report::Local(o) => {
            parts.exchange = Some(o.exchange_id.clone());
            parts.instrument = Some(o.instrument_id.clone());
            order_id = Some(OrderId::from(o.order_id.as_str()));
            project_trade(&mut next, o)?
        }
        Report::Wire(node) => decode_fields(
            "trades",
            &mut next,
            node,
            TRADE_REQUIRED,
            &mut txn.counters.unknown_fields,
            Some(&mut extras),
            |name, value| match name {
                "trade_id" => match value.as_str() {
                    Some(v) if v == trade_id.as_str() => Ok(true),
                    _ => protocol(format!("成交 {trade_id} 的 trade_id 与键不一致")),
                },
                "order_id" => match value.as_str() {
                    Some(v) => {
                        order_id = Some(OrderId::from(v));
                        Ok(true)
                    }
                    None => protocol(format!("成交 {trade_id} 的 order_id 应为字符串")),
                },
                _ => parts.take(name, value),
            },
        )?,
    };
    let creating = !staged.present;
    if creating {
        require_all::<Trade>(assigned, TRADE_REQUIRED, "成交")?;
        if order_id.is_none() {
            return protocol(format!("成交 {trade_id} 首次出现时缺少 order_id"));
        }
    }
    if let Some(symbol) = parts.resolve(&staged.value.symbol, creating)? {
        next.symbol = symbol;
    }
    match order_id {
        Some(id) if !creating && id != staged.value.order_id => {
            return protocol(format!("成交 {trade_id} 的 order_id 不能改变"));
        }
        Some(id) => next.order_id = id,
        None => {}
    }
    if !creating
        && TradeField::ALL
            .iter()
            .any(|f| assigned.contains(*f as u16) && !next.same_field(&staged.value, *f))
    {
        txn.counters.trade_conflicts += 1;
        tracing::warn!(trade_id = %trade_id, "同一成交身份的内容发生变化");
    }
    scope.price_orders.insert(order_key(&next.order_id));
    txn.fill_index.insert(&key, &next.order_id);
    update(staged, &mut txn.next_seq, next, assigned);
    apply_extras(staged, extras, &mut txn.counters.unknown_fields);
    txn.fill_index.build_if_large(&txn.trades);
    Ok(())
}

fn decode_grouped<T: Schema>(
    next: &mut T,
    node: &Node<'_>,
    groups: &[&str],
    unknown: &mut u64,
    expected: &[(&str, &str)],
) -> Result<FieldMask> {
    fn set<T: Schema>(
        next: &mut T,
        assigned: &mut FieldMask,
        name: &str,
        value: &Node<'_>,
        unknown: &mut u64,
    ) -> Result<()> {
        let Some(field) = T::field_by_name(name) else {
            *unknown += 1;
            return Ok(());
        };
        next.decode_field(field, value)?;
        assigned.insert(T::field_code(field));
        Ok(())
    }
    let Some(entries) = node.as_obj() else {
        return protocol(format!("风控对象应为对象，实际是{}", node.kind()));
    };
    let mut assigned = FieldMask::EMPTY;
    for (name, value) in entries {
        if let Some((_, id)) = expected.iter().find(|(key, _)| *key == name)
            && *value != Node::Null
            && value.as_str() != Some(*id)
        {
            return protocol(format!("风控对象的 {name} 与键不一致"));
        }
        if !groups.contains(&name.as_ref()) {
            set(next, &mut assigned, name, value, unknown)?;
            continue;
        }
        match value {
            Node::Obj(inner) => {
                for (k, v) in inner {
                    set(next, &mut assigned, &format!("{name}.{k}"), v, unknown)?;
                }
            }
            Node::Null => {
                let prefix = format!("{name}.");
                for field in T::FIELDS {
                    let full = T::field_name(*field);
                    if full.starts_with(&prefix) {
                        set(next, &mut assigned, full, &Node::Null, unknown)?;
                    }
                }
            }
            _ => return protocol(format!("风控对象的 {name} 应为对象")),
        }
    }
    Ok(assigned)
}

fn admit_exchange_risk(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    account: &AccountKey,
    exchange: &str,
    node: &Node<'_>,
) -> Result<()> {
    let key = (account.clone(), ExchangeId::from(exchange));
    let staged =
        txn.exchange_risks
            .touch(&key, &base.exchange_risks, &tables.exchange_risks, || {
                ExchangeRiskRule::placeholder(account.clone(), ExchangeId::from(exchange))
            });
    if *node == Node::Null {
        staged.remove();
        return Ok(());
    }
    let mut next = staged.value.clone();
    let assigned = decode_grouped(
        &mut next,
        node,
        ExchangeRiskRule::GROUPS,
        &mut txn.counters.unknown_fields,
        &[("exchange_id", exchange)],
    )?;
    update(staged, &mut txn.next_seq, next, assigned);
    Ok(())
}

fn admit_symbol_risk(
    txn: &mut Layer,
    base: &Layer,
    tables: &Tables,
    account: &AccountKey,
    key: &str,
    node: &Node<'_>,
) -> Result<()> {
    let symbol =
        Symbol::new(key).or_else(|_| protocol(format!("风控数据的键不是合约代码：{key:?}")))?;
    let skey = (account.clone(), symbol.clone());
    let staged = txn
        .symbol_risks
        .touch(&skey, &base.symbol_risks, &tables.symbol_risks, || {
            SymbolRiskState::placeholder(account.clone(), symbol.clone())
        });
    if *node == Node::Null {
        staged.remove();
        return Ok(());
    }
    let mut next = staged.value.clone();
    let expected = [
        ("exchange_id", symbol.exchange_id()),
        ("instrument_id", symbol.instrument_id()),
    ];
    let assigned = decode_grouped(
        &mut next,
        node,
        SymbolRiskState::GROUPS,
        &mut txn.counters.unknown_fields,
        &expected,
    )?;
    update(staged, &mut txn.next_seq, next, assigned);
    Ok(())
}

#[derive(Clone)]
pub(crate) struct NotifyEdit {
    pub(crate) source: ConnectionSource,
    pub(crate) id: Box<str>,
    pub(crate) value: Option<Arc<Notify>>,
    pub(crate) publish: bool,
}

#[derive(Default)]
pub(crate) struct NotifyBook {
    seen: HashMap<(ConnectionSource, Box<str>), Arc<Notify>>,
    order: VecDeque<(ConnectionSource, Box<str>)>,
    recent: VecDeque<PublishedNotify>,
    recent_bytes: usize,
    pub(crate) truncated: bool,
}

impl NotifyBook {
    fn current<'a>(
        &'a self,
        txn: &'a Layer,
        source: &ConnectionSource,
        id: &str,
    ) -> Option<&'a Arc<Notify>> {
        if let Some(edit) = txn
            .notifies
            .iter()
            .rev()
            .find(|e| e.source == *source && &*e.id == id)
        {
            return edit.value.as_ref();
        }
        self.seen.get(&(source.clone(), Box::from(id)))
    }

    pub(crate) fn admit(
        &self,
        txn: &mut Layer,
        source: &ConnectionSource,
        node: &Node<'_>,
        identity: Option<(&str, &str)>,
    ) -> Result<()> {
        let entries = match node {
            Node::Obj(entries) => entries,
            Node::Null => {
                let ids: Vec<Box<str>> = self
                    .seen
                    .keys()
                    .filter(|(s, _)| s == source)
                    .map(|(_, id)| id.clone())
                    .chain(
                        txn.notifies
                            .iter()
                            .filter(|e| e.source == *source)
                            .map(|e| e.id.clone()),
                    )
                    .collect();
                for id in ids {
                    txn.notifies.push(NotifyEdit {
                        source: source.clone(),
                        id,
                        value: None,
                        publish: false,
                    });
                }
                return Ok(());
            }
            _ => return protocol("notify 应为对象"),
        };
        for (id, value) in entries {
            let previous = self.current(txn, source, id).cloned();
            let Some(fields) = value.as_obj() else {
                if *value != Node::Null {
                    return protocol(format!("notify.{id} 应为对象"));
                }
                txn.notifies.push(NotifyEdit {
                    source: source.clone(),
                    id: Box::from(id.as_ref()),
                    value: None,
                    publish: false,
                });
                continue;
            };
            let mut next = previous.as_deref().cloned().unwrap_or(Notify {
                id: Box::from(id.as_ref()),
                kind: None,
                level: None,
                code: None,
                content: None,
                account_id: None,
                broker_id: None,
                session_id: None,
            });
            for (name, v) in fields {
                let text = |v: &Node<'_>| -> Result<Option<Box<str>>> {
                    match v {
                        Node::Null => Ok(None),
                        Node::Str(s) => Ok(Some(Box::from(s.as_ref()))),
                        _ => protocol(format!("notify.{id}.{name} 应为字符串")),
                    }
                };
                let int = |v: &Node<'_>| -> Result<Option<i64>> {
                    match v {
                        Node::Null => Ok(None),
                        _ => wire::integer(v, name).map(Some),
                    }
                };
                match name.as_ref() {
                    "type" => next.kind = text(v)?,
                    "level" => next.level = text(v)?,
                    "code" => next.code = int(v)?,
                    "content" => next.content = text(v)?,
                    "account_id" => next.account_id = text(v)?,
                    "broker_id" => next.broker_id = text(v)?,
                    "session_id" => next.session_id = int(v)?,
                    _ => txn.counters.unknown_fields += 1,
                }
            }
            if let Some((user, broker)) = identity {
                let differs = |given: &Option<Box<str>>, want: &str| {
                    given.as_deref().is_some_and(|g| g != want)
                };
                if differs(&next.account_id, user) || differs(&next.broker_id, broker) {
                    txn.counters.notify_identity_mismatches += 1;
                }
            }
            let publish = previous.as_deref() != Some(&next);
            txn.notifies.push(NotifyEdit {
                source: source.clone(),
                id: Box::from(id.as_ref()),
                value: Some(Arc::new(next)),
                publish,
            });
        }
        Ok(())
    }

    pub(crate) fn apply(
        &mut self,
        edits: Vec<NotifyEdit>,
        max_entries: usize,
    ) -> Vec<(ConnectionSource, Arc<Notify>)> {
        let mut out = Vec::new();
        for edit in edits {
            let key = (edit.source.clone(), edit.id.clone());
            match edit.value {
                None => {
                    if self.seen.remove(&key).is_some() {
                        self.order.retain(|k| *k != key);
                    }
                }
                Some(value) => {
                    if self.seen.insert(key.clone(), value.clone()).is_none() {
                        self.order.push_back(key);
                        while self.order.len() > max_entries {
                            let oldest = self.order.pop_front().expect("非空");
                            self.seen.remove(&oldest);
                        }
                    }
                    if edit.publish {
                        out.push((edit.source, value));
                    }
                }
            }
        }
        out
    }

    pub(crate) fn remember(
        &mut self,
        notify: PublishedNotify,
        max_items: usize,
        max_bytes: usize,
    ) -> u64 {
        self.recent_bytes += notify.value.bytes();
        self.recent.push_back(notify);
        let mut evicted = 0;
        while self.recent.len() > max_items || self.recent_bytes > max_bytes {
            let old = self.recent.pop_front().expect("非空");
            self.recent_bytes -= old.value.bytes();
            self.truncated = true;
            evicted += 1;
        }
        evicted
    }

    pub(crate) fn recent(&self) -> Vec<PublishedNotify> {
        self.recent.iter().cloned().collect()
    }
}

pub(crate) fn published(
    update: UpdateId,
    source: ConnectionSource,
    value: Arc<Notify>,
) -> PublishedNotify {
    PublishedNotify {
        update,
        source,
        value,
    }
}

fn finish_position(staged: &mut Staged<Position>, was_present: bool, before: &[i64; 3]) {
    let after = position_derived(&staged.value);
    mark_derived(staged, was_present, &POSITION_DERIVED, before, &after);
    if POSITION_VOLUMES
        .iter()
        .any(|f| staged.written.contains(*f as u16))
    {
        POSITION_DERIVED
            .iter()
            .for_each(|f| staged.written.insert(*f as u16));
    }
}

fn position_derived(p: &Position) -> [i64; 3] {
    [p.pos_long(), p.pos_short(), p.net()]
}

fn finish_order(staged: &mut Staged<Order>, was_present: bool, before: &[bool; 3]) {
    for f in ORDER_DERIVED {
        staged.written.insert(f as u16);
    }
    let after = order_derived(&staged.value);
    mark_derived(
        staged,
        was_present,
        &ORDER_DERIVED,
        &before.map(i64::from),
        &after.map(i64::from),
    );
}

fn order_derived(o: &Order) -> [bool; 3] {
    [o.is_dead(), o.is_online(), o.is_error()]
}

fn mark_derived<T: Schema>(
    staged: &mut Staged<T>,
    was_present: bool,
    fields: &[T::Field],
    before: &[i64],
    after: &[i64],
) {
    let created = staged.present && !was_present;
    for ((field, b), a) in fields.iter().zip(before).zip(after) {
        if created || b != a {
            staged.changed.insert(T::field_code(*field));
        }
    }
}

fn trade_price(txn: &Layer, candidate: &Layer, tables: &Tables, order: &OrderKeyOf) -> Option<f64> {
    let order_id = &order.1;
    let keys: BTreeSet<&TradeKeyOf> = tables
        .trades_of_order
        .get(order)
        .into_iter()
        .flatten()
        .chain(candidate.fill_keys(order))
        .chain(txn.fill_keys(order))
        .collect();
    let mut fills: Vec<(u64, i64, f64)> = keys
        .into_iter()
        .filter_map(|key| {
            let effective: Effective<'_, Trade> =
                txn.trades
                    .effective(key, &candidate.trades, &tables.trades)?;
            let seq = effective.seq();
            effective.with(|t, present| {
                (present && t.order_id == *order_id).then_some((seq, t.volume, t.price))
            })
        })
        .collect();
    fills.sort_by_key(|f| f.0);
    let volume: i64 = fills.iter().map(|f| f.1).sum();
    if volume == 0 {
        return None;
    }
    let amount = fills.iter().fold(0.0, |sum, f| sum + f.1 as f64 * f.2);
    Some(amount / volume as f64)
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderRequest {
    pub symbol: Symbol,
    pub direction: Direction,
    pub offset: Offset,
    pub volume: i64,
    pub price_type: PriceType,
    pub limit_price: Option<f64>,
    pub time_condition: TimeCondition,
    pub volume_condition: VolumeCondition,
    pub offset_leg2: Option<Offset>,
    pub is_swap_order: bool,
    pub order_id: Option<OrderId>,
}

impl OrderRequest {
    fn new(
        symbol: Symbol,
        direction: Direction,
        offset: Offset,
        volume: i64,
        price_type: PriceType,
        limit_price: Option<f64>,
        time_condition: TimeCondition,
    ) -> Self {
        Self {
            symbol,
            direction,
            offset,
            volume,
            price_type,
            limit_price,
            time_condition,
            volume_condition: VolumeCondition::Any,
            offset_leg2: None,
            is_swap_order: false,
            order_id: None,
        }
    }

    pub fn limit(
        symbol: Symbol,
        direction: Direction,
        offset: Offset,
        volume: i64,
        price: f64,
    ) -> Self {
        Self::new(
            symbol,
            direction,
            offset,
            volume,
            PriceType::Limit,
            Some(price),
            TimeCondition::Gfd,
        )
    }
    pub fn market(symbol: Symbol, direction: Direction, offset: Offset, volume: i64) -> Self {
        Self::new(
            symbol,
            direction,
            offset,
            volume,
            PriceType::Market,
            None,
            TimeCondition::Ioc,
        )
    }
    pub fn best(symbol: Symbol, direction: Direction, offset: Offset, volume: i64) -> Self {
        Self::new(
            symbol,
            direction,
            offset,
            volume,
            PriceType::Best,
            None,
            TimeCondition::Ioc,
        )
    }
    pub fn five_level(symbol: Symbol, direction: Direction, offset: Offset, volume: i64) -> Self {
        Self::new(
            symbol,
            direction,
            offset,
            volume,
            PriceType::FiveLevel,
            None,
            TimeCondition::Ioc,
        )
    }
    pub fn fak(mut self) -> Self {
        self.time_condition = TimeCondition::Ioc;
        self.volume_condition = VolumeCondition::Any;
        self
    }
    pub fn fok(mut self) -> Self {
        self.time_condition = TimeCondition::Ioc;
        self.volume_condition = VolumeCondition::All;
        self
    }
    pub fn with_swap_order(mut self) -> Self {
        self.is_swap_order = true;
        self
    }

    pub fn with_offset_leg2(mut self, offset: Offset) -> Self {
        self.offset_leg2 = Some(offset);
        self
    }
    pub fn with_order_id(mut self, id: impl Into<OrderId>) -> Self {
        self.order_id = Some(id.into());
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CancelOrder {
    pub account: AccountKey,
    pub order_id: OrderId,
}

impl TradingAccount {
    pub fn local_sim() -> Self {
        Self::local_sim_with("TQSIM", 10_000_000.0).expect("默认初始资金为正")
    }
    pub fn local_sim_with(account_id: impl Into<AccountId>, init_balance: f64) -> Result<Self> {
        if init_balance <= 0.0 {
            return invalid(format!(
                "初始资金(init_balance) {init_balance} 错误, 请检查 init_balance 是否填写正确"
            ));
        }
        Ok(Self::from_setup(AccountSetup::LocalSim {
            account_id: account_id.into(),
            init_balance,
        }))
    }
    pub(crate) fn is_local_sim(&self) -> bool {
        matches!(*self.setup, AccountSetup::LocalSim { .. })
    }
}

fn py_float(v: f64) -> String {
    if v.is_nan() {
        "nan".into()
    } else if v.is_infinite() {
        if v > 0.0 { "inf" } else { "-inf" }.into()
    } else {
        format!("{v:?}")
    }
}

pub(crate) fn check_structure(request: &OrderRequest) -> Result<()> {
    if request.volume <= 0 {
        return invalid(format!(
            "下单数量(volume) {} 错误, 请检查 volume 是否填写正确",
            request.volume
        ));
    }
    match (request.price_type, request.limit_price) {
        (PriceType::Limit, Some(p)) if p.is_finite() => {}
        (PriceType::Limit, Some(p)) => {
            return invalid(format!("limit_price 参数不支持设置为 {}。", py_float(p)));
        }
        (PriceType::Limit, None) => return invalid("限价单必须给出 limit_price"),
        (_, Some(_)) => return invalid("只有限价单可以给出 limit_price"),
        (_, None) => {}
    }
    if request.volume_condition == VolumeCondition::All
        && request.time_condition != TimeCondition::Ioc
    {
        return invalid("FOK（volume_condition 为 ALL）只能与 IOC 搭配");
    }
    Ok(())
}

pub(crate) fn check_with_quote(
    request: &OrderRequest,
    class: Option<&str>,
    combine_supported: bool,
) -> Result<()> {
    let symbol = &request.symbol;
    let exchange = symbol.exchange_id();
    let unknown = || invalid(format!("合约 {symbol} 的类别未知，无法校验这个下单请求"));
    let shfe_ine = matches!(exchange, "SHFE" | "INE");
    let combine = match class {
        Some(c) => shfe_ine && matches!(c, "COMBINE" | "FUTURE_COMBINE"),
        None if shfe_ine && !combine_supported => return unknown(),
        None => false,
    };
    if combine && !combine_supported {
        return invalid("当前账户类型不支持上期所/上期能源组合套利指令");
    }
    if request.offset_leg2.is_some() && !combine {
        if class.is_none() {
            return unknown();
        }
        return invalid("offset_leg2 仅支持上期所/上期能源组合合约套利指令");
    }
    let fok = request.volume_condition == VolumeCondition::All;
    let czce_future_fok = match class {
        Some(c) => fok && exchange == "CZCE" && c == "FUTURE",
        None if fok && exchange == "CZCE" => return unknown(),
        None => false,
    };
    const CZCE_FOK: &str = "不支持 advanced 为 \"FOK\"。郑商所期货品种不支持 FOK。";
    match request.price_type {
        PriceType::Best | PriceType::FiveLevel => {
            let name = if request.price_type == PriceType::Best {
                "BEST"
            } else {
                "FIVELEVEL"
            };
            if exchange != "CFFEX" {
                return invalid(format!(
                    "{symbol} 不支持 {name} 市价单，请修改 limit_price 参数。仅中金所支持 BEST / FIVELEVEL"
                ));
            }
            if fok {
                return invalid(format!(
                    "{symbol} 不支持 advanced 为 \"FOK\"。中金所不支持在指定 BEST / FIVELEVEL 的情况下使用 FOK 。"
                ));
            }
        }
        PriceType::Market => {
            if matches!(exchange, "CFFEX" | "SHFE" | "INE" | "SSE" | "SZSE") {
                return invalid(format!(
                    "{symbol} 不支持市价单，请使用 limit_price 参数指定价格。中金所、上期所、原油交易所、上交所、深交所不支持市价单。"
                ));
            }
            if exchange == "DCE" {
                match class {
                    None => return unknown(),
                    Some("OPTION" | "FUTURE_OPTION") => {
                        return invalid(format!(
                            "{symbol} 不支持市价单，请使用 limit_price 参数指定价格。大商所期权不支持市价单。"
                        ));
                    }
                    Some(_) => {}
                }
            }
            if czce_future_fok {
                return invalid(format!("{symbol} {CZCE_FOK}"));
            }
        }
        PriceType::Limit => {
            if czce_future_fok {
                return invalid(format!("{symbol} {CZCE_FOK}"));
            }
            let fak = request.time_condition == TimeCondition::Ioc && !fok;
            if fak && matches!(exchange, "SZSE" | "SSE") {
                match class {
                    None => return unknown(),
                    Some(c) if c.ends_with("OPTION") => {
                        return invalid(format!(
                            "{symbol} 不支持 advanced 为 \"FAK\"。上交所、深交所限价单不支持 FAK。"
                        ));
                    }
                    Some(_) => {}
                }
            }
        }
    }
    Ok(())
}

fn pending_order(account: &AccountKey, order_id: &OrderId, request: &OrderRequest) -> Order {
    let mut order = Order::placeholder(account.clone(), order_id.clone(), request.symbol.clone());
    order.direction = request.direction;
    order.offset = request.offset;
    order.offset_leg2 = request.offset_leg2;
    order.volume_orign = request.volume;
    order.volume_left = request.volume;
    order.price_type = request.price_type;
    order.limit_price = request.limit_price;
    order.time_condition = request.time_condition;
    order.volume_condition = request.volume_condition;
    order.status = OrderStatus::Pending;
    order.insert_date_time_ns = Some(0);
    order
}

pub(crate) fn capabilities(node: &Node<'_>) -> Result<Vec<(String, bool)>> {
    let mut out: Vec<(String, bool)> = match node.get("capabilities") {
        Some(Node::Obj(entries)) => entries
            .iter()
            .filter_map(|(k, v)| match v {
                Node::Bool(b) => Some((k.to_string(), *b)),
                _ => None,
            })
            .collect(),
        None | Some(_) => Vec::new(),
    };
    out.sort();
    Ok(out)
}

impl TradeBook {
    pub(crate) fn notify_identity(&self, source: &ConnectionSource) -> Option<(String, String)> {
        let ConnectionSource::Trade(key) = source else {
            return None;
        };
        let user = self.wire_user(key)?;
        let broker = match &*self.sources.get(key)?.account.setup {
            AccountSetup::Broker(b) => b.broker_id.clone(),
            AccountSetup::KqSim { .. } => KQ_BROKER.to_owned(),
            AccountSetup::LocalSim { .. } => return None,
        };
        Some((user, broker))
    }
}

#[derive(Clone, Debug)]
pub struct TradeLinkStatus {
    pub state: ConnectionState,
    pub generation: Option<ConnectionGeneration>,
    pub wire_user: Option<String>,
    pub server_trading_day: Option<TradingDay>,
    pub capabilities: Vec<(String, bool)>,
    pub baseline_installs: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OptionExtra {
    pub option_class: String,
    pub strike_price: Option<f64>,
    pub underlying_symbol: String,
    pub expire_rest_days: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccountGrant {
    Granted,
    NeedsGrant(String),
}

impl TqCore {
    pub fn set_auth_id(&mut self, auth_id: SecretString) {
        self.trade.auth_id = Some(auth_id);
    }

    pub fn account_grant(&self, account: &AccountKey) -> Result<AccountGrant> {
        let rights = self.market.rights();
        match &*self.trade.source(account)?.account.setup {
            AccountSetup::Broker(b) if !rights.has_account(b.login_id.as_str()) => {
                if b.auto_grant && !b.read_only {
                    Ok(AccountGrant::NeedsGrant(b.login_id.to_string()))
                } else {
                    Err(Error::PermissionDenied {
                        target: b.login_id.to_string(),
                        required: "账户授权".into(),
                    })
                }
            }
            AccountSetup::KqSim {
                number: Some(n), ..
            } if !rights.has_feature("tq_ma") => Err(Error::PermissionDenied {
                target: format!("快期模拟辅账户 {n:03}"),
                required: "tq_ma".into(),
            }),
            _ => Ok(AccountGrant::Granted),
        }
    }

    pub fn trade_link(&self, account: &AccountKey) -> Result<TradeLinkStatus> {
        self.trade.check_remote(account)?;
        let s = self.trade.source(account)?;
        let status = self.connection_status(&ConnectionSource::Trade(account.clone()))?;
        Ok(TradeLinkStatus {
            state: status.state,
            generation: status.generation,
            wire_user: s
                .wire_user
                .clone()
                .or_else(|| s.gated.then(|| self.trade.wire_user(account)).flatten()),
            server_trading_day: s
                .server_day
                .as_deref()
                .and_then(|d| d.parse::<i32>().ok())
                .and_then(|d| TradingDay::try_from(d).ok()),
            capabilities: s.capabilities.clone(),
            baseline_installs: s.baseline_installs,
        })
    }

    pub fn account_ready(&self, account: &AccountKey) -> Result<bool> {
        let s = self.trade.source(account)?;
        Ok(match self.sims.get(account) {
            Some(driver) => driver.state.ready,
            None => !s.gated || s.ready,
        })
    }

    pub fn all_accounts_ready(&self) -> bool {
        self.trade
            .sources
            .keys()
            .all(|k| self.account_ready(k).unwrap_or(false))
    }

    pub(crate) fn trade_opened(&mut self, key: &AccountKey, login: Vec<WirePacket>) {
        let source = ConnectionSource::Trade(key.clone());
        self.outbox.close_source(
            &source,
            None,
            true,
            &self.options,
            &mut self.diagnostics,
            &mut self.flow,
        );
        for packet in login {
            self.outbox.push(&source, EffectKind::Login, packet, None);
        }
        let next_seq = self.candidate.next_seq;
        let s = self.trade.source_mut(key);
        s.gated = true;
        s.ready = false;
        s.ready_pending = false;
        s.recovery = Some(TradeRecovery::new(next_seq));
        s.capabilities.clear();
        s.capabilities_version += 1;
        s.peek_pending = false;
    }

    pub(crate) fn trade_closed(
        &mut self,
        key: &AccountKey,
        generation: Option<ConnectionGeneration>,
    ) {
        let source = ConnectionSource::Trade(key.clone());
        self.outbox.close_source(
            &source,
            generation,
            true,
            &self.options,
            &mut self.diagnostics,
            &mut self.flow,
        );
        let s = self.trade.source_mut(key);
        s.ready = false;
        s.ready_pending = false;
        s.recovery = None;
        s.peek_pending = false;
        s.statements.clear();
        self.requests.trade_queries_closed(key);
    }

    pub(crate) fn trade_ready_installed(&mut self) {
        let installed: Vec<AccountKey> = self
            .trade
            .sources
            .iter()
            .filter(|(_, s)| s.ready_pending)
            .map(|(k, _)| k.clone())
            .collect();
        for key in installed {
            let s = self.trade.source_mut(&key);
            s.ready_pending = false;
            s.ready = true;
            s.baseline_installs += 1;
            self.diagnostics.baseline_installs += 1;
            let source = ConnectionSource::Trade(key);
            let link = self.links.entry(source.clone()).or_default();
            link.state = ConnectionState::Ready;
            link.last_failure = None;
            link.ever_ready = true;
            link.attempt = 0;
            self.push_event(source, ConnectionEvent::Ready);
        }
    }

    pub fn option_info(&self, symbol: &Symbol) -> Option<OptionExtra> {
        let q = self.published_quote(symbol)?;
        if !class_name(&q.ins_class).ends_with("OPTION") {
            return None;
        }
        Some(OptionExtra {
            option_class: q.option_class,
            strike_price: q.strike_price,
            underlying_symbol: q.underlying_symbol,
            expire_rest_days: q.expire_datetime_ns.and(q.expire_rest_days),
        })
    }

    pub fn extra_fields<T: LiveModel>(&self, value: &LiveRef<T>) -> Vec<(String, ExtraValue)> {
        value.extra_fields()
    }
}

#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub(crate) struct TradeRoute {
    pub(crate) broker_id: String,
    pub(crate) login: String,
    pub(crate) td_url: Option<String>,
    pub(crate) sm: bool,
}

#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
impl TqCore {
    pub(crate) fn trade_route(&self, account: &AccountKey) -> Result<TradeRoute> {
        let (login, _) = self.trade.login(account)?;
        Ok(match &*self.trade.source(account)?.account.setup {
            AccountSetup::Broker(b) => TradeRoute {
                broker_id: b.broker_id.clone(),
                login: login.to_string(),
                td_url: b.td_url.clone(),
                sm: b.sm,
            },
            AccountSetup::KqSim { td_url, .. } => TradeRoute {
                broker_id: KQ_BROKER.to_owned(),
                login: login.to_string(),
                td_url: td_url.clone(),
                sm: false,
            },
            AccountSetup::LocalSim { .. } => unreachable!("本地模拟账户没有交易连接"),
        })
    }

    pub(crate) fn describe_account(&self, account: &AccountKey) -> String {
        match self.trade_route(account) {
            Ok(r) => format!("{} {}", r.broker_id, r.login),
            Err(_) => account.to_string(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct TradeWire {
    pub aid: &'static str,
    pub user_id: String,
    pub order_id: OrderId,
    pub symbol: Option<Symbol>,
    pub direction: Option<Direction>,
    pub offset: Option<Offset>,
    pub offset_leg2: Option<Offset>,
    pub is_swap_order: bool,
    pub volume: Option<i64>,
    pub price_type: Option<PriceType>,
    pub limit_price: Option<f64>,
    pub time_condition: Option<TimeCondition>,
    pub volume_condition: Option<VolumeCondition>,
}

enum PreparedCommand {
    Insert(OrderRequest),
    Cancel(CancelOrder),
}

struct PreparedSlot(Arc<AtomicUsize>);

impl Drop for PreparedSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtomicOrdering::Relaxed);
    }
}

pub struct PreparedTrade {
    owner: u64,
    account: AccountKey,
    command: PreparedCommand,
    wire: TradeWire,
    generation: Option<ConnectionGeneration>,
    server_day: Option<String>,
    capabilities_version: u64,
    _slot: PreparedSlot,
}

impl PreparedTrade {
    pub fn account(&self) -> &AccountKey {
        &self.account
    }
    pub fn attempt(&self) -> TradeAttempt<'_> {
        match &self.command {
            PreparedCommand::Insert(order) => TradeAttempt::Insert {
                account: &self.account,
                order,
            },
            PreparedCommand::Cancel(cancel) => TradeAttempt::Cancel(cancel),
        }
    }
    pub fn wire(&self) -> &TradeWire {
        &self.wire
    }
}

pub struct TradeCommit {
    pub command: CommandId,
    pub order: Option<LiveRef<Order>>,
}

impl TqCore {
    pub fn prepare_insert(
        &mut self,
        account: &AccountKey,
        request: OrderRequest,
    ) -> Result<PreparedTrade> {
        self.ensure_open()?;
        let kind = self.trade.source(account)?.account.kind();
        check_structure(&request)?;
        let symbol = request.symbol.clone();
        match (kind, symbol.exchange_id()) {
            (AccountKind::Broker, "KQ") => {
                let AccountSetup::Broker(b) = &*self.trade.source(account)?.account.setup else {
                    unreachable!("上面已匹配")
                };
                return invalid(format!(
                    "账户 {}, {} 不支持交易合约 {symbol}。",
                    b.broker_id, b.login_id
                ));
            }
            (AccountKind::KqSim, "SSE" | "SZSE") if symbol.instrument_id().len() == 6 => {
                return invalid("快期模拟暂不支持股票交易，股票交易请使用 TqKqStock。");
            }
            _ => {}
        }
        if self.options.metadata_mode == MetadataMode::Query {
            if !self.has_info(&symbol) {
                self.market.ensure_meta(&symbol, false)?;
                self.market.metadata_readiness(&symbol)?;
                return invalid(format!("合约信息未就绪：{symbol}"));
            }
            self.market.rights().check_trade(&symbol)?;
        }
        let class = self.effective_class(&symbol);
        let class = class.as_ref().map(class_name).filter(|c| !c.is_empty());
        let source = self.trade.source(account)?;
        let combine_supported = kind != AccountKind::LocalSim
            && source
                .capabilities
                .iter()
                .any(|(k, v)| k == "shfe_ine_combination" && *v);
        check_with_quote(&request, class, combine_supported)?;
        let order_id = match &request.order_id {
            Some(id) => id.clone(),
            None => {
                self.insert_seq += 1;
                OrderId::from(format!(
                    "TQRS_insert_{}_{}",
                    self.options.session_nonce, self.insert_seq
                ))
            }
        };
        let wire = TradeWire {
            aid: "insert_order",
            user_id: self.wire_user_of(account)?,
            order_id: order_id.clone(),
            symbol: Some(symbol),
            direction: Some(request.direction),
            offset: Some(request.offset),
            offset_leg2: request.offset_leg2,
            is_swap_order: request.is_swap_order,
            volume: Some(request.volume),
            price_type: Some(request.price_type),
            limit_price: request.limit_price,
            time_condition: Some(request.time_condition),
            volume_condition: Some(request.volume_condition),
        };
        self.prepared_trade(
            account,
            PreparedCommand::Insert(request.with_order_id(order_id)),
            wire,
        )
    }

    pub fn prepare_cancel(&mut self, cancel: &CancelOrder) -> Result<PreparedTrade> {
        self.ensure_open()?;
        self.trade.check_registered(&cancel.account)?;
        if cancel.order_id.as_str().is_empty() {
            return invalid("撤单的 order_id 不能为空");
        }
        let symbol = self.published_order_symbol(&cancel.account, &cancel.order_id);
        let wire = TradeWire {
            aid: "cancel_order",
            user_id: self.wire_user_of(&cancel.account)?,
            order_id: cancel.order_id.clone(),
            symbol,
            direction: None,
            offset: None,
            offset_leg2: None,
            is_swap_order: false,
            volume: None,
            price_type: None,
            limit_price: None,
            time_condition: None,
            volume_condition: None,
        };
        self.prepared_trade(
            &cancel.account,
            PreparedCommand::Cancel(cancel.clone()),
            wire,
        )
    }

    fn prepared_trade(
        &self,
        account: &AccountKey,
        command: PreparedCommand,
        wire: TradeWire,
    ) -> Result<PreparedTrade> {
        self.trade.check_writable(account)?;
        if self.prepared.fetch_add(1, AtomicOrdering::Relaxed) >= self.options.max_prepared_trades {
            self.prepared.fetch_sub(1, AtomicOrdering::Relaxed);
            return Err(Error::ResourceExhausted(format!(
                "未提交的交易凭证已有 {} 个",
                self.options.max_prepared_trades
            )));
        }
        let slot = PreparedSlot(self.prepared.clone());
        let s = self.trade.source(account)?;
        Ok(PreparedTrade {
            owner: self.owner,
            account: account.clone(),
            command,
            wire,
            generation: self.open_generation(account),
            server_day: s.server_day.clone(),
            capabilities_version: s.capabilities_version,
            _slot: slot,
        })
    }

    pub fn commit_trade(&mut self, prepared: PreparedTrade) -> Result<TradeCommit> {
        if prepared.owner != self.owner {
            return invalid("交易凭证不属于这个会话");
        }
        self.ensure_open()?;
        let account = prepared.account.clone();
        let local = self.sims.contains_key(&account);
        if !local {
            let s = self.trade.source(&account)?;
            if s.server_day != prepared.server_day
                || s.capabilities_version != prepared.capabilities_version
            {
                return invalid("准备之后服务端交易日或账户能力发生了变化，请重新准备");
            }
        }
        let source = ConnectionSource::Trade(account.clone());
        let packet = (!local).then(|| trade_packet(&prepared.wire));
        if let Some(packet) = &packet
            && self
                .outbox
                .would_exceed(&self.options, packet.as_bytes().len())
        {
            return Err(Error::ResourceExhausted("Outbox 已满".into()));
        }
        self.run_guards(prepared.attempt())?;
        let (action, order) = match &prepared.command {
            PreparedCommand::Insert(order) => {
                let order_id = order.order_id.clone().expect("准备时已确定");
                let action = ClientAction::InsertOrder {
                    account: account.clone(),
                    order_id,
                };
                (action, Some(order))
            }
            PreparedCommand::Cancel(cancel) => {
                let action = ClientAction::CancelOrder {
                    account: account.clone(),
                    order_id: cancel.order_id.clone(),
                };
                (action, None)
            }
        };
        let generation = prepared.generation.unwrap_or(ConnectionGeneration::INITIAL);
        let stage = if local {
            OutboundStage::Written
        } else {
            OutboundStage::Queued
        };
        if local {
            self.queue_sim(&account, &prepared.command)?;
        }
        let command = self.outbox.new_command(
            action,
            &source,
            generation,
            stage,
            &self.options,
            &mut self.diagnostics,
            &mut self.flow,
        );
        if let Some(packet) = packet {
            self.outbox
                .push(&source, EffectKind::Command, packet, Some(command));
        }
        let order = order.map(|o| self.install_pending(&account, o));
        Ok(TradeCommit { command, order })
    }

    pub fn abort_trade(&mut self, prepared: PreparedTrade) {
        drop(prepared);
    }

    pub fn insert_order(
        &mut self,
        account: &AccountKey,
        request: OrderRequest,
    ) -> Result<LiveRef<Order>> {
        let prepared = self.prepare_insert(account, request)?;
        let commit = self.commit_trade(prepared)?;
        Ok(commit.order.expect("下单总有委托"))
    }

    pub fn cancel_order(&mut self, cancel: &CancelOrder) -> Result<CommandId> {
        let prepared = self.prepare_cancel(cancel)?;
        Ok(self.commit_trade(prepared)?.command)
    }

    pub fn set_exchange_risk(
        &mut self,
        account: &AccountKey,
        update: ExchangeRiskUpdate,
    ) -> Result<CommandId> {
        self.ensure_open()?;
        let s = self.trade.source(account)?;
        self.trade.check_writable(account)?;
        let exchange = update.exchange_id.clone();
        if !matches!(exchange.as_str(), "SSE" | "SZSE") {
            return invalid(format!(
                "{exchange} 不支持设置风控规则，只有 SSE，SZSE 支持"
            ));
        }
        if s.account.kind() != AccountKind::Broker {
            return invalid("模拟账户不支持设置风控规则");
        }
        let generation = self.open_generation(account);
        let packet = risk_packet(&self.wire_user_of(account)?, &update);
        if self
            .outbox
            .would_exceed(&self.options, packet.as_bytes().len())
        {
            return Err(Error::ResourceExhausted("Outbox 已满".into()));
        }
        let source = ConnectionSource::Trade(account.clone());
        let action = ClientAction::SetExchangeRisk {
            account: account.clone(),
            exchange_id: exchange,
        };
        let command = self.outbox.new_command(
            action,
            &source,
            generation.unwrap_or(ConnectionGeneration::INITIAL),
            OutboundStage::Queued,
            &self.options,
            &mut self.diagnostics,
            &mut self.flow,
        );
        self.outbox
            .push(&source, EffectKind::Command, packet, Some(command));
        Ok(command)
    }

    pub fn exchange_risk_applied(
        &self,
        account: &AccountKey,
        update: &ExchangeRiskUpdate,
    ) -> Result<bool> {
        self.trade.check_registered(account)?;
        let key = (account.clone(), update.exchange_id.clone());
        let Some(rule) = self
            .tables
            .exchange_risks
            .entries
            .get(&key)
            .map(|p| p.cell.load())
            .filter(|i| i.present)
        else {
            return Ok(false);
        };
        let r = &rule.value;
        let int = |want: Option<i64>, have: Option<i64>| want.is_none_or(|w| have == Some(w));
        let float = |want: Option<f64>, have: Option<f64>| want.is_none_or(|w| have == Some(w));
        Ok(r.enable == Some(update.enable)
            && int(update.count_limit, r.self_trade.count_limit)
            && int(
                update.insert_order_count_limit,
                r.frequent_cancellation.insert_order_count_limit,
            )
            && int(
                update.cancel_order_count_limit,
                r.frequent_cancellation.cancel_order_count_limit,
            )
            && float(
                update.cancel_order_percent_limit,
                r.frequent_cancellation.cancel_order_percent_limit,
            )
            && int(
                update.trade_units_limit,
                r.trade_position_ratio.trade_units_limit,
            )
            && float(
                update.trade_position_ratio_limit,
                r.trade_position_ratio.trade_position_ratio_limit,
            ))
    }

    pub fn exchange_risk(
        &mut self,
        account: &AccountKey,
        exchange: &ExchangeId,
    ) -> Result<LiveRef<ExchangeRiskRule>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), exchange.clone());
        let cell = getter_cell(
            &mut self.tables.exchange_risks,
            &self.candidate.exchange_risks,
            &key,
            || ExchangeRiskRule::placeholder(account.clone(), exchange.clone()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn symbol_risk(
        &mut self,
        account: &AccountKey,
        symbol: &Symbol,
    ) -> Result<LiveRef<SymbolRiskState>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let key = (account.clone(), symbol.clone());
        let cell = getter_cell(
            &mut self.tables.symbol_risks,
            &self.candidate.symbol_risks,
            &key,
            || SymbolRiskState::placeholder(account.clone(), symbol.clone()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn recent_notifications(&self) -> RecentNotifies {
        RecentNotifies {
            items: self.notify.recent(),
            truncated: self.notify.truncated,
        }
    }

    fn open_generation(&self, account: &AccountKey) -> Option<ConnectionGeneration> {
        self.links
            .get(&ConnectionSource::Trade(account.clone()))
            .and_then(|l| l.open)
    }

    pub fn wire_user_of(&self, account: &AccountKey) -> Result<String> {
        if let Some(driver) = self.sims.get(account) {
            return Ok(driver.ledger.account_id().to_owned());
        }
        Ok(self.trade.login(account)?.0.to_string())
    }

    fn published_order_symbol(&self, account: &AccountKey, order_id: &OrderId) -> Option<Symbol> {
        let key = (account.clone(), order_id.clone());
        let image = self.tables.orders.entries.get(&key)?.cell.load();
        image.present.then(|| image.value.symbol.clone())
    }

    fn queue_sim(&mut self, account: &AccountKey, command: &PreparedCommand) -> Result<()> {
        match command {
            PreparedCommand::Insert(request) => {
                let symbol = request.symbol.clone();
                let has_info = self.has_info(&symbol);
                if self.sims[account].entry(&symbol).is_none() {
                    self.market.want_quote(&symbol, has_info)?;
                }
                let driver = self.sims.get_mut(account).expect("调用方已确认");
                driver.join(&symbol);
                let input = SimOrderInput {
                    order_id: request.order_id.clone().expect("准备时已确定"),
                    user_id: driver.ledger.account_id().to_owned(),
                    request: request.clone(),
                };
                driver
                    .entry_mut(&symbol)
                    .expect("刚加入")
                    .queue
                    .push_back(SimCommand::Insert(input));
            }
            PreparedCommand::Cancel(cancel) => {
                let driver = self.sims.get_mut(account).expect("调用方已确认");
                if let Some(symbol) = driver.order_symbol(&cancel.order_id) {
                    driver
                        .entry_mut(&symbol)
                        .expect("刚找到")
                        .queue
                        .push_back(SimCommand::Cancel(cancel.order_id.clone()));
                }
            }
        }
        Ok(())
    }

    fn install_pending(&mut self, account: &AccountKey, request: &OrderRequest) -> LiveRef<Order> {
        let order_id = request.order_id.clone().expect("准备时已确定");
        let key = (account.clone(), order_id.clone());
        let symbol = request.symbol.clone();
        let cell = getter_cell(
            &mut self.tables.orders,
            &self.candidate.orders,
            &key,
            || Order::placeholder(account.clone(), order_id.clone(), symbol),
        );
        if cell.load().present {
            return LiveRef::new(cell);
        }
        let order = pending_order(account, &order_id, request);
        cell.publish(Arc::new(CellImage::plain(
            order,
            true,
            self.last_update,
            FieldMask::EMPTY,
        )));
        let published = self.tables.orders.entries.get_mut(&key).expect("刚登记");
        published.incarnation += 1;
        published.seq = self.candidate.next_seq;
        self.candidate.next_seq += 1;
        let seq = published.seq;
        if let Some(set) = self.sets.orders.get(account) {
            set.shift(
                None,
                Some((seq, order_id.to_string(), LiveRef::new(cell.clone()))),
            );
        }
        self.tables
            .alive_orders
            .entry((account.clone(), request.symbol.clone()))
            .or_default()
            .push((seq, order_id));
        LiveRef::new(cell)
    }

    fn effective_class(&self, symbol: &Symbol) -> Option<crate::model::InstrumentClass> {
        match self.candidate.quotes.entries.get(symbol) {
            Some(staged) => Some(staged.value.ins_class.clone()),
            None => self
                .tables
                .quotes
                .entries
                .get(symbol)
                .map(|p| p.cell.load().value.ins_class.clone()),
        }
    }
}

fn trade_packet(wire: &TradeWire) -> WirePacket {
    let mut pack = serde_json::json!({
        "aid": wire.aid,
        "user_id": wire.user_id,
        "order_id": wire.order_id.as_str(),
    });
    if wire.aid == "insert_order" {
        let symbol = wire.symbol.as_ref().expect("下单总有合约");
        pack["exchange_id"] = symbol.exchange_id().into();
        pack["instrument_id"] = symbol.instrument_id().into();
        pack["direction"] = wire_name(DIRECTION, wire.direction.expect("下单")).into();
        pack["offset"] = wire_name(OFFSET, wire.offset.expect("下单")).into();
        pack["volume"] = wire.volume.expect("下单").into();
        pack["price_type"] = wire_name(PRICE_TYPE, wire.price_type.expect("下单")).into();
        pack["time_condition"] =
            wire_name(TIME_CONDITION, wire.time_condition.expect("下单")).into();
        pack["volume_condition"] =
            wire_name(VOLUME_CONDITION, wire.volume_condition.expect("下单")).into();
        if let Some(price) = wire.limit_price {
            pack["limit_price"] = price.into();
        }
        if wire.is_swap_order {
            pack["is_swap_order"] = true.into();
        }
        if let Some(leg2) = wire.offset_leg2 {
            pack["offset_leg2"] = wire_name(OFFSET, leg2).into();
        }
    }
    json_packet(&pack)
}

fn risk_packet(user_id: &str, update: &ExchangeRiskUpdate) -> WirePacket {
    let mut self_trade = serde_json::Map::new();
    let mut frequent = serde_json::Map::new();
    let mut ratio = serde_json::Map::new();
    if let Some(v) = update.count_limit {
        self_trade.insert("count_limit".into(), v.into());
    }
    if let Some(v) = update.insert_order_count_limit {
        frequent.insert("insert_order_count_limit".into(), v.into());
    }
    if let Some(v) = update.cancel_order_count_limit {
        frequent.insert("cancel_order_count_limit".into(), v.into());
    }
    if let Some(v) = update.cancel_order_percent_limit {
        frequent.insert("cancel_order_percent_limit".into(), v.into());
    }
    if let Some(v) = update.trade_units_limit {
        ratio.insert("trade_units_limit".into(), v.into());
    }
    if let Some(v) = update.trade_position_ratio_limit {
        ratio.insert("trade_position_ratio_limit".into(), v.into());
    }
    json_packet(&serde_json::json!({
        "aid": "set_risk_management_rule",
        "user_id": user_id,
        "exchange_id": update.exchange_id.as_str(),
        "enable": update.enable,
        "self_trade": self_trade,
        "frequent_cancellation": frequent,
        "trade_position_ratio": ratio,
    }))
}

pub struct RecentNotifies {
    pub items: Vec<PublishedNotify>,
    pub truncated: bool,
}

type StateImages = (
    Vec<Arc<CellImage<Order>>>,
    Vec<Arc<CellImage<Trade>>>,
    Vec<Arc<CellImage<Position>>>,
);

impl TqCore {
    fn state_images(&self) -> StateImages {
        fn present<K, T>(table: &Table<K, T>, mine: impl Fn(&K) -> bool) -> Vec<Arc<CellImage<T>>> {
            table
                .entries
                .iter()
                .filter(|(k, _)| mine(k))
                .map(|(_, p)| p.cell.load())
                .filter(|i| i.present)
                .collect()
        }
        (
            present(&self.tables.orders, |_| true),
            present(&self.tables.trades, |_| true),
            present(&self.tables.positions, |_| true),
        )
    }

    fn guard_context<'a>(&self, images: &'a StateImages) -> Result<RiskContext<'a>> {
        let (Some(trading_day), Some(clock)) = (self.pulse_clock().trading_day, self.clock) else {
            return invalid("本地风控需要宿主注入的时钟");
        };
        let (orders, trades, positions) = images;
        Ok(RiskContext {
            trading_day,
            monotonic_ns: clock.monotonic_ns,
            state: TradeStateView {
                orders,
                trades,
                positions,
            },
        })
    }

    fn run_guards(&mut self, attempt: TradeAttempt<'_>) -> Result<()> {
        if self.guards.list.is_empty() {
            return Ok(());
        }
        let images = self.state_images();
        let context = self.guard_context(&images)?;
        self.guards.run(attempt, &context)
    }

    pub fn add_guard(&mut self, mut guard: Box<dyn OrderGuard>) -> Result<GuardId> {
        self.ensure_open()?;
        guard.attached(&self.guard_context(&self.state_images())?);
        Ok(self.guards.add(guard))
    }

    pub fn remove_guard(&mut self, id: GuardId) -> Option<Box<dyn OrderGuard>> {
        self.guards.remove(id)
    }

    pub(crate) fn check_guard_day(&mut self, day: TradingDay) {
        match self.guards.day.replace(day) {
            Some(previous) if previous != day => {
                for (_, guard) in &mut self.guards.list {
                    guard.trading_day_changed(day);
                }
            }
            _ => {}
        }
    }
}

pub struct LiveSet<T: SetMember> {
    inner: Arc<SetInner<T>>,
}

struct SetInner<T> {
    account: AccountKey,
    members: RwLock<Vec<Member<T>>>,
}

type Member<T> = (u64, String, LiveRef<T>);

impl<T: SetMember> Clone for LiveSet<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: SetMember> LiveSet<T> {
    fn new(account: AccountKey) -> Self {
        Self {
            inner: Arc::new(SetInner {
                account,
                members: RwLock::new(Vec::new()),
            }),
        }
    }
    pub fn account(&self) -> &AccountKey {
        &self.inner.account
    }
    pub fn len(&self) -> usize {
        self.read().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn members(&self) -> Vec<(String, LiveRef<T>)> {
        self.read()
            .iter()
            .map(|(_, k, r)| (k.clone(), r.clone()))
            .collect()
    }
    pub fn members_after(&self, seq: Option<u64>) -> Vec<(u64, String, LiveRef<T>)> {
        let members = self.read();
        let at = seq.map_or(0, |seq| members.partition_point(|(s, _, _)| *s <= seq));
        members[at..].to_vec()
    }
    pub fn is_same(&self, other: &LiveSet<T>) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Vec<Member<T>>> {
        self.inner
            .members
            .read()
            .expect("集合只在核心里改写，改写中不会 panic")
    }
    fn store(&self, members: Vec<Member<T>>) {
        *self.inner.members.write().expect("同上") = members;
    }
    fn shift(&self, old: Option<u64>, new: Option<Member<T>>) {
        let mut members = self.inner.members.write().expect("同上");
        if let Some(seq) = old {
            let at = members.partition_point(|m| m.0 < seq);
            debug_assert_eq!(members.get(at).map(|m| m.0), Some(seq));
            members.remove(at);
        }
        if let Some(member) = new {
            let at = members.partition_point(|m| m.0 < member.0);
            members.insert(at, member);
        }
    }
}

pub struct SetChange<T: SetMember> {
    pub added: Vec<(String, LiveRef<T>)>,
    pub removed: Vec<(String, VersionRef<T>)>,
    pub updated: Vec<(String, LiveRef<T>)>,
}

impl DataPulse {
    pub fn set_changed<T: SetMember>(&self, set: &LiveSet<T>) -> bool {
        self.set_change(set).is_some()
    }

    pub fn set_change<T: SetMember>(&self, set: &LiveSet<T>) -> Option<SetChange<T>> {
        let mut change = SetChange {
            added: Vec::new(),
            removed: Vec::new(),
            updated: Vec::new(),
        };
        for c in self.changes() {
            let Some(v) = T::version_of(c) else {
                continue;
            };
            let (account, key) = v.value().member_of();
            if account != set.account() {
                continue;
            }
            let image = v.image();
            if image.died {
                let tombstone = if image.present {
                    let blank = CellImage::plain(
                        v.value().tombstone(),
                        false,
                        image.update,
                        FieldMask::EMPTY,
                    );
                    VersionRef::new(v.live().clone(), Arc::new(blank))
                } else {
                    v.clone()
                };
                change.removed.push((key.clone(), tombstone));
            }
            if image.born {
                change.added.push((key, v.live().clone()));
            } else if !image.died {
                change.updated.push((key, v.live().clone()));
            }
        }
        let empty =
            change.added.is_empty() && change.removed.is_empty() && change.updated.is_empty();
        (!empty).then_some(change)
    }

    pub fn extra_changed<T: LiveModel>(&self, value: &LiveRef<T>) -> Vec<String> {
        self.version_of(value)
            .map(|v| v.image().extra_changed.to_vec())
            .unwrap_or_default()
    }

    pub fn notifications(&self) -> impl Iterator<Item = (&ConnectionSource, &Arc<Notify>)> + '_ {
        self.changes().iter().filter_map(|c| match c {
            DataChange::Notify { source, value } => Some((source, value)),
            _ => None,
        })
    }
}

#[derive(Default)]
pub(crate) struct Sets {
    positions: BTreeMap<AccountKey, LiveSet<Position>>,
    orders: BTreeMap<AccountKey, LiveSet<Order>>,
    trades: BTreeMap<AccountKey, LiveSet<Trade>>,
    exchange_risks: BTreeMap<AccountKey, LiveSet<ExchangeRiskRule>>,
    symbol_risks: BTreeMap<AccountKey, LiveSet<SymbolRiskState>>,
}

fn members_of<K, T: SetMember>(table: &Table<K, T>, mine: impl Fn(&K) -> bool) -> Vec<Member<T>> {
    let mut found: Vec<Member<T>> = table
        .entries
        .iter()
        .filter(|(k, _)| mine(k))
        .filter_map(|(_, p)| {
            let image = p.cell.load();
            image.present.then(|| {
                (
                    p.seq,
                    image.value.member_of().1,
                    LiveRef::new(p.cell.clone()),
                )
            })
        })
        .collect();
    found.sort_by_key(|f| f.0);
    found
}

pub(crate) struct SetMoves {
    positions: Vec<(PositionKeyOf, Option<u64>)>,
    orders: Vec<(OrderKeyOf, Option<u64>)>,
    trades: Vec<(TradeKeyOf, Option<u64>)>,
    exchange_risks: Vec<(ExchangeRiskKeyOf, Option<u64>)>,
    symbol_risks: Vec<(SymbolRiskKeyOf, Option<u64>)>,
}

fn member_seq<K: Eq + Hash, T>(table: &Table<K, T>, key: &K) -> Option<u64> {
    table
        .entries
        .get(key)
        .filter(|p| p.cell.load().present)
        .map(|p| p.seq)
}

fn moves_before<X: Ord + Clone + Hash, T: SetMember>(
    sets: &BTreeMap<AccountKey, LiveSet<T>>,
    staged: &Overlay<(AccountKey, X), T>,
    table: &Table<(AccountKey, X), T>,
) -> Vec<((AccountKey, X), Option<u64>)> {
    staged
        .entries
        .keys()
        .filter(|k| sets.contains_key(&k.0))
        .map(|k| (k.clone(), member_seq(table, k)))
        .collect()
}

fn moves_after<X: Eq + Hash, T: SetMember>(
    sets: &BTreeMap<AccountKey, LiveSet<T>>,
    moves: Vec<((AccountKey, X), Option<u64>)>,
    table: &Table<(AccountKey, X), T>,
) {
    for (key, old) in moves {
        let new = member_seq(table, &key);
        if new == old {
            continue;
        }
        let p = &table.entries[&key];
        let member = new.map(|seq| {
            let key = p.cell.load().value.member_of().1;
            (seq, key, LiveRef::new(p.cell.clone()))
        });
        sets[&key.0].shift(old, member);
    }
}

impl Sets {
    pub(crate) fn before_install(&self, candidate: &Layer, tables: &Tables) -> SetMoves {
        SetMoves {
            positions: moves_before(&self.positions, &candidate.positions, &tables.positions),
            orders: moves_before(&self.orders, &candidate.orders, &tables.orders),
            trades: moves_before(&self.trades, &candidate.trades, &tables.trades),
            exchange_risks: moves_before(
                &self.exchange_risks,
                &candidate.exchange_risks,
                &tables.exchange_risks,
            ),
            symbol_risks: moves_before(
                &self.symbol_risks,
                &candidate.symbol_risks,
                &tables.symbol_risks,
            ),
        }
    }

    pub(crate) fn after_install(&self, moves: SetMoves, tables: &Tables) {
        moves_after(&self.positions, moves.positions, &tables.positions);
        moves_after(&self.orders, moves.orders, &tables.orders);
        moves_after(&self.trades, moves.trades, &tables.trades);
        moves_after(
            &self.exchange_risks,
            moves.exchange_risks,
            &tables.exchange_risks,
        );
        moves_after(&self.symbol_risks, moves.symbol_risks, &tables.symbol_risks);
    }
}

impl TqCore {
    fn refresh_sets(&mut self) {
        let t = &self.tables;
        for (a, set) in &self.sets.positions {
            set.store(members_of(&t.positions, |k| k.0 == *a));
        }
        for (a, set) in &self.sets.orders {
            set.store(members_of(&t.orders, |k| k.0 == *a));
        }
        for (a, set) in &self.sets.trades {
            set.store(members_of(&t.trades, |k| k.0 == *a));
        }
        for (a, set) in &self.sets.exchange_risks {
            set.store(members_of(&t.exchange_risks, |k| k.0 == *a));
        }
        for (a, set) in &self.sets.symbol_risks {
            set.store(members_of(&t.symbol_risks, |k| k.0 == *a));
        }
    }

    fn live_set<T: SetMember>(
        &mut self,
        account: &AccountKey,
        pick: fn(&mut Sets) -> &mut BTreeMap<AccountKey, LiveSet<T>>,
    ) -> Result<LiveSet<T>> {
        self.ensure_open()?;
        self.trade.check_registered(account)?;
        let sets = pick(&mut self.sets);
        if let Some(set) = sets.get(account) {
            return Ok(set.clone());
        }
        let set = LiveSet::new(account.clone());
        sets.insert(account.clone(), set.clone());
        self.refresh_sets();
        Ok(set)
    }

    pub fn positions(&mut self, account: &AccountKey) -> Result<LiveSet<Position>> {
        self.live_set(account, |s| &mut s.positions)
    }
    pub fn orders(&mut self, account: &AccountKey) -> Result<LiveSet<Order>> {
        self.live_set(account, |s| &mut s.orders)
    }
    pub fn trades(&mut self, account: &AccountKey) -> Result<LiveSet<Trade>> {
        self.live_set(account, |s| &mut s.trades)
    }
    pub fn exchange_risks(&mut self, account: &AccountKey) -> Result<LiveSet<ExchangeRiskRule>> {
        self.live_set(account, |s| &mut s.exchange_risks)
    }
    pub fn symbol_risks(&mut self, account: &AccountKey) -> Result<LiveSet<SymbolRiskState>> {
        self.live_set(account, |s| &mut s.symbol_risks)
    }

    pub fn trades_of_order(
        &self,
        account: &AccountKey,
        order_id: &OrderId,
    ) -> Result<Vec<LiveRef<Trade>>> {
        self.trade.check_registered(account)?;
        Ok(members_of(&self.tables.trades, |k| k.0 == *account)
            .into_iter()
            .filter(|(_, _, t)| t.with(|t| t.order_id == *order_id))
            .map(|(_, _, t)| t)
            .collect())
    }

    pub fn alive_orders_of(
        &self,
        account: &AccountKey,
        symbol: &Symbol,
    ) -> Result<Vec<LiveRef<Order>>> {
        self.trade.check_registered(account)?;
        let key = (account.clone(), symbol.clone());
        let Some(alive) = self.tables.alive_orders.get(&key) else {
            return Ok(Vec::new());
        };
        Ok(alive
            .iter()
            .map(|(_, id)| {
                let p = &self.tables.orders.entries[&(account.clone(), id.clone())];
                LiveRef::new(p.cell.clone())
            })
            .collect())
    }
}

#[derive(Clone, Debug)]
pub struct OrderPreviewRequest {
    pub account: AccountKey,
    pub symbol: Symbol,
    pub direction: Direction,
    pub offset: Offset,
    pub volume: i64,
    pub limit_price: f64,
}

impl OrderPreviewRequest {
    pub fn margin_probe(account: AccountKey, symbol: Symbol, direction: Direction) -> Self {
        Self {
            account,
            symbol,
            direction,
            offset: Offset::Open,
            volume: 1,
            limit_price: 0.0,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct OrderPreview {
    pub symbol: Symbol,
    pub direction: Direction,
    pub pre_margin: Option<f64>,
    pub max_order_volume: Option<i64>,
}

pub(crate) struct PreviewState {
    pub(crate) account: AccountKey,
    pub(crate) wire_id: String,
    request: OrderPreviewRequest,
    packet: serde_json::Value,
    pub(crate) sent: bool,
}

impl PreviewState {
    pub(crate) fn clear_packet(&self) -> WirePacket {
        let mut pack = self.packet.clone();
        pack["instrument_id"] = "".into();
        json_packet(&pack)
    }
}

const PREVIEW_KEYS: &[&str] = &[
    "direction",
    "exchange_id",
    "hedge_flag",
    "insert_date_time",
    "instrument_id",
    "limit_price",
    "max_order_volume",
    "offset",
    "order_id",
    "pre_margin",
    "price_type",
    "time_condition",
    "user_id",
    "volume_condition",
    "volume_orign",
];

impl TqCore {
    pub fn begin_preview(&mut self, request: OrderPreviewRequest) -> Result<RequestId> {
        self.ensure_open()?;
        let account = request.account.clone();
        self.trade.check_remote(&account)?;
        self.trade.check_writable(&account)?;
        if !self.account_ready(&account)? {
            return Err(Error::Connection(format!("账户 {account} 尚未就绪")));
        }
        if self.market.metadata_readiness(&request.symbol)? != Readiness::Ready {
            return invalid(format!("{} 的合约信息尚未就绪", request.symbol));
        }
        if request.volume <= 0 || !request.limit_price.is_finite() {
            return invalid("预估的数量应大于 0，价格应为有限数");
        }
        if self.requests.pending() >= self.options.max_pending_requests {
            return Err(Error::ResourceExhausted(format!(
                "在途请求已有 {} 个",
                self.options.max_pending_requests
            )));
        }
        let user = self
            .trade
            .wire_user(&account)
            .expect("就绪的远端账户有登录账号");
        let index = self.trade.source(&account)?.index;
        let id = self.requests.alloc();
        let wire_id = if self.options.preview_unique_ids {
            format!("TQRS_pre_{index}_{}", id.0)
        } else {
            format!("TQRS_pre_{index}")
        };
        let packet = serde_json::json!({
            "aid": "pre_insert_order",
            "user_id": user,
            "order_id": wire_id,
            "exchange_id": request.symbol.exchange_id(),
            "instrument_id": request.symbol.instrument_id(),
            "direction": wire_name(DIRECTION, request.direction),
            "offset": wire_name(OFFSET, request.offset),
            "limit_price": request.limit_price,
            "volume": request.volume,
            "price_type": "LIMIT",
            "volume_condition": "ANY",
            "time_condition": "GFD",
            "hedge_flag": "SPECULATION",
            "contingent_condition": "IMMEDIATELY",
        });
        let state = PreviewState {
            account,
            wire_id,
            request,
            packet,
            sent: false,
        };
        self.requests.entries.insert(id, Entry::preview(state));
        Ok(id)
    }

    pub fn take_preview(&mut self, id: RequestId) -> Result<OrderPreview> {
        match self.requests.take_ready(id, RequestKind::Preview)?.0 {
            Payload::Preview(p) => Ok(p),
            _ => unreachable!("种类已核对"),
        }
    }

    pub(crate) fn pump_previews(&mut self) {
        for (account, packet) in std::mem::take(&mut self.requests.preview_out) {
            self.outbox.push(
                &ConnectionSource::Trade(account),
                EffectKind::Query,
                packet,
                None,
            );
        }
        let mut busy: BTreeSet<AccountKey> = BTreeSet::new();
        let mut next: Vec<RequestId> = Vec::new();
        for (id, entry) in &self.requests.entries {
            let Some(p) = entry.preview.as_ref() else {
                continue;
            };
            if !matches!(entry.outcome, Outcome::Pending) || busy.contains(&p.account) {
                continue;
            }
            busy.insert(p.account.clone());
            if !p.sent {
                next.push(*id);
            }
        }
        for id in next {
            let p = self
                .requests
                .entries
                .get_mut(&id)
                .and_then(|e| e.preview.as_mut())
                .expect("刚找到");
            p.sent = true;
            let packet = json_packet(&p.packet);
            let source = ConnectionSource::Trade(p.account.clone());
            self.outbox.push(&source, EffectKind::Query, packet, None);
        }
    }

    pub(crate) fn apply_previews(&mut self, edits: Vec<(AccountKey, String, Node<'static>)>) {
        for (account, wire_id, node) in edits {
            let owner = self.requests.entries.iter_mut().find(|(_, e)| {
                matches!(e.outcome, Outcome::Pending)
                    && e.preview
                        .as_ref()
                        .is_some_and(|p| p.sent && p.account == account && p.wire_id == wire_id)
            });
            let Some(fields) = node.as_obj() else {
                continue;
            };
            let Some((id, entry)) = owner else {
                self.diagnostics.late_preview_replies += 1;
                continue;
            };
            let id = *id;
            let p = entry.preview.as_ref().expect("上面已确认");
            let text = |key: &str| node.get(key).and_then(Node::as_str);
            let request = &p.request;
            let matches = text("exchange_id") == Some(request.symbol.exchange_id())
                && text("instrument_id") == Some(request.symbol.instrument_id())
                && text("direction") == Some(wire_name(DIRECTION, request.direction));
            if !matches {
                self.diagnostics.late_preview_replies += 1;
                continue;
            }
            self.diagnostics.unknown_fields_skipped += fields
                .iter()
                .filter(|(k, _)| !PREVIEW_KEYS.contains(&k.as_ref()))
                .count() as u64;
            let number = |key: &str| node.get(key).and_then(|v| wire::number(v, key).ok());
            let Some(pre_margin) = number("pre_margin").filter(|m| *m > 0.0) else {
                continue;
            };
            let preview = OrderPreview {
                symbol: request.symbol.clone(),
                direction: request.direction,
                pre_margin: Some(pre_margin),
                max_order_volume: node
                    .get("max_order_volume")
                    .and_then(|v| wire::integer(v, "max_order_volume").ok()),
            };
            self.requests
                .finish(id, Outcome::Ready(Payload::Preview(preview)));
        }
    }
}

impl Entry {
    fn preview(state: PreviewState) -> Self {
        Entry {
            kind: RequestKind::Preview,
            source: Some(ConnectionSource::Trade(state.account.clone())),
            resent: false,
            resend: false,
            graphql: None,
            http: None,
            history: None,
            preview: Some(state),
            statement_day: None,
            outcome: Outcome::Pending,
        }
    }
}

impl TqCore {
    pub fn begin_settlement_info(
        &mut self,
        account: &AccountKey,
        day: TradingDay,
    ) -> Result<RequestId> {
        self.ensure_open()?;
        let source = self.trade.source(account)?;
        if self.backtest_status().is_ok() || source.account.kind() != AccountKind::Broker {
            return invalid("当前账户类型不支持查询结算单信息");
        }
        self.trade.check_writable(account)?;
        if !self.account_ready(account)? {
            return Err(Error::Connection("交易账户尚未就绪".into()));
        }
        if self.requests.pending() >= self.options.max_pending_requests {
            return Err(Error::ResourceExhausted("在途请求已达上限".into()));
        }
        let cached = source.statements.get(&day).cloned();
        let source = ConnectionSource::Trade(account.clone());
        let pending = self
            .requests
            .entries
            .values()
            .any(|e| e.waits_for_statement(&source, day));
        let id = self.requests.alloc();
        self.requests.entries.insert(
            id,
            Entry {
                kind: RequestKind::SettlementInfo,
                source: Some(source.clone()),
                statement_day: Some(day),
                resent: false,
                resend: false,
                graphql: None,
                http: None,
                history: None,
                preview: None,
                outcome: Outcome::Pending,
            },
        );
        if let Some(text) = cached {
            self.requests
                .finish(id, Outcome::Ready(Payload::SettlementInfo(text)));
        } else if !pending {
            let packet = json_packet(
                &serde_json::json!({"aid":"qry_settlement_info","trading_day":day.yyyymmdd()}),
            );
            self.outbox.push(&source, EffectKind::Query, packet, None);
        }
        Ok(id)
    }

    pub fn take_settlement_info(&mut self, id: RequestId) -> Result<Arc<str>> {
        match self.requests.take_ready(id, RequestKind::SettlementInfo)?.0 {
            Payload::SettlementInfo(text) => Ok(text),
            _ => unreachable!("已核对请求类型"),
        }
    }

    pub(crate) fn receive_statement(&mut self, key: &AccountKey, node: &Node<'_>) -> Result<()> {
        let Some(Node::Int(day)) = node.get("trading_day") else {
            return Ok(());
        };
        let Some(day) = i32::try_from(*day)
            .ok()
            .and_then(|d| TradingDay::try_from(d).ok())
        else {
            return Ok(());
        };
        let source = ConnectionSource::Trade(key.clone());
        let ids: Vec<_> = self
            .requests
            .entries
            .iter()
            .filter(|(_, e)| e.waits_for_statement(&source, day))
            .map(|(id, _)| *id)
            .collect();
        if ids.is_empty() {
            return Ok(());
        }
        if let Some(user) = node.get("user_name")
            && user.as_str() != self.trade.wire_user(key).as_deref()
        {
            return protocol("结算单来源账户不符");
        }
        let text: Arc<str> = match node.get("settlement_info") {
            None => Arc::from(""),
            Some(Node::Str(text)) => Arc::from(text.as_ref()),
            _ => return protocol("结算单正文应为字符串"),
        };
        let cache = &mut self.trade.source_mut(key).statements;
        if cache.len() < self.options.max_query_slots
            && text.len() + cache.values().map(|s| s.len()).sum::<usize>()
                <= self.options.max_query_slot_bytes
        {
            cache.insert(day, text.clone());
        }
        for id in ids {
            self.requests
                .finish(id, Outcome::Ready(Payload::SettlementInfo(text.clone())));
        }
        Ok(())
    }
}

impl Entry {
    fn waits_for_statement(&self, source: &ConnectionSource, day: TradingDay) -> bool {
        self.statement_day == Some(day)
            && self.source.as_ref() == Some(source)
            && matches!(self.outcome, Outcome::Pending)
    }
}
