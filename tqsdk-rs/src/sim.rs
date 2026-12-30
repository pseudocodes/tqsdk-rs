use std::collections::HashMap;

use crate::model::{
    AccountKey, Direction, ExchangeId, InstrumentClass, Offset, OrderId, OrderStatus, PriceType,
    Symbol, TimeCondition, TradingTime, VolumeCondition,
};
use crate::protocol::{
    DIRECTION, INSTRUMENT_CLASS, OFFSET, ORDER_STATUS, PRICE_TYPE, TIME_CONDITION, VOLUME_CONDITION,
};
use crate::trade::OrderRequest;

#[derive(Clone, Debug)]
pub struct SimQuote {
    pub symbol: Symbol,
    pub datetime_ns: Option<i64>,
    pub last_price: f64,
    pub ask_price1: f64,
    pub bid_price1: f64,
    pub ins_class: InstrumentClass,
    pub exchange_id: ExchangeId,
    pub product_id: String,
    pub price_tick: f64,
    pub volume_multiple: i64,
    pub trading_time: TradingTime,
    pub underlying_symbol: String,
    pub strike_price: f64,
    pub option_class: String,
    pub margin: Option<f64>,
    pub commission: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SimTime {
    pub current_datetime_ns: i64,
    pub mock_delay_ns: i64,
}

impl SimTime {
    fn trade_timestamp(self) -> i64 {
        self.current_datetime_ns + self.mock_delay_ns
    }
}

pub fn python_timestamp_ns(exact_ns: i64) -> i64 {
    let seconds = (exact_ns.div_euclid(1000)) as f64 / 1e6;
    (seconds * 1e6) as i64 * 1000
}

#[derive(Clone, Debug)]
pub struct SimOrderInput {
    pub order_id: OrderId,
    pub user_id: String,
    pub request: OrderRequest,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SimValue {
    Bool(bool),
    F64(f64),
    I64(i64),
    Str(String),
}

macro_rules! sim_record {
    ($(#[$m:meta])* $name:ident { $( $field:ident : $ty:ty => $conv:ident ),* $(,)? }) => {
        $(#[$m])*
        #[derive(Clone, Debug, PartialEq)]
        pub struct $name { $( pub $field: $ty, )* }
        impl $name {
            pub const KEYS: &'static [&'static str] = &[ $( stringify!($field), )* ];
            pub fn items(&self) -> Vec<(&'static str, SimValue)> {
                vec![ $( (stringify!($field), sim_record!(@conv $conv, self.$field)), )* ]
            }
        }
    };
    (@conv f, $v:expr) => { SimValue::F64($v) };
    (@conv i, $v:expr) => { SimValue::I64($v) };
    (@conv s, $v:expr) => { SimValue::Str($v.clone()) };
}

sim_record! {
    SimAccount {
        currency: String => s,
        pre_balance: f64 => f,
        static_balance: f64 => f,
        balance: f64 => f,
        available: f64 => f,
        float_profit: f64 => f,
        position_profit: f64 => f,
        close_profit: f64 => f,
        frozen_margin: f64 => f,
        margin: f64 => f,
        frozen_commission: f64 => f,
        commission: f64 => f,
        frozen_premium: f64 => f,
        premium: f64 => f,
        deposit: f64 => f,
        withdraw: f64 => f,
        risk_ratio: f64 => f,
        market_value: f64 => f,
        ctp_balance: f64 => f,
        ctp_available: f64 => f,
    }
}

sim_record! {
    SimPosition {
        exchange_id: String => s,
        instrument_id: String => s,
        pos_long_his: i64 => i,
        pos_long_today: i64 => i,
        pos_short_his: i64 => i,
        pos_short_today: i64 => i,
        volume_long_today: i64 => i,
        volume_long_his: i64 => i,
        volume_long: i64 => i,
        volume_long_frozen_today: i64 => i,
        volume_long_frozen_his: i64 => i,
        volume_long_frozen: i64 => i,
        volume_short_today: i64 => i,
        volume_short_his: i64 => i,
        volume_short: i64 => i,
        volume_short_frozen_today: i64 => i,
        volume_short_frozen_his: i64 => i,
        volume_short_frozen: i64 => i,
        open_price_long: f64 => f,
        open_price_short: f64 => f,
        open_cost_long: f64 => f,
        open_cost_short: f64 => f,
        position_price_long: f64 => f,
        position_price_short: f64 => f,
        position_cost_long: f64 => f,
        position_cost_short: f64 => f,
        float_profit_long: f64 => f,
        float_profit_short: f64 => f,
        float_profit: f64 => f,
        position_profit_long: f64 => f,
        position_profit_short: f64 => f,
        position_profit: f64 => f,
        margin_long: f64 => f,
        margin_short: f64 => f,
        margin: f64 => f,
        last_price: f64 => f,
        underlying_last_price: f64 => f,
        market_value_long: f64 => f,
        market_value_short: f64 => f,
        market_value: f64 => f,
        future_margin: f64 => f,
    }
}

sim_record! {
    SimTrade {
        user_id: String => s,
        order_id: String => s,
        trade_id: String => s,
        exchange_trade_id: String => s,
        exchange_id: String => s,
        instrument_id: String => s,
        direction: String => s,
        offset: String => s,
        price: f64 => f,
        volume: i64 => i,
        trade_date_time: i64 => i,
        commission: f64 => f,
    }
}

impl SimPosition {
    fn symbol_key(&self) -> String {
        format!("{}.{}", self.exchange_id, self.instrument_id)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimOrder {
    pub account_key: String,
    pub user_id: String,
    pub order_id: OrderId,
    pub symbol: Symbol,
    pub direction: Direction,
    pub offset: Offset,
    pub offset_leg2: Option<Offset>,
    pub is_swap_order: bool,
    pub price_type: PriceType,
    pub limit_price: Option<f64>,
    pub time_condition: TimeCondition,
    pub volume_condition: VolumeCondition,
    pub exchange_order_id: String,
    pub volume_orign: i64,
    pub volume_left: i64,
    pub frozen_margin: f64,
    pub frozen_premium: f64,
    pub last_msg: String,
    pub status: OrderStatus,
    pub insert_date_time: i64,
}

fn wire<T: PartialEq + Copy>(table: &[(T, &'static str)], value: T) -> &'static str {
    table
        .iter()
        .find(|(v, _)| *v == value)
        .map(|(_, s)| *s)
        .expect("取值表覆盖全部变体")
}

impl SimOrder {
    pub fn items(&self) -> Vec<(&'static str, SimValue)> {
        let s = |v: &str| SimValue::Str(v.to_owned());
        let mut out = vec![
            ("account_key", s(&self.account_key)),
            ("user_id", s(&self.user_id)),
            ("order_id", s(self.order_id.as_str())),
            ("exchange_id", s(self.symbol.exchange_id())),
            ("instrument_id", s(self.symbol.instrument_id())),
            ("direction", s(wire(DIRECTION, self.direction))),
            ("offset", s(wire(OFFSET, self.offset))),
        ];
        if self.is_swap_order {
            out.push(("is_swap_order", SimValue::Bool(true)));
        }
        if let Some(leg2) = self.offset_leg2 {
            out.push(("offset_leg2", s(wire(OFFSET, leg2))));
        }
        out.push(("price_type", s(wire(PRICE_TYPE, self.price_type))));
        if let Some(price) = self.limit_price {
            out.push(("limit_price", SimValue::F64(price)));
        }
        out.extend([
            (
                "time_condition",
                s(wire(TIME_CONDITION, self.time_condition)),
            ),
            (
                "volume_condition",
                s(wire(VOLUME_CONDITION, self.volume_condition)),
            ),
            ("exchange_order_id", s(&self.exchange_order_id)),
            ("volume_orign", SimValue::I64(self.volume_orign)),
            ("volume_left", SimValue::I64(self.volume_left)),
            ("frozen_margin", SimValue::F64(self.frozen_margin)),
            ("frozen_premium", SimValue::F64(self.frozen_premium)),
            ("last_msg", s(&self.last_msg)),
            ("status", s(wire(ORDER_STATUS, self.status))),
            ("insert_date_time", SimValue::I64(self.insert_date_time)),
        ]);
        out
    }

    fn alive(&self) -> bool {
        self.status == OrderStatus::Alive
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SimFact {
    Account(SimAccount),
    Position(SimPosition),
    Order(SimOrder),
    Trade(SimTrade),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimEventCause {
    InsertOrder,
    CancelOrder,
    MatchOrder,
    Settle,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimOrderEvent {
    pub account: AccountKey,
    pub cause: SimEventCause,
    pub order: SimOrder,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SimOutput {
    pub facts: Vec<SimFact>,
    pub order_events: Vec<SimOrderEvent>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimDayLog {
    pub trades: Vec<SimTrade>,
    pub account: SimAccount,
    pub positions: Vec<SimPosition>,
}

#[derive(Clone)]
struct State {
    account: SimAccount,
    positions: Vec<SimPosition>,
    orders: Vec<(Symbol, Vec<SimOrder>)>,
    trades: Vec<SimTrade>,
    quotes: HashMap<Symbol, SimQuote>,
}

pub struct SimLedger {
    key: AccountKey,
    account_id: String,
    state: State,
    user_margin: HashMap<Symbol, f64>,
    user_commission: HashMap<Symbol, f64>,
    saved: Option<Box<State>>,
    saved_trades: Option<usize>,
    precondition_failures: u64,
    facts: Vec<SimFact>,
    events: Vec<SimOrder>,
}

enum Path {
    Account,
    Position(usize),
}

fn py_max(a: f64, b: f64) -> f64 {
    if b > a { b } else { a }
}

fn py_min(a: f64, b: f64) -> f64 {
    if b < a { b } else { a }
}

fn class_name(class: &InstrumentClass) -> &str {
    match class {
        InstrumentClass::Other(s) => s,
        known => INSTRUMENT_CLASS
            .iter()
            .find(|(c, _)| c == known)
            .map(|(_, s)| *s)
            .expect("取值表覆盖全部已知变体"),
    }
}

impl SimQuote {
    fn is_option(&self) -> bool {
        class_name(&self.ins_class).ends_with("OPTION")
    }

    fn multiple(&self) -> f64 {
        self.volume_multiple as f64
    }

    fn price_range(&self) -> (f64, f64) {
        let (mut ask, mut bid) = (self.ask_price1, self.bid_price1);
        if class_name(&self.ins_class).ends_with("INDEX") {
            if ask.is_nan() {
                ask = self.last_price + self.price_tick;
            }
            if bid.is_nan() {
                bid = self.last_price - self.price_tick;
            }
        }
        (ask, bid)
    }
}

fn option_margin(quote: &SimQuote, last_price: f64, underlying_last_price: f64) -> f64 {
    if quote.option_class == "CALL" {
        let out_value = py_max(quote.strike_price - underlying_last_price, 0.0);
        (last_price
            + py_max(
                0.12 * underlying_last_price - out_value,
                0.07 * underlying_last_price,
            ))
            * quote.multiple()
    } else {
        let out_value = py_max(underlying_last_price - quote.strike_price, 0.0);
        py_min(
            quote.last_price
                + py_max(
                    0.12 * underlying_last_price - out_value,
                    0.07 * quote.strike_price,
                ),
            quote.strike_price,
        ) * quote.multiple()
    }
}

#[derive(Clone, Copy, Default)]
struct Frozen {
    margin: f64,
    premium: f64,
}

struct Execution<'a> {
    symbol: &'a Symbol,
    direction: Direction,
    offset: Offset,
    volume: i64,
    price: f64,
    commission: f64,
    frozen: Frozen,
}

impl Execution<'_> {
    fn trade(&self, user_id: &str, order_id: &OrderId, time: SimTime) -> SimTrade {
        let id = format!("{}|{}", order_id.as_str(), self.volume);
        SimTrade {
            user_id: user_id.to_owned(),
            order_id: order_id.as_str().to_owned(),
            trade_id: id.clone(),
            exchange_trade_id: id,
            exchange_id: self.symbol.exchange_id().to_owned(),
            instrument_id: self.symbol.instrument_id().to_owned(),
            direction: wire(DIRECTION, self.direction).to_owned(),
            offset: wire(OFFSET, self.offset).to_owned(),
            price: self.price,
            volume: self.volume,
            trade_date_time: time.trade_timestamp(),
            commission: self.commission,
        }
    }
}

fn shfe_like(exchange: &str) -> bool {
    matches!(exchange, "SHFE" | "INE")
}

pub fn in_trading_time(trading_time: &TradingTime, time: SimTime) -> bool {
    let day = crate::core::trading_day_start_ns(time.current_datetime_ns);
    let now = time.trade_timestamp();
    trading_intervals(trading_time, day).any(|(start, end)| start <= now && now < end)
}

pub(crate) fn trading_intervals(
    trading_time: &TradingTime,
    current: i64,
) -> impl Iterator<Item = (i64, i64)> + '_ {
    const DAY_NS: i64 = 86_400_000_000_000;
    const ORIGIN: i64 = 631_123_200_000_000_000;
    let mut start = current - 21_600_000_000_000;
    let weekday = (start - ORIGIN).div_euclid(DAY_NS).rem_euclid(7);
    if weekday >= 5 {
        start -= DAY_NS * (weekday - 4);
    }
    let last = crate::core::trading_day_start_ns(start - 1);
    let at = |s: &str| {
        let mut parts = s.split(':').map(|x| x.parse::<i64>().unwrap_or(0));
        let hours = parts.next().unwrap_or(0);
        let minutes = parts.next().unwrap_or(0);
        let seconds = parts.next().unwrap_or(0);
        (hours * 3600 + minutes * 60 + seconds) * 1_000_000_000
    };
    [(current, &trading_time.day), (last, &trading_time.night)]
        .into_iter()
        .flat_map(move |(base, periods)| {
            periods
                .iter()
                .map(move |[a, b]| (base + at(a), base + at(b)))
        })
}

impl SimLedger {
    pub fn new(account: AccountKey, account_id: String, init_balance: f64) -> Self {
        let account_ = SimAccount {
            currency: "CNY".to_owned(),
            pre_balance: init_balance,
            static_balance: init_balance,
            balance: init_balance,
            available: init_balance,
            float_profit: 0.0,
            position_profit: 0.0,
            close_profit: 0.0,
            frozen_margin: 0.0,
            margin: 0.0,
            frozen_commission: 0.0,
            commission: 0.0,
            frozen_premium: 0.0,
            premium: 0.0,
            deposit: 0.0,
            withdraw: 0.0,
            risk_ratio: 0.0,
            market_value: 0.0,
            ctp_balance: f64::NAN,
            ctp_available: f64::NAN,
        };
        Self {
            key: account,
            account_id,
            state: State {
                account: account_,
                positions: Vec::new(),
                orders: Vec::new(),
                trades: Vec::new(),
                quotes: HashMap::new(),
            },
            user_margin: HashMap::new(),
            user_commission: HashMap::new(),
            saved: None,
            saved_trades: None,
            precondition_failures: 0,
            facts: Vec::new(),
            events: Vec::new(),
        }
    }

    pub fn key(&self) -> &AccountKey {
        &self.key
    }
    pub fn account_id(&self) -> &str {
        &self.account_id
    }
    pub fn account(&self) -> &SimAccount {
        &self.state.account
    }
    pub fn positions(&self) -> impl Iterator<Item = &SimPosition> {
        self.state.positions.iter()
    }
    pub fn position(&self, symbol: &Symbol) -> Option<&SimPosition> {
        self.position_index(symbol)
            .map(|i| &self.state.positions[i])
    }
    pub fn alive_orders(&self, symbol: &Symbol) -> impl Iterator<Item = &SimOrder> {
        self.state
            .orders
            .iter()
            .filter(move |(s, _)| s == symbol)
            .flat_map(|(_, orders)| orders.iter())
    }
    pub fn precondition_failures(&self) -> u64 {
        self.precondition_failures
    }

    pub fn checkpoint(&mut self) {
        let trades = std::mem::take(&mut self.state.trades);
        self.saved = Some(Box::new(self.state.clone()));
        self.saved_trades = Some(trades.len());
        self.state.trades = trades;
    }
    pub fn rollback(&mut self) {
        let Some(mut state) = self.saved.take() else {
            return;
        };
        if let Some(n) = self.saved_trades.take() {
            debug_assert!(self.state.trades.len() >= n, "当日成交只追加");
            self.state.trades.truncate(n);
            state.trades = std::mem::take(&mut self.state.trades);
        }
        self.state = *state;
    }
    pub fn commit(&mut self) {
        self.saved = None;
        self.saved_trades = None;
    }

    pub fn set_user_margin(&mut self, symbol: &Symbol, margin: f64) {
        self.user_margin.insert(symbol.clone(), margin);
    }
    pub fn set_user_commission(&mut self, symbol: &Symbol, commission: f64) {
        self.user_commission.insert(symbol.clone(), commission);
    }

    pub fn margin_per_lot(&self, symbol: &Symbol) -> f64 {
        self.margin_for(symbol, self.state.quotes.get(symbol))
    }

    pub fn commission_per_lot(&self, symbol: &Symbol) -> f64 {
        self.commission_for(symbol, self.state.quotes.get(symbol))
    }

    pub(crate) fn margin_for(&self, symbol: &Symbol, quote: Option<&SimQuote>) -> f64 {
        match quote {
            Some(q) if q.is_option() => f64::NAN,
            q => self
                .user_margin
                .get(symbol)
                .copied()
                .or_else(|| q.and_then(|q| q.margin))
                .unwrap_or(f64::NAN),
        }
    }

    pub(crate) fn commission_for(&self, symbol: &Symbol, quote: Option<&SimQuote>) -> f64 {
        let user = self.user_commission.get(symbol).copied();
        match quote {
            Some(q) if q.is_option() => user.unwrap_or(10.0),
            q => user
                .or_else(|| q.and_then(|q| q.commission))
                .unwrap_or(f64::NAN),
        }
    }

    pub fn quote(&self, symbol: &Symbol) -> Option<&SimQuote> {
        self.state.quotes.get(symbol)
    }

    pub fn init_snapshot(&self) -> SimOutput {
        SimOutput {
            facts: vec![SimFact::Account(self.state.account.clone())],
            order_events: Vec::new(),
        }
    }

    pub fn insert_order(&mut self, input: &SimOrderInput, time: SimTime) -> SimOutput {
        let symbol = input.request.symbol.clone();
        if !self.quotes_ready(&symbol) {
            return self.skip();
        }
        let p = self.ensure_position(&symbol);
        let mut order = self.generate_order(input, time);
        self.events.push(order.clone());
        let tradable = in_trading_time(&self.state.quotes[&symbol].trading_time, time);
        let frozen = match self.reserve_order(&input.request, p, tradable) {
            Err(reason) => {
                order.last_msg = reason.to_owned();
                order.status = OrderStatus::Finished;
                self.facts.push(SimFact::Order(order.clone()));
                self.events.push(order);
                return self.results(SimEventCause::InsertOrder);
            }
            Ok(value) => value,
        };
        order.frozen_margin = frozen.margin;
        order.frozen_premium = frozen.premium;
        self.push(if order.offset == Offset::Open {
            Path::Account
        } else {
            Path::Position(p)
        });
        {
            let book = self.book_mut(&symbol);
            let index = match book.iter().position(|o| o.order_id == order.order_id) {
                Some(i) => {
                    book[i] = order;
                    i
                }
                None => {
                    book.push(order);
                    book.len() - 1
                }
            };
            self.match_order(&symbol, index, p, time);
        }
        self.results(SimEventCause::InsertOrder)
    }

    pub fn cancel_order(&mut self, symbol: &Symbol, order_id: &OrderId) -> SimOutput {
        let found = self
            .state
            .orders
            .iter()
            .position(|(s, _)| s == symbol)
            .and_then(|b| {
                self.state.orders[b]
                    .1
                    .iter()
                    .position(|o| &o.order_id == order_id)
                    .map(|o| (b, o))
            });
        if let Some((b, o)) = found
            && self.state.orders[b].1[o].alive()
        {
            let mut order = self.state.orders[b].1.remove(o);
            order.last_msg = "已撤单".to_owned();
            order.status = OrderStatus::Finished;
            self.on_order_failed(symbol, &mut order);
            self.events.push(order);
        }
        self.results(SimEventCause::CancelOrder)
    }

    pub(crate) fn refresh_book(
        &mut self,
        symbol: &Symbol,
        q: &crate::model::Quote,
        costs: SimCosts,
    ) -> bool {
        let Some(old) = self.state.quotes.get_mut(symbol) else {
            return false;
        };
        let exchange = if q.exchange_id.is_empty() {
            symbol.exchange_id()
        } else {
            &q.exchange_id
        };
        if !matches!(
            q.ins_class,
            InstrumentClass::Future | InstrumentClass::Index
        ) || old.ins_class != q.ins_class
            || old.exchange_id.as_str() != exchange
            || old.product_id != q.product_id
            || old.volume_multiple != q.volume_multiple.unwrap_or(0)
            || old.price_tick.to_bits() != q.price_tick.unwrap_or(f64::NAN).to_bits()
            || old.trading_time != q.trading_time
            || old.underlying_symbol != q.underlying_symbol
            || old.strike_price.to_bits() != q.strike_price.unwrap_or(f64::NAN).to_bits()
            || old.option_class != q.option_class
            || old.margin.map(f64::to_bits) != costs.0.map(f64::to_bits)
            || old.commission.map(f64::to_bits) != costs.1.map(f64::to_bits)
        {
            return false;
        }
        old.datetime_ns = q.datetime_ns;
        old.last_price = q.last_price.unwrap_or(f64::NAN);
        old.ask_price1 = q.ask_price1.unwrap_or(f64::NAN);
        old.bid_price1 = q.bid_price1.unwrap_or(f64::NAN);
        true
    }

    pub fn update_quotes(
        &mut self,
        symbol: &Symbol,
        quotes: &[SimQuote],
        time: SimTime,
    ) -> SimOutput {
        for q in quotes {
            self.state.quotes.insert(q.symbol.clone(), q.clone());
        }
        if !self.quotes_ready(symbol) {
            return self.skip();
        }
        if self.state.quotes[symbol].last_price.is_nan() {
            return SimOutput::default();
        }
        let p = self.ensure_position(symbol);
        let mut i = 0;
        while i < self.book(symbol).len() {
            let before = self.book(symbol).len();
            self.match_order(symbol, i, p, time);
            if self.book(symbol).len() == before {
                i += 1;
            }
        }
        self.revalue(symbol, p);
        self.push(Path::Position(p));
        self.push(Path::Account);
        self.results(SimEventCause::MatchOrder)
    }

    pub fn settle(&mut self) -> (SimOutput, SimDayLog) {
        if let (Some(n), Some(saved)) = (self.saved_trades.take(), self.saved.as_mut()) {
            saved.trades.extend_from_slice(&self.state.trades[..n]);
        }
        let log = SimDayLog {
            trades: std::mem::take(&mut self.state.trades),
            account: self.state.account.clone(),
            positions: self.state.positions.clone(),
        };
        self.on_settle();
        let mut finished = Vec::new();
        for (_, orders) in &mut self.state.orders {
            finished.append(orders);
        }
        self.events.extend(finished);
        (self.results(SimEventCause::Settle), log)
    }

    fn skip(&mut self) -> SimOutput {
        self.precondition_failures += 1;
        tracing::debug!(account = %self.key, "模拟账本的调用前提不满足：未收到合约或标的的行情");
        SimOutput::default()
    }

    fn quotes_ready(&self, symbol: &Symbol) -> bool {
        let has = |s: &Symbol| {
            self.state
                .quotes
                .get(s)
                .is_some_and(|q| q.datetime_ns.is_some())
        };
        match self.state.quotes.get(symbol) {
            Some(q) if q.datetime_ns.is_some() => {
                !q.is_option() || Symbol::new(q.underlying_symbol.as_str()).is_ok_and(|u| has(&u))
            }
            _ => false,
        }
    }

    fn underlying(&self, symbol: &Symbol) -> Option<&SimQuote> {
        let q = &self.state.quotes[symbol];
        if !q.is_option() {
            return None;
        }
        Symbol::new(q.underlying_symbol.as_str())
            .ok()
            .and_then(|u| self.state.quotes.get(&u))
    }

    fn results(&mut self, cause: SimEventCause) -> SimOutput {
        let key = self.key.clone();
        SimOutput {
            facts: std::mem::take(&mut self.facts),
            order_events: std::mem::take(&mut self.events)
                .into_iter()
                .map(|order| SimOrderEvent {
                    account: key.clone(),
                    cause,
                    order,
                })
                .collect(),
        }
    }

    fn push(&mut self, path: Path) {
        let fact = match path {
            Path::Account => SimFact::Account(self.state.account.clone()),
            Path::Position(i) => SimFact::Position(self.state.positions[i].clone()),
        };
        self.facts.push(fact);
    }

    fn position_index(&self, symbol: &Symbol) -> Option<usize> {
        let key = symbol.as_str();
        self.state
            .positions
            .iter()
            .position(|p| p.symbol_key() == key)
    }

    fn book(&self, symbol: &Symbol) -> &[SimOrder] {
        self.state
            .orders
            .iter()
            .find(|(s, _)| s == symbol)
            .map_or(&[], |(_, o)| o.as_slice())
    }

    fn book_mut(&mut self, symbol: &Symbol) -> &mut Vec<SimOrder> {
        let i = match self.state.orders.iter().position(|(s, _)| s == symbol) {
            Some(i) => i,
            None => {
                self.state.orders.push((symbol.clone(), Vec::new()));
                self.state.orders.len() - 1
            }
        };
        &mut self.state.orders[i].1
    }

    fn ensure_position(&mut self, symbol: &Symbol) -> usize {
        if let Some(i) = self.position_index(symbol) {
            return i;
        }
        let last_price = self.state.quotes[symbol].last_price;
        let underlying_last_price = self.underlying(symbol).map_or(f64::NAN, |u| u.last_price);
        let future_margin = self.margin_per_lot(symbol);
        self.state.positions.push(SimPosition {
            exchange_id: symbol.exchange_id().to_owned(),
            instrument_id: symbol.instrument_id().to_owned(),
            pos_long_his: 0,
            pos_long_today: 0,
            pos_short_his: 0,
            pos_short_today: 0,
            volume_long_today: 0,
            volume_long_his: 0,
            volume_long: 0,
            volume_long_frozen_today: 0,
            volume_long_frozen_his: 0,
            volume_long_frozen: 0,
            volume_short_today: 0,
            volume_short_his: 0,
            volume_short: 0,
            volume_short_frozen_today: 0,
            volume_short_frozen_his: 0,
            volume_short_frozen: 0,
            open_price_long: f64::NAN,
            open_price_short: f64::NAN,
            open_cost_long: 0.0,
            open_cost_short: 0.0,
            position_price_long: f64::NAN,
            position_price_short: f64::NAN,
            position_cost_long: 0.0,
            position_cost_short: 0.0,
            float_profit_long: 0.0,
            float_profit_short: 0.0,
            float_profit: 0.0,
            position_profit_long: 0.0,
            position_profit_short: 0.0,
            position_profit: 0.0,
            margin_long: 0.0,
            margin_short: 0.0,
            margin: 0.0,
            last_price,
            underlying_last_price,
            market_value_long: 0.0,
            market_value_short: 0.0,
            market_value: 0.0,
            future_margin,
        });
        self.state.positions.len() - 1
    }

    fn generate_order(&mut self, input: &SimOrderInput, time: SimTime) -> SimOrder {
        let r = &input.request;
        let order = SimOrder {
            account_key: self.key.as_str().to_owned(),
            user_id: input.user_id.clone(),
            order_id: input.order_id.clone(),
            symbol: r.symbol.clone(),
            direction: r.direction,
            offset: r.offset,
            offset_leg2: r.offset_leg2,
            is_swap_order: r.is_swap_order,
            price_type: r.price_type,
            limit_price: r.limit_price,
            time_condition: r.time_condition,
            volume_condition: r.volume_condition,
            exchange_order_id: input.order_id.as_str().to_owned(),
            volume_orign: r.volume,
            volume_left: r.volume,
            frozen_margin: 0.0,
            frozen_premium: 0.0,
            last_msg: "报单成功".to_owned(),
            status: OrderStatus::Alive,
            insert_date_time: time.trade_timestamp(),
        };
        self.facts.push(SimFact::Order(order.clone()));
        order
    }

    fn reserve_order(
        &mut self,
        order: &OrderRequest,
        p: usize,
        tradable: bool,
    ) -> Result<Frozen, &'static str> {
        let quote = &self.state.quotes[&order.symbol];
        if (quote.commission.is_none() || quote.margin.is_none()) && !quote.is_option() {
            return Err("不支持的合约类型，TqSim 目前不支持组合，股票，etf期权模拟交易");
        }
        if !tradable {
            return Err("下单失败, 不在可交易时间段内");
        }
        let position = &self.state.positions[p];
        if order.offset != Offset::Open {
            let buy = order.direction == Direction::Buy;
            if shfe_like(order.symbol.exchange_id()) {
                if order.offset == Offset::CloseToday {
                    let available = if buy {
                        position.volume_short_today - position.volume_short_frozen_today
                    } else {
                        position.volume_long_today - position.volume_long_frozen_today
                    };
                    if available < order.volume {
                        return Err("平今仓手数不足");
                    }
                }
                if order.offset == Offset::Close {
                    let available = if buy {
                        position.volume_short_his - position.volume_short_frozen_his
                    } else {
                        position.volume_long_his - position.volume_long_frozen_his
                    };
                    if available < order.volume {
                        return Err("平昨仓手数不足");
                    }
                }
            } else {
                let available = if buy {
                    position.volume_short - position.volume_short_frozen
                } else {
                    position.volume_long - position.volume_long_frozen
                };
                if available < order.volume {
                    return Err("平仓手数不足");
                }
            }
            self.freeze_position(order, p);
            Ok(Frozen::default())
        } else {
            let mut frozen = Frozen::default();
            if quote.is_option() {
                if order.direction == Direction::Sell {
                    let underlying = self
                        .underlying(&order.symbol)
                        .map_or(f64::NAN, |u| u.last_price);
                    frozen.margin =
                        order.volume as f64 * option_margin(quote, quote.last_price, underlying);
                } else {
                    let price = if order.price_type == PriceType::Market {
                        quote.last_price
                    } else {
                        order.limit_price.unwrap_or(f64::NAN)
                    };
                    frozen.premium = order.volume as f64 * quote.multiple() * price;
                }
            } else {
                frozen.margin = order.volume as f64 * self.margin_per_lot(&order.symbol);
            }
            if frozen.margin + frozen.premium > self.state.account.available {
                return Err("开仓资金不足");
            }
            self.adjust_account_by_order(frozen.margin, frozen.premium);
            Ok(frozen)
        }
    }

    fn freeze_position(&mut self, order: &OrderRequest, p: usize) {
        let position = &mut self.state.positions[p];
        let volume = order.volume;
        if shfe_like(order.symbol.exchange_id()) {
            let today = order.offset == Offset::CloseToday;
            match (order.direction, today) {
                (Direction::Buy, true) => position.volume_short_frozen_today += volume,
                (Direction::Buy, false) => position.volume_short_frozen_his += volume,
                (Direction::Sell, true) => position.volume_long_frozen_today += volume,
                (Direction::Sell, false) => position.volume_long_frozen_his += volume,
            }
        } else if order.direction == Direction::Buy {
            let his_available = position.volume_short_his - position.volume_short_frozen_his;
            if his_available < volume {
                position.volume_short_frozen_his += his_available;
                position.volume_short_frozen_today += volume - his_available;
            } else {
                position.volume_short_frozen_his += volume;
            }
        } else {
            let his_available = position.volume_long_his - position.volume_long_frozen_his;
            if his_available < volume {
                position.volume_long_frozen_his += his_available;
                position.volume_long_frozen_today += volume - his_available;
            } else {
                position.volume_long_frozen_his += volume;
            }
        }
        adjust_position_volume_frozen(position);
    }

    fn match_price(
        (ask, bid): (f64, f64),
        direction: Direction,
        price_type: PriceType,
        limit_price: Option<f64>,
        time_condition: TimeCondition,
    ) -> Option<(f64, &'static str)> {
        let buy = direction == Direction::Buy;
        let price = match price_type {
            PriceType::Market | PriceType::Best | PriceType::FiveLevel => {
                if buy {
                    ask
                } else {
                    bid
                }
            }
            PriceType::Limit => limit_price.unwrap_or(f64::NAN),
        };
        let mut status = None;
        if price_type == PriceType::Market && price.is_nan() {
            status = Some("市价指令剩余撤销");
        }
        if time_condition == TimeCondition::Ioc && (buy && price < ask || !buy && price > bid) {
            status = Some("已撤单报单已提交");
        }
        if buy && price >= ask || !buy && price <= bid {
            status = Some("全部成交");
        }
        status.map(|message| (price, message))
    }

    fn match_order(&mut self, symbol: &Symbol, index: usize, p: usize, time: SimTime) {
        let order = &self.book(symbol)[index];
        debug_assert!(order.alive());
        let Some((price, last_msg)) = Self::match_price(
            self.state.quotes[symbol].price_range(),
            order.direction,
            order.price_type,
            order.limit_price,
            order.time_condition,
        ) else {
            return;
        };
        let mut order = self.book_mut(symbol).remove(index);
        order.last_msg = last_msg.to_owned();
        order.status = OrderStatus::Finished;
        if last_msg == "全部成交" {
            let fill = Execution {
                symbol,
                direction: order.direction,
                offset: order.offset,
                volume: order.volume_left,
                price,
                commission: order.volume_left as f64 * self.commission_per_lot(symbol),
                frozen: Frozen {
                    margin: order.frozen_margin,
                    premium: order.frozen_premium,
                },
            };
            let trade = fill.trade(&order.user_id, &order.order_id, time);
            self.state.trades.push(trade.clone());
            order.frozen_margin = 0.0;
            order.frozen_premium = 0.0;
            order.volume_left = 0;
            self.facts.push(SimFact::Trade(trade));
            self.facts.push(SimFact::Order(order.clone()));
            self.apply_execution(&fill, p);
            self.push(Path::Position(p));
            self.push(Path::Account);
        } else {
            self.on_order_failed(symbol, &mut order);
        }
        self.events.push(order);
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn crosses_open(req: &OrderRequest, open: f64, tick: f64) -> bool {
        let book = (open + tick, open - tick);
        book.0.is_finite()
            && book.1.is_finite()
            && matches!(
                Self::match_price(book, req.direction, req.price_type, req.limit_price, req.time_condition),
                Some((p, "全部成交")) if p.is_finite()
            )
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn immediate(
        &mut self,
        request: &OrderRequest,
        tradable: bool,
    ) -> Option<Result<(f64, f64), &'static str>> {
        let symbol = &request.symbol;
        let (price, message) = Self::match_price(
            self.state.quotes.get(symbol)?.price_range(),
            request.direction,
            request.price_type,
            request.limit_price,
            request.time_condition,
        )?;
        if message != "全部成交" || !price.is_finite() {
            return None;
        }
        let frozen = match self.reserve_order(request, 0, tradable) {
            Ok(frozen) => frozen,
            Err(reason) => return Some(Err(reason)),
        };
        let fill = Execution {
            symbol,
            direction: request.direction,
            offset: request.offset,
            volume: request.volume,
            price,
            commission: request.volume as f64 * self.commission_per_lot(symbol),
            frozen,
        };
        self.apply_execution(&fill, 0);
        Some(Ok((price, fill.commission)))
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn take_replay_trades(&mut self) -> Vec<SimTrade> {
        debug_assert!(self.saved.is_none());
        std::mem::take(&mut self.state.trades)
    }

    fn apply_execution(&mut self, trade: &Execution<'_>, p: usize) {
        if self.state.positions[p].last_price.is_nan() {
            self.state.positions[p].last_price = trade.price;
        }
        let symbol = trade.symbol;
        let quote = &self.state.quotes[symbol];
        let multiple = quote.multiple();
        let volume = trade.volume;
        let premium = if quote.is_option() {
            let premium = trade.price * trade.volume as f64 * multiple;
            if trade.direction == Direction::Buy {
                -premium
            } else {
                premium
            }
        } else {
            0.0
        };
        if trade.offset == Offset::Open {
            let position = &mut self.state.positions[p];
            let cost = trade.price * volume as f64 * multiple;
            if trade.direction == Direction::Buy {
                position.volume_long_today += volume;
                position.open_cost_long += cost;
                position.position_cost_long += cost;
            } else {
                position.volume_short_today += volume;
                position.open_cost_short += cost;
                position.position_cost_short += cost;
            }
            self.adjust_account_by_order(-trade.frozen.margin, -trade.frozen.premium);
            self.adjust_account_by_trade(trade.commission, 0.0, premium);
            let (buy_open, sell_open) = if trade.direction == Direction::Buy {
                (volume, 0)
            } else {
                (0, volume)
            };
            let position = &self.state.positions[p];
            let underlying = self.underlying(symbol).map_or(f64::NAN, |u| u.last_price);
            let deltas = Deltas {
                buy_open,
                sell_open,
                ..Deltas::default()
            };
            let (last_price, underlying_last_price) =
                (position.last_price, position.underlying_last_price);
            self.adjust_position_account(
                symbol,
                p,
                trade.price,
                last_price,
                underlying,
                underlying_last_price,
                deltas,
            );
        } else {
            let position = &mut self.state.positions[p];
            let buy = trade.direction == Direction::Buy;
            if shfe_like(symbol.exchange_id()) {
                match (buy, trade.offset == Offset::CloseToday) {
                    (true, true) => {
                        position.volume_short_frozen_today -= volume;
                        position.volume_short_today -= volume;
                    }
                    (false, true) => {
                        position.volume_long_frozen_today -= volume;
                        position.volume_long_today -= volume;
                    }
                    (true, false) => {
                        position.volume_short_frozen_his -= volume;
                        position.volume_short_his -= volume;
                    }
                    (false, false) => {
                        position.volume_long_frozen_his -= volume;
                        position.volume_long_his -= volume;
                    }
                }
            } else if buy {
                if position.volume_short_frozen_his >= volume {
                    position.volume_short_frozen_his -= volume;
                    position.volume_short_his -= volume;
                } else {
                    position.volume_short_frozen_today -= volume - position.volume_short_frozen_his;
                    position.volume_short_today -= volume - position.volume_short_frozen_his;
                    position.volume_short_his -= position.volume_short_frozen_his;
                    position.volume_short_frozen_his = 0;
                }
            } else if position.volume_long_frozen_his >= volume {
                position.volume_long_frozen_his -= volume;
                position.volume_long_his -= volume;
            } else {
                position.volume_long_frozen_today -= volume - position.volume_long_frozen_his;
                position.volume_long_today -= volume - position.volume_long_frozen_his;
                position.volume_long_his -= position.volume_long_frozen_his;
                position.volume_long_frozen_his = 0;
            }
            if !buy {
                position.open_cost_long -= position.open_price_long * volume as f64 * multiple;
                position.position_cost_long -=
                    position.position_price_long * volume as f64 * multiple;
            } else {
                position.open_cost_short -= position.open_price_short * volume as f64 * multiple;
                position.position_cost_short -=
                    position.position_price_short * volume as f64 * multiple;
            }
            let close_profit = if quote.is_option() {
                0.0
            } else if trade.direction == Direction::Sell {
                (trade.price - position.position_price_long) * trade.volume as f64 * multiple
            } else {
                (position.position_price_short - trade.price) * trade.volume as f64 * multiple
            };
            self.adjust_account_by_trade(trade.commission, close_profit, premium);
            let (buy_close, sell_close) = if buy { (volume, 0) } else { (0, volume) };
            let position = &self.state.positions[p];
            let (pre_last, pre_underlying) = (position.last_price, position.underlying_last_price);
            let deltas = Deltas {
                buy_close,
                sell_close,
                ..Deltas::default()
            };
            self.adjust_position_account(symbol, p, pre_last, 0.0, pre_underlying, 0.0, deltas);
        }
    }

    fn on_order_failed(&mut self, symbol: &Symbol, order: &mut SimOrder) {
        let (origin_frozen_margin, origin_frozen_premium) =
            (order.frozen_margin, order.frozen_premium);
        order.frozen_margin = 0.0;
        order.frozen_premium = 0.0;
        self.facts.push(SimFact::Order(order.clone()));
        if order.offset == Offset::Open {
            self.adjust_account_by_order(-origin_frozen_margin, -origin_frozen_premium);
            self.push(Path::Account);
            return;
        }
        let p = self
            .position_index(symbol)
            .expect("平仓委托入簿时已建立持仓");
        let position = &mut self.state.positions[p];
        let volume = order.volume_orign;
        let buy = order.direction == Direction::Buy;
        if shfe_like(order.symbol.exchange_id()) {
            match (buy, order.offset == Offset::CloseToday) {
                (true, true) => position.volume_short_frozen_today -= volume,
                (false, true) => position.volume_long_frozen_today -= volume,
                (true, false) => position.volume_short_frozen_his -= volume,
                (false, false) => position.volume_long_frozen_his -= volume,
            }
        } else if buy {
            if position.volume_short_frozen_today >= volume {
                position.volume_short_frozen_today -= volume;
            } else {
                position.volume_short_frozen_his -= volume - position.volume_short_frozen_today;
                position.volume_short_frozen_today = 0;
            }
        } else if position.volume_long_frozen_today >= volume {
            position.volume_long_frozen_today -= volume;
        } else {
            position.volume_long_frozen_his -= volume - position.volume_long_frozen_today;
            position.volume_long_frozen_today = 0;
        }
        adjust_position_volume_frozen(position);
        self.push(Path::Position(p));
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn replay_book(
        &mut self,
        symbol: &Symbol,
        time: SimTime,
        ns: i64,
        last: f64,
        mid: f64,
        tick: f64,
    ) -> SimOutput {
        let q = self.state.quotes.get_mut(symbol).expect("合约已就绪");
        q.datetime_ns = Some(ns);
        q.last_price = last;
        q.ask_price1 = mid + tick;
        q.bid_price1 = mid - tick;
        self.update_quotes(symbol, &[], time)
    }

    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub(crate) fn mark_bar(&mut self, symbol: &Symbol, time: i64, last: f64, tick: f64) {
        debug_assert_eq!(self.state.positions.len(), 1);
        debug_assert!(self.book(symbol).is_empty());
        let quote = self
            .state
            .quotes
            .get_mut(symbol)
            .expect("首笔委托前报价已经就绪");
        quote.datetime_ns = Some(time);
        quote.bid_price1 = last - tick;
        quote.ask_price1 = last + tick;
        quote.last_price = last;
        if self.state.positions[0].last_price.to_bits() != last.to_bits() {
            self.revalue(symbol, 0);
        }
    }

    fn revalue(&mut self, symbol: &Symbol, p: usize) {
        let quote = &self.state.quotes[symbol];
        let last = quote.last_price;
        let underlying = self.underlying(symbol);
        let position = &self.state.positions[p];
        let underlying_last_price = match underlying {
            None => f64::NAN,
            Some(u) if u.last_price.is_nan() => {
                if position.underlying_last_price.is_nan() {
                    quote.strike_price
                } else {
                    position.underlying_last_price
                }
            }
            Some(u) => u.last_price,
        };
        let future_margin = self.margin_per_lot(symbol);
        if position.volume_long > 0 || position.volume_short > 0 {
            if position.last_price != last
                || (future_margin.is_nan() || future_margin != position.future_margin)
                || (underlying.is_some() && underlying_last_price != position.underlying_last_price)
            {
                let (pre_last, pre_underlying) =
                    (position.last_price, position.underlying_last_price);
                self.adjust_position_account(
                    symbol,
                    p,
                    pre_last,
                    last,
                    pre_underlying,
                    underlying_last_price,
                    Deltas::default(),
                );
                let position = &mut self.state.positions[p];
                position.future_margin = future_margin;
                position.last_price = last;
                position.underlying_last_price = underlying_last_price;
            }
        } else {
            let position = &mut self.state.positions[p];
            position.future_margin = future_margin;
            position.last_price = last;
            position.underlying_last_price = underlying_last_price;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn adjust_position_account(
        &mut self,
        symbol: &Symbol,
        p: usize,
        pre_last_price: f64,
        last_price: f64,
        pre_underlying_last_price: f64,
        underlying_last_price: f64,
        d: Deltas,
    ) {
        let quote = &self.state.quotes[symbol];
        let multiple = quote.multiple();
        let future_margin = self.margin_per_lot(symbol);
        let position = &self.state.positions[p];
        let mut c = Deltas2::default();
        debug_assert!(
            [d.buy_open, d.buy_close, d.sell_open, d.sell_close]
                .iter()
                .filter(|v| **v == 0)
                .count()
                >= 3
        );
        if d.buy_open > 0 {
            c.float_profit_long = (last_price - pre_last_price) * d.buy_open as f64 * multiple;
            if quote.is_option() {
                c.market_value_long = last_price * d.buy_open as f64 * multiple;
            } else {
                c.margin_long = d.buy_open as f64 * future_margin;
                c.position_profit_long =
                    (last_price - pre_last_price) * d.buy_open as f64 * multiple;
            }
        } else if d.sell_close > 0 {
            c.float_profit_long =
                -position.float_profit_long / position.volume_long as f64 * d.sell_close as f64;
            if quote.is_option() {
                c.market_value_long = -pre_last_price * d.sell_close as f64 * multiple;
            } else {
                c.margin_long = -d.sell_close as f64 * future_margin;
                c.position_profit_long = -position.position_profit_long
                    / position.volume_long as f64
                    * d.sell_close as f64;
            }
        } else if d.sell_open > 0 {
            c.float_profit_short = (pre_last_price - last_price) * d.sell_open as f64 * multiple;
            if quote.is_option() {
                c.market_value_short = -last_price * d.sell_open as f64 * multiple;
                c.margin_short =
                    d.sell_open as f64 * option_margin(quote, last_price, underlying_last_price);
            } else {
                c.margin_short = d.sell_open as f64 * future_margin;
                c.position_profit_short =
                    (pre_last_price - last_price) * d.sell_open as f64 * multiple;
            }
        } else if d.buy_close > 0 {
            c.float_profit_short =
                -position.float_profit_short / position.volume_short as f64 * d.buy_close as f64;
            if quote.is_option() {
                c.market_value_short = pre_last_price * d.buy_close as f64 * multiple;
                c.margin_short = -d.buy_close as f64
                    * option_margin(quote, pre_last_price, pre_underlying_last_price);
            } else {
                c.margin_short = -d.buy_close as f64 * future_margin;
                c.position_profit_short = -position.position_profit_short
                    / position.volume_short as f64
                    * d.buy_close as f64;
            }
        } else {
            c.float_profit_long =
                (last_price - pre_last_price) * position.volume_long as f64 * multiple;
            c.float_profit_short =
                (pre_last_price - last_price) * position.volume_short as f64 * multiple;
            if quote.is_option() {
                c.margin_short = option_margin(quote, last_price, underlying_last_price)
                    * position.volume_short as f64
                    - position.margin_short;
                c.market_value_long =
                    (last_price - pre_last_price) * position.volume_long as f64 * multiple;
                c.market_value_short =
                    (pre_last_price - last_price) * position.volume_short as f64 * multiple;
            } else {
                c.position_profit_long = c.float_profit_long;
                c.position_profit_short = c.float_profit_short;
                c.margin_long = future_margin * position.volume_long as f64 - position.margin_long;
                c.margin_short =
                    future_margin * position.volume_short as f64 - position.margin_short;
            }
        }
        let position = &mut self.state.positions[p];
        if d.buy_open != 0 || d.buy_close != 0 || d.sell_open != 0 || d.sell_close != 0 {
            adjust_position_volume(position);
        }
        adjust_position(multiple, position, &c);
        self.adjust_account_by_position(
            symbol,
            c.float_profit_long + c.float_profit_short,
            c.position_profit_long + c.position_profit_short,
            c.market_value_long + c.market_value_short,
        );
    }

    fn adjust_account_by_trade(&mut self, commission: f64, close_profit: f64, premium: f64) {
        let a = &mut self.state.account;
        a.close_profit += close_profit;
        a.commission += commission;
        a.premium += premium;
        a.balance += close_profit - commission + premium;
        a.available += close_profit - commission + premium;
        a.risk_ratio = a.margin / a.balance;
    }

    fn adjust_account_by_position(
        &mut self,
        symbol: &Symbol,
        float_profit: f64,
        position_profit: f64,
        market_value: f64,
    ) {
        {
            let a = &mut self.state.account;
            a.float_profit += float_profit;
            a.position_profit += position_profit;
            a.market_value += market_value;
            a.balance += position_profit + market_value;
        }
        let margin = self.total_margin(symbol);
        let a = &mut self.state.account;
        a.margin = margin;
        a.available = a.balance - a.margin - a.frozen_margin - a.frozen_premium - a.market_value;
        a.risk_ratio = a.margin / a.balance;
    }

    fn total_margin(&self, symbol: &Symbol) -> f64 {
        if let [position] = self.state.positions.as_slice() {
            let quote = &self.state.quotes[symbol];
            return if class_name(&quote.ins_class) == "FUTURE" && !quote.product_id.is_empty() {
                py_max(0.0 + position.margin_long, 0.0 + position.margin_short)
            } else {
                0.0 + position.margin
            };
        }
        let mut product_margins: Vec<(String, f64, f64)> = Vec::new();
        let mut other_margin = 0.0;
        for position in &self.state.positions {
            let symbol = Symbol::new(position.symbol_key()).expect("持仓来自合法的合约代码");
            let quote = &self.state.quotes[&symbol];
            if class_name(&quote.ins_class) != "FUTURE" || quote.product_id.is_empty() {
                other_margin += position.margin;
                continue;
            }
            let exchange = if quote.exchange_id.as_str().is_empty() {
                position.exchange_id.as_str()
            } else {
                quote.exchange_id.as_str()
            };
            let key = format!("{exchange}.{}", quote.product_id);
            match product_margins.iter_mut().find(|(k, _, _)| *k == key) {
                Some((_, long, short)) => {
                    *long += position.margin_long;
                    *short += position.margin_short;
                }
                None => product_margins.push((
                    key,
                    0.0 + position.margin_long,
                    0.0 + position.margin_short,
                )),
            }
        }
        let sum = product_margins
            .iter()
            .fold(0.0, |acc, (_, long, short)| acc + py_max(*long, *short));
        other_margin + sum
    }

    fn adjust_account_by_order(&mut self, frozen_margin: f64, frozen_premium: f64) {
        let a = &mut self.state.account;
        a.frozen_margin += frozen_margin;
        a.frozen_premium += frozen_premium;
        a.available -= frozen_margin + frozen_premium;
    }

    fn on_settle(&mut self) {
        let mut facts = Vec::new();
        for (_, orders) in &mut self.state.orders {
            for order in orders.iter_mut() {
                order.frozen_margin = 0.0;
                order.frozen_premium = 0.0;
                order.last_msg = "交易日结束，自动撤销当日有效的委托单（GFD）".to_owned();
                order.status = OrderStatus::Finished;
                facts.push(SimFact::Order(order.clone()));
            }
        }
        self.facts.extend(facts);
        let a = &mut self.state.account;
        a.pre_balance = a.balance - a.market_value;
        a.close_profit = 0.0;
        a.commission = 0.0;
        a.premium = 0.0;
        a.frozen_margin = 0.0;
        a.frozen_premium = 0.0;
        a.static_balance = a.pre_balance;
        a.position_profit = 0.0;
        a.risk_ratio = a.margin / a.balance;
        a.available = a.static_balance - a.margin;
        self.push(Path::Account);
        for p in 0..self.state.positions.len() {
            let symbol =
                Symbol::new(self.state.positions[p].symbol_key()).expect("持仓来自合法的合约代码");
            let multiple = self.state.quotes[&symbol].multiple();
            let position = &mut self.state.positions[p];
            position.volume_long_frozen_today = 0;
            position.volume_long_frozen_his = 0;
            position.volume_short_frozen_today = 0;
            position.volume_short_frozen_his = 0;
            position.volume_long_today = 0;
            position.volume_long_his = position.volume_long;
            position.volume_short_today = 0;
            position.volume_short_his = position.volume_short;
            position.pos_long_his = position.volume_long_his;
            position.pos_long_today = 0;
            position.pos_short_his = position.volume_short_his;
            position.pos_short_today = 0;
            position.volume_long_frozen = 0;
            position.volume_short_frozen = 0;
            position.position_price_long = position.last_price;
            position.position_price_short = position.last_price;
            position.position_cost_long =
                position.last_price * position.volume_long as f64 * multiple;
            position.position_cost_short =
                position.last_price * position.volume_short as f64 * multiple;
            position.position_profit_long = 0.0;
            position.position_profit_short = 0.0;
            position.position_profit = 0.0;
            self.push(Path::Position(p));
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Deltas {
    buy_open: i64,
    buy_close: i64,
    sell_open: i64,
    sell_close: i64,
}

#[derive(Default)]
struct Deltas2 {
    float_profit_long: f64,
    float_profit_short: f64,
    position_profit_long: f64,
    position_profit_short: f64,
    margin_long: f64,
    margin_short: f64,
    market_value_long: f64,
    market_value_short: f64,
}

fn adjust_position_volume_frozen(p: &mut SimPosition) {
    p.volume_long_frozen = p.volume_long_frozen_today + p.volume_long_frozen_his;
    p.volume_short_frozen = p.volume_short_frozen_today + p.volume_short_frozen_his;
}

fn adjust_position_volume(p: &mut SimPosition) {
    p.pos_long_today = p.volume_long_today;
    p.pos_long_his = p.volume_long_his;
    p.pos_short_today = p.volume_short_today;
    p.pos_short_his = p.volume_short_his;
    p.volume_long = p.volume_long_today + p.volume_long_his;
    p.volume_long_frozen = p.volume_long_frozen_today + p.volume_long_frozen_his;
    p.volume_short = p.volume_short_today + p.volume_short_his;
    p.volume_short_frozen = p.volume_short_frozen_today + p.volume_short_frozen_his;
}

fn adjust_position(multiple: f64, p: &mut SimPosition, c: &Deltas2) {
    p.float_profit_long += c.float_profit_long;
    p.float_profit_short += c.float_profit_short;
    p.position_profit_long += c.position_profit_long;
    p.position_profit_short += c.position_profit_short;
    p.margin_long += c.margin_long;
    p.margin_short += c.margin_short;
    p.market_value_long += c.market_value_long;
    p.market_value_short += c.market_value_short;
    if p.volume_long > 0 {
        p.open_price_long = p.open_cost_long / p.volume_long as f64 / multiple;
        p.position_price_long = p.position_cost_long / p.volume_long as f64 / multiple;
    } else {
        p.open_price_long = f64::NAN;
        p.position_price_long = f64::NAN;
    }
    if p.volume_short > 0 {
        p.open_price_short = p.open_cost_short / p.volume_short as f64 / multiple;
        p.position_price_short = p.position_cost_short / p.volume_short as f64 / multiple;
    } else {
        p.open_price_short = f64::NAN;
        p.position_price_short = f64::NAN;
    }
    p.float_profit = p.float_profit_long + p.float_profit_short;
    p.position_profit = p.position_profit_long + p.position_profit_short;
    p.margin = p.margin_long + p.margin_short;
    p.market_value = p.market_value_long + p.market_value_short;
}

sim_record! {
    SimStat {
        start_date: String => s,
        end_date: String => s,
        init_balance: f64 => f,
        balance: f64 => f,
        start_balance: f64 => f,
        end_balance: f64 => f,
        ror: f64 => f,
        annual_yield: f64 => f,
        trading_days: i64 => i,
        cum_profit_days: i64 => i,
        cum_loss_days: i64 => i,
        max_drawdown: f64 => f,
        commission: f64 => f,
        open_times: i64 => i,
        close_times: i64 => i,
        daily_risk_ratio: f64 => f,
        max_cont_profit_days: i64 => i,
        max_cont_loss_days: i64 => i,
        sharpe_ratio: f64 => f,
        calmar_ratio: f64 => f,
        sortino_ratio: f64 => f,
        tqsdk_punchline: String => s,
        profit_volumes: i64 => i,
        loss_volumes: i64 => i,
        profit_value: f64 => f,
        loss_value: f64 => f,
        winning_rate: f64 => f,
        profit_loss_ratio: f64 => f,
    }
}

const TRADING_DAYS_OF_YEAR: f64 = 250.0;

fn py_pow(x: f64, y: f64) -> f64 {
    x.powf(std::hint::black_box(y))
}

fn numpy_sum(values: &[f64]) -> f64 {
    fn pairwise(a: &[f64]) -> f64 {
        let n = a.len();
        if n < 8 {
            a.iter().fold(0.0, |acc, v| acc + v)
        } else if n <= 128 {
            let mut r = [a[0], a[1], a[2], a[3], a[4], a[5], a[6], a[7]];
            let mut i = 8;
            while i < n - n % 8 {
                for (j, acc) in r.iter_mut().enumerate() {
                    *acc += a[i + j];
                }
                i += 8;
            }
            let mut res = ((r[0] + r[1]) + (r[2] + r[3])) + ((r[4] + r[5]) + (r[6] + r[7]));
            for v in &a[i..] {
                res += v;
            }
            res
        } else {
            let mut n2 = n / 2;
            n2 -= n2 % 8;
            pairwise(&a[..n2]) + pairwise(&a[n2..])
        }
    }
    pairwise(values)
}

fn numpy_mean(values: &[f64]) -> f64 {
    numpy_sum(values) / values.len() as f64
}

fn py_builtin_sum(values: &[f64]) -> f64 {
    let Some((first, rest)) = values.split_first() else {
        return 0.0;
    };
    let (mut f, mut c) = (0.0 + first, 0.0);
    for &x in rest {
        let t = f + x;
        if f.abs() >= x.abs() {
            c += (f - t) + x;
        } else {
            c += (x - t) + f;
        }
        f = t;
    }
    if c != 0.0 && c.is_finite() {
        f += c;
    }
    f
}

fn pstdev(values: &[f64], mu: f64) -> f64 {
    let squares: Vec<f64> = values.iter().map(|v| (v - mu) * (v - mu)).collect();
    (py_builtin_sum(&squares) / values.len() as f64).sqrt()
}

fn max_run(flags: &[bool]) -> i64 {
    let (mut best, mut run) = (0, 0);
    for &f in flags {
        run = if f { run + 1 } else { 0 };
        best = best.max(run);
    }
    best
}

const PUNCHLINES: [&str; 8] = [
    "幸好是模拟账户，不然你就亏完啦",
    "触底反弹,与其执迷修改参数，不如改变策略思路去天勤官网策略库进修",
    "越挫越勇，不如去天勤量化官网策略库进修",
    "不要灰心，少侠重新来过",
    "策略看来小有所成",
    "策略看来的得心应手",
    "策略看来春风得意，堪比当代索罗斯",
    "策略看来独孤求败，小心过拟合噢",
];

fn punchline(ror: f64) -> &'static str {
    let level = [-1.0, -0.5, -0.2, 0.0, 0.2, 0.5, 1.0]
        .iter()
        .position(|k| ror < *k);
    PUNCHLINES[level.unwrap_or(7)]
}

fn date_text(day: crate::model::TradingDay) -> String {
    let d = day.yyyymmdd();
    format!("{:04}-{:02}-{:02}", d / 10000, d / 100 % 100, d % 100)
}

pub fn sim_stat(
    trade_log: &std::collections::BTreeMap<crate::model::TradingDay, SimDayLog>,
    volume_multiple: &dyn Fn(&Symbol) -> i64,
) -> Option<SimStat> {
    let trades: Vec<_> = trade_log
        .values()
        .flat_map(|d| &d.trades)
        .map(|t| StatTrade {
            exchange_id: &t.exchange_id,
            instrument_id: &t.instrument_id,
            direction: &t.direction,
            offset: &t.offset,
            volume: t.volume,
            price: t.price,
        })
        .collect();
    stat_with_trades(trade_log, volume_multiple, &trades)
}

pub(crate) struct StatTrade<'a> {
    pub exchange_id: &'a str,
    pub instrument_id: &'a str,
    pub direction: &'a str,
    pub offset: &'a str,
    pub volume: i64,
    pub price: f64,
}

pub(crate) fn stat_with_trades(
    trade_log: &std::collections::BTreeMap<crate::model::TradingDay, SimDayLog>,
    volume_multiple: &dyn Fn(&Symbol) -> i64,
    trades: &[StatTrade<'_>],
) -> Option<SimStat> {
    let (first, last) = (trade_log.iter().next()?, trade_log.iter().next_back()?);
    let n = trade_log.len();
    let init_balance = first.1.account.pre_balance;
    let balance: Vec<f64> = trade_log.values().map(|d| d.account.balance).collect();
    let prev: Vec<f64> = std::iter::once(init_balance)
        .chain(balance[..n - 1].iter().copied())
        .collect();
    let profit: Vec<f64> = balance.iter().zip(&prev).map(|(b, p)| b - p).collect();
    let daily_yield: Vec<f64> = balance
        .iter()
        .zip(&prev)
        .map(|(b, p)| b / p - 1.0)
        .collect();
    let mut max_balance = f64::NEG_INFINITY;
    let drawdown: Vec<f64> = balance
        .iter()
        .map(|b| {
            max_balance = py_max(max_balance, *b);
            (max_balance - b) / max_balance
        })
        .collect();
    let max_drawdown = drawdown
        .iter()
        .copied()
        .filter(|v| !v.is_nan())
        .fold(f64::NAN, |m, v| if m.is_nan() || v > m { v } else { m });
    let ror = last.1.account.balance / init_balance;
    let rf = py_pow(0.025 + 1.0, 1.0 / TRADING_DAYS_OF_YEAR) - 1.0;
    let mean = numpy_mean(&daily_yield);
    let stddev = pstdev(&daily_yield, mean);
    let sharpe_ratio = if stddev != 0.0 {
        py_pow(TRADING_DAYS_OF_YEAR, 0.5) * (mean - rf) / stddev
    } else {
        f64::INFINITY
    };
    let left: Vec<f64> = daily_yield.iter().copied().filter(|v| *v < rf).collect();
    let left_stddev = if left.is_empty() {
        0.0
    } else {
        pstdev(&left, rf)
    };
    let sortino_ratio = if left_stddev != 0.0 {
        py_pow(TRADING_DAYS_OF_YEAR * left.len() as f64 / n as f64, 0.5) * (mean - rf) / left_stddev
    } else {
        f64::INFINITY
    };
    let calmar_ratio = if max_drawdown != 0.0 && !max_drawdown.is_nan() {
        py_pow(TRADING_DAYS_OF_YEAR, 0.5) * (mean - rf) / max_drawdown
    } else {
        f64::INFINITY
    };
    let is_open = |t: &StatTrade<'_>| t.offset == "OPEN";
    let commissions: Vec<f64> = trade_log.values().map(|d| d.account.commission).collect();
    let risk: Vec<f64> = trade_log.values().map(|d| d.account.risk_ratio).collect();
    let mut stat = SimStat {
        start_date: date_text(*first.0),
        end_date: date_text(*last.0),
        init_balance,
        balance: last.1.account.balance,
        start_balance: init_balance,
        end_balance: last.1.account.balance,
        ror: ror - 1.0,
        annual_yield: py_pow(ror, TRADING_DAYS_OF_YEAR / n as f64) - 1.0,
        trading_days: n as i64,
        cum_profit_days: profit.iter().filter(|p| **p > 0.0).count() as i64,
        cum_loss_days: profit.iter().filter(|p| **p < 0.0).count() as i64,
        max_drawdown,
        commission: numpy_sum(&commissions),
        open_times: trades.iter().filter(|t| is_open(t)).count() as i64,
        close_times: trades.iter().filter(|t| !is_open(t)).count() as i64,
        daily_risk_ratio: numpy_mean(&risk),
        max_cont_profit_days: max_run(&profit.iter().map(|p| *p > 0.0).collect::<Vec<_>>()),
        max_cont_loss_days: max_run(&profit.iter().map(|p| *p < 0.0).collect::<Vec<_>>()),
        sharpe_ratio,
        calmar_ratio,
        sortino_ratio,
        tqsdk_punchline: punchline(ror - 1.0).to_owned(),
        profit_volumes: 0,
        loss_volumes: 0,
        profit_value: 0.0,
        loss_value: 0.0,
        winning_rate: 0.0,
        profit_loss_ratio: 0.0,
    };
    trades_stat(trades, volume_multiple, &mut stat);
    Some(stat)
}

fn trades_stat(
    trades: &[StatTrade<'_>],
    volume_multiple: &dyn Fn(&Symbol) -> i64,
    stat: &mut SimStat,
) {
    let mut symbols = Vec::new();
    for t in trades.iter().filter(|t| t.volume > 0) {
        let key = (t.exchange_id, t.instrument_id);
        if !symbols.contains(&key) {
            symbols.push(key);
        }
    }
    let (mut profit_volumes, mut loss_volumes, mut profit_value, mut loss_value) =
        (0i64, 0i64, 0.0, 0.0);
    for (exchange, contract) in symbols {
        let symbol = Symbol::new(format!("{exchange}.{contract}")).expect("成交来自合法的合约代码");
        let multiple = volume_multiple(&symbol) as f64;
        for (direction, opposite, sign) in [("BUY", "SELL", 1.0), ("SELL", "BUY", -1.0)] {
            let prices = |dir: &'static str, opening| {
                trades
                    .iter()
                    .filter(move |t| {
                        t.exchange_id == exchange
                            && t.instrument_id == contract
                            && t.direction == dir
                            && if opening {
                                t.offset == "OPEN"
                            } else {
                                matches!(t.offset, "CLOSE" | "CLOSETODAY")
                            }
                    })
                    .flat_map(|t| std::iter::repeat_n(t.price, t.volume.max(0) as usize))
            };
            let mut gains = Vec::new();
            let mut losses = Vec::new();
            for (close, open) in prices(opposite, false).zip(prices(direction, true)) {
                let pnl = (close - open) * sign;
                if pnl >= 0.0 {
                    gains.push(pnl);
                } else if pnl < 0.0 {
                    losses.push(pnl);
                }
            }
            profit_volumes += gains.len() as i64;
            loss_volumes += losses.len() as i64;
            profit_value += numpy_sum(&gains) * multiple;
            loss_value += numpy_sum(&losses) * multiple;
        }
    }
    stat.profit_volumes = profit_volumes;
    stat.loss_volumes = loss_volumes;
    stat.profit_value = profit_value;
    stat.loss_value = loss_value;
    let total = profit_volumes + loss_volumes;
    stat.winning_rate = if total != 0 {
        profit_volumes as f64 / total as f64
    } else {
        0.0
    };
    let profit_per = if profit_volumes != 0 {
        profit_value / profit_volumes as f64
    } else {
        0.0
    };
    let loss_per = if loss_volumes != 0 {
        loss_value / loss_volumes as f64
    } else {
        0.0
    };
    stat.profit_loss_ratio = if loss_per != 0.0 {
        (profit_per / loss_per).abs()
    } else {
        f64::INFINITY
    };
}

const INITIAL_DATETIME_NS: i64 = 631_123_200_000_000_000;
const SENTINEL_DAY_END_NS: i64 = INITIAL_DATETIME_NS + 64_800_000_000_000;
const DAY_END_OFFSET_NS: i64 = 64_799_999_999_000;
const MOCK_DELAY_NS: i64 = 5_000_000;

#[derive(Clone, Debug)]
pub(crate) enum SimCommand {
    Insert(SimOrderInput),
    Cancel(OrderId),
    Revalue,
}

#[derive(Clone, Debug)]
pub(crate) struct SimEntry {
    pub(crate) symbol: Symbol,
    pub(crate) ready: bool,
    pub(crate) queue: std::collections::VecDeque<SimCommand>,
    pub(crate) index_costs: Option<SimCosts>,
}

pub(crate) type SimCosts = (Option<f64>, Option<f64>);

#[derive(Clone, Debug)]
pub(crate) struct DriverState {
    pub(crate) ready: bool,
    current_ns: i64,
    recorded_monotonic_ns: Option<i64>,
    trading_day_end_ns: i64,
    pub(crate) entries: Vec<SimEntry>,
    pub(crate) stat: Option<SimStat>,
    pub(crate) closed: bool,
    positions_extra: HashMap<Symbol, SimPositionExtra>,
}

#[derive(Default)]
pub(crate) struct DriverRecords {
    pub(crate) trade_log: std::collections::BTreeMap<crate::model::TradingDay, SimDayLog>,
    orders_extra: HashMap<OrderId, SimOrderExtra>,
    trades_extra: HashMap<String, SimTradeExtra>,
    undo: Option<Vec<Undo>>,
}

enum Undo {
    Day(crate::model::TradingDay, Option<SimDayLog>),
    Order(OrderId, Option<SimOrderExtra>),
    Trade(String, Option<SimTradeExtra>),
}

impl DriverRecords {
    fn insert_day(&mut self, day: crate::model::TradingDay, log: SimDayLog) {
        let old = self.trade_log.insert(day, log);
        if let Some(undo) = &mut self.undo {
            undo.push(Undo::Day(day, old));
        }
    }
    fn insert_order(&mut self, id: OrderId, extra: SimOrderExtra) {
        let old = self.orders_extra.insert(id.clone(), extra);
        if let Some(undo) = &mut self.undo {
            undo.push(Undo::Order(id, old));
        }
    }
    fn insert_trade(&mut self, id: String, extra: SimTradeExtra) {
        let old = self.trades_extra.insert(id.clone(), extra);
        if let Some(undo) = &mut self.undo {
            undo.push(Undo::Trade(id, old));
        }
    }
    fn rollback(&mut self) {
        for undo in self.undo.take().into_iter().flatten().rev() {
            match undo {
                Undo::Day(k, Some(v)) => drop(self.trade_log.insert(k, v)),
                Undo::Day(k, None) => drop(self.trade_log.remove(&k)),
                Undo::Order(k, Some(v)) => drop(self.orders_extra.insert(k, v)),
                Undo::Order(k, None) => drop(self.orders_extra.remove(&k)),
                Undo::Trade(k, Some(v)) => drop(self.trades_extra.insert(k, v)),
                Undo::Trade(k, None) => drop(self.trades_extra.remove(&k)),
            }
        }
    }
}

pub(crate) struct SimDriver {
    pub(crate) ledger: SimLedger,
    pub(crate) state: DriverState,
    pub(crate) records: DriverRecords,
    saved: Option<DriverState>,
}

impl SimDriver {
    pub(crate) fn new(ledger: SimLedger) -> Self {
        Self {
            ledger,
            state: DriverState {
                ready: false,
                current_ns: INITIAL_DATETIME_NS,
                recorded_monotonic_ns: None,
                trading_day_end_ns: SENTINEL_DAY_END_NS,
                entries: Vec::new(),
                stat: None,
                closed: false,
                positions_extra: HashMap::new(),
            },
            records: DriverRecords::default(),
            saved: None,
        }
    }

    pub(crate) fn checkpoint(&mut self) {
        self.ledger.checkpoint();
        self.saved = Some(self.state.clone());
        self.records.undo = Some(Vec::new());
    }
    pub(crate) fn rollback(&mut self) {
        self.ledger.rollback();
        if let Some(state) = self.saved.take() {
            self.state = state;
        }
        self.records.rollback();
    }
    pub(crate) fn commit(&mut self) {
        self.ledger.commit();
        self.saved = None;
        self.records.undo = None;
    }

    pub(crate) fn time(&self, monotonic_ns: Option<i64>) -> SimTime {
        let delay = match (self.state.recorded_monotonic_ns, monotonic_ns) {
            (Some(recorded), Some(now)) => (now - recorded).div_euclid(1000) * 1000,
            _ => 0,
        };
        SimTime {
            current_datetime_ns: python_timestamp_ns(self.state.current_ns),
            mock_delay_ns: delay,
        }
    }

    pub(crate) fn set_current(&mut self, now_ns: i64) {
        self.state.current_ns = now_ns;
        self.state.recorded_monotonic_ns = None;
    }

    pub(crate) fn observe_datetime(&mut self, datetime_ns: i64, monotonic_ns: Option<i64>) {
        if datetime_ns > self.state.current_ns {
            self.state.current_ns = datetime_ns;
            self.state.recorded_monotonic_ns = monotonic_ns.map(|m| m - MOCK_DELAY_NS);
        }
    }

    pub(crate) fn roll_day(&mut self) -> Option<SimOutput> {
        if self.state.current_ns <= self.state.trading_day_end_ns {
            return None;
        }
        let output = self.settle();
        let day = crate::core::trading_day_start_ns(python_timestamp_ns(self.state.current_ns));
        self.state.trading_day_end_ns = day + DAY_END_OFFSET_NS;
        output
    }

    pub(crate) fn settle(&mut self) -> Option<SimOutput> {
        if self.state.trading_day_end_ns == SENTINEL_DAY_END_NS {
            return None;
        }
        let (output, log) = self.ledger.settle();
        let day = self.trading_day();
        self.records.insert_day(day, log);
        Some(output)
    }

    pub(crate) fn trading_day(&self) -> crate::model::TradingDay {
        crate::core::trading_day(self.state.trading_day_end_ns)
    }

    pub(crate) fn update_book_only(
        &mut self,
        symbol: &Symbol,
        ns: i64,
        last: f64,
        book: (f64, f64),
    ) -> bool {
        if self.state.current_ns > self.state.trading_day_end_ns
            || !self.ledger.book(symbol).is_empty()
        {
            return false;
        }
        let [position] = self.ledger.state.positions.as_slice() else {
            return false;
        };
        let margin = self.ledger.margin_per_lot(symbol);
        if position.exchange_id != symbol.exchange_id()
            || position.instrument_id != symbol.instrument_id()
            || position.last_price.to_bits() != last.to_bits()
            || !margin.is_finite()
            || margin.to_bits() != position.future_margin.to_bits()
        {
            return false;
        }
        let Some(q) = self.ledger.state.quotes.get_mut(symbol) else {
            return false;
        };
        if !matches!(class_name(&q.ins_class), "INDEX" | "FUTURE")
            || q.datetime_ns != Some(ns)
            || q.last_price.to_bits() != last.to_bits()
        {
            return false;
        }
        q.ask_price1 = book.0;
        q.bid_price1 = book.1;
        true
    }

    pub(crate) fn join(&mut self, symbol: &Symbol) -> bool {
        if self.entry(symbol).is_some() {
            return false;
        }
        self.state.entries.push(SimEntry {
            symbol: symbol.clone(),
            ready: false,
            queue: Default::default(),
            index_costs: None,
        });
        true
    }

    pub(crate) fn entry(&self, symbol: &Symbol) -> Option<&SimEntry> {
        self.state.entries.iter().find(|e| &e.symbol == symbol)
    }

    pub(crate) fn entry_mut(&mut self, symbol: &Symbol) -> Option<&mut SimEntry> {
        self.state.entries.iter_mut().find(|e| &e.symbol == symbol)
    }

    pub(crate) fn order_symbol(&self, order_id: &OrderId) -> Option<Symbol> {
        self.state.entries.iter().find_map(|e| {
            let queued = e
                .queue
                .iter()
                .any(|c| matches!(c, SimCommand::Insert(i) if &i.order_id == order_id));
            let alive = self
                .ledger
                .alive_orders(&e.symbol)
                .any(|o| &o.order_id == order_id);
            (queued || alive).then(|| e.symbol.clone())
        })
    }

    pub(crate) fn parked(&self) -> usize {
        self.state
            .entries
            .iter()
            .filter(|e| !e.ready)
            .map(|e| e.queue.len())
            .sum()
    }

    pub(crate) fn remember(&mut self, output: &SimOutput) {
        for fact in &output.facts {
            match fact {
                SimFact::Position(p) => {
                    let symbol = Symbol::new(p.symbol_key()).expect("持仓来自已校验的合约");
                    self.state.positions_extra.insert(
                        symbol,
                        SimPositionExtra {
                            last_price: p.last_price,
                            underlying_last_price: p.underlying_last_price,
                            future_margin: p.future_margin,
                        },
                    );
                }
                SimFact::Order(o) => {
                    self.records.insert_order(
                        o.order_id.clone(),
                        SimOrderExtra {
                            frozen_margin: o.frozen_margin,
                            frozen_premium: o.frozen_premium,
                            user_id: o.user_id.clone(),
                        },
                    );
                }
                SimFact::Trade(t) => {
                    self.records.insert_trade(
                        t.trade_id.clone(),
                        SimTradeExtra {
                            commission: t.commission,
                            user_id: t.user_id.clone(),
                        },
                    );
                }
                SimFact::Account(_) => {}
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SimPositionExtra {
    pub last_price: f64,
    pub underlying_last_price: f64,
    pub future_margin: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimOrderExtra {
    pub frozen_margin: f64,
    pub frozen_premium: f64,
    pub user_id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SimTradeExtra {
    pub commission: f64,
    pub user_id: String,
}

#[derive(Debug)]
pub struct SimMarginSet {
    pub margin: f64,
    pub update: Option<crate::core::DataPulse>,
}

pub struct SimControl<'a> {
    pub(crate) core: &'a mut crate::core::TqCore,
    pub(crate) account: AccountKey,
}

impl SimControl<'_> {
    fn driver(&self) -> &SimDriver {
        self.core
            .sims
            .get(&self.account)
            .expect("SimControl 只为本地模拟账户建立")
    }

    fn index_costs(&self, symbol: &Symbol) -> Option<SimCosts> {
        self.driver().entry(symbol).and_then(|e| e.index_costs)
    }

    pub fn set_commission(
        &mut self,
        symbol: &Symbol,
        commission: f64,
    ) -> crate::model::Result<f64> {
        self.core
            .set_sim_commission(&self.account, symbol, commission)?;
        Ok(commission)
    }

    pub fn set_margin(
        &mut self,
        symbol: &Symbol,
        margin: f64,
    ) -> crate::model::Result<SimMarginSet> {
        let update = self.core.set_sim_margin(&self.account, symbol, margin)?;
        Ok(SimMarginSet { margin, update })
    }

    pub fn commission(&self, symbol: &Symbol) -> Option<f64> {
        let quote = self
            .core
            .sim_quote_published(symbol, self.index_costs(symbol));
        Some(self.driver().ledger.commission_for(symbol, quote.as_ref())).filter(|v| !v.is_nan())
    }

    pub fn margin(&self, symbol: &Symbol) -> Option<f64> {
        let quote = self
            .core
            .sim_quote_published(symbol, self.index_costs(symbol));
        Some(self.driver().ledger.margin_for(symbol, quote.as_ref())).filter(|v| !v.is_nan())
    }

    pub fn trade_log(&self) -> &std::collections::BTreeMap<crate::model::TradingDay, SimDayLog> {
        &self.driver().records.trade_log
    }

    pub fn stat(&self) -> Option<&SimStat> {
        self.driver().state.stat.as_ref()
    }

    pub fn position_extra(&self, symbol: &Symbol) -> Option<SimPositionExtra> {
        self.driver().state.positions_extra.get(symbol).copied()
    }

    pub fn order_extra(&self, order_id: &OrderId) -> Option<SimOrderExtra> {
        self.driver().records.orders_extra.get(order_id).cloned()
    }

    pub fn trade_extra(&self, trade_id: &crate::model::TradeId) -> Option<SimTradeExtra> {
        self.driver()
            .records
            .trades_extra
            .get(trade_id.as_str())
            .cloned()
    }
}
