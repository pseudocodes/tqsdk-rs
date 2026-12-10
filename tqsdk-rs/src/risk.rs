use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use crate::model::{
    AccountKey, Error, ExchangeId, Offset, Order, OrderId, Position, Result, RiskRejection, Symbol,
    Trade, TradingDay, invalid,
};
use crate::store::CellImage;
use crate::trade::{CancelOrder, OrderRequest};

#[derive(Clone, Copy, Debug)]
pub enum TradeAttempt<'a> {
    Insert {
        account: &'a AccountKey,
        order: &'a OrderRequest,
    },
    Cancel(&'a CancelOrder),
}

pub struct RiskContext<'a> {
    pub trading_day: TradingDay,
    pub monotonic_ns: u64,
    pub state: TradeStateView<'a>,
}

#[derive(Clone, Copy)]
pub struct TradeStateView<'a> {
    pub(crate) orders: &'a [Arc<CellImage<Order>>],
    pub(crate) trades: &'a [Arc<CellImage<Trade>>],
    pub(crate) positions: &'a [Arc<CellImage<Position>>],
}

impl<'a> TradeStateView<'a> {
    pub fn orders<'s>(&'s self, account: &'s AccountKey) -> impl Iterator<Item = &'a Order> + 's {
        self.orders
            .iter()
            .map(|i| &i.value)
            .filter(move |o| o.account == *account)
    }
    pub fn trades<'s>(&'s self, account: &'s AccountKey) -> impl Iterator<Item = &'a Trade> + 's {
        self.trades
            .iter()
            .map(|i| &i.value)
            .filter(move |t| t.account == *account)
    }
    pub fn order(&self, account: &AccountKey, order_id: &OrderId) -> Option<&'a Order> {
        self.orders
            .iter()
            .map(|i| &i.value)
            .find(|o| o.account == *account && o.order_id == *order_id)
    }
    pub fn position(&self, account: &AccountKey, symbol: &Symbol) -> Option<&'a Position> {
        self.positions
            .iter()
            .map(|i| &i.value)
            .find(|p| p.account == *account && p.symbol == *symbol)
    }
}

pub trait OrderGuard: Send {
    fn check(
        &mut self,
        attempt: TradeAttempt<'_>,
        context: &RiskContext<'_>,
    ) -> std::result::Result<(), RiskRejection>;
    fn accepted(&mut self, _attempt: TradeAttempt<'_>, _context: &RiskContext<'_>) {}
    fn trading_day_changed(&mut self, _trading_day: TradingDay) {}
    fn attached(&mut self, _context: &RiskContext<'_>) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GuardId(u64);

#[derive(Default)]
pub(crate) struct Guards {
    pub(crate) list: Vec<(GuardId, Box<dyn OrderGuard>)>,
    next: u64,
    pub(crate) day: Option<TradingDay>,
}

impl Guards {
    pub(crate) fn add(&mut self, guard: Box<dyn OrderGuard>) -> GuardId {
        self.next += 1;
        let id = GuardId(self.next);
        self.list.push((id, guard));
        id
    }

    pub(crate) fn remove(&mut self, id: GuardId) -> Option<Box<dyn OrderGuard>> {
        let at = self.list.iter().position(|(g, _)| *g == id)?;
        Some(self.list.remove(at).1)
    }

    pub(crate) fn run(
        &mut self,
        attempt: TradeAttempt<'_>,
        context: &RiskContext<'_>,
    ) -> Result<()> {
        for (_, guard) in &mut self.list {
            let checked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                guard.check(attempt, context)
            }));
            match checked {
                Ok(Ok(())) => {}
                Ok(Err(rejection)) => return Err(Error::RiskRejected(rejection)),
                Err(_) => return invalid("本地风控规则在检查时 panic，本次提交没有入队"),
            }
        }
        for (_, guard) in &mut self.list {
            let accepted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                guard.accepted(attempt, context)
            }));
            if accepted.is_err() {
                return invalid("本地风控规则在计数时 panic，本次提交没有入队");
            }
        }
        Ok(())
    }
}

fn reject(code: &str, message: String) -> std::result::Result<(), RiskRejection> {
    Err(RiskRejection {
        code: code.to_owned(),
        message,
    })
}

fn open_insert<'a>(
    attempt: TradeAttempt<'a>,
    account: &AccountKey,
    symbols: &[Symbol],
) -> Option<&'a OrderRequest> {
    match attempt {
        TradeAttempt::Insert { account: a, order }
            if a == account && order.offset == Offset::Open && symbols.contains(&order.symbol) =>
        {
            Some(order)
        }
        _ => None,
    }
}

fn check_limit(limit: i64, name: &str) -> Result<()> {
    if limit < 0 {
        return invalid(format!("参数 {name} 必须大于 0 的数字"));
    }
    Ok(())
}

pub struct OpenCountsLimit {
    account: AccountKey,
    limit: i64,
    symbols: Vec<Symbol>,
    data: BTreeMap<Symbol, i64>,
}

impl OpenCountsLimit {
    pub fn new(account: AccountKey, limit: i64, symbols: Vec<Symbol>) -> Result<Self> {
        check_limit(limit, "open_volumes_limit")?;
        let data = symbols.iter().map(|s| (s.clone(), 0)).collect();
        Ok(Self {
            account,
            limit,
            symbols,
            data,
        })
    }
}

impl OrderGuard for OpenCountsLimit {
    fn attached(&mut self, context: &RiskContext<'_>) {
        for order in context.state.orders(&self.account) {
            if order.offset == Offset::Open
                && let Some(n) = self.data.get_mut(&order.symbol)
            {
                *n += 1;
            }
        }
    }
    fn check(
        &mut self,
        attempt: TradeAttempt<'_>,
        _: &RiskContext<'_>,
    ) -> std::result::Result<(), RiskRejection> {
        let Some(order) = open_insert(attempt, &self.account, &self.symbols) else {
            return Ok(());
        };
        let n = self.data[&order.symbol];
        if n + 1 > self.limit {
            return reject(
                "OPEN_COUNTS_LIMIT",
                format!(
                    "触发风控规则，合约 {} 开仓到达交易日内开仓次数限制 {}, 已下单次数 {n}",
                    order.symbol, self.limit
                ),
            );
        }
        Ok(())
    }
    fn accepted(&mut self, attempt: TradeAttempt<'_>, _: &RiskContext<'_>) {
        if let Some(order) = open_insert(attempt, &self.account, &self.symbols) {
            *self.data.get_mut(&order.symbol).expect("受限合约") += 1;
        }
    }
    fn trading_day_changed(&mut self, _: TradingDay) {
        self.data.values_mut().for_each(|n| *n = 0);
    }
}

pub struct OpenVolumesLimit {
    account: AccountKey,
    limit: i64,
    symbols: Vec<Symbol>,
    data: BTreeMap<Symbol, i64>,
}

impl OpenVolumesLimit {
    pub fn new(account: AccountKey, limit: i64, symbols: Vec<Symbol>) -> Result<Self> {
        check_limit(limit, "open_volumes_limit")?;
        let data = symbols.iter().map(|s| (s.clone(), 0)).collect();
        Ok(Self {
            account,
            limit,
            symbols,
            data,
        })
    }
}

impl OrderGuard for OpenVolumesLimit {
    fn attached(&mut self, context: &RiskContext<'_>) {
        for trade in context.state.trades(&self.account) {
            if trade.offset == Offset::Open
                && let Some(n) = self.data.get_mut(&trade.symbol)
            {
                *n += trade.volume;
            }
        }
    }
    fn check(
        &mut self,
        attempt: TradeAttempt<'_>,
        _: &RiskContext<'_>,
    ) -> std::result::Result<(), RiskRejection> {
        let Some(order) = open_insert(attempt, &self.account, &self.symbols) else {
            return Ok(());
        };
        let n = self.data[&order.symbol];
        if n + order.volume > self.limit {
            return reject(
                "OPEN_VOLUMES_LIMIT",
                format!(
                    "触发风控规则，合约 {} 开仓到达交易日内开仓手数限制 {}, 已下单手数 {n}, 即将下单手数 {}",
                    order.symbol, self.limit, order.volume
                ),
            );
        }
        Ok(())
    }
    fn accepted(&mut self, attempt: TradeAttempt<'_>, _: &RiskContext<'_>) {
        if let Some(order) = open_insert(attempt, &self.account, &self.symbols) {
            *self.data.get_mut(&order.symbol).expect("受限合约") += order.volume;
        }
    }
    fn trading_day_changed(&mut self, _: TradingDay) {
        self.data.values_mut().for_each(|n| *n = 0);
    }
}

pub struct AccOpenVolumesLimit {
    account: AccountKey,
    limit: i64,
    symbols: Vec<Symbol>,
    open_volumes: i64,
}

impl AccOpenVolumesLimit {
    pub fn new(account: AccountKey, limit: i64, symbols: Vec<Symbol>) -> Result<Self> {
        check_limit(limit, "open_volumes_limit")?;
        Ok(Self {
            account,
            limit,
            symbols,
            open_volumes: 0,
        })
    }
}

impl OrderGuard for AccOpenVolumesLimit {
    fn attached(&mut self, context: &RiskContext<'_>) {
        for trade in context.state.trades(&self.account) {
            if trade.offset == Offset::Open && self.symbols.contains(&trade.symbol) {
                self.open_volumes += trade.volume;
            }
        }
    }
    fn check(
        &mut self,
        attempt: TradeAttempt<'_>,
        _: &RiskContext<'_>,
    ) -> std::result::Result<(), RiskRejection> {
        let Some(order) = open_insert(attempt, &self.account, &self.symbols) else {
            return Ok(());
        };
        if self.open_volumes + order.volume > self.limit {
            return reject(
                "ACC_OPEN_VOLUMES_LIMIT",
                format!(
                    "触发风控规则，所有合约日内合约开仓不超过 {} 手, 已下单手数 {}",
                    self.limit, self.open_volumes
                ),
            );
        }
        Ok(())
    }
    fn accepted(&mut self, attempt: TradeAttempt<'_>, _: &RiskContext<'_>) {
        if let Some(order) = open_insert(attempt, &self.account, &self.symbols) {
            self.open_volumes += order.volume;
        }
    }
    fn trading_day_changed(&mut self, _: TradingDay) {
        self.open_volumes = 0;
    }
}

const SECOND_NS: u64 = 1_000_000_000;

pub struct OrderRateLimit {
    account: AccountKey,
    limit: u32,
    stamps: BTreeMap<ExchangeId, VecDeque<u64>>,
}

impl OrderRateLimit {
    pub fn new(
        account: AccountKey,
        limit_per_second: u32,
        exchanges: Vec<ExchangeId>,
    ) -> Result<Self> {
        if limit_per_second == 0 {
            return invalid("参数 limit_per_second 必须大于 0 的数字");
        }
        Ok(Self {
            account,
            limit: limit_per_second,
            stamps: exchanges
                .into_iter()
                .map(|e| (e, VecDeque::new()))
                .collect(),
        })
    }

    fn target(
        &self,
        attempt: TradeAttempt<'_>,
        context: &RiskContext<'_>,
    ) -> Option<(ExchangeId, &'static str)> {
        let (account, exchange, operation) = match attempt {
            TradeAttempt::Insert { account, order } => (
                account,
                ExchangeId::from(order.symbol.exchange_id()),
                "报单操作",
            ),
            TradeAttempt::Cancel(cancel) => {
                let order = context.state.order(&cancel.account, &cancel.order_id)?;
                (
                    &cancel.account,
                    ExchangeId::from(order.symbol.exchange_id()),
                    "撤单操作",
                )
            }
        };
        (*account == self.account && self.stamps.contains_key(&exchange))
            .then_some((exchange, operation))
    }
}

impl OrderGuard for OrderRateLimit {
    fn check(
        &mut self,
        attempt: TradeAttempt<'_>,
        context: &RiskContext<'_>,
    ) -> std::result::Result<(), RiskRejection> {
        let Some((exchange, operation)) = self.target(attempt, context) else {
            return Ok(());
        };
        let now = context.monotonic_ns;
        let stamps = self.stamps.get_mut(&exchange).expect("受限交易所");
        stamps.retain(|t| now.saturating_sub(*t) < SECOND_NS);
        let count = stamps.len();
        if count as u64 + 1 > u64::from(self.limit) {
            return reject(
                "ORDER_RATE_LIMIT",
                format!(
                    "触发风控规则，交易所 {exchange}, 每秒订单操作次数超过阈值 {}, 当前秒内已操作次数 {count}, 拒绝第 {} 次{operation}",
                    self.limit,
                    count + 1
                ),
            );
        }
        Ok(())
    }
    fn accepted(&mut self, attempt: TradeAttempt<'_>, context: &RiskContext<'_>) {
        if let Some((exchange, _)) = self.target(attempt, context) {
            self.stamps
                .get_mut(&exchange)
                .expect("受限交易所")
                .push_back(context.monotonic_ns);
        }
    }
    fn trading_day_changed(&mut self, _: TradingDay) {
        self.stamps.values_mut().for_each(VecDeque::clear);
    }
}
