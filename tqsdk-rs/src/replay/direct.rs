use super::*;
use crate::core::class_name;
use crate::model::{PriceType, TimeCondition};
use crate::sim::{SimDriver, StatTrade, stat_with_trades};
use crate::trade::{check_structure, check_with_quote};

mod book;

const MINUTE: i64 = 60_000_000_000;

fn fill_average(price: f64, volume: i64) -> f64 {
    let v = volume as f64;
    (0.0 + v * price) / v
}

pub struct ImmediateOrder<'a> {
    pub order_id: &'a OrderId,
    pub command: ReplayCommandRecord,
    pub volume: i64,
    pub direction: &'static str,
    pub offset: &'static str,
    pub day: TradingDay,
    pub timestamp: i64,
    pub result: std::result::Result<(f64, f64), &'static str>,
}

impl<'a> ImmediateOrder<'a> {
    fn new(
        req: &'a OrderRequest,
        command: ReplayCommandRecord,
        day: TradingDay,
        timestamp: i64,
        result: std::result::Result<(f64, f64), &'static str>,
    ) -> Self {
        Self {
            order_id: req.order_id.as_ref().expect("已检查委托号"),
            command,
            volume: req.volume,
            direction: crate::protocol::wire_name(DIRECTION, req.direction),
            offset: crate::protocol::wire_name(OFFSET, req.offset),
            day,
            timestamp,
            result,
        }
    }

    pub fn trade_price(&self) -> Option<f64> {
        self.result
            .ok()
            .map(|(price, _)| fill_average(price, self.volume))
    }

    pub fn trade_id(&self) -> String {
        format!("{}|{}", self.order_id.as_str(), self.volume)
    }

    pub fn last_msg(&self) -> &'static str {
        self.result.err().unwrap_or("全部成交")
    }

    pub fn volume_left(&self) -> i64 {
        if self.result.is_ok() { 0 } else { self.volume }
    }
}

pub struct ImmediateReplay<'a> {
    pub orders: Vec<ImmediateOrder<'a>>,
    pub account_id: String,
    pub symbol: Symbol,
    pub days: BTreeMap<TradingDay, SimDayLog>,
    pub stat: Option<SimStat>,
    pub diagnostics: ReplayDiagnostics,
}

impl ImmediateReplay<'_> {
    pub(super) fn into_result(mut self) -> ReplayResult {
        let mut commands = Vec::with_capacity(self.orders.len());
        let mut orders = Vec::with_capacity(self.orders.len());
        for row in self.orders {
            if let Ok((price, commission)) = row.result {
                let id = row.trade_id();
                let trade = crate::sim::SimTrade {
                    user_id: self.account_id.clone(),
                    order_id: row.order_id.to_string(),
                    trade_id: id.clone(),
                    exchange_trade_id: id,
                    exchange_id: self.symbol.exchange_id().to_owned(),
                    instrument_id: self.symbol.instrument_id().to_owned(),
                    direction: row.direction.to_owned(),
                    offset: row.offset.to_owned(),
                    price,
                    volume: row.volume,
                    trade_date_time: row.timestamp,
                    commission,
                };
                self.days
                    .get_mut(&row.day)
                    .expect("成交已结算")
                    .trades
                    .push(trade);
            }
            orders.push(ReplayOrderRecord {
                order_id: row.order_id.clone(),
                status: OrderStatus::Finished,
                volume_left: row.volume_left(),
                last_msg: row.last_msg().to_owned(),
                trade_price: row.trade_price(),
            });
            commands.push(row.command);
        }
        ReplayResult {
            commands,
            orders,
            trade_log: self.days,
            stat: self.stat,
            diagnostics: self.diagnostics,
        }
    }
}

struct MinuteBars<'a> {
    open: &'a [f64],
    close: &'a [f64],
    range: Option<(&'a [f64], &'a [f64])>,
}

impl<'a> MinuteBars<'a> {
    fn new(case: &'a OfflineCase, run: &ReplayRun, bars: &[(i64, i64)]) -> Option<Self> {
        let name = run.symbol.as_str();
        if run.duration != Duration::from_secs(60)
            || name.len() > 24
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".@_".contains(&c))
            || name.starts_with("KQ.m@")
            || run.width > 10_000
        {
            return None;
        }
        let (first_id, times) = case.bar_times(name, MINUTE).ok()?;
        let (first, start) = *bars.first()?;
        let (last, end) = *bars.last()?;
        let left = usize::try_from(first.checked_sub(first_id)?).ok()?;
        let right = left.checked_add(bars.len())?;
        let options = CoreOptions::default();
        let width = options.backtest_view_width;
        if 2 * width > options.max_backtest_batch_rows
            || 800 * width + 4096 > options.max_packet_bytes
        {
            return None;
        }
        if (first_id != 0 && left < width)
            || last > 999_999_999
            || start <= run.backtest.start_ns
            || end.checked_add(MINUTE - 1000)? >= run.backtest.end_ns
            || (left > 0 && times[left - 1].checked_add(MINUTE - 1000)? >= run.backtest.start_ns)
        {
            return None;
        }
        let covered = &times[left.saturating_sub(width)..right];
        if covered.iter().any(|t| t % 1000 != 0)
            || covered
                .windows(2)
                .any(|w| w[0].saturating_add(MINUTE) > w[1])
        {
            return None;
        }
        let series = case.series_of(name, MINUTE).ok()?;
        let open = &series.prices("open")?[left..right];
        let close = &series.prices("close")?[left..right];
        let range = series
            .prices("high")
            .zip(series.prices("low"))
            .map(|(high, low)| (&high[left..right], &low[left..right]));
        Some(Self { open, close, range })
    }
}

fn advance_to(runner: &mut Runner, ns: i64) -> Option<()> {
    loop {
        let now = runner.session.core().backtest_now()?;
        if now == ns {
            return Some(());
        }
        if now > ns || matches!(runner.advance().ok()?, Step::Finished) {
            return None;
        }
    }
}

fn idle_prefix(
    runner: &mut Runner,
    run: &ReplayRun,
    bars: &[(i64, i64)],
    start: usize,
) -> Option<()> {
    if start < 2 {
        return Some(());
    }
    advance_to(runner, bars[0].1)?;
    let core = runner.session.core_mut();
    let md = core.backtest.as_mut()?;
    md.replay_tick(run.symbol.as_str(), bars.last()?.1 + MINUTE - 1000)?;
    let sim = core.sims.get_mut(run.account.key())?;
    if !sim.state.entries.is_empty() || sim.ledger.positions().next().is_some() {
        return None;
    }
    md.seek_before_first_order(bars[start].0)?;
    for (i, &(_, open)) in bars[..start].iter().enumerate() {
        for now in [open, open + MINUTE - 1000]
            .into_iter()
            .skip(usize::from(i == 0))
        {
            sim.observe_datetime(now, None);
            sim.roll_day();
            sim.set_current(now);
        }
    }
    runner.rounds += 2 * start as u64 - 1;
    Some(())
}

pub(super) fn try_run<'a>(
    case: &Arc<OfflineCase>,
    run: &ReplayRun,
    commands: &'a [ReplayCommand],
    bars: &[(i64, i64)],
) -> Option<ReplayExport<'a>> {
    let prices = MinuteBars::new(case, run, bars)?;
    let options = CoreOptions::default();
    let mut use_book = false;
    for group in commands.chunk_by(|a, b| a.bar_id == b.bar_id) {
        if group.len() > options.max_staged_envelopes {
            return None;
        }
        for command in group {
            if let ReplayAction::Insert(req) = &command.action {
                check_structure(req).ok()?;
                use_book |=
                    req.price_type != PriceType::Market || req.time_condition != TimeCondition::Ioc;
            } else {
                use_book = true;
            }
        }
    }

    let mut runner = Runner::new(case.clone(), run, run.width.max(4)).ok()?;
    let series = runner.setup(run).ok()?;
    let setup_rounds = runner.rounds;
    let key = run.account.key();
    let symbol = &run.symbol;
    let start = commands
        .first()
        .map_or(0, |c| (c.bar_id - bars[0].0) as usize);
    let (first, first_ns) = bars[start];
    idle_prefix(&mut runner, run, bars, start)?;
    advance_to(&mut runner, first_ns)?;
    let tail = series
        .with_columns(|r| r.len().checked_sub(1).and_then(|i| r.row_id(i)))
        .ok()?;
    if tail != Some(first) {
        return None;
    }

    let mut records = Vec::new();
    let mut initial = Vec::new();
    for c in commands.iter().take_while(|c| c.bar_id == first) {
        let commit = runner.submit(&c.action).ok()?;
        if let Some(order) = commit.order {
            initial.push(order);
        }
        records.push(ReplayCommandRecord {
            seq: c.seq,
            round: runner.rounds,
            command: commit.command,
        });
    }
    if !initial.is_empty() {
        loop {
            if matches!(runner.advance().ok()?, Step::Finished)
                || runner.session.core().backtest_now()? != first_ns
            {
                return None;
            }
            if runner.session.core().sims.get(key)?.entry(symbol)?.ready {
                break;
            }
        }
        if initial
            .iter()
            .any(|order| order.with(|o| o.status == OrderStatus::Pending))
        {
            return None;
        }
    }
    let core = runner.session.core_mut();
    let tick = core
        .backtest
        .as_ref()?
        .replay_tick(symbol.as_str(), bars.last()?.1 + MINUTE - 1000)?;
    let mut driver = core.sims.remove(key)?;
    let quote = core.published_quote(symbol)?;
    let class = class_name(&quote.ins_class);
    if !matches!(class, "INDEX" | "FUTURE")
        || quote.price_tick != Some(tick)
        || (!commands.is_empty()
            && (!driver.ledger.margin_per_lot(symbol).is_finite()
                || driver.ledger.positions().count() != 1
                || !driver.entry(symbol)?.queue.is_empty()))
    {
        return None;
    }

    if initial.len() != records.len()
        || initial
            .iter()
            .any(|order| order.with(|o| o.status != OrderStatus::Finished || o.volume_left != 0))
        || (use_book
            && commands[records.len()..].iter().any(|c| match &c.action {
                ReplayAction::Cancel(_) => true,
                ReplayAction::Insert(req) => {
                    let i = (c.bar_id - bars[0].0) as usize;
                    !crate::sim::SimLedger::crosses_open(req, prices.open[i], tick)
                }
            }))
    {
        let mut receipt = book::Receipts::new(
            case.input_id(),
            runner.rounds,
            setup_rounds,
            records,
            commands,
        );
        for order in initial {
            receipt.initial(order.snapshot())?;
        }
        return receipt
            .run(driver, tick, &quote, &prices, &bars[start..], commands)
            .map(ReplayExport::Complete);
    }
    if driver.ledger.alive_orders(symbol).next().is_some() {
        return None;
    }
    let mut rounds = runner.rounds;
    let mut orders = Vec::with_capacity(commands.len());
    let mut next = records.len();
    let initial_trades = driver.ledger.take_replay_trades();
    if initial_trades.len() != next {
        return None;
    }
    for ((cmd, rec), trade) in commands.iter().zip(records).zip(initial_trades) {
        let ReplayAction::Insert(req) = &cmd.action else {
            return None;
        };
        orders.push(ImmediateOrder::new(
            req,
            rec,
            driver.trading_day(),
            trade.trade_date_time,
            Ok((trade.price, trade.commission)),
        ));
    }
    let mut intervals = Vec::new();
    let mut session_day = None;
    let mut settled_day = driver.trading_day();
    for (i, &(id, time)) in bars.iter().enumerate().skip(start) {
        if i != start {
            mark(
                &mut driver,
                symbol,
                time,
                prices.open[i],
                tick,
                !commands.is_empty(),
            );
            rounds += 1;
            if commands.get(next).is_some_and(|c| c.bar_id == id) {
                let now = driver.time(None).current_datetime_ns;
                let day = crate::core::trading_day_start_ns(now);
                if session_day != Some(day) {
                    session_day = Some(day);
                    settled_day = driver.trading_day();
                    intervals.clear();
                    intervals.extend(crate::sim::trading_intervals(&quote.trading_time, day));
                }
                let tradable = intervals.iter().any(|&(a, b)| a <= now && now < b);
                while let Some(c) = commands.get(next).filter(|c| c.bar_id == id) {
                    let ReplayAction::Insert(req) = &c.action else {
                        return None;
                    };
                    check_with_quote(req, Some(class), false).ok()?;
                    let result = driver.ledger.immediate(req, tradable)?;
                    let record = ReplayCommandRecord {
                        seq: c.seq,
                        round: rounds,
                        command: CommandId(orders.last()?.command.command.get() + 1),
                    };
                    orders.push(ImmediateOrder::new(req, record, settled_day, now, result));
                    next += 1;
                }
                rounds += 1;
            }
        }
        mark(
            &mut driver,
            symbol,
            time + MINUTE - 1000,
            prices.close[i],
            tick,
            !commands.is_empty(),
        );
        rounds += 1;
    }
    if next != commands.len() {
        return None;
    }
    driver.settle();
    let trades: Vec<_> = orders
        .iter()
        .filter_map(|r| {
            let (price, _) = r.result.ok()?;
            Some(StatTrade {
                exchange_id: symbol.exchange_id(),
                instrument_id: symbol.instrument_id(),
                direction: r.direction,
                offset: r.offset,
                volume: r.volume,
                price,
            })
        })
        .collect();
    let days = driver.records.trade_log;
    let stat = stat_with_trades(&days, &|_| quote.volume_multiple.unwrap_or(0), &trades);
    Some(ReplayExport::Immediate(ImmediateReplay {
        orders,
        days,
        account_id: driver.ledger.account_id().to_owned(),
        symbol: symbol.clone(),
        stat,
        diagnostics: ReplayDiagnostics {
            input_id: case.input_id().to_owned(),
            rounds: rounds + 1,
            setup_rounds,
            commands: next,
        },
    }))
}

fn mark(driver: &mut SimDriver, symbol: &Symbol, time: i64, price: f64, tick: f64, active: bool) {
    driver.observe_datetime(time, None);
    driver.roll_day();
    if active {
        driver.ledger.mark_bar(symbol, time, price, tick);
    }
    driver.set_current(time);
}
