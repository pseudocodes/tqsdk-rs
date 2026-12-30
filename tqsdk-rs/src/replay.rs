use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use crate::auth::{AuthAccess, AuthRequest, AuthSource, ConnectOptions, Provider};
use crate::backtest::BacktestSpec;
use crate::core::CoreOptions;
use crate::model::{
    CommandId, Error, KlineKey, OrderId, OrderStatus, Readiness, Result, Symbol, TradingAccount,
    TradingDay, WaitState, invalid,
};
use crate::native::{PumpOutcome, Session, SessionOptions};
use crate::offline::OfflineCase;
use crate::protocol::{DIRECTION, OFFSET, PRICE_TYPE, TIME_CONDITION, VOLUME_CONDITION};
use crate::sim::{SimDayLog, SimStat};
use crate::store::{LiveRef, SeriesRef};
use crate::trade::{CancelOrder, OrderRequest};

mod direct;
pub use direct::{ImmediateOrder, ImmediateReplay};

#[derive(Clone, Debug)]
pub struct ReplayRun {
    pub backtest: BacktestSpec,
    pub symbol: Symbol,
    pub duration: Duration,
    pub width: usize,
    pub account: TradingAccount,
    pub preload: Vec<Symbol>,
    pub commission: Vec<(Symbol, f64)>,
    pub margin: Vec<(Symbol, f64)>,
}

#[derive(Clone, Debug)]
pub struct ReplayCommand {
    pub seq: u64,
    pub bar_id: i64,
    pub bar_ns: i64,
    pub action: ReplayAction,
}

#[derive(Clone, Debug)]
pub enum ReplayAction {
    Insert(OrderRequest),
    Cancel(OrderId),
}

impl ReplayCommand {
    #[allow(clippy::too_many_arguments)]
    pub fn from_wire(
        seq: u64,
        bar_id: i64,
        bar_ns: i64,
        kind: &str,
        order_id: &str,
        symbol: &Symbol,
        direction: Option<&str>,
        offset: Option<&str>,
        volume: Option<i64>,
        price_type: Option<&str>,
        limit_price: Option<f64>,
        time_condition: Option<&str>,
        volume_condition: Option<&str>,
    ) -> Result<Self> {
        fn pick<T: Copy>(
            table: &[(T, &str)],
            value: Option<&str>,
            what: &str,
            seq: u64,
        ) -> Result<T> {
            let value = value.unwrap_or_default();
            table
                .iter()
                .find(|(_, s)| *s == value)
                .map(|(v, _)| *v)
                .ok_or_else(|| {
                    Error::InvalidRequest(format!("第 {seq} 条指令的 {what} 不合法：{value:?}"))
                })
        }
        let action = match kind {
            "Cancel" => ReplayAction::Cancel(OrderId::from(order_id)),
            "Insert" => ReplayAction::Insert(OrderRequest {
                symbol: symbol.clone(),
                direction: pick(DIRECTION, direction, "direction", seq)?,
                offset: pick(OFFSET, offset, "offset", seq)?,
                volume: volume
                    .ok_or_else(|| Error::InvalidRequest(format!("第 {seq} 条指令缺少 volume")))?,
                price_type: pick(PRICE_TYPE, price_type, "price_type", seq)?,
                limit_price,
                time_condition: pick(TIME_CONDITION, time_condition, "time_condition", seq)?,
                volume_condition: pick(
                    VOLUME_CONDITION,
                    volume_condition,
                    "volume_condition",
                    seq,
                )?,
                offset_leg2: None,
                is_swap_order: false,
                order_id: Some(OrderId::from(order_id)),
            }),
            other => {
                return invalid(format!(
                    "第 {seq} 条指令的 kind 应为 Insert 或 Cancel：{other:?}"
                ));
            }
        };
        Ok(Self {
            seq,
            bar_id,
            bar_ns,
            action,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplayCommandRecord {
    pub seq: u64,
    pub round: u64,
    pub command: CommandId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplayOrderRecord {
    pub order_id: OrderId,
    pub status: OrderStatus,
    pub volume_left: i64,
    pub last_msg: String,
    pub trade_price: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ReplayDiagnostics {
    pub input_id: String,
    pub rounds: u64,
    pub setup_rounds: u64,
    pub commands: usize,
}

#[derive(Clone, Debug)]
pub struct ReplayResult {
    pub commands: Vec<ReplayCommandRecord>,
    pub orders: Vec<ReplayOrderRecord>,
    pub trade_log: BTreeMap<TradingDay, SimDayLog>,
    pub stat: Option<SimStat>,
    pub diagnostics: ReplayDiagnostics,
}

fn check(
    case: &OfflineCase,
    run: &ReplayRun,
    commands: &[ReplayCommand],
) -> Result<Vec<(i64, i64)>> {
    if !run.account.is_local_sim() {
        return invalid(format!("回放只支持本地模拟账户：{}", run.account.key()));
    }
    let (first_id, times) = case.bar_times(run.symbol.as_str(), run.duration.as_nanos() as i64)?;
    let spec = &run.backtest;
    let bars: Vec<(i64, i64)> = times
        .iter()
        .enumerate()
        .filter(|(_, t)| (spec.start_ns..=spec.end_ns).contains(*t))
        .map(|(i, t)| (first_id + i as i64, *t))
        .collect();
    let mut inserted = HashSet::with_capacity(commands.len());
    let mut prev: Option<&ReplayCommand> = None;
    for c in commands {
        let fail = |m: String| Error::InvalidRequest(format!("第 {} 条指令：{m}", c.seq));
        if let Some(p) = prev {
            if c.seq <= p.seq {
                return Err(fail(format!("seq 没有递增（前一条是 {}）", p.seq)));
            }
            if c.bar_ns < p.bar_ns {
                return Err(fail("bar_ns 比前一条早".into()));
            }
        }
        prev = Some(c);
        let bar = bars
            .first()
            .and_then(|&(first, _)| c.bar_id.checked_sub(first))
            .and_then(|i| usize::try_from(i).ok())
            .and_then(|i| bars.get(i));
        if bar != Some(&(c.bar_id, c.bar_ns)) {
            return Err(fail(format!(
                "（bar_id {}，bar_ns {}）不是回测区间里 {} 的一根 K 线",
                c.bar_id, c.bar_ns, run.symbol
            )));
        }
        match &c.action {
            ReplayAction::Insert(req) => {
                if req.symbol != run.symbol {
                    return Err(fail(format!("合约 {} 不是 {}", req.symbol, run.symbol)));
                }
                let id = req.order_id.as_ref().filter(|id| !id.as_str().is_empty());
                let Some(id) = id else {
                    return Err(fail("下单要给出 order_id".into()));
                };
                if !inserted.insert(id) {
                    return Err(fail(format!("order_id {id} 重复")));
                }
            }
            ReplayAction::Cancel(id) if !inserted.contains(id) => {
                return Err(fail(format!("撤单引用的 {id} 不是之前的下单")));
            }
            ReplayAction::Cancel(_) => {}
        }
    }
    Ok(bars)
}

struct Runner {
    session: Session,
    account: TradingAccount,
    rounds: u64,
    phase: &'static str,
}

enum Step {
    Published,
    Finished,
}

impl Runner {
    fn new(case: Arc<OfflineCase>, run: &ReplayRun, view_width: usize) -> Result<Self> {
        let core = CoreOptions {
            session_nonce: "replay".into(),
            backtest: Some(run.backtest),
            backtest_view_width: view_width,
            ..CoreOptions::default()
        };
        let provider = Provider::new(|_: AuthRequest| async {
            Ok(AuthAccess::anonymous("ws://offline/md".parse()?))
        });
        let mut options = SessionOptions::new(ConnectOptions::new(AuthSource::Provider(provider)));
        options.core = core;
        let session = Session::offline(options, std::slice::from_ref(&run.account), case)?;
        Ok(Self {
            session,
            account: run.account.clone(),
            rounds: 0,
            phase: "初始化",
        })
    }

    fn advance(&mut self) -> Result<Step> {
        loop {
            match self.session.pump_backtest(None)? {
                PumpOutcome::Updated => {
                    self.session.finish(WaitState::Updated);
                    self.rounds += 1;
                    let core = self.session.core_mut();
                    core.take_sim_events();
                    if core.diagnostics().sim_events_dropped > 0 {
                        return invalid("模拟账户的委托事件被丢弃，回放结果会不完整");
                    }
                    return Ok(Step::Published);
                }
                PumpOutcome::Finished => return Ok(Step::Finished),
                PumpOutcome::Woken => {}
                other => return invalid(format!("回放中出现意外的推进结果 {other:?}")),
            }
        }
    }

    fn until(&mut self, what: &str, ready: impl Fn(&Session) -> Result<bool>) -> Result<()> {
        while !ready(&self.session)? {
            if let Step::Finished = self.advance()? {
                return invalid(format!("回测在{what}之前结束"));
            }
        }
        Ok(())
    }

    fn setup(&mut self, run: &ReplayRun) -> Result<SeriesRef<crate::model::Kline>> {
        let key = self.account.key().clone();
        self.until("就绪", |s| Ok(s.ready()))?;
        for symbol in &run.preload {
            self.session
                .core_mut()
                .ensure_metadata(std::slice::from_ref(symbol))?;
            self.until("取得合约信息", |s| {
                Ok(s.core().metadata_readiness(symbol)? == Readiness::Ready)
            })?;
            self.session.core_mut().position(&key, symbol)?;
        }
        for (symbol, value) in &run.commission {
            self.session
                .core_mut()
                .sim(&key)?
                .set_commission(symbol, *value)?;
        }
        for (symbol, value) in &run.margin {
            let set = self
                .session
                .core_mut()
                .sim(&key)?
                .set_margin(symbol, *value)?;
            if set.update.is_some() {
                self.rounds += 1;
            }
        }
        let kline = KlineKey::new(run.symbol.clone(), run.duration.as_nanos() as i64)?;
        let series = self.session.core_mut().klines(&kline, run.width)?;
        self.until("K 线就绪", |s| {
            Ok(s.core().series_readiness(&series)? == Readiness::Ready)
        })?;
        let quote = self.session.core_mut().quote(&run.symbol)?;
        self.until("报价就绪", |s| {
            Ok(s.core().quote_readiness(&quote)? == Readiness::Ready)
        })?;
        self.session.core_mut().account(&key, "CNY")?;
        self.session.core_mut().position(&key, &run.symbol)?;
        Ok(series)
    }

    fn submit(&mut self, action: &ReplayAction) -> Result<crate::trade::TradeCommit> {
        let key = self.account.key();
        let core = self.session.core_mut();
        let prepared = match action {
            ReplayAction::Insert(req) => core.prepare_insert(key, req.clone())?,
            ReplayAction::Cancel(id) => core.prepare_cancel(&CancelOrder {
                account: key.clone(),
                order_id: id.clone(),
            })?,
        };
        core.commit_trade(prepared)
    }

    fn fail(&self, seq: u64, done: usize, e: Error) -> Error {
        Error::InvalidRequest(format!(
            "第 {seq} 条指令提交失败（已提交 {done} 条，最近一次发布第 {} 轮，阶段：{}）：{e}",
            self.rounds, self.phase
        ))
    }
}

pub fn replay_orders(
    case: Arc<OfflineCase>,
    run: ReplayRun,
    commands: &[ReplayCommand],
) -> Result<ReplayResult> {
    match replay_for_export(case, run, commands)? {
        ReplayExport::Complete(result) => Ok(result),
        ReplayExport::Immediate(rows) => Ok(rows.into_result()),
    }
}

pub enum ReplayExport<'a> {
    Complete(ReplayResult),
    Immediate(ImmediateReplay<'a>),
}

pub fn replay_for_export<'a>(
    case: Arc<OfflineCase>,
    run: ReplayRun,
    commands: &'a [ReplayCommand],
) -> Result<ReplayExport<'a>> {
    let bars = check(&case, &run, commands)?;
    if let Some(result) = direct::try_run(&case, &run, commands, &bars) {
        return Ok(result);
    }
    replay_session(case, run, commands, &bars).map(ReplayExport::Complete)
}

fn replay_session(
    case: Arc<OfflineCase>,
    run: ReplayRun,
    commands: &[ReplayCommand],
    bars: &[(i64, i64)],
) -> Result<ReplayResult> {
    let input_id = case.input_id().to_owned();
    let mut r = Runner::new(case, &run, CoreOptions::default().backtest_view_width)?;
    let series = r.setup(&run)?;
    let setup_rounds = r.rounds;
    r.phase = "回放";
    let key = run.account.key().clone();
    let (mut next_bar, mut next_cmd) = (0usize, 0usize);
    let mut last: Option<(i64, i64)> = None;
    let mut records = Vec::with_capacity(commands.len());
    let mut orders: Vec<(OrderId, LiveRef<crate::model::Order>)> = Vec::new();
    loop {
        let tail = series.with_columns(|read| {
            let n = read.len();
            (n > 0)
                .then(|| read.row_id(n - 1).zip(read.row(n - 1)))
                .flatten()
                .map(|(id, k)| (id, k.datetime_ns))
        })?;
        if let Some(bar) = tail.filter(|b| b.1 >= run.backtest.start_ns && Some(*b) != last) {
            last = Some(bar);
            match bars.get(next_bar) {
                Some(expected) if *expected == bar => {}
                expected => {
                    return invalid(format!(
                        "回放的 K 线与快照不一致：预期（行号，开盘时间）{expected:?}，实际 {bar:?}"
                    ));
                }
            }
            next_bar += 1;
            let now = r.session.core().backtest_status()?.current_ns;
            if now != bar.1 {
                return invalid(format!(
                    "第 {} 行开盘时回测时间是 {now}，不是 {}",
                    bar.0, bar.1
                ));
            }
            while let Some(c) = commands.get(next_cmd).filter(|c| c.bar_id == bar.0) {
                let commit = r
                    .submit(&c.action)
                    .map_err(|e| r.fail(c.seq, next_cmd, e))?;
                if let (ReplayAction::Insert(req), Some(order)) = (&c.action, commit.order) {
                    orders.push((req.order_id.clone().expect("已校验"), order));
                }
                records.push(ReplayCommandRecord {
                    seq: c.seq,
                    round: r.rounds,
                    command: commit.command,
                });
                next_cmd += 1;
            }
        }
        if let Step::Finished = r.advance()? {
            break;
        }
    }
    if next_cmd != commands.len() || next_bar != bars.len() {
        return invalid(format!(
            "回测结束时还有指令或 K 线没有处理：指令 {next_cmd}/{}，K 线 {next_bar}/{}",
            commands.len(),
            bars.len()
        ));
    }
    let orders = orders
        .iter()
        .map(|(id, o)| {
            o.with(|o| ReplayOrderRecord {
                order_id: id.clone(),
                status: o.status,
                volume_left: o.volume_left,
                last_msg: o.last_msg.clone(),
                trade_price: o.trade_price,
            })
        })
        .collect();
    let sim = r.session.core_mut().sim(&key)?;
    let (trade_log, stat) = (sim.trade_log().clone(), sim.stat().cloned());
    r.session.close();
    Ok(ReplayResult {
        commands: records,
        orders,
        trade_log,
        stat,
        diagnostics: ReplayDiagnostics {
            input_id,
            rounds: r.rounds,
            setup_rounds,
            commands: commands.len(),
        },
    })
}
