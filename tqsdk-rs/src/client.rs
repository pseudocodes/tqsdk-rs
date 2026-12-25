use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc as std_mpsc};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::sync::{Notify as Wakeup, mpsc, oneshot, watch};

use crate::auth::ConnectOptions;
use crate::core::{
    BaselineSpec, DataChange, DataPulse, Feed, FeedSender, ObservationSpec, ObservationWindow,
    SessionSnapshot, TickStream, TickStreamSpec, TqCore,
};
use crate::history::{HistoryRequest, HistorySlice};
use crate::market::MetadataMode;
use crate::model::{
    Account, AccountField, AccountKey, ConnectionEvent, ConnectionSource, ConnectionStatus, Error,
    ExchangeId, ExchangeRiskField, ExchangeRiskRule, ExchangeRiskUpdate, Kline, KlineKey,
    MultiKlineSpec, Notify, Order, OrderField, OrderId, Position, PositionField, Quote, QuoteField,
    Readiness, Result, Symbol, SymbolRiskField, SymbolRiskState, Tick, TickKey, Trade, TradeField,
    TradeId, TradingAccount, TradingDay, TradingStatus, TradingStatusField, UpdateId, WaitState,
};
use crate::native::{PumpOutcome, Session, SessionOptions};
use crate::query::{
    ContinuousTable, EdbTable, GraphqlRequest, HolidayTable, HttpQuery, InstrumentInfo,
    OptionFilter, OptionInfo, QuerySlot, RankingRow, RequestId, RequestState, SettlementRow,
    SymbolFilter, filter_options,
};
use crate::risk::{GuardId, OrderGuard};
use crate::sim::SimControl;
use crate::store::{LiveRef, MultiKlines, SeriesChange, SeriesRef, VersionRef};
use crate::trade::{CancelOrder, LiveSet, OrderPreview, OrderPreviewRequest, OrderRequest};

const COMMAND_CAPACITY: usize = 1024;
const COMMANDS_PER_ROUND: usize = 64;

fn duration_ns(duration: Duration) -> Result<i64> {
    i64::try_from(duration.as_nanos())
        .map_err(|_| Error::InvalidRequest(format!("K 线周期过长：{duration:?}")))
}

struct PumpThread {
    jobs: std_mpsc::Sender<(Box<Session>, Option<Instant>, bool)>,
    replies: std_mpsc::Receiver<(Box<Session>, Result<PumpOutcome>)>,
    replied: Arc<Wakeup>,
}

impl PumpThread {
    fn start() -> Result<Self> {
        let (jobs, inbox) = std_mpsc::channel::<(Box<Session>, Option<Instant>, bool)>();
        let (outbox, replies) = std_mpsc::channel();
        let replied = Arc::new(Wakeup::new());
        let notify = replied.clone();
        std::thread::Builder::new()
            .name("tqsdk-pump".into())
            .spawn(move || {
                for (mut session, deadline, waiting) in inbox {
                    let backtest = session.core().backtest_status().is_ok();
                    let outcome = match (backtest, waiting) {
                        (false, true) => session.pump_waiting(deadline),
                        (false, false) => session.pump(deadline),
                        (true, true) => session.pump_backtest_waiting(deadline),
                        (true, false) => session.pump_backtest(deadline),
                    };
                    if outbox.send((session, outcome)).is_err() {
                        return;
                    }
                    notify.notify_one();
                }
            })
            .map_err(|e| Error::Connection(format!("无法建立推进线程：{e}")))?;
        Ok(Self {
            jobs,
            replies,
            replied,
        })
    }
}

pub struct TqApi {
    session: Option<Box<Session>>,
    wake: Arc<dyn Fn() + Send + Sync>,
    pump: PumpThread,
    calendar: Calendar,
    finished: bool,
}

struct InFlight<'a>(&'a mut TqApi);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if self.0.session.is_none() {
            (self.0.wake)();
            if let Ok((session, _)) = self.0.pump.replies.recv() {
                self.0.session = Some(session);
            }
        }
    }
}

impl TqApi {
    pub async fn connect(options: ConnectOptions, accounts: Vec<TradingAccount>) -> Result<Self> {
        Self::connect_with(SessionOptions::new(options), accounts).await
    }

    pub async fn connect_with(
        options: SessionOptions,
        accounts: Vec<TradingAccount>,
    ) -> Result<Self> {
        Self::with_session(Session::new(options, &accounts)?).await
    }

    pub async fn with_session(session: Session) -> Result<Self> {
        let mut api = Self {
            wake: session.wake_handle(),
            session: Some(Box::new(session)),
            pump: PumpThread::start()?,
            calendar: Calendar::default(),
            finished: false,
        };
        let limit = Instant::now() + api.session().connect_timeout();
        let error = loop {
            if api.session().ready() {
                return Ok(api);
            }
            match api.pump(Some(limit)).await {
                Ok(PumpOutcome::Updated) => {
                    api.session_mut().finish(WaitState::Updated);
                }
                Ok(PumpOutcome::Deadline) => {
                    break Error::Timeout(api.session().describe_pending());
                }
                Ok(_) => {}
                Err(e) => break e,
            }
        };
        api.session_mut().close();
        Err(error)
    }

    fn session(&self) -> &Session {
        self.session.as_ref().expect("推进结束后已取回会话")
    }

    fn session_mut(&mut self) -> &mut Session {
        self.session.as_mut().expect("推进结束后已取回会话")
    }

    fn core_mut(&mut self) -> &mut TqCore {
        self.session_mut().core_mut()
    }

    fn into_session(mut self) -> Session {
        *self.session.take().expect("推进结束后已取回会话")
    }

    async fn pump(&mut self, deadline: Option<Instant>) -> Result<PumpOutcome> {
        self.pump_with(deadline, false).await
    }

    async fn pump_with(&mut self, deadline: Option<Instant>, waiting: bool) -> Result<PumpOutcome> {
        let session = self.session.take().expect("推进结束后已取回会话");
        if let Err(std_mpsc::SendError((session, ..))) =
            self.pump.jobs.send((session, deadline, waiting))
        {
            self.session = Some(session);
            panic!("推进线程异常退出");
        }
        let flight = InFlight(self);
        loop {
            match flight.0.pump.replies.try_recv() {
                Ok((session, outcome)) => {
                    flight.0.session = Some(session);
                    return outcome;
                }
                Err(std_mpsc::TryRecvError::Empty) => flight.0.pump.replied.notified().await,
                Err(std_mpsc::TryRecvError::Disconnected) => panic!("推进线程异常退出"),
            }
        }
    }

    pub async fn connect_backtest(
        options: ConnectOptions,
        spec: crate::backtest::BacktestSpec,
        accounts: Vec<TradingAccount>,
    ) -> Result<Self> {
        if let Some(a) = accounts.iter().find(|a| !a.is_local_sim()) {
            return Err(Error::InvalidRequest(format!(
                "回测只支持本地模拟账户：{}",
                a.key()
            )));
        }
        let mut options = SessionOptions::new(options);
        options.core.backtest = Some(spec);
        options.auth.backtest = true;
        Self::connect_with(options, accounts).await
    }

    pub fn backtest_status(&self) -> Result<crate::backtest::BacktestStatus> {
        self.session().core().backtest_status()
    }

    pub fn backtest_report(&self, account: &TradingAccount) -> Result<Option<crate::sim::SimStat>> {
        self.session().core().backtest_report(account.key())
    }

    pub async fn wait_update(&mut self, deadline: Option<Instant>) -> Result<DataPulse> {
        if self.finished {
            return Err(Error::BacktestFinished);
        }
        loop {
            let state = match self.pump(deadline).await? {
                PumpOutcome::Updated => WaitState::Updated,
                PumpOutcome::Deadline => WaitState::TimedOut,
                PumpOutcome::Finished => {
                    self.finished = true;
                    return Err(Error::BacktestFinished);
                }
                _ => continue,
            };
            return Ok(self.session_mut().finish(state));
        }
    }

    pub fn get_quote(&mut self, symbol: impl Into<Symbol>) -> Result<LiveRef<Quote>> {
        self.core_mut().quote(&symbol.into())
    }

    pub fn get_kline_serial(
        &mut self,
        symbol: impl Into<Symbol>,
        duration: Duration,
        width: usize,
    ) -> Result<SeriesRef<Kline>> {
        let key = KlineKey::new(symbol.into(), duration_ns(duration)?)?;
        self.core_mut().klines(&key, width)
    }

    pub fn get_tick_serial(
        &mut self,
        symbol: impl Into<Symbol>,
        width: usize,
    ) -> Result<SeriesRef<Tick>> {
        self.core_mut().ticks(&TickKey::new(symbol.into()), width)
    }

    pub fn get_multi_klines(&mut self, spec: MultiKlineSpec) -> Result<MultiKlines> {
        self.core_mut().multi_klines(&spec)
    }

    pub fn get_account(&mut self, account: &TradingAccount) -> Result<LiveRef<Account>> {
        self.core_mut().account(account.key(), "CNY")
    }

    pub fn get_position(
        &mut self,
        account: &TradingAccount,
        symbol: impl Into<Symbol>,
    ) -> Result<LiveRef<Position>> {
        self.core_mut().position(account.key(), &symbol.into())
    }

    pub fn get_order(
        &mut self,
        account: &TradingAccount,
        order_id: &OrderId,
    ) -> Result<LiveRef<Order>> {
        self.core_mut().order(account.key(), order_id)
    }

    pub fn insert_order(
        &mut self,
        account: &TradingAccount,
        request: OrderRequest,
    ) -> Result<LiveRef<Order>> {
        self.core_mut().insert_order(account.key(), request)
    }

    pub fn cancel_order(&mut self, account: &TradingAccount, order_id: &OrderId) -> Result<()> {
        self.core_mut()
            .cancel_order(&CancelOrder {
                account: account.key().clone(),
                order_id: order_id.clone(),
            })
            .map(|_| ())
    }

    pub fn get_trade(
        &mut self,
        account: &TradingAccount,
        trade_id: &TradeId,
    ) -> Result<LiveRef<Trade>> {
        self.core_mut().trade(account.key(), trade_id)
    }

    pub fn add_guard(&mut self, guard: Box<dyn OrderGuard>) -> Result<GuardId> {
        if !self.session().core().rights().has_feature("tq_lc_rk") {
            return Err(Error::PermissionDenied {
                target: "本地风控".into(),
                required: "tq_lc_rk".into(),
            });
        }
        self.core_mut().add_guard(guard)
    }

    pub fn sim(&mut self, account: &TradingAccount) -> Result<SimControl<'_>> {
        self.core_mut().sim(account.key())
    }

    pub fn connection_status(&self, source: &ConnectionSource) -> Result<ConnectionStatus> {
        self.session().core().connection_status(source)
    }

    pub fn take_connection_events(&mut self) -> Vec<(ConnectionSource, ConnectionEvent)> {
        self.core_mut().take_connection_events()
    }

    pub fn component(&mut self) -> &mut TqCore {
        self.core_mut()
    }

    pub async fn close(&mut self) -> Result<()> {
        self.session_mut().close();
        Ok(())
    }

    async fn wait_core(
        &mut self,
        deadline: Option<Instant>,
        mut done: impl FnMut(&mut TqCore) -> bool,
    ) -> Result<()> {
        loop {
            if done(self.core_mut()) {
                return Ok(());
            }
            let core = self.session().core();
            if core.staged_envelopes() + 1 > core.options.max_staged_envelopes {
                return Err(Error::ResourceExhausted(
                    "等待查询期间候选将超过预算，先用 wait_update 发布".into(),
                ));
            }
            if self.pump_with(deadline, true).await? == PumpOutcome::Deadline {
                return Err(Error::Timeout("等待请求的结果超时".into()));
            }
        }
    }

    async fn run_op<T>(&mut self, op: Op<T>) -> Result<T> {
        let id = (op.begin)(self.core_mut())?;
        let deadline = op.limit.deadline(self.session().connect_timeout());
        let (mut check, cleanup) = request_waiter(id);
        if let Err(e) = self.wait_core(deadline, |c| check(c)).await {
            cleanup(self.core_mut());
            return Err(e);
        }
        (op.take)(self.core_mut(), id)
    }

    pub async fn query_graphql(&mut self, query: &str, variables_json: &str) -> Result<QuerySlot> {
        self.run_op(graphql_op(query, variables_json)).await
    }

    pub async fn query_quotes(&mut self, filter: SymbolFilter) -> Result<Vec<Symbol>> {
        self.run_op(quotes_op(filter)).await
    }

    pub async fn query_cont_quotes(
        &mut self,
        exchange_id: Option<ExchangeId>,
        product_id: Option<String>,
        has_night: Option<bool>,
    ) -> Result<Vec<Symbol>> {
        self.run_op(cont_quotes_op(exchange_id, product_id, has_night))
            .await
    }

    pub async fn query_options(
        &mut self,
        underlying: &Symbol,
        filter: OptionFilter,
    ) -> Result<Vec<OptionInfo>> {
        self.run_op(options_op(underlying.clone(), filter)).await
    }

    pub async fn query_symbol_info(&mut self, symbols: &[Symbol]) -> Result<Vec<InstrumentInfo>> {
        self.core_mut().ensure_metadata(symbols)?;
        let deadline = Limit::Connect.deadline(self.session().connect_timeout());
        self.wait_core(deadline, |c| metadata_ready(c, symbols))
            .await?;
        instrument_infos(self.core_mut(), symbols)
    }

    pub async fn query_symbol_settlement(
        &mut self,
        symbols: &[Symbol],
        days: u32,
        start: Option<TradingDay>,
    ) -> Result<Vec<SettlementRow>> {
        let query = HttpQuery::Settlement {
            symbols: symbols.to_vec(),
            days,
            start,
        };
        self.run_op(http_op(query, TqCore::take_settlement)).await
    }

    pub async fn query_symbol_ranking(
        &mut self,
        symbol: &Symbol,
        days: Option<u32>,
        start: Option<TradingDay>,
        broker: Option<String>,
    ) -> Result<Vec<RankingRow>> {
        let query = HttpQuery::Ranking {
            symbol: symbol.clone(),
            days,
            start,
            broker,
        };
        self.run_op(http_op(query, TqCore::take_ranking)).await
    }

    pub async fn query_edb_data(
        &mut self,
        ids: &[i64],
        start: TradingDay,
        end: TradingDay,
    ) -> Result<EdbTable> {
        let query = HttpQuery::Edb {
            ids: ids.to_vec(),
            start,
            end,
        };
        self.run_op(http_op(query, TqCore::take_edb)).await
    }

    pub async fn trading_calendar(&mut self) -> Result<HolidayTable> {
        if let Some(t) = &self.calendar.holidays {
            return Ok(t.clone());
        }
        let table = self
            .run_op(http_op(HttpQuery::Holidays, TqCore::take_holidays))
            .await?;
        Ok(self.calendar.holidays.insert(table).clone())
    }

    pub async fn continuous_table(&mut self) -> Result<ContinuousTable> {
        if let Some(t) = &self.calendar.continuous {
            return Ok(t.clone());
        }
        let table = self
            .run_op(http_op(
                HttpQuery::ContinuousTable,
                TqCore::take_continuous_table,
            ))
            .await?;
        Ok(self.calendar.continuous.insert(table).clone())
    }

    pub async fn load_klines(&mut self, request: HistoryRequest) -> Result<HistorySlice<Kline>> {
        self.run_op(history_op(request)).await
    }

    pub async fn load_ticks(&mut self, request: HistoryRequest) -> Result<HistorySlice<Tick>> {
        self.run_op(history_op(request)).await
    }

    pub async fn get_trading_status(
        &mut self,
        symbol: impl Into<Symbol>,
    ) -> Result<LiveRef<TradingStatus>> {
        check_status_right(self.session().core())?;
        let status = self.core_mut().trading_status(&symbol.into())?;
        let deadline = Limit::Connect.deadline(self.session().connect_timeout());
        self.wait_core(deadline, |_| status.is_present()).await?;
        Ok(status)
    }

    pub async fn get_settlement_info(
        &mut self,
        account: &TradingAccount,
        day: TradingDay,
    ) -> Result<Arc<str>> {
        self.run_op(statement_op(account.key().clone(), day)).await
    }

    pub async fn preview_order(&mut self, request: OrderPreviewRequest) -> Result<OrderPreview> {
        self.run_op(preview_op(request)).await
    }
}

#[derive(Clone, Debug)]
pub struct KlineRequest {
    pub symbol: Symbol,
    pub duration: Duration,
    pub width: usize,
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum MarketNotice {
    Quote {
        update: UpdateId,
        quote: VersionRef<Quote>,
        fields: Vec<QuoteField>,
    },
    Klines {
        update: UpdateId,
        key: KlineKey,
        series: SeriesRef<Kline>,
        change: SeriesChange,
    },
    Ticks {
        update: UpdateId,
        key: TickKey,
        series: SeriesRef<Tick>,
        change: SeriesChange,
    },
    Ready,
    Connection(ConnectionEvent),
}

#[derive(Clone, Debug)]
pub struct StreamSpec {
    pub max_events: usize,
    pub max_bytes: usize,
    pub fixed_baselines: Vec<BaselineSpec>,
    pub max_snapshot_bytes: usize,
}

const MAX_SNAPSHOT_BYTES: usize = 64 << 20;

impl Default for StreamSpec {
    fn default() -> Self {
        Self {
            max_events: 4096,
            max_bytes: 16 << 20,
            fixed_baselines: Vec::new(),
            max_snapshot_bytes: MAX_SNAPSHOT_BYTES,
        }
    }
}

macro_rules! business_stream {
    ($(#[$meta:meta])* $name:ident, $notice:ty) => {
        $(#[$meta])*
        pub struct $name {
            snapshot: SessionSnapshot,
            inner: Feed<$notice>,
        }

        impl $name {
            pub fn snapshot(&self) -> &SessionSnapshot {
                &self.snapshot
            }

            pub async fn next_event(&mut self) -> Result<Option<$notice>> {
                std::future::poll_fn(|cx| self.inner.poll_next(cx, false)).await
            }
        }

        impl futures_core::Stream for $name {
            type Item = Result<$notice>;
            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                self.get_mut().inner.poll_next(cx, true).map(Result::transpose)
            }
        }
    };
}

business_stream!(MarketStream, MarketNotice);

struct Shell<N> {
    session: Session,
    sinks: Vec<FeedSender<N>>,
    waiters: Vec<Waiter>,
    calendar: Calendar,
}

struct Waiter {
    done: Check,
    deadline: Option<Instant>,
    cleanup: Cleanup,
    reply: oneshot::Sender<Result<()>>,
}

fn request_waiter(id: RequestId) -> (Check, Cleanup) {
    (
        Box::new(move |core: &mut TqCore| {
            core.request_status(id)
                .is_none_or(|s| s.state != RequestState::Pending)
        }),
        Box::new(move |core: &mut TqCore| {
            let _ = core.cancel_request(id);
        }),
    )
}

struct WakeOnDrop(Option<Arc<dyn Fn() + Send + Sync>>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        if let Some(wake) = self.0.take() {
            wake();
        }
    }
}

#[derive(Clone, Copy)]
enum Limit {
    Connect,
    Fixed(Duration),
    Unbounded,
}

impl Limit {
    fn deadline(self, connect_timeout: Duration) -> Option<Instant> {
        match self {
            Limit::Connect => Some(Instant::now() + connect_timeout),
            Limit::Fixed(d) => Some(Instant::now() + d),
            Limit::Unbounded => None,
        }
    }
}

const PREVIEW_TIMEOUT: Duration = Duration::from_secs(5);

struct Op<T> {
    begin: Begin,
    take: Take<T>,
    limit: Limit,
}

type Begin = Box<dyn FnOnce(&mut TqCore) -> Result<RequestId> + Send>;
type Take<T> = Box<dyn FnOnce(&mut TqCore, RequestId) -> Result<T> + Send>;

impl<T> Op<T> {
    fn new(
        limit: Limit,
        begin: impl FnOnce(&mut TqCore) -> Result<RequestId> + Send + 'static,
        take: impl FnOnce(&mut TqCore, RequestId) -> Result<T> + Send + 'static,
    ) -> Self {
        Self {
            begin: Box::new(begin),
            take: Box::new(take),
            limit,
        }
    }
}

fn graphql_op(query: &str, variables_json: &str) -> Op<QuerySlot> {
    let request = GraphqlRequest {
        query: query.into(),
        variables_json: variables_json.into(),
        query_id: None,
        use_cache: false,
        clear_after: true,
    };
    Op::new(
        Limit::Connect,
        move |c| c.begin_graphql(request),
        |c, id| c.take_graphql(id),
    )
}

fn quotes_op(filter: SymbolFilter) -> Op<Vec<Symbol>> {
    Op::new(
        Limit::Connect,
        move |c| c.begin_symbols(&filter, None),
        |c, id| c.take_symbols(id),
    )
}

fn cont_quotes_op(
    exchange_id: Option<ExchangeId>,
    product_id: Option<String>,
    has_night: Option<bool>,
) -> Op<Vec<Symbol>> {
    Op::new(
        Limit::Connect,
        move |c| c.begin_cont_symbols(exchange_id.as_ref(), product_id.as_deref(), has_night, None),
        |c, id| c.take_symbols(id),
    )
}

fn options_op(underlying: Symbol, filter: OptionFilter) -> Op<Vec<OptionInfo>> {
    Op::new(
        Limit::Connect,
        move |c| c.begin_option_chain(&underlying, None),
        move |c, id| Ok(filter_options(&c.take_option_chain(id)?, &filter)),
    )
}

fn http_op<T: 'static>(query: HttpQuery, take: fn(&mut TqCore, RequestId) -> Result<T>) -> Op<T> {
    Op::new(Limit::Connect, move |c| c.begin_http(query), take)
}

fn history_op<T: crate::model::SeriesSchema>(request: HistoryRequest) -> Op<HistorySlice<T>> {
    Op::new(
        Limit::Unbounded,
        move |c| c.begin_history(request),
        |c, id| c.take_history::<T>(id),
    )
}

fn statement_op(account: AccountKey, day: TradingDay) -> Op<Arc<str>> {
    Op::new(
        Limit::Fixed(Duration::from_secs(30)),
        move |c| c.begin_settlement_info(&account, day),
        TqCore::take_settlement_info,
    )
}

fn preview_op(request: OrderPreviewRequest) -> Op<OrderPreview> {
    Op::new(
        Limit::Fixed(PREVIEW_TIMEOUT),
        move |c| c.begin_preview(request),
        |c, id| c.take_preview(id),
    )
}

fn metadata_ready(core: &mut TqCore, symbols: &[Symbol]) -> bool {
    symbols
        .iter()
        .all(|s| !matches!(core.metadata_readiness(s), Ok(Readiness::Pending)))
}

fn instrument_infos(core: &mut TqCore, symbols: &[Symbol]) -> Result<Vec<InstrumentInfo>> {
    symbols.iter().map(|s| core.instrument_info(s)).collect()
}

fn check_status_right(core: &TqCore) -> Result<()> {
    if core.rights().has_feature("tq_trading_status") {
        Ok(())
    } else {
        Err(Error::PermissionDenied {
            target: "交易状态".into(),
            required: "tq_trading_status".into(),
        })
    }
}

#[derive(Default)]
struct Calendar {
    holidays: Option<HolidayTable>,
    continuous: Option<ContinuousTable>,
}

fn settle_waiters<N>(shell: &mut Shell<N>, now: Option<Instant>) {
    let core = shell.session.core_mut();
    let mut i = 0;
    while i < shell.waiters.len() {
        let w = &mut shell.waiters[i];
        let expired = now.zip(w.deadline).is_some_and(|(n, d)| n >= d);
        let result = if (w.done)(core) {
            Ok(())
        } else if expired {
            Err(Error::Timeout("等待请求的结果超时".into()))
        } else if w.reply.is_closed() {
            Err(Error::Closed)
        } else {
            i += 1;
            continue;
        };
        let w = shell.waiters.swap_remove(i);
        if result.is_err() {
            (w.cleanup)(core);
        }
        let _ = w.reply.send(result);
    }
}

impl<N> Shell<N> {
    fn subscribe(&mut self, spec: &StreamSpec) -> Result<(SessionSnapshot, Feed<N>)> {
        let core = self.session.core();
        let snapshot = core.snapshot_with(spec.max_snapshot_bytes, &spec.fixed_baselines)?;
        let (sender, feed) =
            core.open_feed(spec.max_events, spec.max_bytes, snapshot.sequence(), None)?;
        self.sinks.push(sender);
        Ok((snapshot, feed))
    }
}

struct Command<N> {
    deadline: Option<Instant>,
    job: Job<N>,
}

type Job<N> = Box<dyn FnOnce(&mut Shell<N>, bool) + Send>;
type Check = Box<dyn FnMut(&mut TqCore) -> bool + Send>;
type Cleanup = Box<dyn FnOnce(&mut TqCore) + Send>;
type Wait<T> = (Check, Cleanup, T);

trait Notices: Clone + Send + 'static {
    fn project(pulse: &DataPulse, account: Option<&AccountKey>, out: &mut Vec<Self>);
    fn connection(event: ConnectionEvent, out: &mut Vec<Self>);
    fn bytes(&self) -> usize;
    fn wants(source: &ConnectionSource, account: Option<&AccountKey>) -> bool {
        match (source, account) {
            (ConnectionSource::Trade(key), Some(a)) => key == a,
            (ConnectionSource::Market, None) => true,
            _ => false,
        }
    }
}

struct ClientShared<N> {
    commands: mpsc::Sender<Command<N>>,
    connect_timeout: Duration,
    wake: Arc<dyn Fn() + Send + Sync>,
    closing: Arc<AtomicBool>,
    finished: watch::Receiver<()>,
}

impl<N: Notices> ClientShared<N> {
    fn start(mut session: Session, account: Option<AccountKey>, name: &str) -> Result<Self> {
        session.core_mut().take_connection_events();
        let (commands, inbox) = mpsc::channel(COMMAND_CAPACITY);
        let connect_timeout = session.connect_timeout();
        let (done, finished) = watch::channel(());
        let closing = Arc::new(AtomicBool::new(false));
        let wake = session.wake_handle();
        let shell = Shell {
            session,
            sinks: Vec::new(),
            waiters: Vec::new(),
            calendar: Calendar::default(),
        };
        let flag = closing.clone();
        std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                run(shell, account, inbox, &flag);
                drop(done);
            })
            .map_err(|e| Error::Connection(format!("无法建立驱动线程：{e}")))?;
        Ok(Self {
            commands,
            connect_timeout,
            wake,
            closing,
            finished,
        })
    }

    async fn request<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut Shell<N>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let deadline = Limit::Connect.deadline(self.connect_timeout);
        self.request_by(deadline, job).await
    }

    async fn request_by<T: Send + 'static>(
        &self,
        deadline: Option<Instant>,
        job: impl FnOnce(&mut Shell<N>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        if self.closing.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let (reply, result) = oneshot::channel();
        let command = Command {
            deadline,
            job: Box::new(move |shell, expired| {
                let outcome = if expired {
                    Err(Error::Timeout("命令在排队期间到期，没有执行".into()))
                } else {
                    job(shell)
                };
                let _ = reply.send(outcome);
            }),
        };
        self.commands.try_send(command).map_err(|e| match e {
            mpsc::error::TrySendError::Full(_) => {
                Error::ResourceExhausted(format!("命令队列已满：{COMMAND_CAPACITY} 条"))
            }
            mpsc::error::TrySendError::Closed(_) => Error::Closed,
        })?;
        (self.wake)();
        result.await.map_err(|_| Error::Closed)?
    }

    async fn wait<T: Send + 'static>(
        &self,
        limit: Limit,
        setup: impl FnOnce(&mut Shell<N>) -> Result<Wait<T>> + Send + 'static,
    ) -> Result<T> {
        let (reply, done) = oneshot::channel();
        let deadline = limit.deadline(self.connect_timeout);
        let value = self
            .request_by(deadline, move |s| {
                let (check, cleanup, value) = setup(s)?;
                s.waiters.push(Waiter {
                    done: check,
                    deadline,
                    cleanup,
                    reply,
                });
                Ok(value)
            })
            .await?;
        let mut wake = WakeOnDrop(Some(self.wake.clone()));
        let result = done.await;
        wake.0 = None;
        result.map_err(|_| Error::Closed)??;
        Ok(value)
    }

    async fn run_op<T: Send + 'static>(&self, op: Op<T>) -> Result<T> {
        let Op { begin, take, limit } = op;
        let id = self
            .wait(limit, move |s| {
                let id = begin(s.session.core_mut())?;
                let (check, cleanup) = request_waiter(id);
                Ok((check, cleanup, id))
            })
            .await?;
        self.request(move |s| take(s.session.core_mut(), id)).await
    }

    async fn snapshot(&self) -> Result<SessionSnapshot> {
        self.request(|s| s.session.core().session_snapshot(MAX_SNAPSHOT_BYTES))
            .await
    }

    async fn open_observation(&self, spec: ObservationSpec) -> Result<ObservationWindow> {
        let wake = self.wake.clone();
        self.request(move |s| {
            let window = s.session.core_mut().open_observation(spec)?;
            window.set_owner_wake(wake);
            Ok(window)
        })
        .await
    }

    async fn close(&self) -> Result<()> {
        self.closing.store(true, Ordering::Release);
        (self.wake)();
        let mut finished = self.finished.clone();
        while finished.changed().await.is_ok() {}
        Ok(())
    }
}

impl<N> Drop for ClientShared<N> {
    fn drop(&mut self) {
        self.closing.store(true, Ordering::Release);
        (self.wake)();
    }
}

#[derive(Clone)]
pub struct MarketClient(Arc<ClientShared<MarketNotice>>);

impl MarketClient {
    pub async fn connect(options: ConnectOptions) -> Result<Self> {
        Self::with_session(Session::new(SessionOptions::new(options), &[])?).await
    }

    pub async fn with_session(session: Session) -> Result<Self> {
        if session.core().backtest_status().is_ok() {
            return Err(Error::InvalidRequest("MarketClient 不支持回测".into()));
        }
        let session = TqApi::with_session(session).await?.into_session();
        Ok(Self(Arc::new(ClientShared::start(
            session,
            None,
            "tqsdk-market",
        )?)))
    }

    pub async fn subscribe_quotes(&self, symbols: &[Symbol]) -> Result<()> {
        let symbols = symbols.to_vec();
        self.0
            .request(move |s| {
                let core = s.session.core_mut();
                symbols.iter().try_for_each(|x| core.quote(x).map(drop))
            })
            .await
    }

    pub async fn subscribe_klines(&self, request: KlineRequest) -> Result<()> {
        self.klines(request).await.map(drop)
    }

    pub async fn subscribe_ticks(&self, key: TickKey, width: usize) -> Result<()> {
        self.ticks(key, width).await.map(drop)
    }

    pub async fn quote(&self, symbol: &Symbol) -> Result<LiveRef<Quote>> {
        let symbol = symbol.clone();
        self.0
            .request(move |s| s.session.core_mut().quote(&symbol))
            .await
    }

    pub async fn klines(&self, request: KlineRequest) -> Result<SeriesRef<Kline>> {
        self.0
            .request(move |s| {
                let key = KlineKey::new(request.symbol, duration_ns(request.duration)?)?;
                s.session.core_mut().klines(&key, request.width)
            })
            .await
    }

    pub async fn ticks(&self, key: TickKey, width: usize) -> Result<SeriesRef<Tick>> {
        self.0
            .request(move |s| s.session.core_mut().ticks(&key, width))
            .await
    }

    pub async fn events(&self) -> Result<MarketStream> {
        self.events_with(StreamSpec::default()).await
    }

    pub async fn events_with(&self, spec: StreamSpec) -> Result<MarketStream> {
        self.0
            .request(move |s| {
                let (snapshot, inner) = s.subscribe(&spec)?;
                Ok(MarketStream { snapshot, inner })
            })
            .await
    }

    pub async fn snapshot(&self) -> Result<SessionSnapshot> {
        self.0.snapshot().await
    }

    pub async fn open_observation(&self, spec: ObservationSpec) -> Result<ObservationWindow> {
        self.0.open_observation(spec).await
    }

    pub async fn tick_events(&self, key: TickKey) -> Result<TickStream> {
        self.tick_events_with(key, TickStreamSpec::default()).await
    }

    pub async fn tick_events_with(&self, key: TickKey, spec: TickStreamSpec) -> Result<TickStream> {
        self.0
            .request(move |s| s.session.core_mut().open_tick_stream(&key, spec))
            .await
    }

    pub async fn query_graphql(&self, query: &str, variables_json: &str) -> Result<QuerySlot> {
        self.0.run_op(graphql_op(query, variables_json)).await
    }

    pub async fn query_quotes(&self, filter: SymbolFilter) -> Result<Vec<Symbol>> {
        self.0.run_op(quotes_op(filter)).await
    }

    pub async fn query_cont_quotes(
        &self,
        exchange_id: Option<ExchangeId>,
        product_id: Option<String>,
        has_night: Option<bool>,
    ) -> Result<Vec<Symbol>> {
        self.0
            .run_op(cont_quotes_op(exchange_id, product_id, has_night))
            .await
    }

    pub async fn query_options(
        &self,
        underlying: &Symbol,
        filter: OptionFilter,
    ) -> Result<Vec<OptionInfo>> {
        self.0.run_op(options_op(underlying.clone(), filter)).await
    }

    pub async fn query_symbol_info(&self, symbols: &[Symbol]) -> Result<Vec<InstrumentInfo>> {
        let symbols = symbols.to_vec();
        let wanted = symbols.clone();
        self.0
            .wait(Limit::Connect, move |s| {
                s.session.core_mut().ensure_metadata(&wanted)?;
                let check: Check = Box::new(move |c| metadata_ready(c, &wanted));
                Ok((check, Box::new(|_: &mut TqCore| {}) as Cleanup, ()))
            })
            .await?;
        self.0
            .request(move |s| instrument_infos(s.session.core_mut(), &symbols))
            .await
    }

    pub async fn query_symbol_settlement(
        &self,
        symbols: &[Symbol],
        days: u32,
        start: Option<TradingDay>,
    ) -> Result<Vec<SettlementRow>> {
        let query = HttpQuery::Settlement {
            symbols: symbols.to_vec(),
            days,
            start,
        };
        self.0.run_op(http_op(query, TqCore::take_settlement)).await
    }

    pub async fn query_symbol_ranking(
        &self,
        symbol: &Symbol,
        days: Option<u32>,
        start: Option<TradingDay>,
        broker: Option<String>,
    ) -> Result<Vec<RankingRow>> {
        let query = HttpQuery::Ranking {
            symbol: symbol.clone(),
            days,
            start,
            broker,
        };
        self.0.run_op(http_op(query, TqCore::take_ranking)).await
    }

    pub async fn query_edb_data(
        &self,
        ids: &[i64],
        start: TradingDay,
        end: TradingDay,
    ) -> Result<EdbTable> {
        let query = HttpQuery::Edb {
            ids: ids.to_vec(),
            start,
            end,
        };
        self.0.run_op(http_op(query, TqCore::take_edb)).await
    }

    pub async fn trading_calendar(&self) -> Result<HolidayTable> {
        if let Some(t) = self.0.request(|s| Ok(s.calendar.holidays.clone())).await? {
            return Ok(t);
        }
        let table = self
            .0
            .run_op(http_op(HttpQuery::Holidays, TqCore::take_holidays))
            .await?;
        let kept = table.clone();
        self.0
            .request(move |s| {
                s.calendar.holidays.get_or_insert(kept);
                Ok(())
            })
            .await?;
        Ok(table)
    }

    pub async fn continuous_table(&self) -> Result<ContinuousTable> {
        if let Some(t) = self
            .0
            .request(|s| Ok(s.calendar.continuous.clone()))
            .await?
        {
            return Ok(t);
        }
        let table = self
            .0
            .run_op(http_op(
                HttpQuery::ContinuousTable,
                TqCore::take_continuous_table,
            ))
            .await?;
        let kept = table.clone();
        self.0
            .request(move |s| {
                s.calendar.continuous.get_or_insert(kept);
                Ok(())
            })
            .await?;
        Ok(table)
    }

    pub async fn load_klines(&self, request: HistoryRequest) -> Result<HistorySlice<Kline>> {
        self.0.run_op(history_op(request)).await
    }

    pub async fn load_ticks(&self, request: HistoryRequest) -> Result<HistorySlice<Tick>> {
        self.0.run_op(history_op(request)).await
    }

    pub async fn close(&self) -> Result<()> {
        self.0.close().await
    }
}

impl Notices for MarketNotice {
    fn project(pulse: &DataPulse, _: Option<&AccountKey>, out: &mut Vec<Self>) {
        let update = pulse.id();
        out.extend(pulse.changes().iter().filter_map(|change| match change {
            DataChange::Quote { value, fields } => Some(MarketNotice::Quote {
                update,
                quote: value.clone(),
                fields: fields.clone(),
            }),
            DataChange::Klines { value, change } => Some(MarketNotice::Klines {
                update,
                key: value.key().clone(),
                series: value.clone(),
                change: change.clone(),
            }),
            DataChange::Ticks { value, change } => Some(MarketNotice::Ticks {
                update,
                key: value.key().clone(),
                series: value.clone(),
                change: change.clone(),
            }),
            _ => None,
        }));
    }

    fn connection(event: ConnectionEvent, out: &mut Vec<Self>) {
        let ready = event == ConnectionEvent::Ready;
        out.push(MarketNotice::Connection(event));
        if ready {
            out.push(MarketNotice::Ready);
        }
    }

    fn bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                MarketNotice::Quote { fields, .. } => size_of_val(&fields[..]),
                MarketNotice::Klines { change, .. } | MarketNotice::Ticks { change, .. } => {
                    change.heap_bytes()
                }
                MarketNotice::Ready | MarketNotice::Connection(_) => 0,
            }
    }
}

fn run<N: Notices>(
    mut shell: Shell<N>,
    account: Option<AccountKey>,
    mut commands: mpsc::Receiver<Command<N>>,
    closing: &AtomicBool,
) {
    let error = loop {
        if closing.load(Ordering::Acquire) {
            break None;
        }
        for _ in 0..COMMANDS_PER_ROUND {
            let Ok(command) = commands.try_recv() else {
                break;
            };
            let expired = command.deadline.is_some_and(|d| Instant::now() >= d);
            (command.job)(&mut shell, expired);
        }
        shell.session.core_mut().serve_resyncs();
        settle_waiters(&mut shell, None);
        let deadline = if commands.is_empty() {
            shell.waiters.iter().filter_map(|w| w.deadline).min()
        } else {
            Some(Instant::now())
        };
        let outcome = shell.session.pump(deadline);
        settle_waiters(&mut shell, Some(Instant::now()));
        let mut notices = Vec::new();
        connection_notices(&mut shell, account.as_ref(), &mut notices);
        match outcome {
            Ok(PumpOutcome::Updated) => {
                let pulse = shell.session.finish(WaitState::Updated);
                N::project(&pulse, account.as_ref(), &mut notices);
                connection_notices(&mut shell, account.as_ref(), &mut notices);
            }
            Ok(_) => {}
            Err(e) => {
                publish(&mut shell, notices);
                break Some(e);
            }
        }
        publish(&mut shell, notices);
    };
    if let Some(e) = error {
        for sink in &shell.sinks {
            sink.fail(e.clone());
        }
        for waiter in shell.waiters.drain(..) {
            let _ = waiter.reply.send(Err(e.clone()));
        }
    }
    shell.session.close();
}

fn connection_notices<N: Notices>(
    shell: &mut Shell<N>,
    account: Option<&AccountKey>,
    out: &mut Vec<N>,
) {
    for (source, event) in shell.session.core_mut().take_connection_events() {
        if N::wants(&source, account) {
            N::connection(event, out);
        }
    }
}

fn publish<N: Notices>(shell: &mut Shell<N>, notices: Vec<N>) {
    if notices.is_empty() {
        return;
    }
    let sequence = shell.session.core().flow_sequence();
    let round: Vec<(N, usize)> = notices
        .into_iter()
        .map(|n| {
            let bytes = n.bytes();
            (n, bytes)
        })
        .collect();
    shell.sinks.retain(|sink| sink.push_round(&round, sequence));
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum TradeNotice {
    Ready,
    Account {
        update: UpdateId,
        account: VersionRef<Account>,
        fields: Vec<AccountField>,
    },
    Position {
        update: UpdateId,
        position: VersionRef<Position>,
        fields: Vec<PositionField>,
    },
    Order {
        update: UpdateId,
        order: VersionRef<Order>,
        fields: Vec<OrderField>,
    },
    Trade {
        update: UpdateId,
        trade: VersionRef<Trade>,
        fields: Vec<TradeField>,
    },
    ExchangeRisk {
        update: UpdateId,
        rule: VersionRef<ExchangeRiskRule>,
        fields: Vec<ExchangeRiskField>,
    },
    SymbolRisk {
        update: UpdateId,
        state: VersionRef<SymbolRiskState>,
        fields: Vec<SymbolRiskField>,
    },
    Notify {
        update: UpdateId,
        source: ConnectionSource,
        value: Arc<Notify>,
    },
    Connection(ConnectionEvent),
}

impl Notices for TradeNotice {
    fn project(pulse: &DataPulse, account: Option<&AccountKey>, out: &mut Vec<Self>) {
        let account = account.expect("TradeClient 固定一个账户");
        let update = pulse.id();
        let source = ConnectionSource::Trade(account.clone());
        out.extend(pulse.changes().iter().filter_map(|change| match change {
            DataChange::Account { value, fields } if value.value().account == *account => {
                Some(TradeNotice::Account {
                    update,
                    account: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::Position { value, fields } if value.value().account == *account => {
                Some(TradeNotice::Position {
                    update,
                    position: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::Order { value, fields } if value.value().account == *account => {
                Some(TradeNotice::Order {
                    update,
                    order: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::Trade { value, fields } if value.value().account == *account => {
                Some(TradeNotice::Trade {
                    update,
                    trade: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::ExchangeRisk { value, fields } if value.value().account == *account => {
                Some(TradeNotice::ExchangeRisk {
                    update,
                    rule: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::SymbolRisk { value, fields } if value.value().account == *account => {
                Some(TradeNotice::SymbolRisk {
                    update,
                    state: value.clone(),
                    fields: fields.clone(),
                })
            }
            DataChange::Notify { source: s, value } if *s == source => Some(TradeNotice::Notify {
                update,
                source: s.clone(),
                value: value.clone(),
            }),
            _ => None,
        }));
    }

    fn connection(event: ConnectionEvent, out: &mut Vec<Self>) {
        out.push(TradeNotice::Connection(event));
    }

    fn bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                TradeNotice::Account { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::Position { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::Order { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::Trade { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::ExchangeRisk { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::SymbolRisk { fields, .. } => size_of_val(&fields[..]),
                TradeNotice::Notify { value, .. } => value.bytes(),
                TradeNotice::Ready | TradeNotice::Connection(_) => 0,
            }
    }
}

business_stream!(TradeStream, TradeNotice);

#[derive(Clone)]
pub struct TradeClient {
    shared: Arc<ClientShared<TradeNotice>>,
    account: AccountKey,
}

impl TradeClient {
    pub async fn connect(options: ConnectOptions, account: TradingAccount) -> Result<Self> {
        let mut options = SessionOptions::new(options);
        options.market = false;
        options.core.metadata_mode = MetadataMode::Assume;
        Self::with_session(Session::new(options, std::slice::from_ref(&account))?).await
    }

    pub async fn with_session(session: Session) -> Result<Self> {
        let accounts = session.trade_accounts();
        let [account] = &accounts[..] else {
            return Err(Error::InvalidRequest("TradeClient 固定一个远端账户".into()));
        };
        let account = account.clone();
        let session = TqApi::with_session(session).await?.into_session();
        let shared = ClientShared::start(session, Some(account.clone()), "tqsdk-trade")?;
        Ok(Self {
            shared: Arc::new(shared),
            account,
        })
    }

    pub fn account_key(&self) -> &AccountKey {
        &self.account
    }

    async fn with_core<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut TqCore, &AccountKey) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let account = self.account.clone();
        self.shared
            .request(move |s| f(s.session.core_mut(), &account))
            .await
    }

    pub async fn account(&self, currency: &str) -> Result<LiveRef<Account>> {
        let currency = currency.to_owned();
        self.with_core(move |c, a| c.account(a, &currency)).await
    }
    pub async fn position(&self, symbol: &Symbol) -> Result<LiveRef<Position>> {
        let symbol = symbol.clone();
        self.with_core(move |c, a| c.position(a, &symbol)).await
    }
    pub async fn order(&self, order_id: &OrderId) -> Result<LiveRef<Order>> {
        let id = order_id.clone();
        self.with_core(move |c, a| c.order(a, &id)).await
    }
    pub async fn trade(&self, trade_id: &TradeId) -> Result<LiveRef<Trade>> {
        let id = trade_id.clone();
        self.with_core(move |c, a| c.trade(a, &id)).await
    }
    pub async fn positions(&self) -> Result<LiveSet<Position>> {
        self.with_core(|c, a| c.positions(a)).await
    }
    pub async fn orders(&self) -> Result<LiveSet<Order>> {
        self.with_core(|c, a| c.orders(a)).await
    }
    pub async fn trades(&self) -> Result<LiveSet<Trade>> {
        self.with_core(|c, a| c.trades(a)).await
    }

    pub async fn insert_order(&self, request: OrderRequest) -> Result<OrderId> {
        self.with_core(move |c, a| {
            let order = c.insert_order(a, request)?;
            Ok(order.with(|o| o.order_id.clone()))
        })
        .await
    }

    pub async fn cancel_order(&self, order_id: &OrderId) -> Result<()> {
        let id = order_id.clone();
        self.with_core(move |c, a| {
            c.cancel_order(&CancelOrder {
                account: a.clone(),
                order_id: id,
            })
            .map(drop)
        })
        .await
    }

    pub async fn set_exchange_risk(
        &self,
        update: ExchangeRiskUpdate,
    ) -> Result<LiveRef<ExchangeRiskRule>> {
        self.with_core(move |c, a| {
            let exchange = update.exchange_id.clone();
            c.set_exchange_risk(a, update)?;
            c.exchange_risk(a, &exchange)
        })
        .await
    }

    pub async fn add_guard(&self, guard: Box<dyn OrderGuard>) -> Result<GuardId> {
        self.with_core(move |c, _| c.add_guard(guard)).await
    }

    pub async fn events(&self) -> Result<TradeStream> {
        self.events_with(StreamSpec::default()).await
    }

    pub async fn events_with(&self, spec: StreamSpec) -> Result<TradeStream> {
        let account = self.account.clone();
        self.shared
            .request(move |s| {
                let ready = s.session.core().account_ready(&account)?;
                let (snapshot, inner) = s.subscribe(&spec)?;
                if ready {
                    let ready = TradeNotice::Ready;
                    let sink = s.sinks.last().expect("刚登记");
                    sink.push_round(&[(ready.clone(), ready.bytes())], snapshot.sequence());
                }
                Ok(TradeStream { snapshot, inner })
            })
            .await
    }

    pub async fn snapshot(&self) -> Result<SessionSnapshot> {
        self.shared.snapshot().await
    }

    pub async fn open_observation(&self, spec: ObservationSpec) -> Result<ObservationWindow> {
        self.shared.open_observation(spec).await
    }

    pub async fn get_settlement_info(&self, day: TradingDay) -> Result<Arc<str>> {
        self.shared
            .run_op(statement_op(self.account.clone(), day))
            .await
    }

    pub async fn preview_order(&self, request: OrderPreviewRequest) -> Result<OrderPreview> {
        self.shared.run_op(preview_op(request)).await
    }

    pub async fn close(&self) -> Result<()> {
        self.shared.close().await
    }
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum TradingStatusNotice {
    Status {
        update: UpdateId,
        status: VersionRef<TradingStatus>,
        fields: Vec<TradingStatusField>,
    },
    Connection(ConnectionEvent),
}

impl Notices for TradingStatusNotice {
    fn project(pulse: &DataPulse, _: Option<&AccountKey>, out: &mut Vec<Self>) {
        let update = pulse.id();
        out.extend(pulse.changes().iter().filter_map(|change| match change {
            DataChange::TradingStatus { value, fields } => Some(TradingStatusNotice::Status {
                update,
                status: value.clone(),
                fields: fields.clone(),
            }),
            _ => None,
        }));
    }

    fn connection(event: ConnectionEvent, out: &mut Vec<Self>) {
        out.push(TradingStatusNotice::Connection(event));
    }

    fn bytes(&self) -> usize {
        size_of::<Self>()
            + match self {
                TradingStatusNotice::Status { fields, .. } => size_of_val(&fields[..]),
                TradingStatusNotice::Connection(_) => 0,
            }
    }

    fn wants(source: &ConnectionSource, _: Option<&AccountKey>) -> bool {
        *source == ConnectionSource::TradingStatus
    }
}

business_stream!(TradingStatusStream, TradingStatusNotice);

#[derive(Clone)]
pub struct TradingStatusClient(Arc<ClientShared<TradingStatusNotice>>);

impl TradingStatusClient {
    pub async fn connect(options: ConnectOptions) -> Result<Self> {
        Self::with_session(Session::new(SessionOptions::new(options), &[])?).await
    }

    pub async fn with_session(session: Session) -> Result<Self> {
        let mut session = TqApi::with_session(session).await?.into_session();
        if let Err(e) = check_status_right(session.core()) {
            session.close();
            return Err(e);
        }
        Ok(Self(Arc::new(ClientShared::start(
            session,
            None,
            "tqsdk-status",
        )?)))
    }

    pub async fn status(&self, symbol: &Symbol) -> Result<LiveRef<TradingStatus>> {
        let symbol = symbol.clone();
        self.0
            .wait(Limit::Connect, move |s| {
                let status = s.session.core_mut().trading_status(&symbol)?;
                let watched = status.clone();
                let check: Check = Box::new(move |_| watched.is_present());
                Ok((check, Box::new(|_: &mut TqCore| {}) as Cleanup, status))
            })
            .await
    }

    pub async fn events(&self) -> Result<TradingStatusStream> {
        self.events_with(StreamSpec::default()).await
    }

    pub async fn events_with(&self, spec: StreamSpec) -> Result<TradingStatusStream> {
        self.0
            .request(move |s| {
                let (snapshot, inner) = s.subscribe(&spec)?;
                Ok(TradingStatusStream { snapshot, inner })
            })
            .await
    }

    pub async fn snapshot(&self) -> Result<SessionSnapshot> {
        self.0.snapshot().await
    }

    pub async fn open_observation(&self, spec: ObservationSpec) -> Result<ObservationWindow> {
        self.0.open_observation(spec).await
    }

    pub async fn close(&self) -> Result<()> {
        self.0.close().await
    }
}
