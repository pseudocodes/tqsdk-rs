use std::collections::{HashMap, VecDeque};

use crate::core::{Tables, TqCore};
use crate::market::Market;
use crate::model::{
    AccountKey, Direction, Offset, OrderId, OrderStatus, Readiness, Result, Symbol, TradeId,
    invalid,
};
use crate::protocol::{DIRECTION, OFFSET, wire_name};
use crate::sim::{SimTime, in_trading_time};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TaskId(u64);

impl TaskId {
    pub fn raw(self) -> u64 {
        self.0
    }
    pub fn from_raw(raw: u64) -> Self {
        Self(raw)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskPrice {
    Active,
    Passive,
    Custom,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TaskChannels {
    pub order: bool,
    pub trade: bool,
    pub trade_objs: bool,
    pub target_volume: bool,
}

#[derive(Clone, Debug)]
pub struct TargetPosSpec {
    pub account: AccountKey,
    pub symbol: Symbol,
    pub price: TaskPrice,
    pub offset_priority: String,
    pub min_volume: Option<i64>,
    pub max_volume: Option<i64>,
    pub support_open_min_volume: bool,
    pub channels: TaskChannels,
    pub root: bool,
    pub insert_timeout_ns: i64,
    pub local_time_ns: i64,
}

#[derive(Clone, Debug)]
pub struct ChaseSpec {
    pub account: AccountKey,
    pub symbol: Symbol,
    pub direction: Direction,
    pub offset: Offset,
    pub volume: i64,
    pub min_volume: Option<i64>,
    pub max_volume: Option<i64>,
    pub price: TaskPrice,
    pub channels: TaskChannels,
    pub root: bool,
    pub insert_timeout_ns: i64,
}

#[derive(Clone, Debug)]
pub struct InsertSpec {
    pub account: AccountKey,
    pub symbol: Symbol,
    pub direction: Direction,
    pub offset: Offset,
    pub volume: i64,
    pub limit_price: Option<f64>,
    pub channels: TaskChannels,
    pub root: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TaskClock {
    pub wall_ns: i64,
    pub monotonic_ns: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskError {
    Host(u64),
    Message(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskOutcome {
    Done,
    Cancelled,
    Failed(TaskError),
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskAction {
    Quote {
        symbol: Symbol,
    },
    Price {
        task: TaskId,
        direction: Direction,
    },
    Random {
        low: i64,
        high: i64,
    },
    Insert {
        account: AccountKey,
        symbol: Symbol,
        direction: Direction,
        offset: Offset,
        volume: i64,
        limit_price: Option<f64>,
    },
    Cancel {
        account: AccountKey,
        order_id: OrderId,
    },
    Warn(String),
    Traded {
        task: TaskId,
        volume: i64,
    },
    TradeObjs {
        task: TaskId,
        account: AccountKey,
        order_id: OrderId,
        trade_ids: Vec<TradeId>,
    },
    OrderSnapshot {
        task: TaskId,
        account: AccountKey,
        order_id: OrderId,
    },
    TargetDone {
        task: TaskId,
        volume: i64,
    },
    Finished {
        task: TaskId,
        outcome: TaskOutcome,
        raise: bool,
    },
    Exited {
        task: TaskId,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum TaskReply {
    Done,
    Price(f64),
    Random(i64),
    Inserted(OrderId),
    Failed(u64),
}

#[derive(Default)]
pub(crate) struct TaskBook {
    next: u64,
    done_seq: u64,
    tasks: HashMap<TaskId, Task>,
    ready: VecDeque<TaskId>,
    out: VecDeque<TaskAction>,
    awaiting: Option<TaskId>,
    subscribers: Vec<(TaskId, Notify)>,
    clock: TaskClock,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Notify {
    Any,
    Updated,
    Time,
}

struct Task {
    owner: TaskId,
    parent: Option<TaskId>,
    account: AccountKey,
    symbol: Symbol,
    root: bool,
    visible: bool,
    exits: bool,
    queued: bool,
    cancel: bool,
    round: bool,
    done: Option<(u64, TaskOutcome)>,
    kind: Kind,
}

enum Kind {
    Target(Target),
    Exit(TaskId),
    Chase(Chase),
    Check(Check),
    Insert(Insert),
}

struct Target {
    price: TaskPrice,
    priority: Vec<char>,
    min_volume: Option<i64>,
    max_volume: Option<i64>,
    support_open_min_volume: bool,
    channels: TaskChannels,
    insert_timeout_ns: i64,
    shfe: bool,
    target: Option<i64>,
    local_time_ns: i64,
    state: TargetState,
}

enum TargetState {
    Start,
    Quote,
    WaitTarget,
    WaitTime(i64),
    Gather {
        target: i64,
        next: usize,
        delta: i64,
        group: Vec<TaskId>,
        cancelled: bool,
    },
    Final {
        outcome: TaskOutcome,
        group: Vec<TaskId>,
        cancelled: bool,
    },
}

struct Chase {
    direction: Direction,
    offset: Offset,
    volume: i64,
    min_volume: Option<i64>,
    max_volume: Option<i64>,
    price: TaskPrice,
    channels: TaskChannels,
    insert_timeout_ns: i64,
    state: ChaseState,
}

#[derive(Clone)]
struct Round {
    price: f64,
    volume: i64,
    insert: TaskId,
    check: Option<TaskId>,
}

enum ChaseState {
    Start,
    Quote,
    Loop,
    Price,
    Random(f64),
    Snapshot(Round),
    Insert(Round, OrderId),
    CancelReply(Round, Option<TaskOutcome>),
    AwaitCheck(Round, Option<TaskOutcome>, bool),
    AwaitInsert(Round, Option<TaskOutcome>, i64, bool),
    TimedOut(TaskId),
}

struct Check {
    direction: Direction,
    price: TaskPrice,
    order: OrderId,
    limit: f64,
    closed: bool,
    state: CheckState,
}

#[derive(PartialEq)]
enum CheckState {
    Start,
    Wait,
    Price,
    CancelReply,
}

struct Insert {
    direction: Direction,
    offset: Offset,
    volume: i64,
    limit_price: Option<f64>,
    channels: TaskChannels,
    order: Option<OrderId>,
    last_left: i64,
    seen: Vec<TradeId>,
    state: InsertState,
}

#[derive(PartialEq)]
enum InsertState {
    Start,
    Reply,
    Wait,
}

const NAN_PRICE: &str = "设置价格函数返回 nan，无法处理。请检查后重试。";
const INSERT_TIMEOUT: &str = "InsertOrderTask 执行超时，30s 内报单未执行完。此错误产生可能的原因：可能是用户调用了 \
                              api.close() 之后，已经创建的 InsertOrderTask 无法正常结束。";

struct View<'a> {
    tables: &'a Tables,
    market: &'a Market,
    backtest_now: Option<i64>,
}

struct OrderView {
    finished: bool,
    volume_left: i64,
    volume_orign: i64,
    online: bool,
    direction: Direction,
    last_msg: String,
}

impl View<'_> {
    fn quote_ready(&self, symbol: &Symbol) -> bool {
        matches!(self.market.quote_readiness(symbol), Ok(Readiness::Ready))
    }

    fn quote<R>(&self, symbol: &Symbol, read: impl FnOnce(&crate::model::Quote) -> R) -> R {
        let p = &self.tables.quotes.entries[symbol];
        read(&p.cell.load().value)
    }

    fn price(&self, symbol: &Symbol, direction: Direction, mode: TaskPrice) -> f64 {
        self.quote(symbol, |q| {
            let nan = |v: Option<f64>| v.unwrap_or(f64::NAN);
            let mut c = [nan(q.ask_price1), nan(q.bid_price1)];
            if (direction == Direction::Sell) != (mode == TaskPrice::Passive) {
                c.reverse();
            }
            [c[0], c[1], nan(q.last_price)]
                .into_iter()
                .find(|p| !p.is_nan())
                .unwrap_or(nan(q.pre_close))
        })
    }

    fn position(&self, account: &AccountKey, symbol: &Symbol) -> crate::model::Position {
        let key = (account.clone(), symbol.clone());
        match self.tables.positions.entries.get(&key) {
            Some(p) => p.cell.load().value.clone(),
            None => crate::model::Position::placeholder(account.clone(), symbol.clone()),
        }
    }

    fn frozen(
        &self,
        account: &AccountKey,
        symbol: &Symbol,
        direction: Direction,
        matches: impl Fn(Offset) -> bool,
    ) -> i64 {
        let key = (account.clone(), symbol.clone());
        let Some(alive) = self.tables.alive_orders.get(&key) else {
            return 0;
        };
        alive
            .iter()
            .map(|(_, id)| {
                self.tables.orders.entries[&(account.clone(), id.clone())]
                    .cell
                    .load()
            })
            .filter(|o| o.value.direction == direction && matches(o.value.offset))
            .map(|o| o.value.volume_left)
            .sum()
    }

    fn order(&self, account: &AccountKey, id: &OrderId, local: (Direction, i64)) -> OrderView {
        let image = self
            .tables
            .orders
            .entries
            .get(&(account.clone(), id.clone()))
            .map(|p| p.cell.load())
            .filter(|i| i.present);
        match image {
            Some(i) => OrderView {
                finished: i.value.status == OrderStatus::Finished,
                volume_left: i.value.volume_left,
                volume_orign: i.value.volume_orign,
                online: !i.value.exchange_order_id.is_empty(),
                direction: i.value.direction,
                last_msg: i.value.last_msg.clone(),
            },
            None => OrderView {
                finished: false,
                volume_left: local.1,
                volume_orign: local.1,
                online: false,
                direction: local.0,
                last_msg: String::new(),
            },
        }
    }

    fn trades(&self, account: &AccountKey, id: &OrderId) -> Vec<(TradeId, i64)> {
        let mut found: Vec<(u64, TradeId, i64)> = self
            .tables
            .trades
            .entries
            .iter()
            .filter(|(k, _)| k.0 == *account)
            .filter_map(|(k, p)| {
                let image = p.cell.load();
                (image.present && image.value.order_id == *id)
                    .then(|| (p.seq, k.1.clone(), image.value.volume))
            })
            .collect();
        found.sort_by_key(|f| f.0);
        found.into_iter().map(|(_, k, v)| (k, v)).collect()
    }

    fn in_trading_time(&self, symbol: &Symbol, local_time_ns: i64, clock: TaskClock) -> bool {
        self.quote(symbol, |q| {
            let now = match self.backtest_now {
                Some(now) => now,
                None => {
                    let quote_ns = q.datetime_ns.expect("就绪的 Quote 有行情时间");
                    quote_ns + (clock.wall_ns - local_time_ns).div_euclid(1000) * 1000
                }
            };
            let time = SimTime {
                current_datetime_ns: now,
                mock_delay_ns: 0,
            };
            in_trading_time(&q.trading_time, time)
        })
    }
}

impl TaskBook {
    fn insert(&mut self, task: Task) -> TaskId {
        self.next += 1;
        let id = TaskId(self.next);
        let task = Task {
            owner: if task.visible { id } else { task.owner },
            ..task
        };
        self.tasks.insert(id, task);
        self.wake(id);
        id
    }

    fn wake(&mut self, id: TaskId) {
        if let Some(t) = self.tasks.get_mut(&id)
            && t.done.is_none()
            && !t.queued
        {
            t.queued = true;
            self.ready.push_back(id);
        }
    }

    fn subscribe(&mut self, id: TaskId, notify: Notify) {
        self.subscribers.push((id, notify));
    }

    fn unsubscribe(&mut self, id: TaskId, notify: Notify) {
        self.subscribers.retain(|s| *s != (id, notify));
    }

    fn cancel(&mut self, id: TaskId) -> bool {
        match self.tasks.get_mut(&id) {
            Some(t) if t.done.is_none() => {
                t.cancel = true;
                self.wake(id);
                true
            }
            _ => false,
        }
    }

    fn take_cancel(&mut self, id: TaskId) -> bool {
        std::mem::take(&mut self.tasks.get_mut(&id).expect("正在推进").cancel)
    }

    fn outcome(&self, id: TaskId) -> Option<(u64, TaskOutcome)> {
        self.tasks.get(&id).and_then(|t| t.done.clone())
    }

    fn is_done(&self, id: TaskId) -> bool {
        self.tasks.get(&id).is_none_or(|t| t.done.is_some())
    }

    fn finish(&mut self, id: TaskId, outcome: TaskOutcome) {
        self.done_seq += 1;
        let seq = self.done_seq;
        let t = self.tasks.get_mut(&id).expect("正在推进");
        t.done = Some((seq, outcome.clone()));
        let (visible, root, parent, exits) = (t.visible, t.root, t.parent, t.exits);
        self.subscribers.retain(|(s, _)| *s != id);
        if visible {
            let raise = root && matches!(outcome, TaskOutcome::Failed(_));
            self.out.push_back(TaskAction::Finished {
                task: id,
                outcome,
                raise,
            });
        }
        if exits {
            let (account, symbol) = (t.account.clone(), t.symbol.clone());
            self.insert(Task {
                owner: id,
                parent: None,
                account,
                symbol,
                root: true,
                visible: false,
                exits: false,
                queued: false,
                cancel: false,
                round: false,
                done: None,
                kind: Kind::Exit(id),
            });
        }
        match parent {
            Some(p) if !self.is_done(p) => self.wake(p),
            _ => {
                self.tasks.remove(&id);
            }
        }
    }

    fn remove(&mut self, ids: impl IntoIterator<Item = TaskId>) {
        for id in ids {
            if self.is_done(id) {
                self.tasks.remove(&id);
            }
        }
    }

    fn child(&mut self, parent: TaskId, kind: Kind) -> TaskId {
        let p = &self.tasks[&parent];
        let (owner, account, symbol) = (p.owner, p.account.clone(), p.symbol.clone());
        self.insert(Task {
            owner,
            parent: Some(parent),
            account,
            symbol,
            root: false,
            visible: false,
            exits: false,
            queued: false,
            cancel: false,
            round: false,
            done: None,
            kind,
        })
    }

    fn ask(&mut self, id: TaskId, action: TaskAction) {
        self.out.push_back(action);
        self.awaiting = Some(id);
    }
}

fn visible_task(account: AccountKey, symbol: Symbol, root: bool, kind: Kind) -> Task {
    Task {
        owner: TaskId(0),
        parent: None,
        account,
        symbol,
        root,
        visible: true,
        exits: matches!(kind, Kind::Target(_)),
        queued: false,
        cancel: false,
        round: false,
        done: None,
        kind,
    }
}

impl TqCore {
    pub fn spawn_target_pos(&mut self, spec: TargetPosSpec) -> Result<TaskId> {
        self.ensure_open()?;
        self.trade.check_registered(&spec.account)?;
        let priority: Vec<char> = spec.offset_priority.chars().collect();
        if priority
            .iter()
            .any(|c| !matches!(c, '今' | '昨' | '开' | ','))
        {
            return invalid(format!(
                "开平仓顺序 {} 只能含 今、昨、开 与逗号",
                spec.offset_priority
            ));
        }
        let shfe = matches!(spec.symbol.exchange_id(), "SHFE" | "INE");
        let target = Target {
            price: spec.price,
            priority,
            min_volume: spec.min_volume,
            max_volume: spec.max_volume,
            support_open_min_volume: spec.support_open_min_volume,
            channels: spec.channels,
            insert_timeout_ns: spec.insert_timeout_ns,
            shfe,
            target: None,
            local_time_ns: spec.local_time_ns,
            state: TargetState::Start,
        };
        let task = visible_task(spec.account, spec.symbol, spec.root, Kind::Target(target));
        Ok(self.tasks.insert(task))
    }

    pub fn spawn_chase(&mut self, spec: ChaseSpec) -> Result<TaskId> {
        self.ensure_open()?;
        self.trade.check_registered(&spec.account)?;
        let chase = Chase {
            direction: spec.direction,
            offset: spec.offset,
            volume: spec.volume,
            min_volume: spec.min_volume,
            max_volume: spec.max_volume,
            price: spec.price,
            channels: spec.channels,
            insert_timeout_ns: spec.insert_timeout_ns,
            state: ChaseState::Start,
        };
        let task = visible_task(spec.account, spec.symbol, spec.root, Kind::Chase(chase));
        Ok(self.tasks.insert(task))
    }

    pub fn spawn_insert(&mut self, spec: InsertSpec) -> Result<TaskId> {
        self.ensure_open()?;
        self.trade.check_registered(&spec.account)?;
        let insert = new_insert(
            spec.direction,
            spec.offset,
            spec.volume,
            spec.limit_price,
            spec.channels,
        );
        let task = visible_task(spec.account, spec.symbol, spec.root, Kind::Insert(insert));
        Ok(self.tasks.insert(task))
    }

    pub fn set_target_volume(&mut self, id: TaskId, volume: i64) -> Result<()> {
        let Some(Task {
            kind: Kind::Target(t),
            done: None,
            ..
        }) = self.tasks.tasks.get_mut(&id)
        else {
            return invalid("已经结束的 TargetPosTask 实例不可以再设置手数。");
        };
        t.target = Some(volume);
        if matches!(t.state, TargetState::WaitTarget) {
            self.tasks.wake(id);
        }
        Ok(())
    }

    pub fn cancel_task(&mut self, id: TaskId) -> bool {
        self.tasks.cancel(id)
    }

    pub fn task_done(&self, id: TaskId) -> bool {
        self.tasks.is_done(id)
    }

    pub fn cancel_root_tasks(&mut self) {
        let roots: Vec<TaskId> = (self.tasks.tasks.iter())
            .filter(|(_, t)| t.root && t.done.is_none())
            .map(|(id, _)| *id)
            .collect();
        for id in roots {
            self.tasks.cancel(id);
        }
    }

    pub fn root_tasks_alive(&self) -> bool {
        self.tasks
            .tasks
            .values()
            .any(|t| t.root && t.done.is_none())
    }

    pub fn next_task_deadline(&self) -> Option<i64> {
        (self.tasks.tasks.values())
            .filter_map(|t| match &t.kind {
                Kind::Chase(Chase {
                    state: ChaseState::AwaitInsert(_, _, deadline, _),
                    ..
                }) => Some(*deadline),
                _ => None,
            })
            .min()
    }

    pub fn tasks_round(&mut self, any: bool, updated: bool, quotes: &[Symbol], clock: TaskClock) {
        let backtest = self.backtest.is_some();
        let book = &mut self.tasks;
        for i in 0..book.subscribers.len() {
            let (id, notify) = book.subscribers[i];
            let Some(task) = book.tasks.get_mut(&id) else {
                continue;
            };
            match notify {
                Notify::Any if any => {
                    task.round = true;
                    book.wake(id);
                }
                Notify::Updated if updated => book.wake(id),
                Notify::Time
                    if (backtest && any) || (!backtest && quotes.contains(&task.symbol)) =>
                {
                    let Kind::Target(t) = &mut task.kind else {
                        unreachable!("只有目标持仓任务记行情时间")
                    };
                    t.local_time_ns = clock.wall_ns - 5_000_000;
                    if matches!(t.state, TargetState::WaitTime(_)) {
                        book.wake(id);
                    }
                }
                _ => {}
            }
        }
    }

    pub fn tasks_watched_quotes(&self) -> Vec<Symbol> {
        (self.tasks.subscribers.iter())
            .filter(|(_, n)| *n == Notify::Time)
            .map(|(id, _)| self.tasks.tasks[id].symbol.clone())
            .collect()
    }

    pub fn task_action(&mut self, clock: TaskClock) -> Option<TaskAction> {
        let book = &self.tasks;
        debug_assert!(
            book.awaiting.is_none() || !book.out.is_empty(),
            "上一个动作还没有回答"
        );
        self.tasks.clock = clock;
        let backtest_now = self.backtest.as_ref().map(|d| d.current_ns());
        loop {
            if let Some(action) = self.tasks.out.pop_front() {
                return Some(action);
            }
            let expired: Vec<TaskId> = (self.tasks.tasks.iter())
                .filter(|(_, t)| {
                    matches!(&t.kind, Kind::Chase(Chase { state: ChaseState::AwaitInsert(_, _, d, _), .. })
                        if *d <= clock.monotonic_ns)
                })
                .map(|(id, _)| *id)
                .collect();
            for id in expired {
                self.tasks.wake(id);
            }
            let id = self.tasks.ready.pop_front()?;
            let view = View {
                tables: &self.tables,
                market: &self.market,
                backtest_now,
            };
            let task = self.tasks.tasks.get_mut(&id).expect("排队的任务都在表里");
            task.queued = false;
            step(&mut self.tasks, &view, id, None);
        }
    }

    pub fn task_reply(&mut self, reply: TaskReply) {
        let id = self.tasks.awaiting.take().expect("有一个动作在等回答");
        let backtest_now = self.backtest.as_ref().map(|d| d.current_ns());
        let view = View {
            tables: &self.tables,
            market: &self.market,
            backtest_now,
        };
        step(&mut self.tasks, &view, id, Some(reply));
    }
}

fn new_insert(
    direction: Direction,
    offset: Offset,
    volume: i64,
    limit_price: Option<f64>,
    channels: TaskChannels,
) -> Insert {
    Insert {
        direction,
        offset,
        volume,
        limit_price,
        channels,
        order: None,
        last_left: volume,
        seen: Vec::new(),
        state: InsertState::Start,
    }
}

fn step(book: &mut TaskBook, view: &View<'_>, id: TaskId, reply: Option<TaskReply>) {
    let Some(task) = book.tasks.get_mut(&id) else {
        return;
    };
    if task.done.is_some() {
        return;
    }
    let mut kind = std::mem::replace(&mut task.kind, Kind::Exit(id));
    match &mut kind {
        Kind::Target(t) => step_target(book, view, id, t),
        Kind::Exit(target) => {
            let target = *target;
            book.tasks.get_mut(&id).expect("正在推进").kind = kind;
            if book.take_cancel(id) {
                book.finish(id, TaskOutcome::Cancelled);
            } else {
                book.out.push_back(TaskAction::Exited { task: target });
                book.finish(id, TaskOutcome::Done);
            }
            return;
        }
        Kind::Chase(c) => step_chase(book, view, id, c, reply),
        Kind::Check(c) => step_check(book, view, id, c, reply),
        Kind::Insert(i) => step_insert(book, view, id, i, reply),
    }
    if let Some(task) = book.tasks.get_mut(&id) {
        task.kind = kind;
    }
}

fn step_target(book: &mut TaskBook, view: &View<'_>, id: TaskId, t: &mut Target) {
    let symbol = book.tasks[&id].symbol.clone();
    loop {
        match &mut t.state {
            TargetState::Start => {
                book.out.push_back(TaskAction::Quote {
                    symbol: symbol.clone(),
                });
                if book.take_cancel(id) {
                    return book.finish(id, TaskOutcome::Cancelled);
                }
                t.state = TargetState::Quote;
                if !view.quote_ready(&symbol) {
                    book.subscribe(id, Notify::Updated);
                }
            }
            TargetState::Quote => {
                if book.take_cancel(id) {
                    return final_target(book, id, t, TaskOutcome::Cancelled, Vec::new());
                }
                if !view.quote_ready(&symbol) {
                    return;
                }
                book.unsubscribe(id, Notify::Updated);
                book.subscribe(id, Notify::Time);
                if let Err(message) = check_open_min(book, view, &symbol, t) {
                    return final_target(book, id, t, failed(message), Vec::new());
                }
                t.state = TargetState::WaitTarget;
            }
            TargetState::WaitTarget => {
                if book.take_cancel(id) {
                    return final_target(book, id, t, TaskOutcome::Cancelled, Vec::new());
                }
                let Some(target) = t.target.take() else {
                    return;
                };
                t.state = TargetState::WaitTime(target);
            }
            TargetState::WaitTime(target) => {
                if book.take_cancel(id) {
                    return final_target(book, id, t, TaskOutcome::Cancelled, Vec::new());
                }
                if !view.in_trading_time(&symbol, t.local_time_ns, book.clock) {
                    return;
                }
                let target = t.target.take().unwrap_or(*target);
                let account = book.tasks[&id].account.clone();
                let delta = target - view.position(&account, &symbol).net();
                if !run_group(book, view, id, t, target, 0, delta) {
                    return;
                }
            }
            TargetState::Gather {
                target,
                next,
                delta,
                group,
                cancelled,
            } => {
                if book.take_cancel(id) {
                    let accepted = group.iter().fold(false, |a, c| book.cancel(*c) | a);
                    if !accepted {
                        let group = std::mem::take(group);
                        return final_target(book, id, t, TaskOutcome::Cancelled, group);
                    }
                    *cancelled = true;
                }
                match gathered(book, group, *cancelled) {
                    None => return,
                    Some(TaskOutcome::Done) => {
                        book.remove(std::mem::take(group));
                        let (target, next, delta) = (*target, *next, *delta);
                        if !run_group(book, view, id, t, target, next, delta) {
                            return;
                        }
                    }
                    Some(error) => {
                        let group = std::mem::take(group);
                        return final_target(book, id, t, error, group);
                    }
                }
            }
            TargetState::Final { .. } => return final_target_wait(book, id, t),
        }
    }
}

fn check_open_min(
    book: &mut TaskBook,
    view: &View<'_>,
    symbol: &Symbol,
    t: &Target,
) -> std::result::Result<(), String> {
    let (market_min, limit_min) = view.quote(symbol, |q| {
        (
            q.open_min_market_order_volume.unwrap_or(0),
            q.open_min_limit_order_volume.unwrap_or(0),
        )
    });
    let show = |v: Option<i64>| v.map_or("None".to_owned(), |v| v.to_string());
    if t.support_open_min_volume {
        if limit_min > 1 {
            if [t.min_volume, t.max_volume]
                .iter()
                .flatten()
                .any(|v| *v < limit_min)
            {
                return Err(format!(
                    "交易所规定 {symbol} 最小限价开仓手数 ({limit_min}) 大于 1，当前 min_volume ({}) 或 max_volume ({}) \
                     小于最小限价开仓手数，可能导致第一次拆单就开仓失败。请调整 min_volume 或 max_volume 参数，使之大于等于\
                     最小限价开仓手数。",
                    show(t.min_volume),
                    show(t.max_volume)
                ));
            }
            book.out.push_back(TaskAction::Warn(format!(
                "交易所规定 {symbol} 最小限价开仓手数 ({limit_min}) 大于 1。已启用 support_open_min_volume=True，\
                 调仓合约最终持仓手数只能满足：|当前持仓手数 - 目标持仓手数| < {limit_min}。"
            )));
        }
    } else if market_min > 1 || limit_min > 1 {
        return Err(format!(
            "交易所规定 {symbol} 最小市价开仓手数 ({market_min}) 或最小限价开仓手数 ({limit_min}) 大于 1，\
             target_pos_task 默认不支持有最小开仓手数限制的合约，如果需要支持，请设置 support_open_min_volume=True。"
        ));
    }
    Ok(())
}

fn run_group(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    t: &mut Target,
    target: i64,
    next: usize,
    mut delta: i64,
) -> bool {
    let (account, symbol) = {
        let task = &book.tasks[&id];
        (task.account.clone(), task.symbol.clone())
    };
    let mut pending_frozen = 0;
    let mut group = Vec::new();
    let chars: Vec<char> = t.priority.iter().copied().chain([',']).collect();
    for (i, c) in chars.iter().enumerate().skip(next) {
        if *c == ',' {
            if !group.is_empty() {
                t.state = TargetState::Gather {
                    target,
                    next: i + 1,
                    delta,
                    group,
                    cancelled: false,
                };
                return false;
            }
            pending_frozen = 0;
            continue;
        }
        let (offset, direction, volume) =
            get_order(view, &account, &symbol, t.shfe, *c, delta, pending_frozen);
        if volume == 0 {
            continue;
        }
        if offset != Offset::Open {
            pending_frozen += volume;
        }
        let chase = Chase {
            direction,
            offset,
            volume,
            min_volume: t.min_volume,
            max_volume: t.max_volume,
            price: t.price,
            channels: t.channels,
            insert_timeout_ns: t.insert_timeout_ns,
            state: ChaseState::Start,
        };
        group.push(book.child(id, Kind::Chase(chase)));
        delta -= if direction == Direction::Buy {
            volume
        } else {
            -volume
        };
    }
    if t.channels.target_volume {
        book.out.push_back(TaskAction::TargetDone {
            task: id,
            volume: target,
        });
    }
    t.state = TargetState::WaitTarget;
    true
}

fn get_order(
    view: &View<'_>,
    account: &AccountKey,
    symbol: &Symbol,
    shfe: bool,
    priority: char,
    delta: i64,
    pending_frozen: i64,
) -> (Offset, Direction, i64) {
    let buy = delta > 0;
    let direction = if buy { Direction::Buy } else { Direction::Sell };
    if priority == '开' {
        return (Offset::Open, direction, delta.abs());
    }
    let p = view.position(account, symbol);
    let side = |long: Option<i64>, short: Option<i64>| if buy { short } else { long }.unwrap_or(0);
    let today = side(p.pos_long_today, p.pos_short_today);
    let frozen = |m: fn(Offset) -> bool| view.frozen(account, symbol, direction, m);
    let not_open = |o: Offset| o != Offset::Open;
    let (offset, position, frozen) = match (priority, shfe) {
        ('昨', true) => (
            Offset::Close,
            side(p.pos_long_his, p.pos_short_his),
            frozen(|o| o == Offset::Close),
        ),
        ('昨', false) => {
            let frozen = pending_frozen + frozen(not_open);
            let total = if buy { p.pos_short() } else { p.pos_long() };
            let position = if today - frozen > 0 { frozen } else { total };
            (Offset::Close, position, frozen)
        }
        (_, true) => (
            Offset::CloseToday,
            today,
            frozen(|o| o == Offset::CloseToday),
        ),
        (_, false) => (Offset::Close, today, pending_frozen + frozen(not_open)),
    };
    (
        offset,
        direction,
        delta.abs().min((position - frozen).max(0)),
    )
}

fn gathered(book: &TaskBook, group: &[TaskId], cancelled: bool) -> Option<TaskOutcome> {
    let mut done: Vec<(u64, TaskOutcome)> = group.iter().filter_map(|c| book.outcome(*c)).collect();
    done.sort_by_key(|d| d.0);
    if let Some((_, error)) = done.iter().find(|d| d.1 != TaskOutcome::Done) {
        return Some(error.clone());
    }
    let outcome = if cancelled {
        TaskOutcome::Cancelled
    } else {
        TaskOutcome::Done
    };
    (done.len() == group.len()).then_some(outcome)
}

fn final_target(
    book: &mut TaskBook,
    id: TaskId,
    t: &mut Target,
    outcome: TaskOutcome,
    group: Vec<TaskId>,
) {
    t.state = TargetState::Final {
        outcome,
        group,
        cancelled: false,
    };
    final_target_wait(book, id, t);
}

fn final_target_wait(book: &mut TaskBook, id: TaskId, t: &mut Target) {
    let TargetState::Final {
        outcome,
        group,
        cancelled,
    } = &mut t.state
    else {
        unreachable!("调用方已进入 Final");
    };
    if book.take_cancel(id) && !*cancelled {
        group.iter().for_each(|c| _ = book.cancel(*c));
        *cancelled = true;
    }
    if group.iter().any(|c| !book.is_done(*c)) {
        return;
    }
    let outcome = if *cancelled {
        TaskOutcome::Cancelled
    } else {
        outcome.clone()
    };
    book.remove(std::mem::take(group));
    book.finish(id, outcome);
}

fn failed(message: String) -> TaskOutcome {
    TaskOutcome::Failed(TaskError::Message(message))
}

fn step_chase(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    c: &mut Chase,
    mut reply: Option<TaskReply>,
) {
    let (account, symbol, owner) = {
        let t = &book.tasks[&id];
        (t.account.clone(), t.symbol.clone(), t.owner)
    };
    loop {
        match &mut c.state {
            ChaseState::Start => {
                if book.take_cancel(id) {
                    return book.finish(id, TaskOutcome::Cancelled);
                }
                book.out.push_back(TaskAction::Quote {
                    symbol: symbol.clone(),
                });
                c.state = ChaseState::Quote;
                if !view.quote_ready(&symbol) {
                    book.subscribe(id, Notify::Updated);
                }
            }
            ChaseState::Quote => {
                if book.take_cancel(id) {
                    return book.finish(id, TaskOutcome::Cancelled);
                }
                if !view.quote_ready(&symbol) {
                    return;
                }
                book.unsubscribe(id, Notify::Updated);
                c.state = ChaseState::Loop;
            }
            ChaseState::Loop => {
                if c.volume == 0 {
                    return book.finish(id, TaskOutcome::Done);
                }
                if c.price == TaskPrice::Custom {
                    c.state = ChaseState::Price;
                    let direction = c.direction;
                    return book.ask(
                        id,
                        TaskAction::Price {
                            task: owner,
                            direction,
                        },
                    );
                }
                let price = view.price(&symbol, c.direction, c.price);
                if !chase_priced(book, view, id, c, price) {
                    return;
                }
            }
            ChaseState::Price => match reply.take().expect("价格的回答") {
                TaskReply::Price(price) => {
                    if !chase_priced(book, view, id, c, price) {
                        return;
                    }
                }
                TaskReply::Failed(e) => {
                    return book.finish(id, TaskOutcome::Failed(TaskError::Host(e)));
                }
                other => unreachable!("价格动作的回答是 {other:?}"),
            },
            ChaseState::Random(price) => {
                let TaskReply::Random(volume) = reply.take().expect("随机数的回答") else {
                    unreachable!("随机数动作只有一种回答");
                };
                let price = *price;
                spawn_round(book, id, c, price, volume);
            }
            ChaseState::Snapshot(round) => {
                if book.take_cancel(id) {
                    return book.finish(id, TaskOutcome::Cancelled);
                }
                let order = match &book.tasks.get(&round.insert).map(|t| &t.kind) {
                    Some(Kind::Insert(i)) => i.order.clone(),
                    _ => None,
                };
                let Some(order) = order else {
                    return;
                };
                let check = Check {
                    direction: c.direction,
                    price: c.price,
                    order: order.clone(),
                    limit: round.price,
                    closed: false,
                    state: CheckState::Start,
                };
                round.check = Some(book.child(id, Kind::Check(check)));
                c.state = ChaseState::Insert(round.clone(), order);
            }
            ChaseState::Insert(round, order) => {
                if book.take_cancel(id) {
                    let (round, order) = (round.clone(), order.clone());
                    return chase_finally(
                        book,
                        view,
                        id,
                        c,
                        round,
                        order,
                        Some(TaskOutcome::Cancelled),
                    );
                }
                let Some((_, outcome)) = book.outcome(round.insert) else {
                    return;
                };
                let (round, order) = (round.clone(), order.clone());
                let error = match outcome {
                    TaskOutcome::Done => {
                        let o = view.order(&account, &order, (c.direction, round.volume));
                        c.volume -= round.volume - o.volume_left;
                        let check_done = round.check.is_none_or(|k| book.is_done(k));
                        (o.volume_left != 0 && !check_done).then(|| {
                            failed(format!(
                                "遇到错单: {symbol} {} {} {}手 {:.6} {}",
                                wire_name(DIRECTION, c.direction),
                                wire_name(OFFSET, c.offset),
                                round.volume,
                                round.price,
                                o.last_msg
                            ))
                        })
                    }
                    error => Some(error),
                };
                return chase_finally(book, view, id, c, round, order, error);
            }
            ChaseState::CancelReply(round, error) => {
                return match reply.take().expect("撤单的回答") {
                    TaskReply::Done => {
                        let (round, error) = (round.clone(), error.take());
                        chase_await_check(book, view, id, c, round, error, false);
                    }
                    TaskReply::Failed(e) => {
                        book.finish(id, TaskOutcome::Failed(TaskError::Host(e)))
                    }
                    other => unreachable!("撤单动作的回答是 {other:?}"),
                };
            }
            ChaseState::AwaitCheck(round, error, interrupted) => {
                let (round, error, interrupted) = (round.clone(), error.take(), *interrupted);
                return chase_await_check(book, view, id, c, round, error, interrupted);
            }
            ChaseState::AwaitInsert(round, error, deadline, interrupted) => {
                let (round, error, deadline) = (round.clone(), error.take(), *deadline);
                if book.take_cancel(id) && !*interrupted {
                    *interrupted = book.cancel(round.insert);
                    if !*interrupted {
                        return book.finish(id, TaskOutcome::Cancelled);
                    }
                }
                let interrupted = *interrupted;
                match book.outcome(round.insert) {
                    Some(_) if interrupted => return book.finish(id, TaskOutcome::Cancelled),
                    Some((_, outcome)) => {
                        if !chase_next_round(book, id, c, round, error, outcome) {
                            return;
                        }
                    }
                    None if book.clock.monotonic_ns >= deadline => {
                        book.cancel(round.insert);
                        c.state = ChaseState::TimedOut(round.insert);
                        return;
                    }
                    None => {
                        c.state = ChaseState::AwaitInsert(round, error, deadline, interrupted);
                        return;
                    }
                }
            }
            ChaseState::TimedOut(insert) => {
                if !book.is_done(*insert) {
                    return;
                }
                let insert = *insert;
                book.remove([insert]);
                return book.finish(id, failed(INSERT_TIMEOUT.to_owned()));
            }
        }
    }
}

fn chase_priced(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    c: &mut Chase,
    price: f64,
) -> bool {
    let symbol = book.tasks[&id].symbol.clone();
    if price.is_nan() {
        book.finish(id, failed(NAN_PRICE.to_owned()));
        return false;
    }
    let limit_min = view.quote(&symbol, |q| q.open_min_limit_order_volume.unwrap_or(0));
    if c.offset == Offset::Open && limit_min > 1 && c.volume < limit_min {
        book.out.push_back(TaskAction::Warn(format!(
            "合约 {symbol} ({} 方向), 剩余开仓手数 {} 小于最小开仓手数 {limit_min}，不进行开仓，本轮追单任务结束",
            wire_name(DIRECTION, c.direction),
            c.volume
        )));
        book.finish(id, TaskOutcome::Done);
        return false;
    }
    if let (Some(low), Some(high)) = (c.min_volume, c.max_volume)
        && c.volume >= high
    {
        c.state = ChaseState::Random(price);
        book.ask(id, TaskAction::Random { low, high });
        return false;
    }
    let volume = c.volume;
    spawn_round(book, id, c, price, volume);
    true
}

fn spawn_round(book: &mut TaskBook, id: TaskId, c: &mut Chase, price: f64, volume: i64) {
    let channels = TaskChannels {
        order: false,
        ..c.channels
    };
    let insert = new_insert(c.direction, c.offset, volume, Some(price), channels);
    let insert = book.child(id, Kind::Insert(insert));
    c.state = ChaseState::Snapshot(Round {
        price,
        volume,
        insert,
        check: None,
    });
}

fn chase_finally(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    c: &mut Chase,
    round: Round,
    order: OrderId,
    error: Option<TaskOutcome>,
) {
    let account = book.tasks[&id].account.clone();
    if !view
        .order(&account, &order, (c.direction, round.volume))
        .finished
    {
        c.state = ChaseState::CancelReply(round, error);
        return book.ask(
            id,
            TaskAction::Cancel {
                account,
                order_id: order,
            },
        );
    }
    chase_await_check(book, view, id, c, round, error, false);
}

fn chase_await_check(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    c: &mut Chase,
    round: Round,
    error: Option<TaskOutcome>,
    mut interrupted: bool,
) {
    let check = round.check.expect("建立下单任务之后才进入 finally");
    if let Some(Kind::Check(k)) = book.tasks.get_mut(&check).map(|t| &mut t.kind)
        && !k.closed
    {
        k.closed = true;
        book.wake(check);
    }
    if book.take_cancel(id) && !interrupted {
        interrupted = book.cancel(check);
        if !interrupted {
            return book.finish(id, TaskOutcome::Cancelled);
        }
    }
    let Some((_, outcome)) = book.outcome(check) else {
        c.state = ChaseState::AwaitCheck(round, error, interrupted);
        return;
    };
    match outcome {
        _ if interrupted => book.finish(id, TaskOutcome::Cancelled),
        TaskOutcome::Done => match book.outcome(round.insert) {
            Some((_, insert)) => {
                if chase_next_round(book, id, c, round, error, insert) {
                    step_chase(book, view, id, c, None);
                }
            }
            None => {
                let deadline = book.clock.monotonic_ns + c.insert_timeout_ns;
                c.state = ChaseState::AwaitInsert(round, error, deadline, false);
            }
        },
        error => book.finish(id, error),
    }
}

fn chase_next_round(
    book: &mut TaskBook,
    id: TaskId,
    c: &mut Chase,
    round: Round,
    error: Option<TaskOutcome>,
    insert: TaskOutcome,
) -> bool {
    book.remove([round.insert].into_iter().chain(round.check));
    match (insert, error) {
        (TaskOutcome::Done, None) => {
            c.state = ChaseState::Loop;
            true
        }
        (TaskOutcome::Done, Some(error)) | (error, _) => {
            book.finish(id, error);
            false
        }
    }
}

fn step_check(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    k: &mut Check,
    reply: Option<TaskReply>,
) {
    let (account, symbol, owner) = {
        let t = &book.tasks[&id];
        (t.account.clone(), t.symbol.clone(), t.owner)
    };
    if k.state == CheckState::Start {
        if book.take_cancel(id) {
            return book.finish(id, TaskOutcome::Cancelled);
        }
        book.subscribe(id, Notify::Any);
        k.state = CheckState::Wait;
    }
    let price = match k.state {
        CheckState::Start => unreachable!("上面已登记"),
        CheckState::Wait => {
            if book.take_cancel(id) {
                return book.finish(id, TaskOutcome::Cancelled);
            }
            let task = book.tasks.get_mut(&id).expect("正在推进");
            if !std::mem::take(&mut task.round) {
                if k.closed {
                    book.finish(id, TaskOutcome::Done);
                }
                return;
            }
            if k.price == TaskPrice::Custom {
                k.state = CheckState::Price;
                let direction = k.direction;
                return book.ask(
                    id,
                    TaskAction::Price {
                        task: owner,
                        direction,
                    },
                );
            }
            view.price(&symbol, k.direction, k.price)
        }
        CheckState::Price => match reply.expect("价格的回答") {
            TaskReply::Price(price) => price,
            TaskReply::Failed(e) => {
                return book.finish(id, TaskOutcome::Failed(TaskError::Host(e)));
            }
            other => unreachable!("价格动作的回答是 {other:?}"),
        },
        CheckState::CancelReply => {
            return match reply.expect("撤单的回答") {
                TaskReply::Done => book.finish(id, TaskOutcome::Done),
                TaskReply::Failed(e) => book.finish(id, TaskOutcome::Failed(TaskError::Host(e))),
                other => unreachable!("撤单动作的回答是 {other:?}"),
            };
        }
    };
    let worse = match k.direction {
        Direction::Buy => price > k.limit,
        Direction::Sell => price < k.limit,
    };
    let order = view.order(&account, &k.order, (k.direction, 0));
    if worse && !order.finished && order.online {
        k.state = CheckState::CancelReply;
        let order_id = k.order.clone();
        return book.ask(id, TaskAction::Cancel { account, order_id });
    }
    k.state = CheckState::Wait;
    if k.closed {
        book.finish(id, TaskOutcome::Done);
    }
}

fn step_insert(
    book: &mut TaskBook,
    view: &View<'_>,
    id: TaskId,
    i: &mut Insert,
    reply: Option<TaskReply>,
) {
    let (account, symbol, owner, parent) = {
        let t = &book.tasks[&id];
        (t.account.clone(), t.symbol.clone(), t.owner, t.parent)
    };
    match i.state {
        InsertState::Start => {
            if book.take_cancel(id) {
                return book.finish(id, TaskOutcome::Cancelled);
            }
            i.state = InsertState::Reply;
            let action = TaskAction::Insert {
                account,
                symbol,
                direction: i.direction,
                offset: i.offset,
                volume: i.volume,
                limit_price: i.limit_price,
            };
            return book.ask(id, action);
        }
        InsertState::Reply => {
            let order = match reply.expect("下单的回答") {
                TaskReply::Inserted(order) => order,
                TaskReply::Failed(e) => {
                    return book.finish(id, TaskOutcome::Failed(TaskError::Host(e)));
                }
                other => unreachable!("下单动作的回答是 {other:?}"),
            };
            i.order = Some(order.clone());
            if i.channels.order {
                book.out.push_back(TaskAction::OrderSnapshot {
                    task: owner,
                    account: account.clone(),
                    order_id: order.clone(),
                });
            }
            book.subscribe(id, Notify::Any);
            if let Some(p) = parent {
                book.wake(p);
            }
            i.state = InsertState::Wait;
        }
        InsertState::Wait => {
            if book.take_cancel(id) {
                return book.finish(id, TaskOutcome::Cancelled);
            }
            let task = book.tasks.get_mut(&id).expect("正在推进");
            if !std::mem::take(&mut task.round) {
                return;
            }
            let order = i.order.clone().expect("下单之后才等通知");
            let o = view.order(&account, &order, (i.direction, i.volume));
            if o.volume_left != i.last_left {
                let traded = i.last_left - o.volume_left;
                i.last_left = o.volume_left;
                if i.channels.trade {
                    let volume = if o.direction == Direction::Buy {
                        traded
                    } else {
                        -traded
                    };
                    book.out.push_back(TaskAction::Traded {
                        task: owner,
                        volume,
                    });
                }
            }
            if i.channels.trade_objs {
                let fresh: Vec<TradeId> = (view.trades(&account, &order).into_iter())
                    .map(|(t, _)| t)
                    .filter(|t| !i.seen.contains(t))
                    .collect();
                if !fresh.is_empty() {
                    i.seen.extend(fresh.iter().cloned());
                    book.out.push_back(TaskAction::TradeObjs {
                        task: owner,
                        account: account.clone(),
                        order_id: order.clone(),
                        trade_ids: fresh,
                    });
                }
            }
            if i.channels.order {
                book.out.push_back(TaskAction::OrderSnapshot {
                    task: owner,
                    account: account.clone(),
                    order_id: order.clone(),
                });
            }
        }
    }
    let order = i.order.clone().expect("下单之后才检查委托");
    let o = view.order(&account, &order, (i.direction, i.volume));
    if o.finished
        && o.volume_orign - o.volume_left
            == view
                .trades(&account, &order)
                .iter()
                .map(|t| t.1)
                .sum::<i64>()
    {
        book.finish(id, TaskOutcome::Done);
    }
}
