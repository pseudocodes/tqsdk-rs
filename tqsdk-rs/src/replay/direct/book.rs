use std::collections::HashMap;

use super::*;
use crate::model::{Order, Quote};
use crate::sim::{SimFact, SimOrderInput, SimOutput, sim_stat};

pub(super) struct Receipts<'a> {
    by_id: HashMap<&'a str, usize>,
    orders: Vec<ReplayOrderRecord>,
    commands: Vec<ReplayCommandRecord>,
    diagnostics: ReplayDiagnostics,
    event_limit: usize,
    events: usize,
}

impl<'a> Receipts<'a> {
    pub fn new(
        input: &str,
        rounds: u64,
        setup_rounds: u64,
        records: Vec<ReplayCommandRecord>,
        tape: &'a [ReplayCommand],
    ) -> Self {
        let mut by_id = HashMap::with_capacity(tape.len());
        let mut orders = Vec::with_capacity(tape.len());
        for c in tape {
            if let ReplayAction::Insert(request) = &c.action {
                let id = request.order_id.as_ref().expect("已检查委托号");
                by_id.insert(id.as_str(), orders.len());
                orders.push(ReplayOrderRecord {
                    order_id: id.clone(),
                    status: OrderStatus::Pending,
                    volume_left: request.volume,
                    last_msg: String::new(),
                    trade_price: None,
                });
            }
        }
        Self {
            by_id,
            orders,
            commands: records,
            diagnostics: ReplayDiagnostics {
                input_id: input.to_owned(),
                rounds,
                setup_rounds,
                commands: tape.len(),
            },
            event_limit: CoreOptions::default().max_sim_events,
            events: 0,
        }
    }

    pub fn initial(&mut self, order: Order) -> Option<()> {
        let record = &mut self.orders[*self.by_id.get(order.order_id.as_str())?];
        record.status = order.status;
        record.volume_left = order.volume_left;
        record.last_msg = order.last_msg;
        Some(())
    }

    fn accept(&mut self, output: SimOutput) -> Option<()> {
        self.events += output.order_events.len();
        if self.events > self.event_limit {
            return None;
        }
        for fact in output.facts {
            if let SimFact::Order(order) = fact {
                let record = &mut self.orders[*self.by_id.get(order.order_id.as_str())?];
                record.status = order.status;
                record.volume_left = order.volume_left;
                record.last_msg = order.last_msg;
            }
        }
        Some(())
    }

    fn publish(&mut self) {
        self.diagnostics.rounds += 1;
        self.events = 0;
    }

    fn market(
        &mut self,
        driver: &mut SimDriver,
        symbol: &Symbol,
        tick: f64,
        ns: i64,
        prices: &[f64],
    ) -> Option<()> {
        driver.observe_datetime(ns, None);
        if let Some(output) = driver.roll_day() {
            self.accept(output)?;
        }
        let last = *prices.last()?;
        if driver.ledger.alive_orders(symbol).next().is_none() {
            driver.ledger.mark_bar(symbol, ns, last, tick);
        } else {
            for &mid in prices {
                let time = driver.time(None);
                self.accept(driver.ledger.replay_book(symbol, time, ns, last, mid, tick))?;
            }
        }
        driver.set_current(ns);
        self.publish();
        Some(())
    }

    fn submit_group(
        &mut self,
        driver: &mut SimDriver,
        quote: &Quote,
        group: &[ReplayCommand],
    ) -> Option<()> {
        let symbol = &quote.symbol;
        let mut queued = false;
        for c in group {
            let command = CommandId(self.commands.last()?.command.get().checked_add(1)?);
            self.commands.push(ReplayCommandRecord {
                seq: c.seq,
                round: self.diagnostics.rounds,
                command,
            });
            let output = match &c.action {
                ReplayAction::Insert(req) => {
                    check_with_quote(req, Some(class_name(&quote.ins_class)), false).ok()?;
                    let input = SimOrderInput {
                        order_id: req.order_id.clone()?,
                        user_id: driver.ledger.account_id().to_owned(),
                        request: req.clone(),
                    };
                    queued = true;
                    driver.ledger.insert_order(&input, driver.time(None))
                }
                ReplayAction::Cancel(id) => {
                    queued |= driver.order_symbol(id).is_some();
                    driver.ledger.cancel_order(symbol, id)
                }
            };
            self.accept(output)?;
        }
        if queued {
            self.publish();
        }
        Some(())
    }

    pub fn run(
        mut self,
        mut driver: SimDriver,
        tick: f64,
        quote: &Quote,
        prices: &MinuteBars<'_>,
        bars: &[(i64, i64)],
        tape: &[ReplayCommand],
    ) -> Option<ReplayResult> {
        let (high, low) = prices.range?;
        let start = prices.open.len().checked_sub(bars.len())?;
        let mut groups = tape[self.commands.len()..]
            .chunk_by(|a, b| a.bar_id == b.bar_id)
            .peekable();
        for (i, &(id, ns)) in (start..).zip(bars) {
            if i != start {
                self.market(&mut driver, &quote.symbol, tick, ns, &[prices.open[i]])?;
                if groups.peek().is_some_and(|g| g[0].bar_id == id) {
                    self.submit_group(&mut driver, quote, groups.next()?)?;
                }
            }
            self.market(
                &mut driver,
                &quote.symbol,
                tick,
                ns + MINUTE - 1000,
                &[high[i], low[i], prices.close[i]],
            )?;
        }
        if let Some(output) = driver.settle() {
            self.accept(output)?;
        }
        self.publish();
        if self.commands.len() != tape.len()
            || self
                .orders
                .iter()
                .any(|o| o.status != OrderStatus::Finished)
        {
            return None;
        }
        let trade_log = driver.records.trade_log;
        for trade in trade_log.values().flat_map(|log| &log.trades) {
            let order = &mut self.orders[*self.by_id.get(trade.order_id.as_str())?];
            if order.trade_price.is_some() || trade.volume == 0 || !trade.price.is_finite() {
                return None;
            }
            order.trade_price = Some(super::fill_average(trade.price, trade.volume));
        }
        let stat = sim_stat(&trade_log, &|s| {
            driver.ledger.quote(s).map_or(0, |q| q.volume_multiple)
        });
        Some(ReplayResult {
            commands: self.commands,
            orders: self.orders,
            trade_log,
            stat,
            diagnostics: self.diagnostics,
        })
    }
}
