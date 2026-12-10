use std::collections::HashSet;

use crate::core::{Layer, Overlay, Tables, TqCore, getter_cell};
use crate::model::{
    FieldMask, InstrumentClass, Quote, Readiness, Result, Schema, Symbol, TradingStatus,
    TradingStatusField,
};
use crate::protocol::{Node, WirePacket, json_packet, protocol};
use crate::store::LiveRef;

#[derive(Default)]
pub(crate) struct StatusBook {
    requested: Vec<Symbol>,
    settled: HashSet<Symbol>,
    subscribed: Vec<Symbol>,
    queued: bool,
}

impl StatusBook {
    pub(crate) fn requested(&self) -> &[Symbol] {
        &self.requested
    }
    pub(crate) fn settle(&mut self, target: impl Fn(&Symbol) -> Option<Symbol>) {
        for symbol in &self.requested {
            if self.settled.contains(symbol) {
                continue;
            }
            let Some(t) = target(symbol) else { continue };
            self.settled.insert(symbol.clone());
            if !self.subscribed.contains(&t) {
                self.subscribed.push(t);
                self.queued = true;
            }
        }
    }

    pub(crate) fn take_packet(&mut self) -> Option<WirePacket> {
        if !std::mem::take(&mut self.queued) || self.subscribed.is_empty() {
            return None;
        }
        let list: Vec<&str> = self.subscribed.iter().map(Symbol::as_str).collect();
        Some(json_packet(&serde_json::json!({
            "aid": "subscribe_trading_status",
            "ins_list": list.join(","),
        })))
    }

    pub(crate) fn requeue(&mut self) {
        self.queued = true;
    }

    pub(crate) fn drop_outbound(&mut self) {
        self.queued = false;
    }

    fn knows(&self, symbol: &Symbol) -> bool {
        self.requested.contains(symbol) || self.subscribed.contains(symbol)
    }
}

impl TqCore {
    pub fn trading_status(&mut self, symbol: &Symbol) -> Result<LiveRef<TradingStatus>> {
        self.ensure_open()?;
        if self.backtest.is_some() {
            return Err(crate::model::Error::InvalidRequest(
                "回测模式下不支持交易状态".into(),
            ));
        }
        self.ensure_metadata(std::slice::from_ref(symbol))?;
        if !self.status.requested.contains(symbol) {
            self.status.requested.push(symbol.clone());
        }
        let cell = getter_cell(
            &mut self.tables.trading_statuses,
            &self.candidate.trading_statuses,
            symbol,
            || TradingStatus::placeholder(symbol.clone()),
        );
        Ok(LiveRef::new(cell))
    }

    pub fn trading_status_readiness(&self, status: &LiveRef<TradingStatus>) -> Result<Readiness> {
        self.ensure_open()?;
        Ok(if status.is_present() {
            Readiness::Ready
        } else {
            Readiness::Pending
        })
    }

    pub fn trading_status_needed(&self) -> bool {
        !self.status.requested.is_empty()
    }

    pub(crate) fn settle_status(&mut self) {
        let market = &self.market;
        let (candidate, tables) = (&self.candidate, &self.tables);
        self.status.settle(|symbol| {
            if market.metadata_readiness(symbol).ok()? != Readiness::Ready {
                return None;
            }
            let quote = Overlay::default()
                .effective(symbol, &candidate.quotes, &tables.quotes)
                .and_then(|e| e.with(|q: &Quote, present| present.then(|| q.clone())));
            Some(match quote {
                Some(q)
                    if q.ins_class == InstrumentClass::Option
                        && !q.underlying_symbol.is_empty() =>
                {
                    Symbol::new(&q.underlying_symbol).ok()?
                }
                _ => symbol.clone(),
            })
        });
    }

    pub(crate) fn admit_trading_status(
        &self,
        txn: &mut Layer,
        base: &Layer,
        tables: &Tables,
        node: &Node<'_>,
    ) -> Result<()> {
        let Some(entries) = node.as_obj() else {
            return protocol("trading_status 应为对象");
        };
        for (key, value) in entries {
            let Ok(symbol) = Symbol::new(key.as_ref()) else {
                return protocol(format!("trading_status 的键不是合约代码：{key:?}"));
            };
            if !self.status.knows(&symbol) {
                txn.counters.unrequested_status_keys += 1;
                continue;
            }
            let Some(status) = value.get("trade_status") else {
                if value.as_obj().is_none() && *value != Node::Null {
                    return protocol(format!("trading_status.{key} 应为对象"));
                }
                continue;
            };
            let mut decoded = TradingStatus::placeholder(symbol.clone());
            decoded.decode_field(TradingStatusField::TradeStatus, status)?;
            let options: Vec<Symbol> = self
                .status
                .requested
                .iter()
                .filter(|s| {
                    self.quote_value(txn, base, tables, s).is_some_and(|q| {
                        q.ins_class == InstrumentClass::Option
                            && q.underlying_symbol == key.as_ref()
                    })
                })
                .cloned()
                .collect();
            let targets = self.status.requested.contains(&symbol).then_some(symbol);
            for target in targets.into_iter().chain(options) {
                let staged = txn.trading_statuses.touch(
                    &target,
                    &base.trading_statuses,
                    &tables.trading_statuses,
                    || TradingStatus::placeholder(target.clone()),
                );
                let created = staged.ensure_present(&mut txn.next_seq);
                let mut next = staged.value.clone();
                next.trade_status = decoded.trade_status;
                let mut assigned = FieldMask::EMPTY;
                assigned.insert(TradingStatusField::TradeStatus as u16);
                staged.assign(next, assigned, created);
            }
        }
        Ok(())
    }
}
