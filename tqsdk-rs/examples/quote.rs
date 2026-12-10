//! 用 TqApi 订阅一个合约的行情，每次最新价变化时打印一行。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example quote`
//!
//! 打印 20 次或 60 秒内没有新行情时退出；不在交易时间内运行时只打印一次初始行情。
mod common;

use std::time::{Duration, Instant};

use common::{cst, show};
use tqsdk_rs::*;

/// 白银主连。
const SYMBOL: &str = "KQ.m@SHFE.ag";

fn main() -> Result<()> {
    common::block_on(async {
        let mut api = TqApi::connect(common::connect_options(), vec![]).await?;
        let quote = api.get_quote(Symbol::new(SYMBOL)?)?;

        // get_quote 不等待数据；推进到合约信息和行情都已收到，再读取。
        while api.component().quote_readiness(&quote)? != Readiness::Ready {
            api.wait_update(None).await?;
        }
        quote.with(|q| {
            println!(
                "{} 对应 {}，跳价 {}，合约乘数 {}，涨停 {}，跌停 {}",
                SYMBOL,
                q.underlying_symbol,
                show(q.price_tick),
                show(q.volume_multiple),
                show(q.upper_limit),
                show(q.lower_limit),
            );
            print_line(q);
        });

        let mut printed = 0;
        while printed < 20 {
            let deadline = Instant::now() + Duration::from_secs(60);
            let pulse = api.wait_update(Some(deadline)).await?;
            if pulse.state() == WaitState::TimedOut {
                println!("60 秒内没有新行情");
                break;
            }
            // 同一轮里可能还有其他字段在变；这里只关心最新价。
            if pulse.field_changed(&quote, QuoteField::LastPrice) {
                quote.with(print_line);
                printed += 1;
            }
            for (source, event) in api.take_connection_events() {
                println!("连接事件 {source:?}: {event:?}");
            }
        }
        api.close().await
    })
}

fn print_line(q: &Quote) {
    println!(
        "{} 最新价 {} 买一 {}/{} 卖一 {}/{} 成交量 {} 持仓量 {}",
        q.datetime_ns.map_or_else(|| "-".to_owned(), cst),
        show(q.last_price),
        show(q.bid_price1),
        show(q.bid_volume1),
        show(q.ask_price1),
        show(q.ask_volume1),
        show(q.volume),
        show(q.open_interest),
    );
}
