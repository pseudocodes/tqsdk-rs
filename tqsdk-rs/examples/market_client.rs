//! 用共享的 MarketClient 订阅行情：先登记事件流，再提交订阅，从事件流读取 Quote 与 K 线的变化。
//!
//! MarketClient 由内部任务推进，句柄可以 clone 给多个任务共用同一个连接；每个事件流各自独立。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example market_client`
//!
//! 收到 30 个变化或 60 秒内没有新事件时退出。
mod common;

use std::time::Duration;

use common::{cst, show};
use tqsdk_rs::*;

const SYMBOLS: [&str; 2] = ["KQ.m@SHFE.ag", "KQ.m@SHFE.au"];

fn main() -> Result<()> {
    common::block_on(async {
        let market = MarketClient::connect(common::connect_options()).await?;
        // 先登记事件流再订阅，订阅之后的第一份数据不会漏掉。
        let mut events = market.events().await?;
        let symbols = SYMBOLS
            .map(Symbol::new)
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        market.subscribe_quotes(&symbols).await?;
        market
            .subscribe_klines(KlineRequest {
                symbol: symbols[0].clone(),
                duration: Duration::from_secs(60),
                width: 10,
            })
            .await?;

        let mut received = 0;
        while received < 30 {
            let next = tokio::time::timeout(Duration::from_secs(60), events.next_event()).await;
            let Ok(next) = next else {
                println!("60 秒内没有新事件");
                break;
            };
            let Some(notice) = next? else { break };
            match notice {
                // Quote 事件带着这一轮的固定值，读取时不会看到之后的更新。
                MarketNotice::Quote { quote, fields, .. } => {
                    if fields.contains(&QuoteField::LastPrice) {
                        let q = quote.value();
                        println!(
                            "{} {} 最新价 {}",
                            q.datetime_ns.map_or_else(|| "-".to_owned(), cst),
                            q.symbol,
                            show(q.last_price)
                        );
                        received += 1;
                    }
                }
                // 序列事件只是通知；读取的是序列的当前窗口。
                MarketNotice::Klines { key, series, .. } => {
                    if let Some(k) = series.with_columns(|view| view.row(view.len() - 1))? {
                        println!(
                            "{} {} 秒 K 线 {} 收 {} 量 {}",
                            key.symbol,
                            key.duration_ns / 1_000_000_000,
                            cst(k.datetime_ns),
                            k.close,
                            k.volume
                        );
                        received += 1;
                    }
                }
                MarketNotice::Ready => println!("行情就绪"),
                MarketNotice::Connection(event) => println!("连接事件 {event:?}"),
                _ => {}
            }
        }
        market.close().await
    })
}
