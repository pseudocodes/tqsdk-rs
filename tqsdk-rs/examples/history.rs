//! 用 MarketClient 下载历史数据：最近 3 天的 1 分钟 K 线和最近 10 分钟的 Tick。
//!
//! 结果是一次性取回的数据，不随实时行情更新，也不需要先订阅。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example history`
mod common;

use std::time::Duration;

use common::cst;
use tqsdk_rs::*;

const SYMBOL: &str = "KQ.m@SHFE.ag";
const SECOND: i64 = 1_000_000_000;

fn main() -> Result<()> {
    common::block_on(async {
        let market = MarketClient::connect(common::connect_options()).await?;
        let symbol = Symbol::new(SYMBOL)?;
        let end = common::now_ns();

        let request = HistoryRequest::klines(
            symbol.clone(),
            Duration::from_secs(60),
            end - 3 * 86_400 * SECOND,
            end,
        )?;
        let klines = market.load_klines(request).await?;
        println!("{SYMBOL} 最近 3 天的 1 分钟 K 线共 {} 根", klines.len());
        let closes: Vec<f64> = (0..klines.len()).map(|i| klines.row(i).close).collect();
        if let (Some(high), Some(low)) = (
            closes.iter().copied().reduce(f64::max),
            closes.iter().copied().reduce(f64::min),
        ) {
            println!("收盘价最高 {high}，最低 {low}");
        }
        for i in klines.len().saturating_sub(3)..klines.len() {
            let k = klines.row(i);
            println!(
                "  {} 开 {} 高 {} 低 {} 收 {} 量 {}",
                cst(k.datetime_ns),
                k.open,
                k.high,
                k.low,
                k.close,
                k.volume
            );
        }

        let ticks = market
            .load_ticks(HistoryRequest::ticks(symbol, end - 600 * SECOND, end)?)
            .await?;
        println!("最近 10 分钟的 Tick 共 {} 笔", ticks.len());
        for i in ticks.len().saturating_sub(3)..ticks.len() {
            let t = ticks.row(i);
            println!(
                "  {} 最新价 {} 买一 {}/{} 卖一 {}/{}",
                cst(t.datetime_ns),
                t.last_price,
                t.bid_price1,
                t.bid_volume1,
                t.ask_price1,
                t.ask_volume1
            );
        }
        market.close().await
    })
}
