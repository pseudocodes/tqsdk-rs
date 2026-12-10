//! 回测一个双均线策略：DCE.m1901 的 5 分钟 K 线，MA5 在 MA20 之上时持有 1 手多单，之下时平仓。
//! 回测区间 2018-07-02 到 2018-08-31，用本地模拟账户撮合，结束后打印统计报告。
//!
//! 回测需要快期账户有回测权限。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --release --example backtest`
mod common;

use std::time::Duration;

use common::cst;
use tqsdk_rs::component::BacktestSpec;
use tqsdk_rs::*;

const SYMBOL: &str = "DCE.m1901";

fn main() -> Result<()> {
    common::block_on(async {
        let spec = BacktestSpec::from_trading_days(
            TradingDay::try_from(20180702)?,
            TradingDay::try_from(20180831)?,
        )?;
        let account = TradingAccount::local_sim();
        let mut api =
            TqApi::connect_backtest(common::connect_options(), spec, vec![account.clone()]).await?;

        let symbol = Symbol::new(SYMBOL)?;
        let klines = api.get_kline_serial(symbol.clone(), Duration::from_secs(5 * 60), 20)?;
        let quote = api.get_quote(symbol.clone())?;
        let position = api.get_position(&account, symbol.clone())?;
        let mut pending: Option<LiveRef<Order>> = None;

        loop {
            let pulse = match api.wait_update(None).await {
                Ok(pulse) => pulse,
                Err(Error::BacktestFinished) => break,
                Err(e) => return Err(e),
            };
            // 只在 K 线变化、且上一张委托已经结束时决策。
            if pulse.series_change(&klines).is_none()
                || pending.as_ref().is_some_and(|o| !o.with(Order::is_dead))
            {
                continue;
            }
            let Some((ma5, ma20)) = klines.with_columns(moving_averages)? else {
                continue;
            };
            let long =
                position.with(|p| p.pos_long_his.unwrap_or(0) + p.pos_long_today.unwrap_or(0));
            let q = quote.snapshot();
            let request = if ma5 > ma20 && long == 0 {
                q.ask_price1.map(|price| {
                    OrderRequest::limit(symbol.clone(), Direction::Buy, Offset::Open, 1, price)
                })
            } else if ma5 < ma20 && long > 0 {
                // 大商所的平仓不区分今昨。
                q.bid_price1.map(|price| {
                    OrderRequest::limit(symbol.clone(), Direction::Sell, Offset::Close, long, price)
                })
            } else {
                None
            };
            if let Some(request) = request {
                println!(
                    "{} MA5 {ma5:.2} MA20 {ma20:.2} {:?} {:?} {} 手 @ {}",
                    q.datetime_ns.map_or_else(|| "-".to_owned(), cst),
                    request.direction,
                    request.offset,
                    request.volume,
                    request.limit_price.unwrap_or(f64::NAN)
                );
                pending = Some(api.insert_order(&account, request)?);
            }
        }

        if let Some(stat) = api.backtest_report(&account)? {
            println!(
                "回测 {} 到 {}：收益率 {:.2}%，年化 {:.2}%，最大回撤 {:.2}%，夏普 {:.2}，胜率 {:.2}%，开仓 {} 次，手续费 {:.2}",
                stat.start_date,
                stat.end_date,
                stat.ror * 100.0,
                stat.annual_yield * 100.0,
                stat.max_drawdown * 100.0,
                stat.sharpe_ratio,
                stat.winning_rate * 100.0,
                stat.open_times,
                stat.commission
            );
        }
        api.close().await
    })
}

/// 最近 5 根与 20 根 K 线的收盘价均值；不足 20 根时为 None。
fn moving_averages(view: SeriesRead<'_, Kline>) -> Option<(f64, f64)> {
    let close = view.close().expect("收盘价列");
    let closes: Vec<f64> = (0..view.len())
        .filter(|&i| view.is_present(i))
        .map(|i| close[i])
        .collect();
    let mean = |n: usize| closes[closes.len() - n..].iter().sum::<f64>() / n as f64;
    (closes.len() >= 20).then(|| (mean(5), mean(20)))
}
