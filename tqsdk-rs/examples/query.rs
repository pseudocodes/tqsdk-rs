//! 合约查询：主连对应的合约、按条件筛选合约、合约信息、期权、交易日历。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example query`
mod common;

use common::{cst, show};
use tqsdk_rs::component::{OptionFilter, SymbolFilter};
use tqsdk_rs::*;

fn main() -> Result<()> {
    common::block_on(async {
        let market = MarketClient::connect(common::connect_options()).await?;

        let cont = market
            .query_cont_quotes(Some("SHFE".into()), Some("ag".into()), None)
            .await?;
        println!("白银主连当前对应 {cont:?}");

        let filter = SymbolFilter {
            ins_class: Some(vec![InstrumentClass::Future]),
            exchange_id: Some(vec!["SHFE".into()]),
            product_id: Some(vec!["ag".into()]),
            expired: Some(false),
            ..Default::default()
        };
        let futures = market.query_quotes(filter).await?;
        println!("未到期的白银期货 {} 个", futures.len());
        for info in market.query_symbol_info(&futures).await? {
            println!(
                "  {} {} 跳价 {} 乘数 {} 到期 {}",
                info.instrument_id,
                info.instrument_name,
                show(info.price_tick),
                show(info.volume_multiple),
                info.expire_datetime_ns.map_or_else(|| "-".to_owned(), cst),
            );
        }

        if let Some(underlying) = cont.first() {
            let filter = OptionFilter {
                expired: Some(false),
                ..Default::default()
            };
            let options = market.query_options(underlying, filter).await?;
            println!("以 {underlying} 为标的、未到期的期权 {} 个", options.len());
            for option in options.iter().take(5) {
                println!(
                    "  {} {:?} 行权价 {}",
                    option.symbol, option.option_class, option.strike_price
                );
            }
        }

        // 节假日表：周一到周五且不是休息日的就是交易日。
        let calendar = market.trading_calendar().await?;
        let (first, last) = calendar.range();
        let days = calendar.trading_days(
            TradingDay::try_from(20270101)?,
            TradingDay::try_from(20270131)?,
        )?;
        println!(
            "节假日表覆盖 {} 到 {}；2027 年 1 月有 {} 个交易日，首个是 {}",
            first.yyyymmdd(),
            last.yyyymmdd(),
            days.len(),
            days[0].yyyymmdd()
        );
        market.close().await
    })
}
