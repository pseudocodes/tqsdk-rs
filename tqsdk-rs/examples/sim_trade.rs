//! 用 TqApi 和本地模拟账户交易：按卖一价买开 1 手白银主力合约，成交后按买一价平今，打印委托、持仓和资金。
//!
//! 本地模拟账户在本机撮合，不连接任何交易服务器；行情来自真实服务。不在交易时间内运行时委托会被拒绝。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example sim_trade`
mod common;

use std::time::{Duration, Instant};

use common::{money, show};
use tqsdk_rs::*;

const MAIN: &str = "KQ.m@SHFE.ag";

fn main() -> Result<()> {
    common::block_on(async {
        // 初始资金一千万的本地模拟账户。
        let account = TradingAccount::local_sim();
        let mut api = TqApi::connect(common::connect_options(), vec![account.clone()]).await?;

        // 主连不能下单，取它当前对应的合约。
        let main = api.get_quote(Symbol::new(MAIN)?)?;
        wait_ready(&mut api, &main).await?;
        let symbol = Symbol::new(main.with(|q| q.underlying_symbol.clone()))?;
        let quote = api.get_quote(symbol.clone())?;
        wait_ready(&mut api, &quote).await?;
        let position = api.get_position(&account, symbol.clone())?;
        let funds = api.get_account(&account)?;

        let q = quote.snapshot();
        let ask = q.ask_price1.or(q.last_price).expect("有行情价格");
        let order = api.insert_order(
            &account,
            OrderRequest::limit(symbol.clone(), Direction::Buy, Offset::Open, 1, ask),
        )?;
        wait_finished(&mut api, &order).await?;
        print_order(&order);
        position.with(|p| {
            println!(
                "持仓 {} 今多 {} 开仓均价 {} 浮动盈亏 {}",
                symbol,
                show(p.pos_long_today),
                show(p.open_price_long),
                money(p.float_profit_long)
            )
        });

        if position.with(|p| p.pos_long_today.unwrap_or(0)) > 0 {
            let bid = quote
                .with(|q| q.bid_price1.or(q.last_price))
                .expect("有行情价格");
            // 上期所区分平今与平昨，今天开的仓用 CloseToday 平。
            let order = api.insert_order(
                &account,
                OrderRequest::limit(symbol.clone(), Direction::Sell, Offset::CloseToday, 1, bid),
            )?;
            wait_finished(&mut api, &order).await?;
            print_order(&order);
        }

        funds.with(|a| {
            println!(
                "资金 权益 {} 可用 {} 保证金 {} 平仓盈亏 {} 手续费 {}",
                money(a.balance),
                money(a.available),
                money(a.margin),
                money(a.close_profit),
                money(a.commission)
            )
        });
        api.close().await
    })
}

async fn wait_ready(api: &mut TqApi, quote: &LiveRef<Quote>) -> Result<()> {
    while api.component().quote_readiness(quote)? != Readiness::Ready {
        api.wait_update(None).await?;
    }
    Ok(())
}

/// 推进到委托结束（全部成交、撤单或被拒），最多 30 秒。
async fn wait_finished(api: &mut TqApi, order: &LiveRef<Order>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !order.with(Order::is_dead) {
        if api.wait_update(Some(deadline)).await?.state() == WaitState::TimedOut {
            return Err(Error::Timeout("委托 30 秒内没有结束".into()));
        }
    }
    Ok(())
}

fn print_order(order: &LiveRef<Order>) {
    order.with(|o| {
        println!(
            "委托 {} {:?} {:?} {} 手 @ {}：{:?}，未成交 {}，成交均价 {}，{}",
            o.order_id,
            o.direction,
            o.offset,
            o.volume_orign,
            show(o.limit_price),
            o.status,
            o.volume_left,
            show(o.trade_price),
            o.last_msg
        )
    });
}
