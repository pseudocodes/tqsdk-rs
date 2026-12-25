//! 用 TqApi 和 SimNow 仿真账户交易：打印资金和持仓，按卖一价买开 1 手白银主力合约，成交后按买一价平今。
//!
//! SimNow 是上期技术提供的 CTP 仿真环境，在天勤里按期货公司账户接入，期货公司代码为 `simnow`。
//! 需要两组账号：
//! - `TQ_AUTH_USER` / `TQ_AUTH_PASS`：天勤（快期）账户，用于认证和取得交易服务器地址；
//! - `SIMNOW_USER` / `SIMNOW_PASS`：SimNow 的投资者代码和密码。新注册的账户要先在 SimNow 网站改掉初始密码。
//!
//! 委托由 SimNow 柜台撮合，30 秒内没有成交就撤单。SimNow 只在其服务时间内可以登录；
//! 不在交易时间内运行时委托会被拒绝。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… SIMNOW_USER=… SIMNOW_PASS=… cargo run --example simnow`
mod common;

use std::time::{Duration, Instant};

use common::{money, show};
use tqsdk_rs::*;

/// 天勤交易服务里 SimNow 对应的期货公司代码。
const BROKER: &str = "simnow";
const MAIN: &str = "KQ.m@SHFE.ag";
const ORDER_TIMEOUT: Duration = Duration::from_secs(30);

fn main() -> Result<()> {
    common::block_on(async {
        let user = std::env::var("SIMNOW_USER_0").expect("需要环境变量 SIMNOW_USER");
        let password = std::env::var("SIMNOW_PASS_0").expect("需要环境变量 SIMNOW_PASS");
        let account = TradingAccount::broker(BROKER, user.as_str(), SecretString::new(password))?;
        // connect 在 SimNow 柜台登录成功（并自动确认结算单）、收到初始的资金和持仓后返回。
        let mut api = TqApi::connect(common::connect_options(), vec![account.clone()]).await?;
        println!("已登录 SimNow 账户 {user}");

        let funds = api.get_account(&account)?;
        print_funds(&funds);
        let positions = api.component().positions(account.key())?;
        for (_, position) in positions.members() {
            position.with(|p| {
                let long = p.pos_long_his.unwrap_or(0) + p.pos_long_today.unwrap_or(0);
                let short = p.pos_short_his.unwrap_or(0) + p.pos_short_today.unwrap_or(0);
                if long + short > 0 {
                    println!("持仓 {} 多 {long} 空 {short}", p.symbol);
                }
            });
        }

        // 主连不能下单，取它当前对应的合约。
        let main = api.get_quote(Symbol::new(MAIN)?)?;
        wait_ready(&mut api, &main).await?;
        let symbol = Symbol::new(main.with(|q| q.underlying_symbol.clone()))?;
        let quote = api.get_quote(symbol.clone())?;
        wait_ready(&mut api, &quote).await?;
        let position = api.get_position(&account, symbol.clone())?;

        let ask = quote
            .with(|q| q.ask_price1.or(q.last_price))
            .expect("有行情价格");
        let order = api.insert_order(
            &account,
            OrderRequest::limit(symbol.clone(), Direction::Buy, Offset::Open, 1, ask),
        )?;
        finish(&mut api, &account, &order).await?;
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
            finish(&mut api, &account, &order).await?;
            print_order(&order);
        }
        print_funds(&funds);
        api.close().await
    })
}

async fn wait_ready(api: &mut TqApi, quote: &LiveRef<Quote>) -> Result<()> {
    while api.component().quote_readiness(quote)? != Readiness::Ready {
        api.wait_update(None).await?;
    }
    Ok(())
}

/// 推进到委托结束（全部成交、撤单或被拒）。超时仍未结束就撤单，再等柜台确认。
async fn finish(api: &mut TqApi, account: &TradingAccount, order: &LiveRef<Order>) -> Result<()> {
    let deadline = Instant::now() + ORDER_TIMEOUT;
    while !order.with(Order::is_dead) {
        if api.wait_update(Some(deadline)).await?.state() == WaitState::TimedOut {
            println!("委托 {} 秒内没有成交，撤单", ORDER_TIMEOUT.as_secs());
            api.cancel_order(account, &order.with(|o| o.order_id.clone()))?;
            let deadline = Instant::now() + ORDER_TIMEOUT;
            while !order.with(Order::is_dead) {
                if api.wait_update(Some(deadline)).await?.state() == WaitState::TimedOut {
                    return Err(Error::Timeout("没有等到撤单回报".into()));
                }
            }
        }
    }
    Ok(())
}

fn print_funds(funds: &LiveRef<Account>) {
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
