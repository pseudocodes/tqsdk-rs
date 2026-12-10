//! 用 TradeClient 操作快期模拟账户：打印资金和持仓，以跌停价挂一张买单，等交易所确认后撤单。
//!
//! 使用的是与 `TQ_AUTH_USER` 对应的快期模拟账户，不是期货公司的实盘账户。跌停价的买单通常不会成交；
//! 不在交易时间内运行时委托会被拒绝。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example trade`
mod common;

use std::time::Duration;

use common::money;
use tqsdk_rs::component::auth::AuthOptions;
use tqsdk_rs::*;

const MAIN: &str = "KQ.m@SHFE.ag";
const WAIT: Duration = Duration::from_secs(30);

fn main() -> Result<()> {
    common::block_on(async {
        // 行情与交易共用一次登录。
        let session = AuthSession::login(common::access(), AuthOptions::default()).await?;
        let options = || ConnectOptions::new(AuthSource::Existing(session.clone()));

        let market = MarketClient::connect(options()).await?;
        let mut market_events = market.events().await?;
        let main = Symbol::new(MAIN)?;
        let main_quote = wait_quote(&market, &mut market_events, &main, |q| {
            !q.underlying_symbol.is_empty()
        })
        .await?;
        let symbol = Symbol::new(main_quote.underlying_symbol)?;
        let quote = wait_quote(&market, &mut market_events, &symbol, |q| {
            q.lower_limit.is_some()
        })
        .await?;

        // connect 在账户登录并收到初始的资金、持仓、委托后返回。
        let trade = TradeClient::connect(options(), TradingAccount::kq_sim()).await?;
        let mut events = trade.events().await?;
        trade.account("CNY").await?.with(|a| {
            println!(
                "资金 权益 {} 可用 {} 保证金 {}",
                money(a.balance),
                money(a.available),
                money(a.margin)
            )
        });
        for (_, position) in trade.positions().await?.members() {
            position.with(|p| {
                let long = p.pos_long_his.unwrap_or(0) + p.pos_long_today.unwrap_or(0);
                let short = p.pos_short_his.unwrap_or(0) + p.pos_short_today.unwrap_or(0);
                if long + short > 0 {
                    println!("持仓 {} 多 {long} 空 {short}", p.symbol);
                }
            });
        }

        let price = quote.lower_limit.expect("有跌停价");
        let order_id = trade
            .insert_order(OrderRequest::limit(
                symbol.clone(),
                Direction::Buy,
                Offset::Open,
                1,
                price,
            ))
            .await?;
        println!("已发出委托 {order_id}：买开 {symbol} 1 手 @ {price}");
        let order = trade.order(&order_id).await?;
        // 委托的状态由柜台回报决定；发出委托不等于已被接受。
        until(&mut events, || order.with(|o| o.is_online() || o.is_dead())).await?;
        if order.with(Order::is_online) {
            trade.cancel_order(&order_id).await?;
            until(&mut events, || order.with(Order::is_dead)).await?;
        }
        order.with(|o| {
            println!(
                "委托 {} 结束：未成交 {}，{}",
                o.order_id, o.volume_left, o.last_msg
            )
        });

        trade.close().await?;
        market.close().await
    })
}

/// 订阅合约行情，读取事件直到 `ready` 成立，返回当时的 Quote。
async fn wait_quote(
    market: &MarketClient,
    events: &mut MarketStream,
    symbol: &Symbol,
    ready: impl Fn(&Quote) -> bool,
) -> Result<Quote> {
    market
        .subscribe_quotes(std::slice::from_ref(symbol))
        .await?;
    let quote = market.quote(symbol).await?;
    while !quote.with(&ready) {
        tokio::time::timeout(WAIT, events.next_event())
            .await
            .map_err(|_| Error::Timeout(format!("{symbol} 的行情没有就绪")))??;
    }
    Ok(quote.snapshot())
}

/// 读取交易事件直到 `done` 成立，打印委托变化和柜台通知。
async fn until(events: &mut TradeStream, done: impl Fn() -> bool) -> Result<()> {
    while !done() {
        let notice = tokio::time::timeout(WAIT, events.next_event())
            .await
            .map_err(|_| Error::Timeout("没有等到委托回报".into()))??;
        match notice {
            Some(TradeNotice::Order { order, .. }) => {
                let o = order.value();
                println!("  委托 {} 状态 {:?} {}", o.order_id, o.status, o.last_msg);
            }
            Some(TradeNotice::Notify { value, .. }) => {
                println!("  通知 {}", value.content.as_deref().unwrap_or(""));
            }
            Some(_) => {}
            None => return Err(Error::Closed),
        }
    }
    Ok(())
}
