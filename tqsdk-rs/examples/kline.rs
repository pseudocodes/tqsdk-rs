//! 用 TqApi 读取 K 线与 Tick 序列：先打印最近的 K 线，再在序列变化时打印最后一根 K 线和最新的 Tick。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --example kline`
//!
//! 打印 10 次或 60 秒内没有变化时退出。
mod common;

use std::time::{Duration, Instant};

use common::cst;
use tqsdk_rs::*;

const SYMBOL: &str = "KQ.m@SHFE.ag";

fn main() -> Result<()> {
    common::block_on(async {
        let mut api = TqApi::connect(common::connect_options(), vec![]).await?;
        let symbol = Symbol::new(SYMBOL)?;
        // 1 分钟 K 线，窗口宽度 20 行；Tick 窗口宽度 5 行。
        let klines = api.get_kline_serial(symbol.clone(), Duration::from_secs(60), 20)?;
        let ticks = api.get_tick_serial(symbol, 5)?;

        while api.component().series_readiness(&klines)? != Readiness::Ready
            || api.component().series_readiness(&ticks)? != Readiness::Ready
        {
            api.wait_update(None).await?;
        }

        // 列读取在持有读锁的闭包里完成，不复制整个窗口。
        klines.with_columns(|view| {
            let close = view.close().expect("收盘价列");
            let present: Vec<f64> = (0..view.len())
                .filter(|&i| view.is_present(i))
                .map(|i| close[i])
                .collect();
            let ma = present.iter().sum::<f64>() / present.len() as f64;
            println!("最近 {} 根 1 分钟 K 线的收盘价均值 {ma:.2}", present.len());
            for i in view.len().saturating_sub(5)..view.len() {
                if let Some(k) = view.row(i) {
                    print_kline(&k);
                }
            }
        })?;

        let mut last_id = klines.with_columns(|view| view.last_id())?;
        let mut printed = 0;
        while printed < 10 {
            let deadline = Instant::now() + Duration::from_secs(60);
            let pulse = api.wait_update(Some(deadline)).await?;
            if pulse.state() == WaitState::TimedOut {
                println!("60 秒内没有变化");
                break;
            }
            if pulse.series_change(&klines).is_some() {
                let (id, bar) =
                    klines.with_columns(|view| (view.last_id(), view.row(view.len() - 1)))?;
                // 最后一行的行号变了是新的一根 K 线，否则是最后一根在更新。
                print!(
                    "{} ",
                    if id != last_id {
                        "新 K 线"
                    } else {
                        "更新   "
                    }
                );
                last_id = id;
                if let Some(k) = bar {
                    print_kline(&k);
                }
                printed += 1;
            }
            if pulse.series_change(&ticks).is_some() {
                ticks.with_columns(|view| {
                    if let Some(t) = view.row(view.len() - 1) {
                        println!(
                            "Tick {} 最新价 {} 买一 {} 卖一 {}",
                            cst(t.datetime_ns),
                            t.last_price,
                            t.bid_price1,
                            t.ask_price1
                        );
                    }
                })?;
            }
        }
        api.close().await
    })
}

fn print_kline(k: &Kline) {
    println!(
        "{} 开 {} 高 {} 低 {} 收 {} 量 {}",
        cst(k.datetime_ns),
        k.open,
        k.high,
        k.low,
        k.close,
        k.volume
    );
}
