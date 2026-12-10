//! 在终端里画 K 线图：燃料油主连的 1 分钟 K 线，行情更新时重画，Ctrl-C 退出。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --release -p candlechart`
use std::io::Write;
use std::time::{Duration, Instant};

use cli_candlestick_chart::{Candle, Chart};
use tqsdk_rs::*;

const SYMBOL: &str = "KQ.m@SHFE.fu";
const WIDTH: usize = 200;
/// 终端渲染远比一次行情更新慢，两次重画之间至少隔这么久。
const MIN_REDRAW_INTERVAL: Duration = Duration::from_millis(200);

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let user = std::env::var("TQ_AUTH_USER").expect("需要环境变量 TQ_AUTH_USER");
    let password = std::env::var("TQ_AUTH_PASS").expect("需要环境变量 TQ_AUTH_PASS");
    let access = Access::UserPassword {
        user,
        password: SecretString::new(password),
    };
    let mut api = TqApi::connect(ConnectOptions::new(AuthSource::Login(access)), vec![]).await?;
    let klines = api.get_kline_serial(Symbol::new(SYMBOL)?, Duration::from_secs(60), WIDTH)?;

    enter_alt_screen();
    let result = run(&mut api, &klines).await;
    leave_alt_screen();
    api.close().await?;
    result
}

async fn run(api: &mut TqApi, klines: &SeriesRef<Kline>) -> Result<()> {
    let mut dirty = false;
    let mut last_draw: Option<Instant> = None;
    loop {
        // 有没画出来的变化时，最多等到下一次允许重画的时刻。
        let deadline =
            dirty.then(|| last_draw.map_or_else(Instant::now, |t| t + MIN_REDRAW_INTERVAL));
        let pulse = tokio::select! {
            _ = tokio::signal::ctrl_c() => return Ok(()),
            pulse = api.wait_update(deadline) => pulse?,
        };
        dirty |= pulse.series_change(klines).is_some();
        if dirty && last_draw.is_none_or(|t| t.elapsed() >= MIN_REDRAW_INTERVAL) {
            let candles = klines.with_columns(|view| {
                (0..view.len())
                    .filter_map(|i| view.row(i))
                    .map(|k| {
                        Candle::new(
                            k.open,
                            k.high,
                            k.low,
                            k.close,
                            Some(k.volume as f64),
                            Some(k.datetime_ns / 1_000_000_000),
                        )
                    })
                    .collect::<Vec<_>>()
            })?;
            if !candles.is_empty() {
                draw(&candles);
            }
            last_draw = Some(Instant::now());
            dirty = false;
        }
    }
}

fn draw(candles: &[Candle]) {
    let mut chart = Chart::new(candles);
    chart.set_name(SYMBOL.to_string());
    chart.set_bear_color(1, 205, 254);
    chart.set_bull_color(255, 107, 153);
    chart.set_vol_bear_color(1, 205, 254);
    chart.set_vol_bull_color(255, 107, 153);
    chart.set_volume_pane_enabled(true);
    print!("\x1b[H"); // 回到左上角覆盖上一帧，而不是向下追加
    chart.draw();
    print!("\x1b[J"); // 擦掉上一帧可能更长的尾部
    let _ = std::io::stdout().flush();
}

fn enter_alt_screen() {
    print!("\x1b[?1049h\x1b[?25l");
    let _ = std::io::stdout().flush();
}

fn leave_alt_screen() {
    print!("\x1b[?25h\x1b[?1049l");
    let _ = std::io::stdout().flush();
}
