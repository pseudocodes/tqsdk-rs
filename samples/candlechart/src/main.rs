//! 在终端里画 K 线图：燃料油主连的 1 分钟 K 线，带 CRT 扫描线和辉光，行情更新时重画。
//!
//! 每一帧先排成字符网格，再画成像素、加上辉光和扫描线，编码成 PNG 交给终端显示。
//! 需要支持图片的终端：iTerm2、kitty、Ghostty、WezTerm，或打开了
//! `terminal.integrated.enableImages` 的 VS Code / Kiro 终端。不要经过 tmux 或 screen。
//!
//! 图片按终端的设备像素生成，和屏幕像素一一对应，不会被终端拉伸发虚。
//! iTerm2 和 WezTerm 通过 `ReportCellSize` 取得 Retina 缩放倍数，kitty、Ghostty 直接报告像素；
//! 不报告像素的终端退回到最多 140 列的固定网格，由终端拉伸。
//!
//! 按 `]` 增强辉光、`[` 减弱，`q` 或 Ctrl-C 退出。标准输出不是终端时，
//! 收到数据后输出一张 PNG 静帧就退出：`cargo run --release -p candlechart > chart.png`。
//!
//! 运行：`TQ_AUTH_USER=… TQ_AUTH_PASS=… cargo run --release -p candlechart`
#[cfg(unix)]
mod chart;
#[cfg(unix)]
mod crt;
#[cfg(unix)]
mod font;
#[cfg(unix)]
mod png;
#[cfg(unix)]
mod term;

#[cfg(not(unix))]
fn main() {
    eprintln!("candlechart 只支持 Unix 终端（iTerm2、kitty、Ghostty、WezTerm 等）");
}

#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> tqsdk_rs::Result<()> {
    app::main().await
}

#[cfg(unix)]
mod app {
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    use tokio::signal::unix::{SignalKind, signal};
    use tqsdk_rs::*;

    use crate::chart::{BEIJING, Bar, Grid, Labels};
    use crate::crt::{self, Cell};
    use crate::{png, term};

    const SYMBOL: &str = "KQ.m@SHFE.ag";
    const PERIOD: Duration = Duration::from_secs(60);
    const PERIOD_LABEL: &str = "1m";
    const CAPTION: &str = "1 MINUTE BARS";
    const WIDTH: usize = 200;
    /// 编码和传输一帧 PNG 远比一次行情更新慢，两次重画之间至少隔这么久。
    const MIN_REDRAW_INTERVAL: Duration = Duration::from_millis(200);
    /// 静帧的网格大小，导出为 1260 × 504 像素。
    const STILL_SIZE: (usize, usize) = (140, 28);
    /// 静帧模式收到第一批数据后再等这么久，让历史 K 线收齐。
    const STILL_SETTLE: Duration = Duration::from_secs(1);
    const GLOW_STEP: f64 = 0.25;
    const MAX_GLOW: f64 = 3.0;

    pub async fn main() -> Result<()> {
        let user = std::env::var("TQ_AUTH_USER").expect("需要环境变量 TQ_AUTH_USER");
        let password = std::env::var("TQ_AUTH_PASS").expect("需要环境变量 TQ_AUTH_PASS");
        let access = Access::UserPassword {
            user,
            password: SecretString::new(password),
        };
        let mut api =
            TqApi::connect(ConnectOptions::new(AuthSource::Login(access)), vec![]).await?;
        let klines = api.get_kline_serial(Symbol::new(SYMBOL)?, PERIOD, WIDTH)?;

        let result = if term::stdout_is_tty() {
            let mut screen = term::Screen::new();
            screen.enter();
            let raw = term::RawMode::enable();
            let result = run(&mut api, &klines, &mut screen).await;
            drop(raw);
            screen.leave();
            result
        } else {
            still(&mut api, &klines).await
        };
        api.close().await?;
        result
    }

    enum Event {
        Update(DataPulse),
        Redraw,
        Quit,
    }

    async fn run(
        api: &mut TqApi,
        klines: &SeriesRef<Kline>,
        screen: &mut term::Screen,
    ) -> Result<()> {
        let mut painter = Painter::default();
        let mut keys = term::keys();
        let mut resized = signal(SignalKind::window_change()).expect("监听窗口大小变化");
        let mut dirty = true;
        let mut last_draw: Option<Instant> = None;
        let mut last_layout = None;
        // ReportCellSize 回报的设备像素格子大小；没有回报时用 TIOCGWINSZ 的像素数估算。
        let mut reported_cell = None;
        let ask_cell = term::reports_cell_size();
        if ask_cell {
            term::request_cell_size();
        }
        loop {
            // 有没画出来的变化时，最多等到下一次允许重画的时刻。
            let deadline =
                dirty.then(|| last_draw.map_or_else(Instant::now, |t| t + MIN_REDRAW_INTERVAL));
            // wait_update 被别的分支打断时可能丢掉一次通知，所以按键和缩放都直接标记重画，
            // 重画时读的是最新数据。
            let event = tokio::select! {
                _ = tokio::signal::ctrl_c() => Event::Quit,
                _ = resized.recv() => {
                    // 窗口可能被拖到另一块缩放倍数不同的屏幕上，重新问一次。
                    if ask_cell {
                        term::request_cell_size();
                    }
                    Event::Redraw
                }
                Some(bytes) = keys.recv() => {
                    if let Some(cell) = term::parse_cell_size(&bytes) {
                        reported_cell = Some(cell);
                        Event::Redraw
                    } else {
                        match painter.key(&bytes) {
                            Some(true) => Event::Redraw,
                            Some(false) => Event::Quit,
                            None => continue,
                        }
                    }
                }
                pulse = api.wait_update(deadline) => Event::Update(pulse?),
            };
            match event {
                Event::Quit => return Ok(()),
                Event::Redraw => dirty = true,
                Event::Update(pulse) => dirty |= pulse.series_change(klines).is_some(),
            }
            if dirty && last_draw.is_none_or(|t| t.elapsed() >= MIN_REDRAW_INTERVAL) {
                let ws = term::size().unwrap_or(term::WinSize {
                    cols: 100,
                    rows: 30,
                    px_w: 0,
                    px_h: 0,
                });
                let cell = reported_cell.or_else(|| {
                    (ws.px_w > 0 && ws.px_h > 0).then(|| {
                        (
                            ws.px_w as f64 / ws.cols as f64,
                            ws.px_h as f64 / ws.rows as f64,
                        )
                    })
                });
                // 留出最后一行给光标，图片不会把屏幕顶上去。
                let layout = term::layout(ws.cols, ws.rows.saturating_sub(1).max(1), cell);
                if last_layout.replace(layout) != Some(layout) {
                    // 窗口变了而网格没变时，图片仍要按新尺寸重新生成和放置。
                    painter.previous.clear();
                }
                let bars = read_bars(klines)?;
                if painter.paint(&bars, &layout, false) {
                    screen.present(&painter.png, layout.cols, layout.rows);
                }
                last_draw = Some(Instant::now());
                dirty = false;
            }
        }
    }

    async fn still(api: &mut TqApi, klines: &SeriesRef<Kline>) -> Result<()> {
        let mut first_data: Option<Instant> = None;
        loop {
            let deadline = first_data.map(|t| t + STILL_SETTLE);
            api.wait_update(deadline).await?;
            if first_data.is_none() && !read_bars(klines)?.is_empty() {
                first_data = Some(Instant::now());
            }
            if deadline.is_some_and(|d| Instant::now() >= d) {
                break;
            }
        }
        let mut painter = Painter::default();
        let (cols, rows) = STILL_SIZE;
        painter.paint(&read_bars(klines)?, &term::layout(cols, rows, None), true);
        use std::io::Write;
        let mut out = std::io::stdout().lock();
        out.write_all(&painter.png)
            .and_then(|_| out.flush())
            .expect("写出 PNG");
        Ok(())
    }

    fn read_bars(klines: &SeriesRef<Kline>) -> Result<Vec<Bar>> {
        klines.with_columns(|view| {
            (0..view.len())
                .filter_map(|i| view.row(i))
                .filter(|k| {
                    [k.open, k.high, k.low, k.close]
                        .iter()
                        .all(|v| v.is_finite())
                })
                .map(|k| Bar {
                    datetime_ns: k.datetime_ns,
                    open: k.open,
                    high: k.high,
                    low: k.low,
                    close: k.close,
                    volume: k.volume,
                })
                .collect()
        })
    }

    /// 网格排版、CRT 渲染和 PNG 编码，跨帧复用缓冲区。
    #[derive(Default)]
    struct Painter {
        renderer: crt::Renderer,
        scaled: Vec<u8>,
        png: Vec<u8>,
        previous: Vec<Cell>,
    }

    impl Painter {
        /// 处理一次读到的按键：`Some(true)` 要重画，`Some(false)` 要退出，`None` 忽略。
        fn key(&mut self, bytes: &[u8]) -> Option<bool> {
            // 方向键、终端回报等转义序列整块丢掉，免得里面的 '[' ']' 被当成调辉光。
            // 也不把单独的 ESC 当退出：回报被拆成两次读到时，第一块可能只有一个 ESC。
            if bytes.contains(&0x1b) || bytes.windows(8).any(|w| w == b"CellSize") {
                return None;
            }
            let mut redraw = false;
            for &b in bytes {
                let delta = match b {
                    b'q' | b'Q' => return Some(false),
                    b'[' => -GLOW_STEP,
                    b']' => GLOW_STEP,
                    _ => continue,
                };
                let glow = (self.renderer.glow + delta).clamp(0.0, MAX_GLOW);
                if glow != self.renderer.glow {
                    self.renderer.glow = glow;
                    // 窄屏上不显示辉光数值，网格不变也要重新渲染。
                    self.previous.clear();
                    redraw = true;
                }
            }
            redraw.then_some(true)
        }

        /// 排版并渲染一帧到 `self.png`。网格和上一帧完全相同时跳过，返回 false。
        /// 调用方在几何变化时清空 `previous`。
        fn paint(&mut self, bars: &[Bar], layout: &term::Layout, still: bool) -> bool {
            let mut grid = Grid::new(layout.grid_cols, layout.grid_rows);
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64);
            grid.draw(
                bars,
                &Labels {
                    symbol: SYMBOL,
                    period: PERIOD_LABEL,
                    caption: CAPTION,
                    clock: now + BEIJING,
                    glow: self.renderer.glow,
                    still,
                },
            );
            if grid.cells == self.previous {
                return false;
            }
            let black = self.renderer.black_level;
            let (pix, w, h) = self.renderer.render(&grid.cells, grid.w);
            let size = (layout.image_w, layout.image_h);
            if layout.scale == 1 && (w, h) == size {
                png::encode_rgb(&mut self.png, pix, w, h);
            } else {
                crt::upscale(&mut self.scaled, pix, (w, h), layout.scale, size, black);
                png::encode_rgb(&mut self.png, &self.scaled, size.0, size.1);
            }
            self.previous = grid.cells;
            true
        }
    }
}
