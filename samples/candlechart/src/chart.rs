//! 把 K 线排成单列字符网格：每根 K 线占一列，上半部分是价格，下半部分是成交量。
//!
//! 布局和配色参考 living-ascii 的 `neon.go`（本身仿照 cli-candlestick-chart）。
use crate::crt::Cell;

const FG: u32 = 0xe0dfe5;
const SOFT: u32 = 0x9c9aa4;
/// 收盘不低于开盘：粉色；收盘低于开盘：青色。和改写前的 cli-candlestick-chart 配色一致。
const RISE: u32 = 0xff6b99;
const FALL: u32 = 0x01cdfe;
/// 状态栏数字的涨跌色，红涨绿跌。
const RED: u32 = 0xff4455;
const GREEN: u32 = 0x33ee59;

pub const MIN_COLS: usize = 48;
pub const MIN_ROWS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Bar {
    pub datetime_ns: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: i64,
}

impl Bar {
    fn color(&self) -> u32 {
        if self.close >= self.open { RISE } else { FALL }
    }
}

/// 状态栏里除 K 线之外的信息。
pub struct Labels<'a> {
    /// 合约代码，显示在左上角。
    pub symbol: &'a str,
    /// 周期的短写，例如 `1m`。
    pub period: &'a str,
    /// 右下角的说明，例如 `1 MINUTE BARS`。
    pub caption: &'a str,
    /// 右上角的时钟，秒数从当天 0 点（北京时间）算起。
    pub clock: i64,
    pub glow: f64,
    /// 静帧（PNG 导出）不显示按键提示。
    pub still: bool,
}

pub struct Grid {
    pub w: usize,
    pub h: usize,
    pub cells: Vec<Cell>,
}

impl Grid {
    pub fn new(w: usize, h: usize) -> Self {
        Self {
            w,
            h,
            cells: vec![Cell::new(' ', FG); w * h],
        }
    }

    fn put(&mut self, x: usize, y: usize, ch: char, fg: u32) {
        if x < self.w && y < self.h {
            self.cells[y * self.w + x] = Cell::new(ch, fg);
        }
    }

    /// 写一段 ASCII，返回写完后的列号。
    fn text(&mut self, x: usize, y: usize, s: &str, fg: u32) -> usize {
        let mut x = x;
        for ch in s.chars() {
            self.put(x, y, ch, fg);
            x += 1;
        }
        x
    }

    pub fn draw(&mut self, bars: &[Bar], labels: &Labels) {
        self.cells.fill(Cell::new(' ', FG));
        let (w, h) = (self.w, self.h);
        if w < MIN_COLS || h < MIN_ROWS || bars.is_empty() {
            let msg = if bars.is_empty() {
                "Waiting for data".to_string()
            } else {
                format!("Resize to {MIN_COLS} x {MIN_ROWS}")
            };
            self.text(0, h / 2, &msg, FG);
            return;
        }
        let decs = decimals(bars);
        // 价格刻度宽度取全部 K 线的极值，窗口滚动时坐标轴不会左右跳。
        let label_w = bars
            .iter()
            .flat_map(|b| [b.high, b.low])
            .map(|v| price(v, decs).len())
            .max()
            .unwrap_or(4);
        let axis_x = label_w + if w >= 100 { 7 } else { 5 };
        let n = bars.len().min(w.saturating_sub(axis_x + 6)).max(1);
        let window = &bars[bars.len() - n..];
        let start = axis_x + 4 + (w.saturating_sub(axis_x + 6) - n) / 2;
        let scale = Scale::new(window);
        let top = 2;
        let vh = 2.max((h - 4) / 6);
        let ph = h - top - 3 - vh;

        for y in top..h - 2 {
            self.put(axis_x, y, '│', FG);
        }
        let mut y = 1;
        while y < ph {
            let v = scale.hi - (scale.hi - scale.lo) * (y as f64 + 0.5) / ph as f64;
            self.text(1, top + y, &format!("{:>label_w$}", price(v, decs)), FG);
            self.put(axis_x + 1, top + y, '─', FG);
            y += 3.max(ph / 4);
        }
        for (j, b) in window.iter().enumerate() {
            let x = start + j;
            let c = b.color();
            let high = scale.half_row(b.high, ph);
            let low = scale.half_row(b.low, ph);
            let hi = scale.half_row(b.open.max(b.close), ph);
            let lo = scale.half_row(b.open.min(b.close), ph);
            for row in high / 2..=low / 2 {
                self.put(x, top + row, stroke(row, high, hi, lo, low), c);
            }
            // 成交量按半格取整，非零的量至少半格高。
            let height = 1.max((2 * vh as i64 * b.volume + scale.vol / 2) / scale.vol) as usize;
            for k in 0..height.div_ceil(2) {
                let ch = if 2 * k + 1 == height { '╻' } else { '┃' };
                self.put(x, h - 3 - k, ch, c);
            }
        }
        self.labels(window, decs, labels);
    }

    fn labels(&mut self, window: &[Bar], decs: usize, l: &Labels) {
        let (w, h) = (self.w, self.h);
        let last = window[window.len() - 1];
        let p = |v: f64| price(v, decs);

        // 先放右侧的时钟和辉光，左侧内容放不下就省略，避免互相覆盖。
        let right = format!(
            "{}  {}",
            clock(l.clock),
            if l.still { "STILL" } else { "LIVE" }
        );
        let limit = w - 1 - right.len();
        self.text(limit, 0, &right, FG);
        let glow = if l.still {
            format!("Glow {:.2}", l.glow)
        } else {
            format!("[ ] Glow {:.2}", l.glow)
        };
        let ohlc = format!(
            "O {}  H {}  L {}  C {}  VOL {}",
            p(last.open),
            p(last.high),
            p(last.low),
            p(last.close),
            last.volume
        );
        let mut x = self.text(1, 0, l.symbol, GREEN);
        x = self.text(x, 0, &format!("  /  {}", l.period), FG);
        let bar_time = clock(last.datetime_ns.div_euclid(1_000_000_000) + BEIJING);
        if x + 4 + bar_time.len() + 2 + ohlc.len() + 2 <= limit {
            x = self.text(x + 4, 0, &bar_time, SOFT);
            x = self.text(x + 2, 0, &ohlc, FG);
        }
        let glow_x = w
            .saturating_sub(44)
            .min(limit.saturating_sub(glow.len() + 4));
        if x + 4 <= glow_x {
            self.text(glow_x, 0, &glow, SOFT);
        }

        for x in 0..w {
            self.put(x, h - 2, '─', FG);
        }
        let (mut low, mut high, mut volume) = (f64::INFINITY, f64::NEG_INFINITY, 0i64);
        for b in window {
            low = low.min(b.low);
            high = high.max(b.high);
            volume += b.volume;
        }
        let open = window[0].open;
        let change = if open != 0.0 {
            100.0 * (last.close - open) / open
        } else {
            0.0
        };
        let trend = if change < 0.0 { GREEN } else { RED };
        let y = h - 1;
        let mut x = self.text(1, y, "Price ", FG);
        x = self.text(x, y, &p(last.close), trend);
        if w >= 78 {
            x = self.text(x, y, "  |  High ", FG);
            x = self.text(x, y, &p(high), RED);
            x = self.text(x, y, "  |  Low ", FG);
            x = self.text(x, y, &p(low), GREEN);
        }
        x = self.text(x, y, "  |  ", FG);
        x = self.text(x, y, &format!("{change:+.2}%"), trend);
        x = self.text(x, y, "  |  Vol ", FG);
        x = self.text(x, y, &volume.to_string(), FG);
        let hint = if l.still {
            l.caption.to_string()
        } else {
            format!("{}   [ ] glow   Q exit", l.caption)
        };
        if w >= x + hint.len() + 3 {
            self.text(w - 1 - hint.len(), y, &hint, SOFT);
        }
    }
}

/// 北京时间相对 UTC 的秒数。
pub const BEIJING: i64 = 8 * 3600;

fn clock(seconds: i64) -> String {
    let t = seconds.rem_euclid(86_400);
    format!("{:02}:{:02}:{:02}", t / 3600, t / 60 % 60, t % 60)
}

fn price(v: f64, decs: usize) -> String {
    format!("{v:.decs$}")
}

/// 足以精确表示所有开高低收的最少小数位，最多 4 位。
fn decimals(bars: &[Bar]) -> usize {
    (0..4)
        .find(|&d| {
            let m = 10f64.powi(d as i32);
            bars.iter()
                .flat_map(|b| [b.open, b.high, b.low, b.close])
                .all(|v| ((v * m).round() - v * m).abs() < 1e-6)
        })
        .unwrap_or(4)
}

/// 每格的上下两半分别是空白、影线或实体。粗细混合的线条字符在一列内把两半连起来。
fn stroke(row: usize, high: usize, hi: usize, lo: usize, low: usize) -> char {
    let part = |y: usize| {
        if y < high || y > low {
            0
        } else if y < hi || y > lo {
            1
        } else {
            2
        }
    };
    const MARKS: [[char; 3]; 3] = [[' ', '╷', '╻'], ['╵', '│', '╽'], ['╹', '╿', '┃']];
    MARKS[part(2 * row)][part(2 * row + 1)]
}

/// 价格按半格量化。上下边界取整到“好看”的步长，并且严格包住窗口内的极值。
struct Scale {
    lo: f64,
    hi: f64,
    vol: i64,
}

impl Scale {
    fn new(bars: &[Bar]) -> Self {
        let mut lo = f64::INFINITY;
        let mut hi = f64::NEG_INFINITY;
        let mut vol = 1;
        for b in bars {
            lo = lo.min(b.low);
            hi = hi.max(b.high);
            vol = vol.max(b.volume);
        }
        let span = if hi > lo {
            hi - lo
        } else {
            hi.abs().max(1.0) * 1e-3
        };
        let step = nice(span / 6.0);
        Self {
            lo: ((lo / step - 1e-9).ceil() - 1.0) * step,
            hi: ((hi / step + 1e-9).floor() + 1.0) * step,
            vol,
        }
    }

    /// 价格对应的半格行号，0 是价格区顶部。
    fn half_row(&self, price: f64, rows: usize) -> usize {
        let r = ((self.hi - price) * (2 * rows - 1) as f64 / (self.hi - self.lo)).round();
        r.clamp(0.0, (2 * rows - 1) as f64) as usize
    }
}

/// 不小于 x 的 1、2、5 × 10ⁿ。
fn nice(x: f64) -> f64 {
    let e = 10f64.powf(x.log10().floor());
    let f = x / e;
    e * if f <= 1.0 {
        1.0
    } else if f <= 2.0 {
        2.0
    } else if f <= 5.0 {
        5.0
    } else {
        10.0
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// 一段确定的走势，测试和截图都用它。
    pub(crate) fn sample_bars(n: usize) -> Vec<Bar> {
        let mut price = 3424.0;
        (0..n)
            .map(|i| {
                let t = i as f64;
                let open = price;
                let close = (open + (t * 0.7).sin() * 4.0 + (t * 0.13).cos() * 1.5).round();
                price = close;
                Bar {
                    datetime_ns: (1_700_000_000 + 60 * i as i64) * 1_000_000_000,
                    open,
                    high: open.max(close) + (i % 3) as f64,
                    low: open.min(close) - (i * 7 % 3) as f64,
                    close,
                    volume: 40 + (i as i64 * 37 % 120),
                }
            })
            .collect()
    }

    #[test]
    fn scale_strictly_contains_prices() {
        let s = Scale::new(&sample_bars(50));
        for b in sample_bars(50) {
            assert!(s.lo < b.low && b.high < s.hi);
        }
        assert_eq!(nice(5.5), 10.0);
        assert_eq!(nice(4.2), 5.0);
        assert_eq!(nice(0.15), 0.2);
    }

    #[test]
    fn decimals_follow_data() {
        let mut bars = sample_bars(3);
        assert_eq!(decimals(&bars), 0);
        bars[1].close = 3424.5;
        assert_eq!(decimals(&bars), 1);
    }

    #[test]
    fn layout_fits_grid_without_overlap() {
        let bars = sample_bars(200);
        let labels = Labels {
            symbol: "KQ.m@SHFE.fu",
            period: "1m",
            caption: "1 MINUTE BARS",
            clock: 10 * 3600,
            glow: 1.5,
            still: false,
        };
        for (w, h) in [(48, 16), (90, 24), (140, 28), (140, 64)] {
            let mut g = Grid::new(w, h);
            g.draw(&bars, &labels);
            let row: String = g.cells[..w].iter().map(|c| c.ch).collect();
            assert!(row.contains("LIVE"), "{w}x{h}: {row}");
            if w >= 140 {
                assert!(row.contains("Glow 1.50") && row.contains("VOL"), "{row}");
            }
        }
        let mut g = Grid::new(20, 10);
        g.draw(&bars, &labels);
        assert!(g.cells.iter().any(|c| c.ch == 'R'));
    }

    /// 用确定的数据渲染一帧 PNG。设置 `CANDLECHART_PNG=/tmp/x.png` 可以把它存下来看效果。
    #[test]
    fn renders_png_frame() {
        let mut g = Grid::new(140, 28);
        g.draw(
            &sample_bars(200),
            &Labels {
                symbol: "KQ.m@SHFE.fu",
                period: "1m",
                caption: "1 MINUTE BARS",
                clock: 10 * 3600 + 40,
                glow: crate::crt::DEFAULT_GLOW,
                still: true,
            },
        );
        let mut r = crate::crt::Renderer::default();
        let (pix, w, h) = r.render(&g.cells, g.w);
        assert_eq!((w, h), (1260, 504));
        let mut out = Vec::new();
        crate::png::encode_rgb(&mut out, pix, w, h);
        assert!(out.starts_with(b"\x89PNG\r\n\x1a\n") && out.ends_with(&[0xae, 0x42, 0x60, 0x82]));
        if let Ok(path) = std::env::var("CANDLECHART_PNG") {
            std::fs::write(path, &out).unwrap();
        }
    }
}
