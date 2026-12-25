//! 终端相关：窗口尺寸、按键、备用屏幕，以及把 PNG 帧送进支持图片的终端。
//!
//! 图片协议的选择和双缓冲做法参考 living-ascii 的 `kitty.go` 与 `crt.go`：
//! iTerm2 3.6+、kitty、Ghostty 用 Kitty 图形协议交替两张图片，新帧上传完才显示；
//! 其他终端用 iTerm2 内联图片协议（OSC 1337）加同步刷新。
use std::io::{Read, Write};
use std::mem::MaybeUninit;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use tokio::sync::mpsc;

use crate::crt::{CELL_HEIGHT, CELL_WIDTH};

const BEGIN_UPDATE: &str = "\x1b[?2026h";
const END_UPDATE: &str = "\x1b[?2026l";
const ENTER_SCREEN: &str = "\x1b[?1049h\x1b[?25l\x1b[?7l\x1b[2J";
const LEAVE_SCREEN: &str = "\x1b[0m\x1b[?7h\x1b[?25h\x1b[?1049l";

pub fn stdout_is_tty() -> bool {
    unsafe { libc::isatty(libc::STDOUT_FILENO) == 1 }
}

/// 终端的字符格数和 `TIOCGWINSZ` 报告的像素数。不报告像素的终端像素为 0。
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct WinSize {
    pub cols: usize,
    pub rows: usize,
    pub px_w: usize,
    pub px_h: usize,
}

/// 取不到窗口大小时返回 `None`。
pub fn size() -> Option<WinSize> {
    let mut ws = MaybeUninit::<libc::winsize>::zeroed();
    let ok = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, ws.as_mut_ptr()) } == 0;
    let ws = unsafe { ws.assume_init() };
    (ok && ws.ws_col > 0 && ws.ws_row > 0).then_some(WinSize {
        cols: ws.ws_col as usize,
        rows: ws.ws_row as usize,
        px_w: ws.ws_xpixel as usize,
        px_h: ws.ws_ypixel as usize,
    })
}

/// 关闭行缓冲和回显，按键不用回车就能读到。保留 ISIG，Ctrl-C 仍然发 SIGINT。
/// 析构时恢复原来的设置。
pub struct RawMode(Option<libc::termios>);

impl RawMode {
    pub fn enable() -> Self {
        unsafe {
            if libc::isatty(libc::STDIN_FILENO) != 1 {
                return Self(None);
            }
            let mut t = MaybeUninit::<libc::termios>::zeroed();
            if libc::tcgetattr(libc::STDIN_FILENO, t.as_mut_ptr()) != 0 {
                return Self(None);
            }
            let saved = t.assume_init();
            let mut raw = saved;
            raw.c_lflag &= !(libc::ICANON | libc::ECHO);
            raw.c_cc[libc::VMIN] = 1;
            raw.c_cc[libc::VTIME] = 0;
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &raw);
            Self(Some(saved))
        }
    }
}

impl Drop for RawMode {
    fn drop(&mut self) {
        if let Some(saved) = &self.0 {
            unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, saved) };
        }
    }
}

/// 在后台线程里读标准输入，每次读到的字节作为一块发出来。
/// 用普通线程而不是 tokio 的 stdin：阻塞读取没法取消，会拖住运行时退出。
pub fn keys() -> mpsc::UnboundedReceiver<Vec<u8>> {
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
        let mut buf = [0u8; 256];
        let mut stdin = std::io::stdin().lock();
        while let Ok(n @ 1..) = stdin.read(&mut buf) {
            if tx.send(buf[..n].to_vec()).is_err() {
                break;
            }
        }
    });
    rx
}

/// 一帧的几何：逻辑网格多大，每个逻辑像素放大几倍，图片多大，铺在几个字符格上。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    pub grid_cols: usize,
    pub grid_rows: usize,
    /// 逻辑像素到图片像素的整数倍数，最近邻放大，扫描线和字形边缘不会被插值糊掉。
    pub scale: usize,
    pub image_w: usize,
    pub image_h: usize,
    /// 图片铺满左上角这么多字符格。
    pub cols: usize,
    pub rows: usize,
}

/// 按终端的设备像素排版，让图片和屏幕像素一一对应。`cell` 是一个字符格的设备像素宽高。
///
/// 放大倍数取最接近字符格高度的整数倍，逻辑网格因此和终端字号差不多大。
/// 不知道像素大小时退回到固定的逻辑网格（最多 140 列），由终端拉伸，画面会发虚。
pub fn layout(cols: usize, rows: usize, cell: Option<(f64, f64)>) -> Layout {
    let Some((cw, ch)) = cell.filter(|&(w, h)| w >= 1.0 && h >= 1.0) else {
        let grid_cols = cols.min(140);
        let grid_rows = ((rows * grid_cols + cols / 2) / cols).clamp(16, 64);
        return Layout {
            grid_cols,
            grid_rows,
            scale: 1,
            image_w: grid_cols * CELL_WIDTH,
            image_h: grid_rows * CELL_HEIGHT,
            cols,
            rows,
        };
    };
    let image_w = (cols as f64 * cw).round() as usize;
    let image_h = (rows as f64 * ch).round() as usize;
    let scale = ((ch / CELL_HEIGHT as f64).round() as usize).max(1);
    Layout {
        grid_cols: (image_w / (CELL_WIDTH * scale)).max(1),
        grid_rows: (image_h / (CELL_HEIGHT * scale)).max(1),
        scale,
        image_w: image_w.max(CELL_WIDTH * scale),
        image_h: image_h.max(CELL_HEIGHT * scale),
        cols,
        rows,
    }
}

/// iTerm2 和 WezTerm 支持 `OSC 1337 ; ReportCellSize`，回报的单位是点，另带缩放倍数。
/// `TIOCGWINSZ` 在 iTerm2 上报告的也是点，Retina 屏上只有设备像素的一半，所以要单独问。
pub fn reports_cell_size() -> bool {
    let var = |k: &str| std::env::var(k).unwrap_or_default();
    let program = var("TERM_PROGRAM");
    var("TMUX").is_empty()
        && (program == "iTerm.app" || program == "WezTerm" || var("LC_TERMINAL") == "iTerm2")
}

/// 请求字符格大小，回报从标准输入读到，用 [`parse_cell_size`] 解析。
pub fn request_cell_size() {
    write_all(b"\x1b]1337;ReportCellSize\x1b\\");
}

/// 解析 `ESC ] 1337 ; ReportCellSize=高;宽[;倍数] ST`，返回设备像素的 `(宽, 高)`。
pub fn parse_cell_size(bytes: &[u8]) -> Option<(f64, f64)> {
    const KEY: &[u8] = b"ReportCellSize=";
    let start = bytes.windows(KEY.len()).position(|w| w == KEY)? + KEY.len();
    let rest = &bytes[start..];
    let end = rest.iter().position(|&b| b == 0x1b || b == 0x07)?;
    let text = std::str::from_utf8(&rest[..end]).ok()?;
    let mut nums = text.split(';').map(|v| v.trim().parse::<f64>().ok());
    let (h, w) = (nums.next()??, nums.next()??);
    let scale = nums.next().flatten().unwrap_or(1.0);
    (h > 0.0 && w > 0.0 && scale > 0.0).then_some((w * scale, h * scale))
}

pub struct Screen {
    kitty: Option<KittyFrames>,
    packet: Vec<u8>,
}

impl Screen {
    pub fn new() -> Self {
        Self {
            kitty: kitty_graphics().then(KittyFrames::new),
            packet: Vec::new(),
        }
    }

    pub fn enter(&self) {
        write_all(ENTER_SCREEN.as_bytes());
    }

    pub fn leave(&mut self) {
        let mut b = Vec::new();
        if let Some(k) = &self.kitty {
            k.cleanup(&mut b);
        }
        b.extend_from_slice(LEAVE_SCREEN.as_bytes());
        write_all(&b);
    }

    /// 把一帧 PNG 铺满左上角 `cols × rows` 个字符格。
    pub fn present(&mut self, png: &[u8], cols: usize, rows: usize) {
        let b = &mut self.packet;
        b.clear();
        match &mut self.kitty {
            Some(k) => k.present(b, png, cols, rows),
            None => {
                b.extend_from_slice(BEGIN_UPDATE.as_bytes());
                b.extend_from_slice(
                    format!(
                        "\x1b[H\x1b]1337;File=inline=1;size={};width={cols};height={rows};preserveAspectRatio=0:",
                        png.len()
                    )
                    .as_bytes(),
                );
                append_base64(b, png);
                b.push(7);
                b.extend_from_slice(END_UPDATE.as_bytes());
            }
        }
        write_all(b);
    }
}

fn write_all(b: &[u8]) {
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(b);
    let _ = out.flush();
}

fn append_base64(b: &mut Vec<u8>, data: &[u8]) {
    let start = b.len();
    b.resize(start + base64::encoded_len(data.len(), true).unwrap(), 0);
    let n = STANDARD.encode_slice(data, &mut b[start..]).unwrap();
    b.truncate(start + n);
}

/// iTerm2 从 3.6 开始支持 Kitty 图形协议；kitty 和 Ghostty 原生支持。
fn kitty_graphics() -> bool {
    let var = |k: &str| std::env::var(k).unwrap_or_default();
    if !var("TMUX").is_empty() || !var("STY").is_empty() {
        return false;
    }
    let program = var("TERM_PROGRAM");
    if program == "iTerm.app" || var("LC_TERMINAL") == "iTerm2" {
        let mut version = var("TERM_PROGRAM_VERSION");
        if version.is_empty() || program != "iTerm.app" {
            version = var("LC_TERMINAL_VERSION");
        }
        let mut parts = version.split('.').map(|p| p.parse::<u32>().ok());
        return matches!(
            (parts.next().flatten(), parts.next().flatten()),
            (Some(major), Some(minor)) if major > 3 || major == 3 && minor >= 6
        );
    }
    program == "ghostty" || var("TERM") == "xterm-kitty" || !var("KITTY_WINDOW_ID").is_empty()
}

/// 备用屏幕里的两张不透明图片。不往正在显示的那张里传数据：
/// 复用图片 id 会让它已有的放置全部失效。旧图留在下层，直到下一次更新，
/// 这样异步解码期间也不会露出空屏。
struct KittyFrames {
    base: u32,
    frame: u64,
}

impl KittyFrames {
    fn new() -> Self {
        // 图片 id 和同一终端里的其他程序共用命名空间，只删除自己这一对。
        let seed = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos())
            ^ std::process::id().wrapping_mul(2_654_435_761);
        Self {
            base: 1 + seed % (1 << 30),
            frame: 0,
        }
    }

    fn delete(b: &mut Vec<u8>, id: u32) {
        b.extend_from_slice(format!("\x1b_Ga=d,d=I,i={id},q=2\x1b\\").as_bytes());
    }

    fn present(&mut self, b: &mut Vec<u8>, png: &[u8], cols: usize, rows: usize) {
        let id = self.base + (self.frame % 2) as u32;
        if self.frame >= 2 {
            Self::delete(b, id);
        }
        // 小写 t 只上传不显示。只有第一块带图片参数，每块 base64 不超过 4096 字节。
        b.extend_from_slice(format!("\x1b_Ga=t,t=d,f=100,i={id},").as_bytes());
        let mut chunks = png.chunks(4096 / 4 * 3).peekable();
        while let Some(chunk) = chunks.next() {
            let more = chunks.peek().is_some();
            b.extend_from_slice(if more { b"q=2,m=1;" } else { b"q=2,m=0;" });
            append_base64(b, chunk);
            b.extend_from_slice(b"\x1b\\");
            if more {
                b.extend_from_slice(b"\x1b_G");
            }
        }
        // 只有很短的放置命令需要同步刷新。即使 PNG 传得比同步超时还久，旧图也一直在。
        self.frame += 1;
        b.extend_from_slice(
            format!(
                "{BEGIN_UPDATE}\x1b[H\x1b_Ga=p,i={id},p=1,c={cols},r={rows},z={},C=1,q=2\x1b\\{END_UPDATE}",
                self.frame
            )
            .as_bytes(),
        );
    }

    #[cfg(test)]
    fn with_base(base: u32) -> Self {
        Self { base, frame: 0 }
    }

    fn cleanup(&self, b: &mut Vec<u8>) {
        if self.frame == 0 {
            return;
        }
        b.extend_from_slice(BEGIN_UPDATE.as_bytes());
        Self::delete(b, self.base);
        if self.frame > 1 {
            Self::delete(b, self.base + 1);
        }
        b.extend_from_slice(END_UPDATE.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kitty_frames_alternate_and_chunk() {
        let mut k = KittyFrames::with_base(7);
        let png = vec![0xabu8; 10_000];
        let mut b = Vec::new();
        k.present(&mut b, &png, 80, 24);
        let s = String::from_utf8(b).unwrap();
        assert!(s.starts_with("\x1b_Ga=t,t=d,f=100,i=7,q=2,m=1;"));
        // 每块 base64 不超过 4096 字节，最后一块 m=0。
        let payloads: Vec<&str> = s
            .split("\x1b\\")
            .filter_map(|p| p.split_once(';').map(|(_, d)| d))
            .filter(|d| !d.is_empty())
            .collect();
        assert_eq!(payloads.len(), 4);
        assert!(payloads.iter().all(|d| d.len() <= 4096));
        assert_eq!(s.matches("m=0;").count(), 1);
        assert!(s.contains("a=p,i=7,p=1,c=80,r=24,z=1"));

        let mut b = Vec::new();
        k.present(&mut b, &png, 80, 24);
        assert!(String::from_utf8_lossy(&b).contains("a=p,i=8,"));
        let mut b = Vec::new();
        k.present(&mut b, &png, 80, 24);
        // 第三帧重新用 7 号图片，先删掉它。
        assert!(String::from_utf8_lossy(&b).starts_with("\x1b_Ga=d,d=I,i=7,q=2\x1b\\"));
        let mut b = Vec::new();
        k.cleanup(&mut b);
        let s = String::from_utf8(b).unwrap();
        assert!(s.contains("i=7,") && s.contains("i=8,"));
    }

    #[test]
    fn layout_without_pixels_keeps_old_grid() {
        let l = layout(280, 70, None);
        assert_eq!((l.grid_cols, l.grid_rows, l.scale), (140, 35, 1));
        assert_eq!((l.image_w, l.image_h, l.cols, l.rows), (1260, 630, 280, 70));
    }

    #[test]
    fn layout_matches_device_pixels() {
        // Retina 上 iTerm2 默认字号：每格 7.2 × 17 点，缩放 2 倍。
        let l = layout(200, 50, Some((14.4, 34.0)));
        assert_eq!((l.image_w, l.image_h), (2880, 1700));
        assert_eq!(l.scale, 2);
        assert_eq!((l.grid_cols, l.grid_rows), (2880 / 18, 1700 / 36));
        // 非 Retina：一倍。
        assert_eq!(layout(100, 30, Some((8.0, 17.0))).scale, 1);
    }

    #[test]
    fn parses_cell_size_reports() {
        assert_eq!(
            parse_cell_size(b"\x1b]1337;ReportCellSize=17.0;7.2;2.0\x1b\\"),
            Some((14.4, 34.0))
        );
        assert_eq!(
            parse_cell_size(b"\x1b]1337;ReportCellSize=16;8\x07"),
            Some((8.0, 16.0))
        );
        assert_eq!(parse_cell_size(b"\x1b[A"), None);
        assert_eq!(parse_cell_size(b"\x1b]1337;ReportCellSize=17.0;7"), None);
    }
}
