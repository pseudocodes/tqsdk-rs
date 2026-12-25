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

const BEGIN_UPDATE: &str = "\x1b[?2026h";
const END_UPDATE: &str = "\x1b[?2026l";
const ENTER_SCREEN: &str = "\x1b[?1049h\x1b[?25l\x1b[?7l\x1b[2J";
const LEAVE_SCREEN: &str = "\x1b[0m\x1b[?7h\x1b[?25h\x1b[?1049l";

pub fn stdout_is_tty() -> bool {
    unsafe { libc::isatty(libc::STDOUT_FILENO) == 1 }
}

/// 终端的列数和行数，取不到时返回 `None`。
pub fn size() -> Option<(usize, usize)> {
    let mut ws = MaybeUninit::<libc::winsize>::zeroed();
    let ok = unsafe { libc::ioctl(libc::STDOUT_FILENO, libc::TIOCGWINSZ, ws.as_mut_ptr()) } == 0;
    let ws = unsafe { ws.assume_init() };
    (ok && ws.ws_col > 0 && ws.ws_row > 0).then_some((ws.ws_col as usize, ws.ws_row as usize))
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
        let mut buf = [0u8; 64];
        let mut stdin = std::io::stdin().lock();
        while let Ok(n @ 1..) = stdin.read(&mut buf) {
            if tx.send(buf[..n].to_vec()).is_err() {
                break;
            }
        }
    });
    rx
}

/// 逻辑网格的列数和行数。宽屏上图片会拉伸到整个窗口，逻辑网格最多 140 列，
/// 每格像素不至于太小；行数按窗口比例算，保持格子的宽高比。
pub fn fit(cols: usize, rows: usize) -> (usize, usize) {
    let c = cols.min(140);
    let r = ((rows * c + cols / 2) / cols).clamp(16, 64);
    (c, r)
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
    fn fit_keeps_window_aspect() {
        assert_eq!(fit(100, 30), (100, 30));
        assert_eq!(fit(280, 70), (140, 35));
        assert_eq!(fit(400, 40), (140, 16));
    }
}
