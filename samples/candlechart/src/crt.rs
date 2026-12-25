//! 把单列字符网格画成带辉光和扫描线的 RGB 像素帧。
//!
//! 移植自 living-ascii 的 Go `crt` 模块（`Renderer.Render` 路径）：每格 9 × 18 像素，
//! 每个点亮的像素按 11 × 11 的可分离核向四周散光，偶数像素行按扫描线强度衰减。
use std::collections::HashMap;

use crate::font::GLYPHS;

pub const CELL_WIDTH: usize = 9;
pub const CELL_HEIGHT: usize = 18;
pub const DEFAULT_GLOW: f64 = 1.5;

const KERNEL: [u32; 11] = [3, 8, 19, 35, 51, 58, 51, 35, 19, 8, 3];
const RADIUS: usize = KERNEL.len() / 2;
/// 一维核的和是 290。光晕按 290 × 255 归一，和原实现的亮度标定一致。
const HALO_SCALE: f64 = 290.0 * 255.0;

/// 一个终端列。`fg` 是 0xRRGGBB，空格只显示黑底。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cell {
    pub ch: char,
    pub fg: u32,
}

impl Cell {
    pub const fn new(ch: char, fg: u32) -> Self {
        Self { ch, fg }
    }
}

/// 字形印章里的一个像素：相对格子左上角的位置、散光权重，以及是否是笔画本身。
#[derive(Clone, Copy)]
struct Sample {
    x: i32,
    y: i32,
    weight: u32,
    core: bool,
}

/// 最大通道和为 255 × 290 × 290，放得进 u32。所有光晕叠加完再量化。
#[derive(Clone, Copy, Default)]
struct Energy {
    r: u32,
    g: u32,
    b: u32,
}

impl Energy {
    fn unpack(rgb: u32) -> Self {
        Self {
            r: rgb >> 16 & 255,
            g: rgb >> 8 & 255,
            b: rgb & 255,
        }
    }
    fn add(&mut self, v: Energy, weight: u32) {
        self.r += v.r * weight;
        self.g += v.g * weight;
        self.b += v.b * weight;
    }
}

#[derive(Clone, Copy, Default)]
struct Phosphor {
    halo: Energy,
    direct: u32,
    text: bool,
    stroke: bool,
}

/// 保存效果参数、字形缓存和可复用的像素缓冲区。一个显示循环用一个实例。
pub struct Renderer {
    /// 散到周围像素的光晕增益，0 关闭辉光，通常取 0 到 3。
    pub glow: f64,
    /// 偶数像素行去掉的亮度比例，取 0 到 1，0 关闭扫描线。
    pub scanline_strength: f64,
    /// 扫描线处理后给每个通道加上的底色。
    pub black_level: u8,
    glyphs: HashMap<char, Vec<Sample>>,
    light: Vec<Phosphor>,
    frame: Vec<u8>,
}

impl Default for Renderer {
    fn default() -> Self {
        Self {
            glow: DEFAULT_GLOW,
            scanline_strength: 0.47,
            black_level: 12,
            glyphs: HashMap::new(),
            light: Vec::new(),
            frame: Vec::new(),
        }
    }
}

impl Renderer {
    /// 按行排列、每行 `cols` 格的网格画成 RGB 帧，返回 `(像素, 宽, 高)`。
    /// 返回的缓冲区归渲染器所有，下一次调用会覆盖它。
    pub fn render(&mut self, cells: &[Cell], cols: usize) -> (&[u8], usize, usize) {
        assert!(
            cols > 0 && !cells.is_empty() && cells.len().is_multiple_of(cols),
            "需要非空的矩形网格"
        );
        let (w, h) = (cols * CELL_WIDTH, cells.len() / cols * CELL_HEIGHT);
        self.light.clear();
        self.light.resize(w * h, Phosphor::default());
        for (i, c) in cells.iter().enumerate() {
            if c.ch == ' ' || c.ch == '\0' {
                continue;
            }
            let ch = supported(c.ch);
            let stamp = self.glyphs.entry(ch).or_insert_with(|| glyph_samples(ch));
            let (x0, y0) = (
                (i % cols * CELL_WIDTH) as i32,
                (i / cols * CELL_HEIGHT) as i32,
            );
            let ink = Energy::unpack(c.fg);
            let text = ch.is_ascii_graphic();
            for dot in stamp.iter() {
                let (x, y) = (x0 + dot.x, y0 + dot.y);
                if x < 0 || y < 0 || x >= w as i32 || y >= h as i32 {
                    continue;
                }
                let p = &mut self.light[y as usize * w + x as usize];
                p.text |= text;
                p.halo.add(ink, dot.weight);
                if dot.core {
                    p.direct = c.fg;
                    p.stroke = true;
                }
            }
        }
        // 辉光超过 1 时文字增益放缓，小号数字不会糊成一团；实线中心亮度保持不变。
        let text_glow = if self.glow > 1.0 {
            1.0 + (self.glow - 1.0) * 0.5
        } else {
            self.glow
        };
        self.frame.resize(w * h * 3, 0);
        let black = self.black_level;
        for y in 0..h {
            let scan = if y % 2 == 0 {
                1.0 - self.scanline_strength
            } else {
                1.0
            };
            let row = &self.light[y * w..(y + 1) * w];
            let out = &mut self.frame[y * w * 3..(y + 1) * w * 3];
            for (p, dst) in row.iter().zip(out.chunks_exact_mut(3)) {
                if p.direct | p.halo.r | p.halo.g | p.halo.b == 0 {
                    dst.fill(black);
                    continue;
                }
                let gain = if p.text {
                    text_glow
                } else if p.stroke {
                    self.glow.min(1.0)
                } else {
                    self.glow
                };
                let core = Energy::unpack(p.direct);
                let level = |core: u32, halo: u32| {
                    let value = (core as f64 + halo as f64 * gain / HALO_SCALE) * scan;
                    (black as f64 + value + 0.5).min(255.0) as u8
                };
                dst[0] = level(core.r, p.halo.r);
                dst[1] = level(core.g, p.halo.g);
                dst[2] = level(core.b, p.halo.b);
            }
        }
        (&self.frame, w, h)
    }
}

/// 把 `w × h` 的 RGB 帧按整数倍 `scale` 最近邻放大，放在 `out_w × out_h` 画布的左上角，
/// 多出来的边用 `fill` 填满。结果写进 `out`。
pub fn upscale(
    out: &mut Vec<u8>,
    src: &[u8],
    (w, h): (usize, usize),
    scale: usize,
    (out_w, out_h): (usize, usize),
    fill: u8,
) {
    out.clear();
    out.resize(out_w * out_h * 3, fill);
    let row_bytes = out_w * 3;
    let copy_w = (w * scale).min(out_w);
    for y in 0..(h * scale).min(out_h) {
        let src_row = &src[y / scale * w * 3..][..w * 3];
        let dst = &mut out[y * row_bytes..][..copy_w * 3];
        for (x, px) in dst.chunks_exact_mut(3).enumerate() {
            px.copy_from_slice(&src_row[x / scale * 3..][..3]);
        }
    }
}

/// 未知字符先归一成 '?' 再缓存，缓存大小有上限。
fn supported(ch: char) -> char {
    match ch {
        ' '..='~' | '\u{2800}'..='\u{28ff}' | '▀'..='█' => ch,
        '│' | '┃' | '╽' | '╿' | '╷' | '╵' | '╻' | '╹' | '─' | '━' | '┌' | '┐' | '└' | '┘' | '┬'
        | '┴' | '├' | '┤' | '┼' | '▌' | '▐' => ch,
        _ => '?',
    }
}

/// 生成一个字形的印章，包含格子外的光晕。相邻格子的光在量化前叠加。
fn glyph_samples(ch: char) -> Vec<Sample> {
    const H: usize = CELL_HEIGHT + 2 * RADIUS;
    const W: usize = CELL_WIDTH + 2 * RADIUS;
    let mut core = [[false; W]; H];
    let mut light = [[0u32; W]; H];
    let mut emit = |x: usize, y: usize| {
        // 加粗笔画重叠的像素只发一次光。
        if core[y + RADIUS][x + RADIUS] {
            return;
        }
        core[y + RADIUS][x + RADIUS] = true;
        for (j, ky) in KERNEL.iter().enumerate() {
            for (i, kx) in KERNEL.iter().enumerate() {
                light[y + j][x + i] += kx * ky;
            }
        }
    };
    let mut fill = |x0: usize, y0: usize, x1: usize, y1: usize| {
        for y in y0..y1 {
            for x in x0..x1 {
                emit(x, y);
            }
        }
    };
    const CX: usize = CELL_WIDTH / 2;
    const CY: usize = CELL_HEIGHT / 2;
    match ch {
        ' '..='~' => {
            // 6 × 13 点阵向右加粗一列，放在格子 (1, 2) 处。
            for (y, bits) in GLYPHS[ch as usize - 0x20].iter().enumerate() {
                for x in 0..6 {
                    if bits & (0x20 >> x) != 0 {
                        fill(x + 1, y + 2, x + 3, y + 3);
                    }
                }
            }
        }
        '\u{2800}'..='\u{28ff}' => {
            // 盲文第 7、8 点在第四行。
            let bitsets = ch as u32 as u8;
            for (i, bit) in [1u8, 8, 2, 16, 4, 32, 64, 128].into_iter().enumerate() {
                if bitsets & bit != 0 {
                    let (x, y) = (1 + 4 * (i % 2), 2 + 4 * (i / 2));
                    fill(x, y, x + 2, y + 2);
                }
            }
        }
        '▀' => fill(0, 0, CELL_WIDTH, CY),
        '▁'..='█' => {
            let height = ((ch as usize - '▁' as usize + 1) * CELL_HEIGHT + 4) / 8;
            fill(0, CELL_HEIGHT - height, CELL_WIDTH, CELL_HEIGHT);
        }
        '▌' => fill(0, 0, CX + 1, CELL_HEIGHT),
        '▐' => fill(CX, 0, CELL_WIDTH, CELL_HEIGHT),
        '━' => fill(0, CY - 1, CELL_WIDTH, CY + 2),
        _ => {
            // 细线和粗线的竖笔在半格处相接。
            match ch {
                '│' | '╽' | '╵' | '└' | '┘' | '┴' | '├' | '┤' | '┼' => {
                    fill(CX, 0, CX + 1, CY)
                }
                '┃' | '╿' | '╹' => fill(CX - 1, 0, CX + 2, CY),
                _ => {}
            }
            match ch {
                '│' | '╿' | '╷' | '┌' | '┐' | '┬' | '├' | '┤' | '┼' => {
                    fill(CX, CY, CX + 1, CELL_HEIGHT)
                }
                '┃' | '╽' | '╻' => fill(CX - 1, CY, CX + 2, CELL_HEIGHT),
                _ => {}
            }
            match ch {
                '─' | '┬' | '┴' | '┼' => fill(0, CY, CELL_WIDTH, CY + 1),
                '┌' | '└' | '├' => fill(CX, CY, CELL_WIDTH, CY + 1),
                '┐' | '┘' | '┤' => fill(0, CY, CX + 1, CY + 1),
                _ => {}
            }
        }
    }
    let mut stamp = Vec::new();
    for (j, row) in light.iter().enumerate() {
        for (i, &weight) in row.iter().enumerate() {
            if weight != 0 {
                stamp.push(Sample {
                    x: i as i32 - RADIUS as i32,
                    y: j as i32 - RADIUS as i32,
                    weight,
                    core: core[j][i],
                });
            }
        }
    }
    stamp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blank_grid_is_black_level_only() {
        let mut r = Renderer::default();
        let (pix, w, h) = r.render(&[Cell::new(' ', 0xffffff); 4], 2);
        assert_eq!((w, h), (2 * CELL_WIDTH, 2 * CELL_HEIGHT));
        assert!(pix.iter().all(|&v| v == 12));
    }

    #[test]
    fn glow_spills_and_scanlines_dim_even_rows() {
        let mut r = Renderer::default();
        let cells = [
            Cell::new(' ', 0),
            Cell::new('█', 0xffffff),
            Cell::new(' ', 0),
        ];
        let (pix, w, _) = r.render(&cells, 3);
        let at = |pix: &[u8], x: usize, y: usize| pix[(y * w + x) * 3];
        // 实心块内部满亮，左右空格里出现光晕，偶数行的光晕被扫描线压暗。
        assert_eq!(at(pix, CELL_WIDTH + 4, 9), 255);
        let (odd, even) = (at(pix, CELL_WIDTH - 3, 9), at(pix, CELL_WIDTH - 3, 8));
        assert!(odd > even && even > 12, "{odd} {even}");
        assert!(at(pix, 2 * CELL_WIDTH + 2, 9) > 12);

        // 关掉辉光：空格只剩黑电平，实心块偶数行保留 53% 亮度。
        r.glow = 0.0;
        let pix = r.render(&cells, 3).0;
        assert_eq!(at(pix, CELL_WIDTH - 2, 9), 12);
        assert_eq!(at(pix, CELL_WIDTH + 4, 8), 147);

        r.scanline_strength = 0.0;
        let pix = r.render(&cells, 3).0;
        assert_eq!(at(pix, CELL_WIDTH + 4, 8), 255);
    }

    #[test]
    fn upscale_repeats_pixels_and_pads() {
        // 2 × 1 的源图：红、绿。放大 2 倍放进 5 × 3 的画布。
        let src = [255, 0, 0, 0, 255, 0];
        let mut out = Vec::new();
        upscale(&mut out, &src, (2, 1), 2, (5, 3), 7);
        let px = |x: usize, y: usize| &out[(y * 5 + x) * 3..][..3];
        assert_eq!(px(0, 0), [255, 0, 0]);
        assert_eq!(px(1, 1), [255, 0, 0]);
        assert_eq!(px(2, 0), [0, 255, 0]);
        assert_eq!(px(3, 1), [0, 255, 0]);
        assert_eq!(px(4, 0), [7, 7, 7]);
        assert_eq!(px(0, 2), [7, 7, 7]);
    }
}
