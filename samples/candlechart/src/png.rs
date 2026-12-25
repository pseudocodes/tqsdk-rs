//! 最小的 PNG 编码器：8 位 RGB、无隔行，zlib 用最快档压缩。
//!
//! 和上一行完全相同的行用 Up 滤波（整行变成 0），其余行不滤波。
//! 整数倍放大的帧里大部分行是上一行的副本，这样压缩后几乎不占空间。
use std::io::Write;

use flate2::Compression;
use flate2::write::ZlibEncoder;

/// 把 `width × height` 的 RGB 像素编码成 PNG，结果写进 `out`（会先清空）。
pub fn encode_rgb(out: &mut Vec<u8>, rgb: &[u8], width: usize, height: usize) {
    assert_eq!(rgb.len(), width * height * 3);
    out.clear();
    out.extend_from_slice(b"\x89PNG\r\n\x1a\n");

    let mut ihdr = [0u8; 13];
    ihdr[0..4].copy_from_slice(&(width as u32).to_be_bytes());
    ihdr[4..8].copy_from_slice(&(height as u32).to_be_bytes());
    ihdr[8] = 8; // 位深
    ihdr[9] = 2; // 颜色类型：RGB
    chunk(out, b"IHDR", &ihdr);

    let stride = width * 3;
    let zeros = vec![0u8; stride];
    let mut z = ZlibEncoder::new(Vec::with_capacity(rgb.len() / 16), Compression::fast());
    let mut previous: Option<&[u8]> = None;
    // 写进 Vec 不会失败。
    for row in rgb.chunks_exact(stride) {
        if previous == Some(row) {
            z.write_all(&[2]).unwrap();
            z.write_all(&zeros).unwrap();
        } else {
            z.write_all(&[0]).unwrap();
            z.write_all(row).unwrap();
        }
        previous = Some(row);
    }
    chunk(out, b"IDAT", &z.finish().unwrap());
    chunk(out, b"IEND", &[]);
}

fn chunk(out: &mut Vec<u8>, kind: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    let start = out.len();
    out.extend_from_slice(kind);
    out.extend_from_slice(data);
    let crc = crc32fast::hash(&out[start..]);
    out.extend_from_slice(&crc.to_be_bytes());
}
