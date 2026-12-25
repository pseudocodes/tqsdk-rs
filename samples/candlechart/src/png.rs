//! 最小的 PNG 编码器：8 位 RGB、无隔行、每行不做预测滤波，zlib 用最快档压缩。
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

    let mut z = ZlibEncoder::new(Vec::with_capacity(rgb.len() / 8), Compression::fast());
    for row in rgb.chunks_exact(width * 3) {
        // 写进 Vec 不会失败。
        z.write_all(&[0]).unwrap();
        z.write_all(row).unwrap();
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
