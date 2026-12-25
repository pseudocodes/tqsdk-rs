use crate::model::Result;
use crate::protocol::{Node, WirePacket, duplicate_key, json_packet, protocol};
use std::borrow::Cow;

fn leg(b: &[u8], at: usize) -> bool {
    b.get(at..at + 6).is_some_and(|l| {
        l[..2].iter().all(u8::is_ascii_lowercase) && l[2..].iter().all(u8::is_ascii_digit)
    })
}

fn pair(b: &[u8], at: usize) -> bool {
    b.get(at..at + 5)
        .is_some_and(|p| p[2] == b'-' && p[..2].iter().chain(&p[3..]).all(u8::is_ascii_lowercase))
}

fn sep(c: u8) -> bool {
    !(c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn combo(out: &mut Vec<u8>, l: &[u8], r: &[u8]) {
    out.extend_from_slice(if l[..2] == r[..2] { b"SP " } else { b"SPC " });
    out.extend_from_slice(l);
    out.push(b'&');
    out.extend_from_slice(r);
}

fn utf8(v: Vec<u8>) -> String {
    String::from_utf8(v).expect("只替换 ASCII 片段")
}

fn ctp_to_md(b: &[u8]) -> Option<Vec<u8>> {
    let (mut out, mut done, mut i) = (Vec::new(), 0, 0);
    while i < b.len() {
        let Some(ex) = [&b"SHFE."[..], b"INE."]
            .into_iter()
            .find(|p| b[i..].starts_with(p))
        else {
            i += 1;
            continue;
        };
        let code = i + ex.len();
        let j = code
            + [&b"SPC "[..], b"SP "]
                .into_iter()
                .find(|p| b[code..].starts_with(p))
                .map_or(0, <[u8]>::len);
        if j > code && leg(b, j) && b.get(j + 6) == Some(&b'&') && leg(b, j + 7) {
            out.extend_from_slice(&b[done..code]);
            out.extend_from_slice(&b[j..j + 6]);
            out.push(b'-');
            out.extend_from_slice(&b[j + 7..j + 13]);
            done = j + 13;
            i = done;
        } else {
            i += 1;
        }
    }
    (done > 0).then(|| [out, b[done..].to_vec()].concat())
}

fn dated_to_ctp(b: &[u8], ends: bool) -> Option<Vec<u8>> {
    let (mut out, mut done, mut free) = (Vec::new(), 0, 0);
    for k in 0..b.len() {
        let prefix = if k == 0 {
            ends
        } else {
            k > free && sep(b[k - 1])
        };
        let suffix = || b.get(k + 13).map_or(ends, |&c| sep(c));
        if !(prefix && leg(b, k) && b.get(k + 6) == Some(&b'-') && leg(b, k + 7) && suffix()) {
            continue;
        }
        out.extend_from_slice(&b[done..k]);
        combo(&mut out, &b[k..k + 6], &b[k + 7..k + 13]);
        done = k + 13;
        free = done + 1;
    }
    (done > 0).then(|| [out, b[done..].to_vec()].concat())
}

fn to_md(text: &str) -> Option<String> {
    ctp_to_md(text.as_bytes()).map(utf8)
}

fn from_md(text: &str) -> Option<String> {
    let dated = dated_to_ctp(text.as_bytes(), true);
    let b = dated.as_deref().unwrap_or(text.as_bytes());
    if b.len() == 5 && pair(b, 0) {
        let mut out = Vec::new();
        combo(&mut out, &b[..2], &b[3..]);
        return Some(utf8(out));
    }
    dated.map(utf8)
}

pub fn translate_outbound(packet: WirePacket) -> WirePacket {
    #[derive(serde::Deserialize)]
    struct Head<'a> {
        #[serde(borrow)]
        aid: Option<Cow<'a, str>>,
    }
    let b = packet.as_bytes();
    if !b.contains(&b'&') {
        return packet;
    }
    let aid = serde_json::from_slice::<Head>(b).ok().and_then(|h| h.aid);
    if !aid.is_some_and(|a| matches!(a.as_ref(), "subscribe_quote" | "set_chart" | "ins_query")) {
        return packet;
    }
    ctp_to_md(b).map_or(packet, WirePacket::from_json)
}

pub fn translate_inbound(packet: WirePacket) -> WirePacket {
    let b = packet.as_bytes();
    if !b.contains(&b'-') {
        return packet;
    }
    let dated = dated_to_ctp(b, false);
    let b = dated.as_deref().unwrap_or(b);
    let (mut out, mut done, mut i) = (Vec::new(), 0, 0);
    while i + 7 <= b.len() {
        if b[i] == b'"' && pair(b, i + 1) && b[i + 6] == b'"' {
            out.extend_from_slice(&b[done..=i]);
            combo(&mut out, &b[i + 1..i + 3], &b[i + 4..i + 6]);
            done = i + 6;
            i += 7;
        } else {
            i += 1;
        }
    }
    let plain = (done > 0).then(|| [out, b[done..].to_vec()].concat());
    plain.or(dated).map_or(packet, WirePacket::from_json)
}

pub(crate) fn outbound(packet: WirePacket) -> WirePacket {
    if !packet.as_bytes().contains(&b'&') {
        return packet;
    }
    let mut p: serde_json::Value =
        serde_json::from_slice(packet.as_bytes()).expect("已编码的行情请求");
    let fields: &[&str] = match p["aid"].as_str() {
        Some("subscribe_quote" | "set_chart") => &["ins_list"],
        Some("ins_query") => &["query"],
        _ => return packet,
    };
    for field in fields {
        if let Some(v) = p[*field].as_str().and_then(to_md) {
            p[*field] = v.into();
        }
    }
    if let Some(ids) = p
        .get_mut("variables")
        .and_then(|v| v.get_mut("instrument_id"))
    {
        for id in match ids {
            serde_json::Value::Array(a) => a.as_mut_slice(),
            v => std::slice::from_mut(v),
        } {
            if let Some(v) = id.as_str().and_then(to_md) {
                *id = v.into();
            }
        }
    }
    json_packet(&p)
}

fn normalize(node: &mut Node<'_>, key: &str) -> Result<()> {
    match node {
        Node::Str(s) => {
            let mapped = matches!(
                key,
                "ins_list"
                    | "query"
                    | "instrument_id"
                    | "underlying_symbol"
                    | "symbol"
                    | "leg1_symbol"
                    | "leg2_symbol"
                    | "product_id"
            )
            .then(|| from_md(s))
            .flatten();
            if let Some(mapped) = mapped {
                *s = Cow::Owned(mapped);
            }
        }
        Node::Arr(items) => {
            for item in items {
                normalize(item, key)?;
            }
        }
        Node::Obj(entries) => {
            let keyed = matches!(key, "quotes" | "klines" | "ticks" | "binding");
            let mut renamed = false;
            for (k, v) in entries.iter_mut() {
                if keyed && let Some(id) = from_md(k) {
                    *k = Cow::Owned(id);
                    renamed = true;
                }
                if key == "binding"
                    || k == "data" && !matches!(key, "charts" | "symbols" | "result")
                {
                    continue;
                }
                normalize(
                    v,
                    if matches!(key, "charts" | "symbols") {
                        "entry"
                    } else {
                        k
                    },
                )?;
            }
            if renamed && duplicate_key(entries).is_some() {
                return protocol("组合合约转换后存在重复键");
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn inbound(packet: &mut Node<'_>) -> Result<()> {
    let Node::Obj(root) = packet else {
        return Ok(());
    };
    for (_, value) in root.iter_mut().filter(|(k, _)| k == "data") {
        let Node::Arr(rows) = value else { continue };
        for row in rows {
            let Node::Obj(entries) = row else { continue };
            for (key, v) in entries {
                if matches!(
                    key.as_ref(),
                    "quotes" | "klines" | "ticks" | "ins_list" | "charts" | "symbols"
                ) {
                    normalize(v, key)?;
                }
            }
        }
    }
    Ok(())
}
