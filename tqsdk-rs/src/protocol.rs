use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};

use crate::model::{
    CategoryInfo, Direction, Error, InstrumentClass, Offset, OrderStatus, PriceType, Result,
    TimeCondition, TradeStatus, TradingTime, VolumeCondition,
};

#[derive(Clone, PartialEq, Eq)]
pub struct WirePacket(Vec<u8>);

pub(crate) fn peek_packet() -> WirePacket {
    WirePacket::from_json(br#"{"aid":"peek_message"}"#.as_slice())
}

impl WirePacket {
    pub fn from_json(bytes: impl Into<Vec<u8>>) -> Self {
        Self(bytes.into())
    }
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for WirePacket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "WirePacket({} bytes)", self.0.len())
    }
}

pub(crate) fn json_packet(value: &serde_json::Value) -> WirePacket {
    WirePacket::from_json(serde_json::to_vec(value).expect("出站消息由已知字段组成"))
}

pub(crate) fn wire_name<T: PartialEq + Copy>(
    table: &[(T, &'static str)],
    value: T,
) -> &'static str {
    table
        .iter()
        .find(|(v, _)| *v == value)
        .map(|(_, s)| *s)
        .expect("取值表覆盖全部可发送的取值")
}

pub(crate) fn protocol<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::Protocol(message.into()))
}

#[derive(Debug, PartialEq)]
pub(crate) enum Node<'a> {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Str(Cow<'a, str>),
    Arr(Vec<Node<'a>>),
    Obj(Vec<(Cow<'a, str>, Node<'a>)>),
}

impl<'a> Node<'a> {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Node::Null => "null",
            Node::Bool(_) => "bool",
            Node::Int(_) | Node::UInt(_) => "整数",
            Node::Float(_) => "浮点数",
            Node::Str(_) => "字符串",
            Node::Arr(_) => "数组",
            Node::Obj(_) => "对象",
        }
    }
    pub(crate) fn as_obj(&self) -> Option<&[(Cow<'a, str>, Node<'a>)]> {
        match self {
            Node::Obj(entries) => Some(entries),
            _ => None,
        }
    }
    pub(crate) fn as_str(&self) -> Option<&str> {
        match self {
            Node::Str(s) => Some(s),
            _ => None,
        }
    }
    pub(crate) fn get(&self, key: &str) -> Option<&Node<'a>> {
        self.as_obj()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }
}

impl From<Node<'_>> for serde_json::Value {
    fn from(node: Node<'_>) -> Self {
        match node {
            Node::Null => Self::Null,
            Node::Bool(b) => b.into(),
            Node::Int(i) => i.into(),
            Node::UInt(i) => i.into(),
            Node::Float(f) => f.into(),
            Node::Str(s) => s.into_owned().into(),
            Node::Arr(a) => Self::Array(a.into_iter().map(Self::from).collect()),
            Node::Obj(o) => Self::Object(
                o.into_iter()
                    .map(|(k, v)| (k.into_owned(), v.into()))
                    .collect(),
            ),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) max_packet_bytes: usize,
    pub(crate) max_json_depth: usize,
    pub(crate) max_string_bytes: usize,
}

pub(crate) fn parse<'a>(bytes: &'a [u8], limits: &Limits) -> Result<Node<'a>> {
    if bytes.len() > limits.max_packet_bytes {
        return protocol(format!(
            "消息 {} 字节，超过上限 {}",
            bytes.len(),
            limits.max_packet_bytes
        ));
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let node = NodeSeed { limits, depth: 0 }
        .deserialize(&mut de)
        .map_err(json_error)?;
    de.end().map_err(json_error)?;
    Ok(node)
}

fn json_error(e: serde_json::Error) -> Error {
    Error::Protocol(format!("JSON 无效：{e}"))
}

#[derive(Clone, Copy)]
struct NodeSeed<'l> {
    limits: &'l Limits,
    depth: usize,
}

impl<'de> DeserializeSeed<'de> for NodeSeed<'_> {
    type Value = Node<'de>;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Node<'de>, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl NodeSeed<'_> {
    fn nested<E: de::Error>(self) -> std::result::Result<Self, E> {
        let depth = self.depth + 1;
        if depth > self.limits.max_json_depth {
            return Err(E::custom(format!(
                "嵌套深度超过上限 {}",
                self.limits.max_json_depth
            )));
        }
        Ok(Self { depth, ..self })
    }
    fn check_str<E: de::Error>(&self, s: &str) -> std::result::Result<(), E> {
        if s.len() > self.limits.max_string_bytes {
            return Err(E::custom(format!(
                "字符串 {} 字节，超过上限 {}",
                s.len(),
                self.limits.max_string_bytes
            )));
        }
        Ok(())
    }
}

impl<'de> Visitor<'de> for NodeSeed<'_> {
    type Value = Node<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON 值")
    }
    fn visit_unit<E>(self) -> std::result::Result<Node<'de>, E> {
        Ok(Node::Null)
    }
    fn visit_bool<E>(self, v: bool) -> std::result::Result<Node<'de>, E> {
        Ok(Node::Bool(v))
    }
    fn visit_i64<E>(self, v: i64) -> std::result::Result<Node<'de>, E> {
        Ok(Node::Int(v))
    }
    fn visit_u64<E>(self, v: u64) -> std::result::Result<Node<'de>, E> {
        Ok(i64::try_from(v).map_or(Node::UInt(v), Node::Int))
    }
    fn visit_f64<E>(self, v: f64) -> std::result::Result<Node<'de>, E> {
        Ok(Node::Float(v))
    }
    fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> std::result::Result<Node<'de>, E> {
        self.check_str(v)?;
        Ok(Node::Str(Cow::Borrowed(v)))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Node<'de>, E> {
        self.check_str(v)?;
        Ok(Node::Str(Cow::Owned(v.to_owned())))
    }
    fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Node<'de>, E> {
        self.check_str(&v)?;
        Ok(Node::Str(Cow::Owned(v)))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Node<'de>, A::Error> {
        let child = self.nested()?;
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(child)? {
            items.push(item);
        }
        Ok(Node::Arr(items))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<Node<'de>, A::Error> {
        let child = self.nested()?;
        let mut entries: Vec<(Cow<'de, str>, Node<'de>)> = Vec::new();
        while let Some(key) = map.next_key_seed(KeySeed(child))? {
            let value = map.next_value_seed(child)?;
            entries.push((key, value));
        }
        if let Some(key) = duplicate_key(&entries) {
            return Err(de::Error::custom(format!("对象中有重复的键 {key:?}")));
        }
        Ok(Node::Obj(entries))
    }
}

pub(crate) fn duplicate_key<'e>(entries: &'e [(Cow<'_, str>, Node<'_>)]) -> Option<&'e str> {
    if entries.len() <= 16 {
        for (i, (k, _)) in entries.iter().enumerate() {
            if entries[..i].iter().any(|(p, _)| p == k) {
                return Some(k);
            }
        }
        return None;
    }
    let mut seen = HashSet::with_capacity(entries.len());
    entries
        .iter()
        .map(|(k, _)| k.as_ref())
        .find(|k| !seen.insert(*k))
}

struct KeySeed<'l>(NodeSeed<'l>);

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = Cow<'de, str>;
    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<Cow<'de, str>, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed<'_> {
    type Value = Cow<'de, str>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("对象的键")
    }
    fn visit_borrowed_str<E: de::Error>(
        self,
        v: &'de str,
    ) -> std::result::Result<Cow<'de, str>, E> {
        self.0.check_str(v)?;
        Ok(Cow::Borrowed(v))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Cow<'de, str>, E> {
        self.0.check_str(v)?;
        Ok(Cow::Owned(v.to_owned()))
    }
    fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Cow<'de, str>, E> {
        self.0.check_str(&v)?;
        Ok(Cow::Owned(v))
    }
}

pub(crate) mod wire {
    use super::*;

    fn mismatch<T>(name: &str, node: &Node<'_>) -> Result<T> {
        protocol(format!("字段 {name} 的值是{}，类型不符", node.kind()))
    }

    fn is_dash(node: &Node<'_>) -> bool {
        node.as_str() == Some("-")
    }

    const MAX_EXACT: f64 = 9_007_199_254_740_992.0;

    pub(crate) fn integer(node: &Node<'_>, name: &str) -> Result<i64> {
        match *node {
            Node::Int(v) => Ok(v),
            Node::Float(v) if v.fract() == 0.0 && v.abs() <= MAX_EXACT => Ok(v as i64),
            Node::UInt(v) => protocol(format!("字段 {name} 的整数 {v} 超出 i64 范围")),
            Node::Float(v) => protocol(format!("字段 {name} 应为整数：{v}")),
            _ => mismatch(name, node),
        }
    }

    pub(crate) fn number(node: &Node<'_>, name: &str) -> Result<f64> {
        match *node {
            Node::Int(v) => Ok(v as f64),
            Node::UInt(v) => Ok(v as f64),
            Node::Float(v) => Ok(v),
            _ => mismatch(name, node),
        }
    }

    pub(crate) fn interest_value(node: &Node<'_>, name: &str) -> Result<f64> {
        match *node {
            Node::Float(v) if v.fract() != 0.0 => protocol(format!("字段 {name} 应为整数值：{v}")),
            _ => number(node, name),
        }
    }

    pub(crate) fn price(out: &mut Option<f64>, node: &Node<'_>, name: &str) -> Result<()> {
        *out = if is_dash(node) {
            None
        } else {
            Some(number(node, name)?)
        };
        Ok(())
    }

    pub(crate) fn md_price(out: &mut Option<f64>, node: &Node<'_>, name: &str) -> Result<()> {
        if node.as_str() == Some("") {
            *out = None;
            return Ok(());
        }
        price(out, node, name)
    }

    pub(crate) fn interest(out: &mut Option<f64>, node: &Node<'_>, name: &str) -> Result<()> {
        *out = if is_dash(node) {
            None
        } else {
            Some(interest_value(node, name)?)
        };
        Ok(())
    }

    pub(crate) fn int(out: &mut Option<i64>, node: &Node<'_>, name: &str) -> Result<()> {
        *out = if is_dash(node) {
            None
        } else {
            Some(integer(node, name)?)
        };
        Ok(())
    }

    pub(crate) fn required_int(out: &mut i64, node: &Node<'_>, name: &str) -> Result<()> {
        *out = integer(node, name)?;
        Ok(())
    }

    pub(crate) fn required_price(out: &mut f64, node: &Node<'_>, name: &str) -> Result<()> {
        *out = number(node, name)?;
        Ok(())
    }

    pub(crate) fn flag(out: &mut bool, node: &Node<'_>, name: &str) -> Result<()> {
        let Node::Bool(value) = node else {
            return mismatch(name, node);
        };
        *out = *value;
        Ok(())
    }

    pub(crate) fn boolean(out: &mut Option<bool>, node: &Node<'_>, name: &str) -> Result<()> {
        match *node {
            Node::Bool(v) => *out = Some(v),
            _ => return mismatch(name, node),
        }
        Ok(())
    }

    pub(crate) fn string(out: &mut String, node: &Node<'_>, name: &str) -> Result<()> {
        match node.as_str() {
            Some(s) => s.clone_into(out),
            None => return mismatch(name, node),
        }
        Ok(())
    }

    pub(crate) fn strings(out: &mut Vec<String>, node: &Node<'_>, name: &str) -> Result<()> {
        let Node::Arr(items) = node else {
            return mismatch(name, node);
        };
        *out = items
            .iter()
            .map(|n| n.as_str().map(str::to_owned))
            .collect::<Option<_>>()
            .map_or_else(|| protocol(format!("字段 {name} 应为字符串数组")), Ok)?;
        Ok(())
    }

    pub(crate) fn datetime(out: &mut Option<i64>, node: &Node<'_>, name: &str) -> Result<()> {
        let Some(text) = node.as_str() else {
            return mismatch(name, node);
        };
        *out =
            if text.is_empty() {
                None
            } else {
                Some(parse_cst_datetime(text).ok_or_else(|| {
                    Error::Protocol(format!("字段 {name} 的时间格式不符：{text:?}"))
                })?)
            };
        Ok(())
    }

    pub(crate) fn seconds(out: &mut Option<i64>, node: &Node<'_>, name: &str) -> Result<()> {
        *out = match *node {
            _ if is_dash(node) => None,
            Node::Int(v) => Some(v.checked_mul(1_000_000_000).ok_or_else(|| overflow(name))?),
            Node::Float(v) => {
                let ns = (v * 1e9).round();
                if ns.abs() >= 9.2e18 {
                    return Err(overflow(name));
                }
                Some(ns as i64)
            }
            _ => return mismatch(name, node),
        };
        Ok(())
    }

    fn overflow(name: &str) -> Error {
        Error::Protocol(format!("字段 {name} 超出范围"))
    }

    pub(crate) fn ins_class(out: &mut InstrumentClass, node: &Node<'_>, name: &str) -> Result<()> {
        let Some(text) = node.as_str() else {
            return mismatch(name, node);
        };
        *out = INSTRUMENT_CLASS
            .iter()
            .find(|(_, w)| *w == text)
            .map_or_else(
                || InstrumentClass::Other(text.to_owned()),
                |(c, _)| c.clone(),
            );
        Ok(())
    }

    pub(crate) fn trading_time(out: &mut TradingTime, node: &Node<'_>, name: &str) -> Result<()> {
        let Some(entries) = node.as_obj() else {
            return mismatch(name, node);
        };
        for (key, value) in entries {
            let target = match key.as_ref() {
                "day" => &mut out.day,
                "night" => &mut out.night,
                _ => continue,
            };
            *target = match value {
                Node::Null => Vec::new(),
                Node::Arr(items) => items
                    .iter()
                    .map(|p| period(p, name))
                    .collect::<Result<_>>()?,
                other => return mismatch(name, other),
            };
        }
        Ok(())
    }

    fn period(node: &Node<'_>, name: &str) -> Result<[String; 2]> {
        match node {
            Node::Arr(pair) if pair.len() == 2 => match (pair[0].as_str(), pair[1].as_str()) {
                (Some(a), Some(b)) => Ok([a.to_owned(), b.to_owned()]),
                _ => protocol(format!("字段 {name} 的交易时段应为字符串对")),
            },
            _ => protocol(format!("字段 {name} 的交易时段应为 [开始, 结束]")),
        }
    }

    pub(crate) fn categories(
        out: &mut Vec<CategoryInfo>,
        node: &Node<'_>,
        name: &str,
    ) -> Result<()> {
        let Node::Arr(items) = node else {
            return mismatch(name, node);
        };
        *out = items
            .iter()
            .map(|item| {
                let field = |key| {
                    item.get(key)
                        .and_then(Node::as_str)
                        .unwrap_or("")
                        .to_owned()
                };
                match item {
                    Node::Obj(_) => Ok(CategoryInfo {
                        id: field("id"),
                        name: field("name"),
                    }),
                    other => mismatch(name, other),
                }
            })
            .collect::<Result<_>>()?;
        Ok(())
    }

    fn lookup<T: Copy>(table: &[(T, &str)], node: &Node<'_>, name: &str) -> Result<T> {
        let Some(text) = node.as_str() else {
            return mismatch(name, node);
        };
        table
            .iter()
            .find(|(_, w)| *w == text)
            .map(|(v, _)| *v)
            .ok_or_else(|| Error::Protocol(format!("字段 {name} 的取值未知：{text:?}")))
    }

    pub(crate) fn direction(out: &mut Direction, node: &Node<'_>, name: &str) -> Result<()> {
        *out = lookup(DIRECTION, node, name)?;
        Ok(())
    }
    pub(crate) fn offset(out: &mut Offset, node: &Node<'_>, name: &str) -> Result<()> {
        *out = lookup(OFFSET, node, name)?;
        Ok(())
    }
    pub(crate) fn offset_leg2(out: &mut Option<Offset>, node: &Node<'_>, name: &str) -> Result<()> {
        *out = match node {
            Node::Int(0) => None,
            Node::Str(text) if text.is_empty() => None,
            _ => Some(lookup(OFFSET, node, name)?),
        };
        Ok(())
    }
    pub(crate) fn price_type(out: &mut PriceType, node: &Node<'_>, name: &str) -> Result<()> {
        *out = lookup(PRICE_TYPE, node, name)?;
        Ok(())
    }
    pub(crate) fn volume_condition(
        out: &mut VolumeCondition,
        node: &Node<'_>,
        name: &str,
    ) -> Result<()> {
        *out = lookup(VOLUME_CONDITION, node, name)?;
        Ok(())
    }
    pub(crate) fn time_condition(
        out: &mut TimeCondition,
        node: &Node<'_>,
        name: &str,
    ) -> Result<()> {
        *out = lookup(TIME_CONDITION, node, name)?;
        Ok(())
    }
    pub(crate) fn status(out: &mut OrderStatus, node: &Node<'_>, name: &str) -> Result<()> {
        *out = lookup(ORDER_STATUS, node, name)?;
        Ok(())
    }

    pub(crate) fn trade_status(out: &mut TradeStatus, node: &Node<'_>, name: &str) -> Result<()> {
        let Some(text) = node.as_str() else {
            return mismatch(name, node);
        };
        *out = match text {
            "AUCTIONORDERING" => TradeStatus::AuctionOrdering,
            "CONTINOUS" => TradeStatus::Continuous,
            _ => TradeStatus::NotTrading,
        };
        Ok(())
    }
}

pub(crate) const DIRECTION: &[(Direction, &str)] =
    &[(Direction::Buy, "BUY"), (Direction::Sell, "SELL")];
pub(crate) const OFFSET: &[(Offset, &str)] = &[
    (Offset::Open, "OPEN"),
    (Offset::Close, "CLOSE"),
    (Offset::CloseToday, "CLOSETODAY"),
];
pub(crate) const PRICE_TYPE: &[(PriceType, &str)] = &[
    (PriceType::Limit, "LIMIT"),
    (PriceType::Market, "ANY"),
    (PriceType::Best, "BEST"),
    (PriceType::FiveLevel, "FIVELEVEL"),
];
pub(crate) const TIME_CONDITION: &[(TimeCondition, &str)] =
    &[(TimeCondition::Gfd, "GFD"), (TimeCondition::Ioc, "IOC")];
pub(crate) const VOLUME_CONDITION: &[(VolumeCondition, &str)] =
    &[(VolumeCondition::Any, "ANY"), (VolumeCondition::All, "ALL")];
pub(crate) const ORDER_STATUS: &[(OrderStatus, &str)] = &[
    (OrderStatus::Alive, "ALIVE"),
    (OrderStatus::Finished, "FINISHED"),
];
pub(crate) const INSTRUMENT_CLASS: &[(InstrumentClass, &str)] = &[
    (InstrumentClass::Future, "FUTURE"),
    (InstrumentClass::Option, "OPTION"),
    (InstrumentClass::Combine, "COMBINE"),
    (InstrumentClass::FutureCombine, "FUTURE_COMBINE"),
    (InstrumentClass::Cont, "CONT"),
    (InstrumentClass::Index, "INDEX"),
    (InstrumentClass::Stock, "STOCK"),
    (InstrumentClass::Fund, "FUND"),
    (InstrumentClass::FutureOption, "FUTURE_OPTION"),
];

const NS_PER_SEC: i64 = 1_000_000_000;
const CST_OFFSET_NS: i64 = 8 * 3600 * NS_PER_SEC;

pub(crate) fn parse_cst_datetime(text: &str) -> Option<i64> {
    let b = text.as_bytes();
    if b.len() != 26
        || b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b' '
        || b[13] != b':'
        || b[16] != b':'
        || b[19] != b'.'
    {
        return None;
    }
    let num = |range: std::ops::Range<usize>| -> Option<i64> {
        b[range].iter().try_fold(0i64, |acc, c| {
            c.is_ascii_digit().then(|| acc * 10 + i64::from(c - b'0'))
        })
    };
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hour, minute, second, micro) = (num(11..13)?, num(14..16)?, num(17..19)?, num(20..26)?);
    if !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let secs = days * 86400 + hour * 3600 + minute * 60 + second;
    Some(secs * NS_PER_SEC + micro * 1000 - CST_OFFSET_NS)
}

fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

pub(crate) fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year as i32, month as u32, day as u32)
}

pub(crate) fn cst_day(ns: i64) -> i64 {
    (ns + CST_OFFSET_NS).div_euclid(86_400 * NS_PER_SEC)
}
