use serde::ser::{Serialize, SerializeSeq, Serializer};
use serde_json::{Value, json};

use super::{When, cst_text};

#[derive(Debug, Clone, Copy, serde::Serialize)]
#[serde(untagged)]
pub(crate) enum Price {
    Int(i64),
    Float(f64),
}

impl Price {
    pub(crate) fn value(self) -> f64 {
        match self {
            Self::Int(i) => i as f64,
            Self::Float(f) => f,
        }
    }
}

#[derive(Debug, Clone, Copy, serde::Serialize)]
pub(crate) struct Row {
    pub datetime: i64,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: i64,
    pub open_oi: i64,
    pub close_oi: i64,
}

impl Row {
    pub(super) fn read(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        if obj.keys().any(|key| {
            !matches!(
                key.as_str(),
                "datetime" | "open" | "high" | "low" | "close" | "volume" | "open_oi" | "close_oi"
            )
        }) {
            return None;
        }
        let price = |k| {
            let v = obj.get(k)?;
            if v.is_f64() {
                v.as_f64().map(Price::Float)
            } else {
                v.as_i64().map(Price::Int)
            }
        };
        let integer = |k| obj.get(k).map_or(Some(0), Value::as_i64);
        Some(Self {
            datetime: obj.get("datetime")?.as_i64()?,
            open: price("open")?,
            high: price("high")?,
            low: price("low")?,
            close: price("close")?,
            volume: integer("volume")?,
            open_oi: integer("open_oi")?,
            close_oi: integer("close_oi")?,
        })
    }

    pub(super) fn opening(self) -> Self {
        Self {
            high: self.open,
            low: self.open,
            close: self.open,
            volume: 0,
            close_oi: self.open_oi,
            ..self
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct Bar {
    pub id: i64,
    pub row: Row,
    pub chart: Option<String>,
}

pub(crate) struct Minute {
    pub symbol: String,
    pub duration: i64,
    full_book: bool,
    pub id: i64,
    pub time: i64,
    pub row: Row,
    pub opening: bool,
    pub chart: Option<String>,
    pub left: i64,
    pub tick: f64,
}

struct Entry<K, V>(K, V);
impl<K: Serialize, V: Serialize> Serialize for Entry<K, V> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_map([(&self.0, &self.1)])
    }
}

#[derive(serde::Serialize)]
struct Partition {
    #[serde(skip_serializing_if = "Option::is_none")]
    last_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    binding: Option<Empty>,
    data: Entry<i64, Row>,
}
#[derive(serde::Serialize)]
struct Empty {}
#[derive(serde::Serialize)]
struct Range {
    left_id: i64,
    right_id: i64,
}
#[derive(serde::Serialize)]
struct Klines<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    charts: Option<Entry<&'a str, Range>>,
    klines: Entry<&'a str, Entry<i64, Partition>>,
}

impl Minute {
    pub(super) fn new(
        key: (String, i64),
        min_duration: i64,
        bar: Bar,
        when: When,
        time: i64,
        width: i64,
        tick: f64,
    ) -> Self {
        let opening = when == When::Open;
        Self {
            symbol: key.0,
            duration: key.1,
            full_book: !opening && key.1 == min_duration,
            id: bar.id,
            time,
            row: if opening { bar.row.opening() } else { bar.row },
            opening,
            chart: bar.chart,
            left: bar.id - width + 1,
            tick,
        }
    }

    fn kline(&self) -> Klines<'_> {
        let partition = Partition {
            last_id: self.opening.then_some(self.id),
            binding: self.opening.then_some(Empty {}),
            data: Entry(self.id, self.row),
        };
        Klines {
            charts: self.chart.as_deref().map(|name| {
                Entry(
                    name,
                    Range {
                        left_id: self.left,
                        right_id: self.id,
                    },
                )
            }),
            klines: Entry(&self.symbol, Entry(self.duration, partition)),
        }
    }

    pub(super) fn kline_value(&self) -> Value {
        serde_json::to_value(self.kline()).expect("分钟行可编码")
    }

    pub fn books(&self) -> impl Iterator<Item = (f64, f64)> + '_ {
        [self.row.high, self.row.low, self.row.close]
            .into_iter()
            .skip(if self.full_book { 0 } else { 2 })
            .map(Price::value)
            .map(|price| (price + self.tick, price - self.tick))
    }

    pub(super) fn regular(&self) -> bool {
        self.symbol.len() <= 64
            && self
                .symbol
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".@_".contains(&c))
            && self.chart.as_ref().is_none_or(|c| c.len() <= 64)
            && self.id >= 0
            && self.time % 1000 == 0
            && (0..=8_000_000_000_000_000_000).contains(&self.time)
            && self.books().all(|(a, b)| a.is_finite() && b.is_finite())
    }

    fn quote_steps(&self) -> &'static [&'static str] {
        if self.opening {
            &["open"]
        } else if self.full_book {
            &["high", "low", "close"]
        } else {
            &["close"]
        }
    }
}

pub(crate) enum MinuteBatch {
    One(Minute),
    Many(Vec<Minute>),
}

impl MinuteBatch {
    pub(super) fn finish(mut earlier: Vec<Minute>, last: Minute) -> Self {
        if earlier.is_empty() {
            Self::One(last)
        } else {
            earlier.push(last);
            Self::Many(earlier)
        }
    }

    pub fn rows(&self) -> &[Minute] {
        match self {
            Self::One(m) => std::slice::from_ref(m),
            Self::Many(rows) => rows,
        }
    }

    pub fn packet(&self) -> Value {
        let rows = self.rows();
        let mut data: Vec<_> = rows.iter().map(Minute::kline_value).collect();
        for m in rows {
            let item = serde_json::to_value(m.row).expect("价格行");
            data.extend(super::kline_quote_diffs(
                &m.symbol,
                m.tick,
                m.time,
                &item,
                m.quote_steps(),
            ));
        }
        data.push(json!({"_tqsdk_backtest":{"current_dt":rows[0].time}}));
        json!({"aid":"rtn_data","data":data})
    }

    pub fn byte_len(&self) -> usize {
        struct Count(usize);
        impl std::io::Write for Count {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 += bytes.len();
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Count(0);
        serde_json::to_writer(&mut count, self).expect("计数字节");
        count.0 + br#"{"aid":"rtn_data","data":}"#.len()
    }
}

#[derive(serde::Serialize)]
struct Quote<'a> {
    datetime: &'a str,
    ask_price1: f64,
    ask_volume1: i64,
    bid_price1: f64,
    bid_volume1: i64,
    last_price: f64,
    highest: &'static str,
    lowest: &'static str,
    average: &'static str,
    volume: i64,
    amount: &'static str,
    open_interest: i64,
}
#[derive(serde::Serialize)]
struct Book {
    ask_price1: f64,
    bid_price1: f64,
}

impl Serialize for MinuteBatch {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let rows = self.rows();
        let len = 1 + rows.len() + rows.iter().map(|m| m.quote_steps().len()).sum::<usize>();
        let mut parts = s.serialize_seq(Some(len))?;
        for m in rows {
            parts.serialize_element(&m.kline())?;
        }
        for m in rows {
            for (i, (ask, bid)) in m.books().enumerate() {
                if i == 0 {
                    let q = Quote {
                        datetime: &cst_text(m.time),
                        ask_price1: ask,
                        ask_volume1: 1,
                        bid_price1: bid,
                        bid_volume1: 1,
                        last_price: m.row.close.value(),
                        highest: "-",
                        lowest: "-",
                        average: "-",
                        volume: 0,
                        amount: "-",
                        open_interest: m.row.close_oi,
                    };
                    parts.serialize_element(&Entry("quotes", Entry(&m.symbol, q)))?;
                } else {
                    let b = Book {
                        ask_price1: ask,
                        bid_price1: bid,
                    };
                    parts.serialize_element(&Entry("quotes", Entry(&m.symbol, b)))?;
                }
            }
        }
        parts.serialize_element(&Entry("_tqsdk_backtest", Entry("current_dt", rows[0].time)))?;
        parts.end()
    }
}
