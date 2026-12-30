use std::collections::{BTreeMap, HashMap};

use serde_json::Value;

use super::{
    DAY_NS, MINUTE_NS,
    minute::{Price, Row},
};
use crate::protocol::Node;

type Rows = BTreeMap<i64, StoredRow>;

pub(super) fn intraday(duration: i64) -> bool {
    (MINUTE_NS..DAY_NS).contains(&duration) && duration % MINUTE_NS == 0
}

#[derive(Default)]
pub(super) struct MinutePages {
    by_symbol: HashMap<String, BTreeMap<i64, Rows>>,
}

pub(super) struct StoredRow {
    pub row: Row,
    has_open_oi: bool,
}

impl StoredRow {
    pub fn original(&self) -> Value {
        let mut v = serde_json::to_value(self.row).expect("分钟行");
        if !self.has_open_oi {
            v.as_object_mut().expect("行对象").remove("open_oi");
        }
        v
    }
}

fn field<'a, 'b>(n: &'b mut Node<'a>, key: &str) -> Option<&'b mut Node<'a>> {
    let Node::Obj(fields) = n else { return None };
    fields.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v)
}

fn numeric(row: &Node<'_>) -> Option<StoredRow> {
    let open_oi = match row.get("open_oi") {
        Some(Node::Int(n)) => Some(*n),
        None => None,
        _ => return None,
    };
    if row.as_obj()?.len() != 7 + usize::from(open_oi.is_some()) {
        return None;
    }
    let int = |k| match row.get(k)? {
        Node::Int(n) => Some(*n),
        _ => None,
    };
    let price = |k| match row.get(k)? {
        Node::Int(n) => Some(Price::Int(*n)),
        Node::Float(n) => Some(Price::Float(*n)),
        _ => None,
    };
    Some(StoredRow {
        has_open_oi: open_oi.is_some(),
        row: Row {
            datetime: int("datetime")?,
            open: price("open")?,
            high: price("high")?,
            low: price("low")?,
            close: price("close")?,
            volume: int("volume")?,
            open_oi: open_oi.unwrap_or(0),
            close_oi: int("close_oi")?,
        },
    })
}

impl MinutePages {
    pub fn len(&self) -> usize {
        self.by_symbol
            .values()
            .flat_map(|d| d.values())
            .map(Rows::len)
            .sum()
    }

    pub fn get(&self, symbol: &str, duration: i64, id: i64) -> Option<&StoredRow> {
        self.by_symbol.get(symbol)?.get(&duration)?.get(&id)
    }

    pub fn collect(&mut self, store: &mut Value, diff: &mut Node<'_>) {
        if !matches!(diff, Node::Obj(_)) {
            self.by_symbol.clear();
            return;
        }
        let Some(klines) = field(diff, "klines") else {
            return;
        };
        let Node::Obj(symbols) = klines else {
            self.by_symbol.clear();
            return;
        };
        for (key, durations) in symbols {
            let symbol = key.as_ref();
            let Node::Obj(durations) = durations else {
                self.by_symbol.remove(symbol);
                continue;
            };
            for (name, serial) in durations {
                let Ok(duration) = name.parse::<i64>() else {
                    continue;
                };
                if !intraday(duration) || duration.to_string() != name.as_ref() {
                    continue;
                }
                let data = match serial {
                    Node::Obj(_) => {
                        let Some(data) = field(serial, "data") else {
                            continue;
                        };
                        data
                    }
                    other => other,
                };
                let parts = self.by_symbol.entry(symbol.to_owned()).or_default();
                if let Node::Obj(rows) = data {
                    let raw = store
                        .get_mut("klines")
                        .and_then(|k| k.get_mut(symbol))
                        .and_then(|s| s.get_mut(name.as_ref()))
                        .and_then(|s| s.get_mut("data"))
                        .and_then(Value::as_object_mut);
                    let cached = parts.entry(duration).or_default();
                    collect_rows(cached, rows, raw);
                    if !cached.is_empty() {
                        continue;
                    }
                }
                parts.remove(&duration);
            }
            if self.by_symbol.get(symbol).is_some_and(BTreeMap::is_empty) {
                self.by_symbol.remove(symbol);
            }
        }
    }
}

fn collect_rows(
    cached: &mut Rows,
    rows: &mut Vec<(std::borrow::Cow<'_, str>, Node<'_>)>,
    mut raw: Option<&mut serde_json::Map<String, Value>>,
) {
    rows.retain(|(name, row)| {
        let Ok(id) = name.parse::<i64>() else {
            return true;
        };
        if id < 0
            || name.starts_with('+')
            || (id == 0 && name != "0")
            || (id > 0 && name.starts_with('0'))
        {
            return true;
        }
        if let Some(mut row) = numeric(row)
            && raw.as_ref().is_none_or(|m| !m.contains_key(name.as_ref()))
        {
            let entry = cached.entry(id);
            if !row.has_open_oi
                && let std::collections::btree_map::Entry::Occupied(old) = &entry
            {
                row.row.open_oi = old.get().row.open_oi;
                row.has_open_oi = old.get().has_open_oi;
            }
            entry.insert_entry(row);
            return false;
        }
        if let Some(before) = cached.remove(&id)
            && matches!(row, Node::Obj(_))
        {
            raw.as_mut()
                .expect("分钟行已有 data 对象")
                .insert(name.to_string(), before.original());
        }
        true
    });
}
