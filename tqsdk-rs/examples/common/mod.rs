//! 各示例共用的连接选项、运行时与时间格式。
#![allow(dead_code)]

use std::future::Future;
use std::time::{SystemTime, UNIX_EPOCH};

use tqsdk_rs::{Access, AuthSource, ConnectOptions, SecretString};

/// 用环境变量 `TQ_AUTH_USER`、`TQ_AUTH_PASS` 中的快期账户登录。
pub fn connect_options() -> ConnectOptions {
    ConnectOptions::new(AuthSource::Login(access()))
}

pub fn access() -> Access {
    let user = std::env::var("TQ_AUTH_USER").expect("需要环境变量 TQ_AUTH_USER");
    let password = std::env::var("TQ_AUTH_PASS").expect("需要环境变量 TQ_AUTH_PASS");
    Access::UserPassword {
        user,
        password: SecretString::new(password),
    }
}

/// TqApi 由调用方逐轮推进，单线程运行时就够用。
pub fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("建立 Tokio 运行时")
        .block_on(future)
}

pub fn now_ns() -> i64 {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("系统时间早于 1970 年");
    elapsed.as_nanos() as i64
}

/// 纳秒时间戳转成北京时间 `YYYY-MM-DD HH:MM:SS.ffffff`。
pub fn cst(ns: i64) -> String {
    let us = ns.div_euclid(1000) + 8 * 3600 * 1_000_000;
    let (days, rest) = (us.div_euclid(86_400_000_000), us.rem_euclid(86_400_000_000));
    // 公历日期换算（Howard Hinnant 的 civil_from_days）。
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (secs, micros) = (rest / 1_000_000, rest % 1_000_000);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{micros:06}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

/// 缺失的数值写作 `-`。
pub fn show<T: std::fmt::Display>(value: Option<T>) -> String {
    value.map_or_else(|| "-".to_owned(), |v| v.to_string())
}

/// 金额保留两位小数，缺失时写作 `-`。
pub fn money(value: Option<f64>) -> String {
    value.map_or_else(|| "-".to_owned(), |v| format!("{v:.2}"))
}
