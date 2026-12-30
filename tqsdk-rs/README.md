# tqsdk-rs

天勤量化（TqSdk）的 Rust SDK：行情、历史数据、合约查询、交易与回测。业务行为以 [tqsdk-python](https://github.com/shinnytech/tqsdk-python) 3.10.6 为基准。

[![Crates.io](https://img.shields.io/crates/v/tqsdk-rs.svg)](https://crates.io/crates/tqsdk-rs)
[![Documentation](https://docs.rs/tqsdk-rs/badge.svg)](https://docs.rs/tqsdk-rs)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

<div align="center">
  <img src="https://raw.githubusercontent.com/pseudocodes/tqsdk-rs/main/samples/candlechart/tqsdk-candlechart.png" alt="终端 K 线图示例">
</div>

> 0.3 是重写的版本，接口与 0.1.x 不兼容。

## 功能

- **行情**：Quote、K 线、Tick、多合约对齐 K 线；历史 K 线与 Tick 下载。
- **查询**：按条件筛选合约、合约信息、主连对应合约、期权链、交易日历、结算价与持仓排名。
- **交易**：期货公司账户、快期模拟账户、本地模拟账户，可多账户同时交易；本地风控规则。
- **回测**：用本地模拟账户撮合，结束时给出收益率、回撤、夏普比率等统计。
- **两种用法**：
  - `TqApi`：调用 `wait_update` 逐轮推进，写法与 tqsdk-python 相同，适合策略。
  - `MarketClient`、`TradeClient`：句柄可以 clone 共用一个连接，由内部任务推进，通过事件流读取变化，适合服务程序。
- **可移植核心**：关闭默认的 `native` feature 后不依赖 tokio 和任何网络库，可以编译到 `wasm32-unknown-unknown`。

## 安装

```toml
[dependencies]
tqsdk-rs = "0.3"
tokio = { version = "1", features = ["macros", "rt"] }
```

需要一个[天勤量化账户](https://account.shinnytech.com/)。下面的代码和全部示例都从环境变量 `TQ_AUTH_USER`、`TQ_AUTH_PASS` 读取账户。

## 快速开始

### TqApi：逐轮推进

```rust
use std::time::Duration;
use tqsdk_rs::*;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let access = Access::UserPassword {
        user: std::env::var("TQ_AUTH_USER").unwrap(),
        password: SecretString::new(std::env::var("TQ_AUTH_PASS").unwrap()),
    };
    let mut api = TqApi::connect(ConnectOptions::new(AuthSource::Login(access)), vec![]).await?;
    let quote = api.get_quote(Symbol::new("KQ.m@SHFE.ag")?)?;
    let klines = api.get_kline_serial(Symbol::new("KQ.m@SHFE.ag")?, Duration::from_secs(60), 100)?;

    loop {
        let pulse = api.wait_update(None).await?;
        if pulse.field_changed(&quote, QuoteField::LastPrice) {
            quote.with(|q| println!("最新价 {:?}", q.last_price));
        }
        if pulse.series_change(&klines).is_some() {
            // 在闭包里读取当前窗口，不复制整个序列。
            klines.with_columns(|view| println!("最后一根 K 线 {:?}", view.row(view.len() - 1)))?;
        }
    }
}
```

getter 只登记订阅，不等待数据；需要时用 `api.component().quote_readiness(&quote)` 判断是否已收到，见 [`quote`](https://github.com/pseudocodes/tqsdk-rs/blob/main/tqsdk-rs/examples/quote.rs) 示例。

### MarketClient：事件流

```rust
let market = MarketClient::connect(options).await?;
let mut events = market.events().await?; // 先登记事件流再订阅，不漏掉第一份数据
market.subscribe_quotes(&[Symbol::new("KQ.m@SHFE.ag")?]).await?;

while let Some(notice) = events.next_event().await? {
    if let MarketNotice::Quote { quote, fields, .. } = notice {
        println!("{} {:?} {fields:?}", quote.value().symbol, quote.value().last_price);
    }
}
```

## 示例

示例在 [`tqsdk-rs/examples`](https://github.com/pseudocodes/tqsdk-rs/tree/main/tqsdk-rs/examples)，用 `cargo run --example <名称>` 运行：

| 名称            | 内容                                     |
| --------------- | ---------------------------------------- |
| `quote`         | TqApi 订阅行情，最新价变化时打印         |
| `kline`         | TqApi 读取 K 线与 Tick 序列              |
| `market_client` | MarketClient 的事件流                    |
| `history`       | 下载历史 K 线与 Tick                     |
| `query`         | 合约、主连、期权、交易日历查询           |
| `sim_trade`     | TqApi 加本地模拟账户：开仓、平今         |
| `trade`         | TradeClient 操作快期模拟账户：挂单、撤单 |
| `simnow`        | TqApi 加 SimNow 仿真账户：开仓、平今     |
| `backtest`      | 双均线策略回测并打印统计报告             |

[`samples/candlechart`](https://github.com/pseudocodes/tqsdk-rs/tree/main/samples/candlechart) 在终端里实时画带 CRT 扫描线和辉光的 K 线图（上面的截图）：`cargo run --release -p candlechart`。它把每帧画成 PNG 交给终端显示，需要 iTerm2、kitty、Ghostty、WezTerm 等支持图片的终端，`[` / `]` 调节辉光；输出重定向到文件时只写一张 PNG 静帧。

## 回测性能

用 tqsdk-python 的教程回测 [`tqsdk/demo/tutorial/backtest.py`](https://github.com/shinnytech/tqsdk-python/blob/master/tqsdk/demo/tutorial/backtest.py) 做基准：DCE.m1901 的 5 分钟线，MA15 加目标持仓，区间 2018-05-01～2018-10-01，共 79,907 轮 `wait_update`、1,305 笔成交。行情是录下来的真实行情，由本机服务按天勤的协议回放，不经过网络。测试机为 macOS arm64（Apple M1 Max），每次都启动独立进程，表中是中位数。

| 运行方式 | tqsdk-python 3.10.6 | 上一版 | 本版 |
| --- | ---: | ---: | ---: |
| 用 Rust 写的同一个策略（tqsdk-rs 0.3.1 → 0.3.2），进程墙钟，各 3 次 | 58.2 s | 7.5 s | 1.9 s |
| 同上，峰值内存 | 368 MiB | 212 MiB | 147 MiB |
| 用 tqsdk-rs-pyo3 原样运行教程（0.1.1 → 0.1.2），从构造 `TqApi` 到关闭，各 5 次 | 56.7 s | 9.4 s | 2.9 s |
| 同上，峰值内存 | 366 MiB | 351 MiB | 286 MiB |

两种写法的输出都与原版逐行相同，只是少了原版因数据回收重复打印的两处。两版 tqsdk-rs-pyo3 的打印内容、成交和期末权益完全相同。

0.3.2 没有改变回测的写法和结果，提速来自这些改动：

- 当前历史页校验通过后就请求下一页，网络等待与当前页的计算重叠。
- 日内整分钟的 K 线行存成紧凑的数值行；同一合约同一时刻的多个周期合成一批，在同一次事务里接纳。
- 模拟账户在合约属性和费率不变时只刷新动态报价；账户、持仓、委托和成交按字段写入并比较变化；成交均价按账户和委托号建索引；委托集合逐项维护，不再每次下单后整份重建。

### 本地快照与固定委托回放

0.3.2 新增两个回测入口，都在 `tqsdk_rs::component` 下：

- `Session::offline` 用本地快照（`OfflineCase`）代替天勤的行情服务做回测，不联网、不登录。快照可以用 tqsdk-rs-pyo3 的 `tqsdk_rs.ext.prepare_case` 从 DataFrame 或 Parquet 生成。
- `replay_orders` 在快照上按事先给定的委托和撤单指令回测一个合约，撮合、手续费和结算与本地模拟账户相同，适合信号不依赖账户回报的策略。

2026-12-30 用 ssquant 的 25 个市场、2021-01-04 至 2026-12-25 的一分钟线（13,001,400 根）和 8,109,132 笔市价指令测试，经 tqsdk-rs-pyo3 的 `ext.replay_orders` 逐个市场回放，合计 11.3 秒，含快照加载、校验和结果表转换。委托与成交按归档结果逐笔核对，成交均价误差不超过 1e-6，逐日余额误差不超过 0.01 元。这组数字测于 0.3.2 定稿前的候选版本，定稿后没有重跑；它也不代表逐轮策略的速度。

## tqsdk-rs-pyo3

[tqsdk-rs-pyo3](https://github.com/pseudocodes/tqsdk-rs-pyo3) 是基于同一个 Rust 核心的 Python 包，已发布到 [PyPI](https://pypi.org/project/tqsdk-rs/)，分发名为 `tqsdk-rs`，导入名为 `tqsdk_rs`。接口与行为对标 tqsdk-python 3.10.4，面向已有的 Python 策略。支持的平台与 Python 版本见项目的 README。

```sh
python -m pip install tqsdk-rs
```

用它运行上面的教程回测，写法与原版相同，只是改从 `tqsdk_rs` 导入：

```python
import os
from datetime import date

from tqsdk_rs import BacktestFinished, TargetPosTask, TqApi, TqAuth, TqBacktest

api = TqApi(backtest=TqBacktest(start_dt=date(2018, 5, 1), end_dt=date(2018, 10, 1)),
            auth=TqAuth(os.environ["TQ_AUTH_USER"], os.environ["TQ_AUTH_PASS"]))
klines = api.get_kline_serial("DCE.m1901", 5 * 60, data_length=15)
target_pos = TargetPosTask(api, "DCE.m1901")
try:
    while True:
        api.wait_update()
        if api.is_changing(klines):
            ma = sum(klines.close.iloc[-15:]) / 15
            if klines.close.iloc[-1] > ma:
                target_pos.set_target_volume(5)   # 最新价高于 MA15：多头 5 手
            elif klines.close.iloc[-1] < ma:
                target_pos.set_target_volume(0)   # 低于 MA15：空仓
except BacktestFinished:
    api.close()
```

## 许可证与免责声明

本项目以 [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0) 发布。内置的下市合约表转换自 tqsdk-python 随包分发的数据，版权归信易科技（Shinnytech）所有，见 `tqsdk-rs/data/NOTICE.expired_instruments`。

本项目仅供学习和研究使用，不提供任何明示或暗示的担保。期货交易风险很高，可能损失全部本金；使用本项目交易的一切风险由使用者自行承担。
