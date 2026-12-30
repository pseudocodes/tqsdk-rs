# 更新记录

格式参照 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)。

## 0.3.2 - 2026-12-30

加入本地快照回测与固定委托回放，普通回测提速。公开接口只有新增，0.3.1 的代码不需要修改。

### 新增

- **本地快照回测**：`component::OfflineCase::open(dir)` 读入并校验一份本地快照，`Session::offline(options, accounts, case)` 用它代替天勤的行情服务做回测，不联网、不登录。`options.core.backtest` 必须给出回测区间，账户只能是本地模拟账户。`OfflineCase` 可以在多个会话之间共享。
  - 快照是一个目录：`manifest.json` 记录每个序列的合约、周期、首行号、行数和各文件的 SHA-256；每个序列一个子目录，每列一个文件，按行存放小端的 i64 或 f64，没有文件头；某列部分缺失时另有一个每行 1 字节的 `.valid` 文件。合约信息、节假日表和主连表与线上应答的形状相同。`OfflineCase::columns(duration_ns)` 给出一个序列可以有的列与类型，周期为 0 时是 Tick。tqsdk-rs-pyo3 的 `tqsdk_rs.ext.prepare_case` 可以从 DataFrame 或 Parquet 生成快照。
  - 回测请求的窗口早于快照的首行，或请求了快照里没有的合约、周期时，返回 `InvalidRequest` 并写明缺少什么。
- **固定委托回放**：`component::replay_orders(case, run, commands)` 在本地快照上按事先给定的委托和撤单指令回测一个合约，返回每条指令的命令号与轮次、每笔委托的终态与成交价、逐日结算记录和统计报告（`ReplayResult`）。撮合、冻结、手续费、重估和日结与 `TqSim` 相同。参数见 `ReplayRun`；指令是 `ReplayCommand`（`ReplayAction::Insert` 或 `Cancel`），`ReplayCommand::from_wire` 可以用协议里的取值构造。适合信号不依赖账户回报的策略。
- `CommandId::get()`：命令号的数值。

### 变更

- **KQ 指数的保证金与手续费**：本地模拟账户在 KQ 指数合约就绪时，沿主连取一次标的的每手保证金和手续费，之后主连换月也不再改变，与 tqsdk-python 的 `BaseSim._quote_handler` 一致。之前每次更新账本报价时都重新查找，换月后改用新标的的值；新标的还没有合约信息时保证金为 NaN，新委托被拒。
- **事件源结束**：传输的 `next_event` 返回 `Ok(None)` 或错误时，`Session` 把所有来源置为终态，之后每次 `pump` 都返回同一个错误（`Ok(None)` 对应 `Error::Connection("事件源已结束")`）。之前这两种结果会被丢弃。内置的 WebSocket 传输只在被丢弃时返回 `Ok(None)`，联网使用的行为不变。

### 性能

普通回测保留逐轮 `wait_update` 和本地模拟撮合，下面这些改动默认生效，回测结果不变：

- 当前历史页校验通过后就发出下一页的请求，下一页的网络等待与当前页的计算重叠。
- 日内整分钟的 K 线行按合约、周期和行号保存为紧凑的数值行；同一合约同一时刻的多个周期合成一批，在同一次事务里接纳。
- 模拟账户在合约属性和费率不变时只刷新动态报价；账户、持仓、委托和成交按字段写入并比较变化；成交均价与暂存成交按账户和委托号建索引；检查点不再复制当日成交；委托集合的成员逐项维护，不再每次下单后整份重建。

tqsdk-python 教程回测（DCE.m1901，79,907 轮，本机回放录制的真实行情，macOS arm64，中位数）：用 Rust 写的同一策略，进程墙钟 7.5 s → 1.9 s，峰值内存 212 → 147 MiB；同期 tqsdk-python 3.10.6 为 58.2 s。两版的输出都与原版相同（原版因数据回收多打印的两处除外）。

## 0.3.1 - 2026-12-25

业务行为改以 [tqsdk-python](https://github.com/shinnytech/tqsdk-python) 3.10.6 为基准，修复了期货柜台登录卡住的问题，并加入 3.10.5、3.10.6 的新接口。

### 升级须知

这一版有几处源码层面的不兼容，下游代码出现下列写法时需要修改：

- 用结构体字面量构造 `OrderRequest`、`TradeWire`、`SimOrder` 时要补上 `is_swap_order: false`。构造委托请求建议用 `OrderRequest::limit(...)` 等构造函数。
- `Order` 多了一个 crate 内部字段，不能再用结构体字面量构造。请使用 SDK 返回的对象。
- `ExchangeRiskRule`、`SymbolRiskState` 增加了公开字段（见下文"变更"），用结构体字面量构造时要补上。
- 对下列枚举做穷举匹配时要补上新变体：`OrderField::IsSwapOrder`、`SimValue::Bool`；`ExchangeRiskField` 增加 `UserId`、`ExchangeId`；`SymbolRiskField` 增加 `UserId`、`ExchangeId`、`InstrumentId`。已有变体的字段码不变。

### 新增

- **只读账户**：`TradingAccount::read_only()`、`is_read_only()`。交易通道只发送 `req_login` 和 `peek_message`，不确认结算，不自动补授权。下单、撤单、风控修改、预估和结算单查询返回 `InvalidRequest`。
- **客户端信息提供者**：`TradingAccount::with_client_info_provider(f)`。每次生成登录包时都会调用 `f`，包括重连时，用于每次建连重新采集客户端信息。最后一次设置的 `with_client_info` 或 `with_client_info_provider` 生效。
- **交易所移仓指令**（对应 3.10.5）：`OrderRequest::with_swap_order()` 和 `OrderRequest::is_swap_order`，用于 DCE、CZCE 的组合合约。委托对象上新增 `Order::is_swap_order`，以服务端回报为准。本地模拟账户的 `SimOrder` 同样带上这个标志。
- **结算单查询**（对应 3.10.6）：`TqApi::get_settlement_info(&account, day)`、`TradeClient::get_settlement_info(day)`，底层入口为 `TqCore::begin_settlement_info` 和 `take_settlement_info`，请求类型为 `RequestKind::SettlementInfo`。只支持期货公司账户，账户就绪后才能查询，回测中不可用。结果按账户、连接代次和交易日缓存，返回结算单正文。正文缺失时返回空串。等待上限 30 秒。
- **组合合约代码的整条报文替换**：`component::combination::translate_outbound`、`translate_inbound`，与 tqsdk-python `translator.py` 的规则逐字相同，供自行管理连接的程序使用。
- `Order::offset_leg2_is_zero()`：区分柜台回报的整数 `0` 与字段缺失。
- `Order::field_deleted(field)`：回报中显式给出 `null` 的字段返回 true。
- `Session::describe_pending()` 改为公开，返回尚未就绪的连接及其原因。
- 示例 `simnow`：`TqApi` 加 SimNow 仿真账户，打印资金和持仓，买开 1 手白银主力后平今。

### 变更

- **账户就绪条件**：交易账户在当前连接代次收到 `trade_more_data=false` 后即就绪，不再等待历史持仓、委托、成交所涉合约的合约资料。合约资料改在首次下单时按需查询和校验。
- **默认客户端信息**：期货公司账户的登录包默认带 `client_app_id = "SHINNY_TQ_1.0"`，与 tqsdk-python 3.10.6 的 `TqAccount` 一致，各期货公司、SimNow 和自定义前置都适用。`with_client_info(ClientInfo::default())` 会省略全部客户端字段。应用标识现在可以单独发送，之前要与 `system_info` 同时提供才会写入登录包。
- **ClientInfo 校验**：`with_client_info` 会校验 `ClientInfo`：`app_id` 不能是空串；给出 `system_info` 时必须同时给出非空的 `app_id`。不满足时返回 `InvalidRequest`。`Debug` 输出不再显示 MAC 地址和系统信息的值。
- **User-Agent**：改为 `tqsdk-python 3.10.6`。
- **服务端风控对象的身份字段**：`ExchangeRiskRule` 增加 `reported_user_id`、`reported_exchange_id`；`SymbolRiskState` 另外增加 `reported_instrument_id`。这些字段保存回报里的实际值：首次缺键时为空串，之后缺键保留原值，显式 `null` 时为 `None`。回报里的身份字段与对象的键不一致时，整包拒绝。
- **本地风控的跨日判断**：本地风控规则改用本轮发布的交易日判断是否跨日。回测按回测时间计算，日内开仓次数等计数会在回测进入下一交易日时清零，之前按宿主的墙钟判断。秒级限流仍用宿主的单调时钟。
- **快期模拟的沪深合约**：快期模拟账户只拒绝 6 位代码的沪深证券，可以交易 ETF 期权。错误文案改为"快期模拟暂不支持股票交易，股票交易请使用 TqKqStock。"
- **诊断信息**：交易报文解码失败时，错误信息给出字段路径和值的类型，不含柜台给出的原始值。`connect_timeout` 到期时，错误信息包含连接阶段、代次、失败次数、最近一次失败，以及该连接最近 8 条通知的代码和正文（按到达顺序，形如 `324 登录成功`）。因协议错误断开的连接不再报告为"主动关闭"。
- **登录账号不再脱敏**：`connect_timeout` 的错误和账户未授权时的 `PermissionDenied` 原样给出登录账号，之前只保留首尾各两位。

### 修复

- **WebSocket 握手**：HTTP/1.1 升级改为自行发出 `Connection: Upgrade`。部分交易前置不接受 yawc 发出的小写 `upgrade`，会返回 HTTP 426。升级后的帧和压缩仍由 yawc 处理。握手不跟随重定向，不使用系统代理，会校验 101 状态码、`Upgrade` 头和 `Sec-WebSocket-Accept`。
- **第二腿开平**：普通委托回报里的 `offset_leg2: 0` 不再导致整个交易截面被拒绝，这个值解码为 `None`。
- **SHFE、INE 组合合约**：交易侧代码 `SHFE.SP ag2702&ag2704`、`SHFE.SPC au2702&ag2702` 在行情侧写作 `SHFE.ag2702-ag2704`。现在行情订阅、K 线图表和合约查询发出前转换成行情侧写法，行情回包转换回交易侧写法，用户始终使用交易侧代码。之前这类合约的行情和合约资料查询会失败。DCE、CZCE、GFEX 两侧写法相同，不做转换。

### 依赖

- `native` feature 新增 `getrandom 0.4`、`sha1 0.10`，用于生成 `Sec-WebSocket-Key` 和校验 `Sec-WebSocket-Accept`。

## 0.3.0 - 2026-12-11

重写的版本，接口与 0.1.x 不兼容。
