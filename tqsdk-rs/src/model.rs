use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::core::DataChange;
use crate::protocol::{Node, wire};
use crate::store::{SeriesChange, SeriesRef, VersionRef};

#[derive(Clone, Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("参数错误：{0}")]
    InvalidRequest(String),
    #[error("协议错误：{0}")]
    Protocol(String),
    #[error("资源超限：{0}")]
    ResourceExhausted(String),
    #[error("连接失败：{0}")]
    Connection(String),
    #[error("认证失败：{0}")]
    Authentication(String),
    #[error("没有权限：{target} 需要 {required}")]
    PermissionDenied { target: String, required: String },
    #[error("{0}")]
    Rejected(String),
    #[error("超时：{0}")]
    Timeout(String),
    #[error("不支持的服务")]
    UnsupportedService,
    #[error("会话已关闭")]
    Closed,
    #[error("缓存错误：{0}")]
    Storage(String),
    #[error("{}", .0.message)]
    RiskRejected(RiskRejection),
    #[error("回测结束")]
    BacktestFinished,
    #[error("事件接收器落后：已收到 {delivered:?}，最新 {latest:?}")]
    Lagged { delivered: FlowSeq, latest: FlowSeq },
    #[error("逐 Tick 流不再连续：{0}")]
    ContinuityLost(String),
}

pub type Result<T> = std::result::Result<T, Error>;

pub(crate) fn invalid<T>(message: impl Into<String>) -> Result<T> {
    Err(Error::InvalidRequest(message.into()))
}

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self(value.to_owned())
            }
        }
        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self(value)
            }
        }
        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

string_id!(ExchangeId);
string_id!(AccountId);
string_id!(OrderId);
string_id!(TradeId);

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Symbol(String);

impl Symbol {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        match value.split_once('.') {
            Some((exchange, code)) if !exchange.is_empty() && !code.is_empty() => Ok(Self(value)),
            _ => invalid(format!("合约代码应为 交易所.代码：{value:?}")),
        }
    }
    pub(crate) fn empty() -> Self {
        Self(String::new())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
    pub fn exchange_id(&self) -> &str {
        self.0.split_once('.').map_or("", |(e, _)| e)
    }
    pub fn instrument_id(&self) -> &str {
        self.0.split_once('.').map_or("", |(_, c)| c)
    }
}
impl TryFrom<String> for Symbol {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        Self::new(value)
    }
}
impl TryFrom<&str> for Symbol {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::new(value)
    }
}
impl From<Symbol> for String {
    fn from(value: Symbol) -> Self {
        value.0
    }
}
impl AsRef<str> for Symbol {
    fn as_ref(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct AccountKey(String);

impl AccountKey {
    pub(crate) fn generate() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(format!("acct-{}", NEXT.fetch_add(1, Ordering::Relaxed)))
    }
    pub(crate) fn derive(parts: &[&str]) -> Self {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for part in parts {
            for byte in part.bytes().chain([0xff]) {
                hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
            }
        }
        Self(format!("acct-{hash:016x}"))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for AccountKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct PositionKey {
    pub account: AccountKey,
    pub symbol: Symbol,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct KlineKey {
    pub symbol: Symbol,
    pub duration_ns: i64,
}
impl KlineKey {
    pub fn new(symbol: Symbol, duration_ns: i64) -> Result<Self> {
        if duration_ns <= 0 {
            return invalid(format!("K 线周期必须大于 0：{duration_ns}"));
        }
        Ok(Self {
            symbol,
            duration_ns,
        })
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub struct TickKey {
    pub symbol: Symbol,
}
impl TickKey {
    pub fn new(symbol: Symbol) -> Self {
        Self { symbol }
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct TradingDay(i32);
impl TradingDay {
    pub(crate) fn from_ymd(year: i32, month: u32, day: u32) -> Self {
        Self(year * 10000 + month as i32 * 100 + day as i32)
    }
    pub fn yyyymmdd(self) -> i32 {
        self.0
    }
}

impl TryFrom<i32> for TradingDay {
    type Error = Error;
    fn try_from(v: i32) -> Result<Self> {
        let (y, m, d) = (v / 10000, v / 100 % 100, v % 100);
        let days = match m {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) => 29,
            2 => 28,
            _ => 0,
        };
        if v <= 0 || d < 1 || d > days {
            return invalid(format!("交易日 {v} 不是合法的 YYYYMMDD"));
        }
        Ok(Self(v))
    }
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Direction {
    Buy,
    Sell,
}
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Offset {
    Open,
    Close,
    CloseToday,
}
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum PriceType {
    Limit,
    Market,
    Best,
    FiveLevel,
}
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum TimeCondition {
    Gfd,
    Ioc,
}
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum VolumeCondition {
    Any,
    All,
}
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum TradeStatus {
    AuctionOrdering,
    Continuous,
    NotTrading,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum OrderStatus {
    Pending,
    Alive,
    Finished,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
#[non_exhaustive]
pub enum InstrumentClass {
    Future,
    Option,
    Combine,
    FutureCombine,
    Cont,
    Index,
    Stock,
    Fund,
    FutureOption,
    Other(String),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TradingTime {
    pub day: Vec<[String; 2]>,
    pub night: Vec<[String; 2]>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CategoryInfo {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct UpdateId(pub(crate) u64);
impl UpdateId {
    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Default, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct FlowSeq(pub(crate) u64);
impl FlowSeq {
    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitState {
    Updated,
    TimedOut,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PulseClock {
    pub exchange_time_ns: Option<i64>,
    pub trading_day: Option<TradingDay>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Readiness {
    Pending,
    Ready,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnectionEvent {
    Connecting,
    Authenticating,
    Reconnected,
    Disconnected { retrying: bool },
    BackingOff { attempt: u32 },
    Ready,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Offline,
    Connecting,
    Authenticating,
    Synchronizing,
    Ready,
    Stale,
    BackingOff,
    Closing,
    Closed,
}

#[derive(Clone, Debug)]
pub struct ReconnectPolicy {
    pub initial_backoff: std::time::Duration,
    pub max_backoff: std::time::Duration,
    pub max_attempts: Option<u32>,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: std::time::Duration::from_secs(10),
            max_backoff: std::time::Duration::from_secs(640),
            max_attempts: None,
        }
    }
}

#[derive(Clone, Debug)]
pub enum ConnectionInput {
    Connecting {
        generation: ConnectionGeneration,
    },
    Authenticating {
        generation: ConnectionGeneration,
    },
    Opened {
        generation: ConnectionGeneration,
    },
    OpenFailed {
        generation: ConnectionGeneration,
        reason: String,
        retrying: bool,
    },
    Closed {
        generation: ConnectionGeneration,
        reason: String,
        retrying: bool,
    },
    BackingOff {
        attempt: u32,
        retry_at_monotonic_ns: u64,
    },
    Terminated,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionStatus {
    pub state: ConnectionState,
    pub generation: Option<ConnectionGeneration>,
    pub attempt: u32,
    pub last_failure: Option<String>,
    pub retry_at_monotonic_ns: Option<u64>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub enum ConnectionSource {
    Market,
    TradingStatus,
    Trade(AccountKey),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct MultiKlineSpec {
    pub symbols: Vec<Symbol>,
    pub duration_ns: i64,
    pub width: usize,
}

impl MultiKlineSpec {
    pub fn new(symbols: Vec<Symbol>, duration_ns: i64, width: usize) -> Result<Self> {
        let spec = Self {
            symbols,
            duration_ns,
            width,
        };
        spec.validate()?;
        Ok(spec)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.symbols.len() < 2 {
            return invalid("多合约视图至少需要两个合约");
        }
        let unique: std::collections::HashSet<&Symbol> = self.symbols.iter().collect();
        if unique.len() != self.symbols.len() {
            return invalid("多合约视图的合约不能重复");
        }
        if self.duration_ns <= 0 {
            return invalid(format!("K 线周期 {} 必须为正", self.duration_ns));
        }
        if self.width == 0 {
            return invalid("多合约视图的宽度不能为 0");
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionGeneration(u64);
impl ConnectionGeneration {
    pub const INITIAL: Self = Self(0);
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

#[derive(Clone)]
pub struct SecretString(Arc<str>);
impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(Arc::from(value.into()))
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}
impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString(***)")
    }
}
impl fmt::Display for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

#[derive(Clone)]
pub struct TradingAccount {
    pub(crate) key: AccountKey,
    pub(crate) setup: Arc<AccountSetup>,
}

#[derive(Clone)]
pub(crate) enum AccountSetup {
    Broker(BrokerSetup),
    KqSim {
        number: Option<u8>,
        td_url: Option<String>,
    },
    LocalSim {
        account_id: AccountId,
        init_balance: f64,
    },
}

#[derive(Clone)]
pub(crate) struct BrokerSetup {
    pub(crate) broker_id: String,
    pub(crate) login_id: AccountId,
    pub(crate) password: SecretString,
    pub(crate) td_url: Option<String>,
    pub(crate) front: Option<(String, String)>,
    pub(crate) sm: bool,
    pub(crate) auto_grant: bool,
    pub(crate) read_only: bool,
    pub(crate) client_info: ClientInfo,
    pub(crate) provider: Option<Arc<dyn Fn() -> Result<ClientInfo> + Send + Sync>>,
}

#[derive(Clone, Default)]
pub struct ClientInfo {
    pub mac_address: Option<String>,
    pub app_id: Option<String>,
    pub system_info: Option<String>,
}

impl ClientInfo {
    pub(crate) fn validate(&self) -> Result<()> {
        if self
            .app_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty())
        {
            return invalid("ClientInfo 的 app_id 不能为空");
        }
        if let Some(system) = &self.system_info
            && (self.app_id.is_none() || system.trim().is_empty())
        {
            return invalid("提供 system_info 时须同时提供 app_id，且两者均非空");
        }
        Ok(())
    }
}

impl fmt::Debug for ClientInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientInfo")
            .field("mac_address", &self.mac_address.as_ref().map(|_| ".."))
            .field("app_id", &self.app_id)
            .field("system_info", &self.system_info.as_ref().map(|_| ".."))
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccountKind {
    Broker,
    KqSim,
    LocalSim,
}

pub(crate) const KQ_BROKER: &str = "快期模拟";

impl TradingAccount {
    pub fn broker(
        broker_id: impl Into<String>,
        login_id: impl Into<AccountId>,
        password: SecretString,
    ) -> Result<Self> {
        let setup = BrokerSetup {
            broker_id: broker_id.into().trim().to_owned(),
            login_id: AccountId::from(login_id.into().as_str().trim()),
            password,
            td_url: None,
            front: None,
            sm: false,
            auto_grant: true,
            read_only: false,
            client_info: ClientInfo {
                app_id: Some("SHINNY_TQ_1.0".into()),
                ..ClientInfo::default()
            },
            provider: None,
        };
        Ok(Self::from_setup(AccountSetup::Broker(setup)))
    }

    pub fn kq_sim() -> Self {
        Self::from_setup(AccountSetup::KqSim {
            number: None,
            td_url: None,
        })
    }

    pub fn kq_sim_numbered(number: u8) -> Result<Self> {
        if !(1..=99).contains(&number) {
            return invalid(format!("快期模拟辅账户的编号应为 1～99：{number}"));
        }
        Ok(Self::from_setup(AccountSetup::KqSim {
            number: Some(number),
            td_url: None,
        }))
    }

    pub(crate) fn from_setup(setup: AccountSetup) -> Self {
        let key = match &setup {
            AccountSetup::Broker(b) => {
                let (front_broker, front_url) = b
                    .front
                    .as_ref()
                    .map_or(("", ""), |(b, u)| (b.as_str(), u.as_str()));
                AccountKey::derive(&[
                    "broker",
                    &b.broker_id,
                    b.login_id.as_str(),
                    front_broker,
                    front_url,
                    b.td_url.as_deref().unwrap_or(""),
                ])
            }
            AccountSetup::KqSim { number, .. } => AccountKey::derive(&[
                "kq",
                KQ_BROKER,
                &number.map_or(String::new(), |n| n.to_string()),
            ]),
            AccountSetup::LocalSim { .. } => AccountKey::generate(),
        };
        Self {
            key,
            setup: Arc::new(setup),
        }
    }

    pub fn key(&self) -> &AccountKey {
        &self.key
    }

    pub fn kind(&self) -> AccountKind {
        match &*self.setup {
            AccountSetup::Broker(_) => AccountKind::Broker,
            AccountSetup::KqSim { .. } => AccountKind::KqSim,
            AccountSetup::LocalSim { .. } => AccountKind::LocalSim,
        }
    }

    fn with_broker(self, what: &str, edit: impl FnOnce(&mut BrokerSetup)) -> Result<Self> {
        let AccountSetup::Broker(mut b) = (*self.setup).clone() else {
            return invalid(format!("{what} 只适用于期货公司账户"));
        };
        edit(&mut b);
        Ok(Self::from_setup(AccountSetup::Broker(b)))
    }

    pub fn with_td_url(self, url: impl Into<String>) -> Result<Self> {
        let url = Some(url.into());
        match (*self.setup).clone() {
            AccountSetup::Broker(mut b) => {
                b.td_url = url;
                Ok(Self::from_setup(AccountSetup::Broker(b)))
            }
            AccountSetup::KqSim { number, .. } => Ok(Self::from_setup(AccountSetup::KqSim {
                number,
                td_url: url,
            })),
            AccountSetup::LocalSim { .. } => invalid("本地模拟账户没有交易服务器地址"),
        }
    }

    pub fn with_front(
        self,
        front_broker: impl Into<String>,
        front_url: impl Into<String>,
    ) -> Result<Self> {
        let (front_broker, front_url) = (front_broker.into(), front_url.into());
        if front_broker.is_empty() || front_url.is_empty() {
            return invalid("front_broker 和 front_url 参数需同时填写");
        }
        self.with_broker("with_front", |b| b.front = Some((front_broker, front_url)))
    }

    pub fn with_sm(self, enabled: bool) -> Result<Self> {
        self.with_broker("with_sm", |b| b.sm = enabled)
    }

    pub fn with_auto_grant(self, enabled: bool) -> Result<Self> {
        self.with_broker("with_auto_grant", |b| b.auto_grant = enabled)
    }

    pub fn with_client_info(self, info: ClientInfo) -> Result<Self> {
        info.validate()?;
        self.with_broker("with_client_info", |b| {
            b.client_info = info;
            b.provider = None;
        })
    }

    pub fn with_client_info_provider(
        self,
        provider: impl Fn() -> Result<ClientInfo> + Send + Sync + 'static,
    ) -> Result<Self> {
        self.with_broker("with_client_info_provider", |b| {
            b.provider = Some(Arc::new(provider))
        })
    }

    pub fn read_only(self) -> Result<Self> {
        self.with_broker("read_only", |b| b.read_only = true)
    }

    pub fn is_read_only(&self) -> bool {
        matches!(&*self.setup, AccountSetup::Broker(b) if b.read_only)
    }
}
impl fmt::Debug for TradingAccount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TradingAccount")
            .field("key", &self.key)
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FieldMask(u128);
impl FieldMask {
    pub(crate) const EMPTY: Self = Self(0);
    pub(crate) fn insert(&mut self, code: u16) {
        self.0 |= 1 << code;
    }
    pub(crate) fn contains(self, code: u16) -> bool {
        self.0 & (1 << code) != 0
    }
    pub(crate) fn is_empty(self) -> bool {
        self.0 == 0
    }
    pub(crate) fn union(&mut self, other: Self) {
        self.0 |= other.0;
    }
    pub(crate) fn codes(self) -> impl Iterator<Item = u16> {
        (0..128u16).filter(move |c| self.contains(*c))
    }
}

pub(crate) trait Same {
    fn same(&self, other: &Self) -> bool;
}
impl Same for f64 {
    fn same(&self, other: &Self) -> bool {
        self == other || self.is_nan() && other.is_nan()
    }
}
impl Same for Option<f64> {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Some(a), Some(b)) => a.same(b),
            (a, b) => a.is_none() && b.is_none(),
        }
    }
}
macro_rules! same_by_eq {
    ($($t:ty),* $(,)?) => { $( impl Same for $t { fn same(&self, other: &Self) -> bool { self == other } } )* };
}
same_by_eq!(
    bool,
    i64,
    Option<i64>,
    Option<bool>,
    String,
    InstrumentClass,
    TradingTime,
    Vec<CategoryInfo>,
    Vec<String>,
    Direction,
    Offset,
    Option<Offset>,
    PriceType,
    VolumeCondition,
    TimeCondition,
    OrderStatus,
    TradeStatus,
);

pub(crate) trait Placeholder {
    fn placeholder() -> Self;
}
macro_rules! placeholder {
    ($($t:ty => $v:expr),* $(,)?) => { $( impl Placeholder for $t { fn placeholder() -> Self { $v } } )* };
}
placeholder!(
    bool => false,
    f64 => 0.0,
    i64 => 0,
    Option<f64> => None,
    Option<i64> => None,
    Option<bool> => None,
    Option<Offset> => None,
    String => String::new(),
    InstrumentClass => InstrumentClass::Other(String::new()),
    TradingTime => TradingTime::default(),
    Vec<CategoryInfo> => Vec::new(),
    Vec<String> => Vec::new(),
    Direction => Direction::Buy,
    Offset => Offset::Open,
    PriceType => PriceType::Limit,
    VolumeCondition => VolumeCondition::Any,
    TimeCondition => TimeCondition::Gfd,
    OrderStatus => OrderStatus::Pending,
    TradeStatus => TradeStatus::NotTrading,
);

pub(crate) mod private {
    use super::SeriesModel;

    pub trait Sealed {}

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum ColumnKind {
        F64(f64),
        I64(i64),
    }

    pub trait SeriesSchema: SeriesModel + Copy + Send + Sync + 'static {
        const NAME: &'static str;
        const FIELDS: &'static [Self::Field];
        const KINDS: &'static [ColumnKind];
        fn field_from_code(code: u16) -> Self::Field;
        fn field_name(field: Self::Field) -> &'static str;
        fn field_from_name(name: &str) -> Option<Self::Field>;
        fn build(id: i64, value: impl FnMut(usize) -> Scalar) -> Self;
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum Scalar {
        F64(f64),
        I64(i64),
    }
    impl Scalar {
        pub fn f64(self) -> f64 {
            match self {
                Scalar::F64(v) => v,
                Scalar::I64(_) => unreachable!("字段类型与 schema 不符"),
            }
        }
        pub fn i64(self) -> i64 {
            match self {
                Scalar::I64(v) => v,
                Scalar::F64(_) => unreachable!("字段类型与 schema 不符"),
            }
        }
    }
}
pub(crate) use private::{ColumnKind, Scalar, SeriesSchema};

pub trait LiveModel: private::Sealed {
    type Field: Copy + Eq + fmt::Debug;
    #[doc(hidden)]
    fn field_code(field: Self::Field) -> u16;
    #[doc(hidden)]
    fn field_named(name: &str) -> Option<Self::Field>;
    #[doc(hidden)]
    fn version_of(change: &DataChange) -> Option<&VersionRef<Self>>
    where
        Self: Sized;
    #[doc(hidden)]
    fn blank_like(&self) -> Self
    where
        Self: Sized;
}

pub trait SetMember: LiveModel + Clone + Send + Sync + 'static {
    #[doc(hidden)]
    fn member_of(&self) -> (&AccountKey, String);
    #[doc(hidden)]
    fn tombstone(&self) -> Self;
}

macro_rules! set_member {
    ($($t:ty => |$v:ident| $key:expr;)*) => {
        $( impl SetMember for $t {
            fn member_of(&self) -> (&AccountKey, String) {
                let $v = self;
                (&$v.account, $key)
            }
            fn tombstone(&self) -> Self {
                self.blank()
            }
        } )*
    };
}
set_member! {
    Position => |p| p.symbol.to_string();
    Order => |o| o.order_id.to_string();
    Trade => |t| t.trade_id.to_string();
    ExchangeRiskRule => |r| r.exchange_id.to_string();
    SymbolRiskState => |r| r.symbol.to_string();
}

pub trait SeriesModel: private::Sealed {
    type Field: Copy + Eq + fmt::Debug;
    #[doc(hidden)]
    fn field_code(field: Self::Field) -> u16;
    #[doc(hidden)]
    fn series_of(change: &DataChange) -> Option<(&SeriesRef<Self>, &SeriesChange)>
    where
        Self: Sized;
}

pub(crate) trait Schema: LiveModel + Clone + Send + Sync + 'static {
    const FIELDS: &'static [Self::Field];
    fn field_from_code(code: u16) -> Self::Field;
    fn field_by_name(name: &str) -> Option<Self::Field>;
    fn field_name(field: Self::Field) -> &'static str;
    fn is_derived(field: Self::Field) -> bool;
    fn blank(&self) -> Self;
    fn same_field(&self, other: &Self, field: Self::Field) -> bool;
    fn copy_field(&mut self, src: &Self, field: Self::Field);
    fn decode_field(&mut self, field: Self::Field, node: &Node<'_>) -> Result<()>;
}

macro_rules! live_model {
    (@projection [] $field:ident { $($fields:tt)* }) => {};
    (@projection [$sim:ident] $field:ident { $($variant:ident $dec:ident $name:ident;)* }) => {
        pub(crate) fn project_sim(&mut self, src: &crate::sim::$sim, created: bool,
                                  written: &mut FieldMask, changed: &mut FieldMask) {
            let mut assigned = FieldMask::EMPTY;
            let mut delta = FieldMask::EMPTY;
            $(
                let value = live_model!(@value $dec src.$name);
                if !Same::same(&self.$name, &value) {
                    delta.insert($field::$variant as u16);
                }
                self.$name = value;
                assigned.insert($field::$variant as u16);
            )*
            written.union(assigned);
            changed.union(if created { assigned } else { delta });
        }
    };
    (@value price $n:expr) => { (!$n.is_nan()).then_some($n) };
    (@value int $n:expr) => { Some($n) };
    (
        $(#[$meta:meta])*
        pub struct $name:ident : $field:ident {
            identity { $( $(#[$idoc:meta])* pub $id:ident : $idty:ty, )* }
            $(wire_state $state:ident : $state_ty:ty;)?
            $(simulation $sim:ident;)?
            values { $( $(#[$fdoc:meta])* $variant:ident = $wire:literal, $dec:ident => pub $fname:ident : $fty:ty, )* }
            derived { $( $(#[$ddoc:meta])* $dvariant:ident = $dname:literal => $dmethod:ident, )* }
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug)]
        pub struct $name {
            $( $(#[$idoc])* pub $id: $idty, )*
            $( $(#[$fdoc])* pub $fname: $fty, )*
            $(pub(crate) $state: $state_ty,)?
        }

        #[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
        #[repr(u16)]
        pub enum $field {
            $( $(#[$fdoc])* $variant, )*
            $( $(#[$ddoc])* $dvariant, )*
        }

        impl $field {
            pub const ALL: &'static [$field] = &[ $( $field::$variant, )* $( $field::$dvariant, )* ];

            pub fn name(self) -> &'static str {
                match self {
                    $( $field::$variant => $wire, )*
                    $( $field::$dvariant => $dname, )*
                }
            }

            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $( $wire => Some($field::$variant), )*
                    $( $dname => Some($field::$dvariant), )*
                    _ => None,
                }
            }

            pub fn is_derived(self) -> bool {
                match self {
                    $( $field::$dvariant => true, )*
                    _ => false,
                }
            }
        }

        impl private::Sealed for $name {}
        impl LiveModel for $name {
            type Field = $field;
            fn field_code(field: $field) -> u16 {
                field as u16
            }
            fn field_named(name: &str) -> Option<$field> {
                $field::from_name(name)
            }
            fn version_of(change: &DataChange) -> Option<&VersionRef<Self>> {
                match change {
                    DataChange::$name { value, .. } => Some(value),
                    _ => None,
                }
            }
            fn blank_like(&self) -> Self {
                Self::placeholder($( self.$id.clone() ),*)
            }
        }

        impl $name {
            live_model!(@projection [$($sim)?] $field { $($variant $dec $fname;)* });
            pub(crate) fn placeholder($( $id: $idty ),*) -> Self {
                Self { $( $id, )* $( $fname: Placeholder::placeholder(), )* $($state: Default::default(),)? }
            }
        }

        impl Schema for $name {
            const FIELDS: &'static [$field] = $field::ALL;
            fn field_from_code(code: u16) -> $field {
                $field::ALL[code as usize]
            }
            fn field_by_name(name: &str) -> Option<$field> {
                $field::from_name(name)
            }
            fn field_name(field: $field) -> &'static str {
                field.name()
            }
            fn is_derived(field: $field) -> bool {
                field.is_derived()
            }
            fn blank(&self) -> Self {
                Self::placeholder($( self.$id.clone() ),*)
            }
            fn same_field(&self, other: &Self, field: $field) -> bool {
                $(if !self.$state.same(&other.$state,field) {return false;})?
                match field {
                    $( $field::$variant => Same::same(&self.$fname, &other.$fname), )*
                    $( $field::$dvariant => self.$dmethod() == other.$dmethod(), )*
                }
            }
            fn copy_field(&mut self, src: &Self, field: $field) {
                match field {
                    $( $field::$variant => self.$fname.clone_from(&src.$fname), )*
                    $( $field::$dvariant => {} )*
                }
            }
            fn decode_field(&mut self, field: $field, node: &Node<'_>) -> Result<()> {
                match field {
                    $( $field::$variant => wire::$dec(&mut self.$fname, node, $wire)?, )*
                    $( $field::$dvariant => debug_assert!(false, "派生字段不从线上解码"), )*
                }
                Ok(())
            }
        }
    };
}

live_model! {
    pub struct Quote : QuoteField {
        identity {
            pub symbol: Symbol,
        }
        values {
            Datetime = "datetime", datetime => pub datetime_ns: Option<i64>,
            AskPrice1 = "ask_price1", md_price => pub ask_price1: Option<f64>,
            AskVolume1 = "ask_volume1", int => pub ask_volume1: Option<i64>,
            BidPrice1 = "bid_price1", md_price => pub bid_price1: Option<f64>,
            BidVolume1 = "bid_volume1", int => pub bid_volume1: Option<i64>,
            AskPrice2 = "ask_price2", md_price => pub ask_price2: Option<f64>,
            AskVolume2 = "ask_volume2", int => pub ask_volume2: Option<i64>,
            BidPrice2 = "bid_price2", md_price => pub bid_price2: Option<f64>,
            BidVolume2 = "bid_volume2", int => pub bid_volume2: Option<i64>,
            AskPrice3 = "ask_price3", md_price => pub ask_price3: Option<f64>,
            AskVolume3 = "ask_volume3", int => pub ask_volume3: Option<i64>,
            BidPrice3 = "bid_price3", md_price => pub bid_price3: Option<f64>,
            BidVolume3 = "bid_volume3", int => pub bid_volume3: Option<i64>,
            AskPrice4 = "ask_price4", md_price => pub ask_price4: Option<f64>,
            AskVolume4 = "ask_volume4", int => pub ask_volume4: Option<i64>,
            BidPrice4 = "bid_price4", md_price => pub bid_price4: Option<f64>,
            BidVolume4 = "bid_volume4", int => pub bid_volume4: Option<i64>,
            AskPrice5 = "ask_price5", md_price => pub ask_price5: Option<f64>,
            AskVolume5 = "ask_volume5", int => pub ask_volume5: Option<i64>,
            BidPrice5 = "bid_price5", md_price => pub bid_price5: Option<f64>,
            BidVolume5 = "bid_volume5", int => pub bid_volume5: Option<i64>,
            LastPrice = "last_price", md_price => pub last_price: Option<f64>,
            Highest = "highest", md_price => pub highest: Option<f64>,
            Lowest = "lowest", md_price => pub lowest: Option<f64>,
            Open = "open", md_price => pub open: Option<f64>,
            Close = "close", md_price => pub close: Option<f64>,
            Average = "average", md_price => pub average: Option<f64>,
            Volume = "volume", int => pub volume: Option<i64>,
            Amount = "amount", md_price => pub amount: Option<f64>,
            OpenInterest = "open_interest", interest => pub open_interest: Option<f64>,
            Settlement = "settlement", md_price => pub settlement: Option<f64>,
            UpperLimit = "upper_limit", md_price => pub upper_limit: Option<f64>,
            LowerLimit = "lower_limit", md_price => pub lower_limit: Option<f64>,
            PreOpenInterest = "pre_open_interest", interest => pub pre_open_interest: Option<f64>,
            PreSettlement = "pre_settlement", md_price => pub pre_settlement: Option<f64>,
            PreClose = "pre_close", md_price => pub pre_close: Option<f64>,
            PriceTick = "price_tick", md_price => pub price_tick: Option<f64>,
            PriceDecs = "price_decs", int => pub price_decs: Option<i64>,
            VolumeMultiple = "volume_multiple", int => pub volume_multiple: Option<i64>,
            OpenLimit = "open_limit", int => pub open_limit: Option<i64>,
            MaxLimitOrderVolume = "max_limit_order_volume", int => pub max_limit_order_volume: Option<i64>,
            MaxMarketOrderVolume = "max_market_order_volume", int => pub max_market_order_volume: Option<i64>,
            MinLimitOrderVolume = "min_limit_order_volume", int => pub min_limit_order_volume: Option<i64>,
            MinMarketOrderVolume = "min_market_order_volume", int => pub min_market_order_volume: Option<i64>,
            OpenMaxMarketOrderVolume = "open_max_market_order_volume", int => pub open_max_market_order_volume: Option<i64>,
            OpenMaxLimitOrderVolume = "open_max_limit_order_volume", int => pub open_max_limit_order_volume: Option<i64>,
            OpenMinMarketOrderVolume = "open_min_market_order_volume", int => pub open_min_market_order_volume: Option<i64>,
            OpenMinLimitOrderVolume = "open_min_limit_order_volume", int => pub open_min_limit_order_volume: Option<i64>,
            UnderlyingSymbol = "underlying_symbol", string => pub underlying_symbol: String,
            StrikePrice = "strike_price", md_price => pub strike_price: Option<f64>,
            InsClass = "ins_class", ins_class => pub ins_class: InstrumentClass,
            InstrumentId = "instrument_id", string => pub instrument_id: String,
            InstrumentName = "instrument_name", string => pub instrument_name: String,
            ExchangeId = "exchange_id", string => pub exchange_id: String,
            Expired = "expired", boolean => pub expired: Option<bool>,
            TradingTime = "trading_time", trading_time => pub trading_time: TradingTime,
            ExpireDatetime = "expire_datetime", seconds => pub expire_datetime_ns: Option<i64>,
            DeliveryYear = "delivery_year", int => pub delivery_year: Option<i64>,
            DeliveryMonth = "delivery_month", int => pub delivery_month: Option<i64>,
            LastExerciseDatetime = "last_exercise_datetime", seconds => pub last_exercise_datetime_ns: Option<i64>,
            ExerciseYear = "exercise_year", int => pub exercise_year: Option<i64>,
            ExerciseMonth = "exercise_month", int => pub exercise_month: Option<i64>,
            OptionClass = "option_class", string => pub option_class: String,
            ExerciseType = "exercise_type", string => pub exercise_type: String,
            ProductId = "product_id", string => pub product_id: String,
            Iopv = "iopv", md_price => pub iopv: Option<f64>,
            PublicFloatShareQuantity = "public_float_share_quantity", int => pub public_float_share_quantity: Option<i64>,
            StockDividendRatio = "stock_dividend_ratio", strings => pub stock_dividend_ratio: Vec<String>,
            CashDividendRatio = "cash_dividend_ratio", strings => pub cash_dividend_ratio: Vec<String>,
            ExpireRestDays = "expire_rest_days", int => pub expire_rest_days: Option<i64>,
            Categories = "categories", categories => pub categories: Vec<CategoryInfo>,
            PositionLimit = "position_limit", int => pub position_limit: Option<i64>,
        }
        derived {}
    }
}

live_model! {
    pub struct TradingStatus : TradingStatusField {
        identity {
            pub symbol: Symbol,
        }
        values {
            TradeStatus = "trade_status", trade_status => pub trade_status: TradeStatus,
        }
        derived {}
    }
}

live_model! {
    pub struct Account : AccountField {
        identity {
            pub account: AccountKey,
            pub currency: String,
        }
        simulation SimAccount;
        values {
            PreBalance = "pre_balance", price => pub pre_balance: Option<f64>,
            StaticBalance = "static_balance", price => pub static_balance: Option<f64>,
            Balance = "balance", price => pub balance: Option<f64>,
            Available = "available", price => pub available: Option<f64>,
            CtpBalance = "ctp_balance", price => pub ctp_balance: Option<f64>,
            CtpAvailable = "ctp_available", price => pub ctp_available: Option<f64>,
            FloatProfit = "float_profit", price => pub float_profit: Option<f64>,
            PositionProfit = "position_profit", price => pub position_profit: Option<f64>,
            CloseProfit = "close_profit", price => pub close_profit: Option<f64>,
            FrozenMargin = "frozen_margin", price => pub frozen_margin: Option<f64>,
            Margin = "margin", price => pub margin: Option<f64>,
            FrozenCommission = "frozen_commission", price => pub frozen_commission: Option<f64>,
            Commission = "commission", price => pub commission: Option<f64>,
            FrozenPremium = "frozen_premium", price => pub frozen_premium: Option<f64>,
            Premium = "premium", price => pub premium: Option<f64>,
            Deposit = "deposit", price => pub deposit: Option<f64>,
            Withdraw = "withdraw", price => pub withdraw: Option<f64>,
            RiskRatio = "risk_ratio", price => pub risk_ratio: Option<f64>,
            MarketValue = "market_value", price => pub market_value: Option<f64>,
        }
        derived {}
    }
}

live_model! {
    pub struct Position : PositionField {
        identity {
            pub account: AccountKey,
            pub symbol: Symbol,
        }
        simulation SimPosition;
        values {
            PosLongHis = "pos_long_his", int => pub pos_long_his: Option<i64>,
            PosLongToday = "pos_long_today", int => pub pos_long_today: Option<i64>,
            PosShortHis = "pos_short_his", int => pub pos_short_his: Option<i64>,
            PosShortToday = "pos_short_today", int => pub pos_short_today: Option<i64>,
            VolumeLongToday = "volume_long_today", int => pub volume_long_today: Option<i64>,
            VolumeLongHis = "volume_long_his", int => pub volume_long_his: Option<i64>,
            VolumeLong = "volume_long", int => pub volume_long: Option<i64>,
            VolumeLongFrozenToday = "volume_long_frozen_today", int => pub volume_long_frozen_today: Option<i64>,
            VolumeLongFrozenHis = "volume_long_frozen_his", int => pub volume_long_frozen_his: Option<i64>,
            VolumeLongFrozen = "volume_long_frozen", int => pub volume_long_frozen: Option<i64>,
            VolumeShortToday = "volume_short_today", int => pub volume_short_today: Option<i64>,
            VolumeShortHis = "volume_short_his", int => pub volume_short_his: Option<i64>,
            VolumeShort = "volume_short", int => pub volume_short: Option<i64>,
            VolumeShortFrozenToday = "volume_short_frozen_today", int => pub volume_short_frozen_today: Option<i64>,
            VolumeShortFrozenHis = "volume_short_frozen_his", int => pub volume_short_frozen_his: Option<i64>,
            VolumeShortFrozen = "volume_short_frozen", int => pub volume_short_frozen: Option<i64>,
            OpenPriceLong = "open_price_long", price => pub open_price_long: Option<f64>,
            OpenPriceShort = "open_price_short", price => pub open_price_short: Option<f64>,
            OpenCostLong = "open_cost_long", price => pub open_cost_long: Option<f64>,
            OpenCostShort = "open_cost_short", price => pub open_cost_short: Option<f64>,
            PositionPriceLong = "position_price_long", price => pub position_price_long: Option<f64>,
            PositionPriceShort = "position_price_short", price => pub position_price_short: Option<f64>,
            PositionCostLong = "position_cost_long", price => pub position_cost_long: Option<f64>,
            PositionCostShort = "position_cost_short", price => pub position_cost_short: Option<f64>,
            FloatProfitLong = "float_profit_long", price => pub float_profit_long: Option<f64>,
            FloatProfitShort = "float_profit_short", price => pub float_profit_short: Option<f64>,
            FloatProfit = "float_profit", price => pub float_profit: Option<f64>,
            PositionProfitLong = "position_profit_long", price => pub position_profit_long: Option<f64>,
            PositionProfitShort = "position_profit_short", price => pub position_profit_short: Option<f64>,
            PositionProfit = "position_profit", price => pub position_profit: Option<f64>,
            MarginLong = "margin_long", price => pub margin_long: Option<f64>,
            MarginShort = "margin_short", price => pub margin_short: Option<f64>,
            Margin = "margin", price => pub margin: Option<f64>,
            MarketValueLong = "market_value_long", price => pub market_value_long: Option<f64>,
            MarketValueShort = "market_value_short", price => pub market_value_short: Option<f64>,
            MarketValue = "market_value", price => pub market_value: Option<f64>,
        }
        derived {
            PosLong = "pos_long" => pos_long,
            PosShort = "pos_short" => pos_short,
            Net = "pos" => net,
        }
    }
}

impl Position {
    pub fn pos_long(&self) -> i64 {
        self.pos_long_his.unwrap_or(0) + self.pos_long_today.unwrap_or(0)
    }
    pub fn pos_short(&self) -> i64 {
        self.pos_short_his.unwrap_or(0) + self.pos_short_today.unwrap_or(0)
    }
    pub fn net(&self) -> i64 {
        self.pos_long() - self.pos_short()
    }
}

live_model! {
    pub struct Order : OrderField {
        identity {
            pub account: AccountKey,
            pub order_id: OrderId,
            pub symbol: Symbol,
        }
        wire_state repr: OrderRepr;
        values {
            ExchangeOrderId = "exchange_order_id", string => pub exchange_order_id: String,
            Direction = "direction", direction => pub direction: Direction,
            Offset = "offset", offset => pub offset: Offset,
            OffsetLeg2 = "offset_leg2", offset_leg2 => pub offset_leg2: Option<Offset>,
            VolumeOrign = "volume_orign", required_int => pub volume_orign: i64,
            VolumeLeft = "volume_left", required_int => pub volume_left: i64,
            LimitPrice = "limit_price", price => pub limit_price: Option<f64>,
            PriceType = "price_type", price_type => pub price_type: PriceType,
            VolumeCondition = "volume_condition", volume_condition => pub volume_condition: VolumeCondition,
            TimeCondition = "time_condition", time_condition => pub time_condition: TimeCondition,
            InsertDateTime = "insert_date_time", int => pub insert_date_time_ns: Option<i64>,
            LastMsg = "last_msg", string => pub last_msg: String,
            Status = "status", status => pub status: OrderStatus,
            TradePrice = "trade_price", price => pub trade_price: Option<f64>,
            IsSwapOrder = "is_swap_order", flag => pub is_swap_order: bool,
        }
        derived {
            IsDead = "is_dead" => is_dead,
            IsOnline = "is_online" => is_online,
            IsError = "is_error" => is_error,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct OrderRepr {
    deleted: u32,
    zero: bool,
}

impl OrderRepr {
    fn same(&self, other: &Self, field: OrderField) -> bool {
        (self.deleted ^ other.deleted) & (1 << field as u16) == 0
            && (field != OrderField::OffsetLeg2 || self.zero == other.zero)
    }

    pub(crate) fn apply(&mut self, node: &Node<'_>) {
        for (key, value) in node.as_obj().unwrap_or_default() {
            let Some(field) = OrderField::from_name(key) else {
                continue;
            };
            if field.is_derived() {
                continue;
            }
            self.record(field, *value == Node::Null, matches!(value, Node::Int(0)));
        }
    }

    pub(crate) fn record(&mut self, field: OrderField, deleted: bool, zero: bool) {
        let bit = 1 << field as u16;
        if deleted {
            self.deleted |= bit;
        } else {
            self.deleted &= !bit;
        }
        if field == OrderField::OffsetLeg2 {
            self.zero = zero;
        }
    }
}

impl Order {
    pub fn field_deleted(&self, field: OrderField) -> bool {
        self.repr.deleted & (1 << field as u16) != 0
    }
    pub fn offset_leg2_is_zero(&self) -> bool {
        self.repr.zero
    }

    pub fn is_dead(&self) -> bool {
        self.status == OrderStatus::Finished
    }
    pub fn is_online(&self) -> bool {
        !self.exchange_order_id.is_empty() && self.status == OrderStatus::Alive
    }
    pub fn is_error(&self) -> bool {
        self.exchange_order_id.is_empty() && self.status == OrderStatus::Finished
    }
}

live_model! {
    pub struct Trade : TradeField {
        identity {
            pub account: AccountKey,
            pub trade_id: TradeId,
            pub order_id: OrderId,
            pub symbol: Symbol,
        }
        values {
            ExchangeTradeId = "exchange_trade_id", string => pub exchange_trade_id: String,
            Direction = "direction", direction => pub direction: Direction,
            Offset = "offset", offset => pub offset: Offset,
            Price = "price", required_price => pub price: f64,
            Volume = "volume", required_int => pub volume: i64,
            TradeDateTime = "trade_date_time", required_int => pub trade_date_time_ns: i64,
        }
        derived {}
    }
}

macro_rules! grouped_model {
    (
        $(#[$meta:meta])*
        pub struct $name:ident : $field:ident as $change:ident {
            identity { $( pub $id:ident : $idty:ty, )* }
            values { $( $variant:ident = $wire:literal, $dec:ident => pub $fname:ident : $fty:ty, )* }
            groups { $(
                $(#[$gdoc:meta])*
                $gname:ident : $gty:ident = $gwire:literal {
                    $( $gvariant:ident = $gfwire:literal, $gdec:ident => $gfname:ident : $gfty:ty, )*
                }
            )* }
            reported { $( $rvariant:ident = $rwire:literal => $rname:ident, )* }
        }
    ) => {
        $(
            $(#[$gdoc])*
            #[derive(Clone, Debug, Default, PartialEq)]
            pub struct $gty { $( pub $gfname: $gfty, )* }
        )*

        $(#[$meta])*
        #[derive(Clone, Debug)]
        pub struct $name {
            $( pub $id: $idty, )*
            $( pub $fname: $fty, )*
            $( pub $gname: $gty, )*
            $(
                #[doc = concat!("回报中的 `", $rwire, "`，原型默认为空串，显式 null 删除后为 None。")]
                pub $rname: Option<String>,
            )*
        }

        #[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
        #[repr(u16)]
        pub enum $field {
            $( $variant, )*
            $( $( $gvariant, )* )*
            $( $rvariant, )*
        }

        impl $field {
            pub const ALL: &'static [$field] = &[
                $( $field::$variant, )* $( $( $field::$gvariant, )* )* $( $field::$rvariant, )*
            ];
            pub fn name(self) -> &'static str {
                match self {
                    $( $field::$variant => $wire, )*
                    $( $( $field::$gvariant => concat!($gwire, ".", $gfwire), )* )*
                    $( $field::$rvariant => $rwire, )*
                }
            }
            pub fn from_name(name: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|f| f.name() == name)
            }
        }

        impl private::Sealed for $name {}
        impl LiveModel for $name {
            type Field = $field;
            fn field_code(field: $field) -> u16 {
                field as u16
            }
            fn field_named(name: &str) -> Option<$field> {
                $field::from_name(name)
            }
            fn version_of(change: &DataChange) -> Option<&VersionRef<Self>> {
                match change {
                    DataChange::$change { value, .. } => Some(value),
                    _ => None,
                }
            }
            fn blank_like(&self) -> Self {
                Self::placeholder($( self.$id.clone() ),*)
            }
        }

        impl $name {
            pub(crate) fn placeholder($( $id: $idty ),*) -> Self {
                Self {
                    $( $id, )*
                    $( $fname: Placeholder::placeholder(), )*
                    $( $gname: $gty::default(), )*
                    $( $rname: Some(String::new()), )*
                }
            }
            pub(crate) const GROUPS: &'static [&'static str] = &[ $( $gwire, )* ];
        }

        impl Schema for $name {
            const FIELDS: &'static [$field] = $field::ALL;
            fn field_from_code(code: u16) -> $field {
                $field::ALL[code as usize]
            }
            fn field_by_name(name: &str) -> Option<$field> {
                $field::from_name(name)
            }
            fn field_name(field: $field) -> &'static str {
                field.name()
            }
            fn is_derived(_: $field) -> bool {
                false
            }
            fn blank(&self) -> Self {
                Self::placeholder($( self.$id.clone() ),*)
            }
            fn same_field(&self, other: &Self, field: $field) -> bool {
                match field {
                    $( $field::$variant => Same::same(&self.$fname, &other.$fname), )*
                    $( $( $field::$gvariant => Same::same(&self.$gname.$gfname, &other.$gname.$gfname), )* )*
                    $( $field::$rvariant => self.$rname == other.$rname, )*
                }
            }
            fn copy_field(&mut self, src: &Self, field: $field) {
                match field {
                    $( $field::$variant => self.$fname.clone_from(&src.$fname), )*
                    $( $( $field::$gvariant => self.$gname.$gfname.clone_from(&src.$gname.$gfname), )* )*
                    $( $field::$rvariant => self.$rname.clone_from(&src.$rname), )*
                }
            }
            fn decode_field(&mut self, field: $field, node: &Node<'_>) -> Result<()> {
                if *node == Node::Null {
                    match field {
                        $( $field::$variant => self.$fname = None, )*
                        $( $( $field::$gvariant => self.$gname.$gfname = None, )* )*
                        $( $field::$rvariant => self.$rname = None, )*
                    }
                    return Ok(());
                }
                match field {
                    $( $field::$variant => wire::$dec(&mut self.$fname, node, $wire)?, )*
                    $( $( $field::$gvariant => wire::$gdec(&mut self.$gname.$gfname, node, $gfwire)?, )* )*
                    $( $field::$rvariant => wire::string(self.$rname.get_or_insert_default(), node, $rwire)?, )*
                }
                Ok(())
            }
        }
    };
}

grouped_model! {
    pub struct ExchangeRiskRule : ExchangeRiskField as ExchangeRisk {
        identity {
            pub account: AccountKey,
            pub exchange_id: ExchangeId,
        }
        values {
            Enable = "enable", boolean => pub enable: Option<bool>,
        }
        groups {
            self_trade: SelfTradeRule = "self_trade" {
                SelfTradeCountLimit = "count_limit", int => count_limit: Option<i64>,
            }
            frequent_cancellation: FrequentCancellationRule = "frequent_cancellation" {
                FrequentCancellationInsertOrderCountLimit = "insert_order_count_limit", int => insert_order_count_limit: Option<i64>,
                FrequentCancellationCancelOrderCountLimit = "cancel_order_count_limit", int => cancel_order_count_limit: Option<i64>,
                FrequentCancellationCancelOrderPercentLimit = "cancel_order_percent_limit", price => cancel_order_percent_limit: Option<f64>,
            }
            trade_position_ratio: TradePositionRatioRule = "trade_position_ratio" {
                TradePositionRatioTradeUnitsLimit = "trade_units_limit", int => trade_units_limit: Option<i64>,
                TradePositionRatioTradePositionRatioLimit = "trade_position_ratio_limit", price => trade_position_ratio_limit: Option<f64>,
            }
        }
        reported {
            UserId = "user_id" => reported_user_id,
            ExchangeId = "exchange_id" => reported_exchange_id,
        }
    }
}

grouped_model! {
    pub struct SymbolRiskState : SymbolRiskField as SymbolRisk {
        identity {
            pub account: AccountKey,
            pub symbol: Symbol,
        }
        values {}
        groups {
            self_trade: SelfTrade = "self_trade" {
                SelfTradeHighestBuyPrice = "highest_buy_price", price => highest_buy_price: Option<f64>,
                SelfTradeLowestSellPrice = "lowest_sell_price", price => lowest_sell_price: Option<f64>,
                SelfTradeSelfTradeCount = "self_trade_count", int => self_trade_count: Option<i64>,
                SelfTradeRejectedCount = "rejected_count", int => rejected_count: Option<i64>,
            }
            frequent_cancellation: FrequentCancellation = "frequent_cancellation" {
                FrequentCancellationInsertOrderCount = "insert_order_count", int => insert_order_count: Option<i64>,
                FrequentCancellationCancelOrderCount = "cancel_order_count", int => cancel_order_count: Option<i64>,
                FrequentCancellationCancelOrderPercent = "cancel_order_percent", price => cancel_order_percent: Option<f64>,
                FrequentCancellationRejectedCount = "rejected_count", int => rejected_count: Option<i64>,
            }
            trade_position_ratio: TradePositionRatio = "trade_position_ratio" {
                TradePositionRatioTradeUnits = "trade_units", int => trade_units: Option<i64>,
                TradePositionRatioNetPositionUnits = "net_position_units", int => net_position_units: Option<i64>,
                TradePositionRatioTradePositionRatio = "trade_position_ratio", price => trade_position_ratio: Option<f64>,
                TradePositionRatioRejectedCount = "rejected_count", int => rejected_count: Option<i64>,
            }
        }
        reported {
            UserId = "user_id" => reported_user_id,
            ExchangeId = "exchange_id" => reported_exchange_id,
            InstrumentId = "instrument_id" => reported_instrument_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExchangeRiskUpdate {
    pub exchange_id: ExchangeId,
    pub enable: bool,
    pub count_limit: Option<i64>,
    pub insert_order_count_limit: Option<i64>,
    pub cancel_order_count_limit: Option<i64>,
    pub cancel_order_percent_limit: Option<f64>,
    pub trade_units_limit: Option<i64>,
    pub trade_position_ratio_limit: Option<f64>,
}

impl ExchangeRiskUpdate {
    pub fn new(exchange_id: impl Into<ExchangeId>, enable: bool) -> Self {
        Self {
            exchange_id: exchange_id.into(),
            enable,
            count_limit: None,
            insert_order_count_limit: None,
            cancel_order_count_limit: None,
            cancel_order_percent_limit: None,
            trade_units_limit: None,
            trade_position_ratio_limit: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ExtraValue {
    Int(i64),
    Float(f64),
    Str(String),
    Bool(bool),
    Json(String),
}

impl ExtraValue {
    pub(crate) fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (ExtraValue::Float(a), ExtraValue::Float(b)) => a.same(b),
            (a, b) => a == b,
        }
    }
    pub(crate) fn bytes(&self) -> usize {
        match self {
            ExtraValue::Str(s) | ExtraValue::Json(s) => s.len(),
            _ => 8,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Notify {
    pub id: Box<str>,
    pub kind: Option<Box<str>>,
    pub level: Option<Box<str>>,
    pub code: Option<i64>,
    pub content: Option<Box<str>>,
    pub account_id: Option<Box<str>>,
    pub broker_id: Option<Box<str>>,
    pub session_id: Option<i64>,
}

impl Notify {
    pub(crate) fn bytes(&self) -> usize {
        let text = |s: &Option<Box<str>>| s.as_ref().map_or(0, |s| s.len());
        self.id.len()
            + text(&self.kind)
            + text(&self.level)
            + text(&self.content)
            + text(&self.account_id)
            + text(&self.broker_id)
            + 16
    }
}

#[derive(Clone, Debug)]
pub struct PublishedNotify {
    pub update: UpdateId,
    pub source: ConnectionSource,
    pub value: Arc<Notify>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommandId(pub(crate) u64);

impl CommandId {
    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientAction {
    InsertOrder {
        account: AccountKey,
        order_id: OrderId,
    },
    CancelOrder {
        account: AccountKey,
        order_id: OrderId,
    },
    SetExchangeRisk {
        account: AccountKey,
        exchange_id: ExchangeId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutboundStage {
    Queued,
    Written,
    WriteFailed,
    NotSent,
    Unknown,
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct OutboundNotice {
    pub command: CommandId,
    pub action: ClientAction,
    pub stage: OutboundStage,
    pub source: ConnectionSource,
    pub generation: ConnectionGeneration,
    pub sequence: FlowSeq,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EffectKind {
    Declarative,
    Login,
    Peek,
    Command,
    Query,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RiskRejection {
    pub code: String,
    pub message: String,
}

const NAN: f64 = f64::NAN;

macro_rules! series_model {
    (
        $(#[$meta:meta])*
        pub struct $name:ident : $field:ident as $change:ident {
            $( $(#[$fdoc:meta])* $variant:ident = $wire:literal => pub $fname:ident : $fty:ident = $default:expr, )*
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug)]
        pub struct $name {
            pub id: i64,
            $( $(#[$fdoc])* pub $fname: $fty, )*
        }

        #[derive(Clone, Copy, Debug, Hash, PartialEq, Eq, PartialOrd, Ord)]
        #[repr(u16)]
        pub enum $field {
            $( $(#[$fdoc])* $variant, )*
        }

        impl $field {
            pub const ALL: &'static [$field] = &[ $( $field::$variant, )* ];
            pub fn name(self) -> &'static str {
                match self { $( $field::$variant => $wire, )* }
            }
            pub fn from_name(name: &str) -> Option<Self> {
                match name { $( $wire => Some($field::$variant), )* _ => None }
            }
        }

        impl private::Sealed for $name {}
        impl SeriesModel for $name {
            type Field = $field;
            fn field_code(field: $field) -> u16 {
                field as u16
            }
            fn series_of(change: &DataChange) -> Option<(&SeriesRef<Self>, &SeriesChange)> {
                match change {
                    DataChange::$change { value, change } => Some((value, change)),
                    _ => None,
                }
            }
        }

        impl SeriesSchema for $name {
            const NAME: &'static str = stringify!($name);
            const FIELDS: &'static [$field] = $field::ALL;
            const KINDS: &'static [ColumnKind] = &[ $( series_model!(@kind $fty, $default), )* ];
            fn field_from_code(code: u16) -> $field {
                $field::ALL[code as usize]
            }
            fn field_name(field: $field) -> &'static str {
                field.name()
            }
            fn field_from_name(name: &str) -> Option<$field> {
                $field::from_name(name)
            }
            fn build(id: i64, mut value: impl FnMut(usize) -> Scalar) -> Self {
                let mut code = 0usize;
                let mut next = || { let v = value(code); code += 1; v };
                Self { id, $( $fname: series_model!(@get $fty, next()), )* }
            }
        }
    };
    (@kind f64, $default:expr) => { ColumnKind::F64($default) };
    (@kind i64, $default:expr) => { ColumnKind::I64($default) };
    (@get f64, $v:expr) => { $v.f64() };
    (@get i64, $v:expr) => { $v.i64() };
}

series_model! {
    pub struct Kline : KlineField as Klines {
        Datetime = "datetime" => pub datetime_ns: i64 = 0,
        Open = "open" => pub open: f64 = NAN,
        High = "high" => pub high: f64 = NAN,
        Low = "low" => pub low: f64 = NAN,
        Close = "close" => pub close: f64 = NAN,
        Volume = "volume" => pub volume: i64 = 0,
        OpenOi = "open_oi" => pub open_oi: f64 = 0.0,
        CloseOi = "close_oi" => pub close_oi: f64 = 0.0,
    }
}

series_model! {
    pub struct Tick : TickField as Ticks {
        Datetime = "datetime" => pub datetime_ns: i64 = 0,
        LastPrice = "last_price" => pub last_price: f64 = NAN,
        Average = "average" => pub average: f64 = NAN,
        Highest = "highest" => pub highest: f64 = NAN,
        Lowest = "lowest" => pub lowest: f64 = NAN,
        AskPrice1 = "ask_price1" => pub ask_price1: f64 = NAN,
        AskVolume1 = "ask_volume1" => pub ask_volume1: i64 = 0,
        BidPrice1 = "bid_price1" => pub bid_price1: f64 = NAN,
        BidVolume1 = "bid_volume1" => pub bid_volume1: i64 = 0,
        AskPrice2 = "ask_price2" => pub ask_price2: f64 = NAN,
        AskVolume2 = "ask_volume2" => pub ask_volume2: i64 = 0,
        BidPrice2 = "bid_price2" => pub bid_price2: f64 = NAN,
        BidVolume2 = "bid_volume2" => pub bid_volume2: i64 = 0,
        AskPrice3 = "ask_price3" => pub ask_price3: f64 = NAN,
        AskVolume3 = "ask_volume3" => pub ask_volume3: i64 = 0,
        BidPrice3 = "bid_price3" => pub bid_price3: f64 = NAN,
        BidVolume3 = "bid_volume3" => pub bid_volume3: i64 = 0,
        AskPrice4 = "ask_price4" => pub ask_price4: f64 = NAN,
        AskVolume4 = "ask_volume4" => pub ask_volume4: i64 = 0,
        BidPrice4 = "bid_price4" => pub bid_price4: f64 = NAN,
        BidVolume4 = "bid_volume4" => pub bid_volume4: i64 = 0,
        AskPrice5 = "ask_price5" => pub ask_price5: f64 = NAN,
        AskVolume5 = "ask_volume5" => pub ask_volume5: i64 = 0,
        BidPrice5 = "bid_price5" => pub bid_price5: f64 = NAN,
        BidVolume5 = "bid_volume5" => pub bid_volume5: i64 = 0,
        Volume = "volume" => pub volume: i64 = 0,
        Amount = "amount" => pub amount: f64 = NAN,
        OpenInterest = "open_interest" => pub open_interest: f64 = 0.0,
    }
}

pub(crate) fn is_interest_field(name: &str) -> bool {
    matches!(
        name,
        "open_interest" | "pre_open_interest" | "open_oi" | "close_oi"
    )
}
