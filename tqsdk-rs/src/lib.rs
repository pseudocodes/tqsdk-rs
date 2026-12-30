mod auth;
mod backtest;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod client;
mod combination;
mod core;
mod export;
mod history;
mod market;
mod model;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod native;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod offline;
mod option;
mod protocol;
mod query;
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod replay;
mod risk;
mod sim;
mod status;
mod store;
mod task;
mod trade;
mod transport;

pub use crate::core::{
    BaselineSpec, DataChange, DataPulse, FlowEvent, ObservationSpec, ObservationWindow,
    SessionSnapshot, SnapshotItem, SubscriptionSpec, TickBatch, TickRecordChange, TickStream,
    TickStreamSpec,
};
pub use auth::{Access, AccessRights};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub use auth::{AuthSource, ConnectOptions, EndpointOverrides};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub use client::{
    KlineRequest, MarketClient, MarketNotice, MarketStream, StreamSpec, TqApi, TradeClient,
    TradeNotice, TradeStream, TradingStatusClient, TradingStatusNotice, TradingStatusStream,
};
pub use export::{ColumnExportSchema, ColumnOutput, ColumnRequest, ColumnTarget};
pub use history::{
    AlignedHistoryPage, AlignedHistoryRequest, HistoryFactor, HistoryPage, HistoryRequest,
    HistorySlice,
};
pub use model::{
    Account, AccountField, AccountId, AccountKey, AccountKind, CategoryInfo, ClientAction,
    ClientInfo, CommandId, ConnectionEvent, ConnectionGeneration, ConnectionSource,
    ConnectionState, ConnectionStatus, Direction, EffectKind, Error, ExchangeId, ExchangeRiskField,
    ExchangeRiskRule, ExchangeRiskUpdate, ExtraValue, FlowSeq, FrequentCancellation,
    FrequentCancellationRule, InstrumentClass, Kline, KlineField, KlineKey, LiveModel,
    MultiKlineSpec, Notify, Offset, Order, OrderField, OrderId, OrderStatus, OutboundNotice,
    OutboundStage, Position, PositionField, PositionKey, PriceType, PublishedNotify, PulseClock,
    Quote, QuoteField, Readiness, ReconnectPolicy, Result, RiskRejection, SecretString, SelfTrade,
    SelfTradeRule, SeriesModel, SetMember, Symbol, SymbolRiskField, SymbolRiskState, Tick,
    TickField, TickKey, TimeCondition, Trade, TradeField, TradeId, TradePositionRatio,
    TradePositionRatioRule, TradeStatus, TradingAccount, TradingDay, TradingStatus,
    TradingStatusField, TradingTime, UpdateId, VolumeCondition, WaitState,
};
#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub use native::AuthSession;
pub use option::OptionClass;
pub use query::{InstrumentInfo, OptionInfo, OptionLevels};
pub use risk::{
    AccOpenVolumesLimit, GuardId, OpenCountsLimit, OpenVolumesLimit, OrderGuard, OrderRateLimit,
    RiskContext, TradeAttempt, TradeStateView,
};
pub use store::{
    LiveRef, MultiChange, MultiKlineRows, MultiKlines, SeriesChange, SeriesRead, SeriesRef,
    SeriesSnapshot, VersionRef,
};
pub use trade::{
    AccountGrant, CancelOrder, LiveSet, OptionExtra, OrderPreview, OrderPreviewRequest,
    OrderRequest, PreparedTrade, RecentNotifies, SetChange, TradeCommit, TradeLinkStatus,
    TradeWire,
};

pub mod component {
    pub use crate::backtest::{BacktestPhase, BacktestSpec, BacktestStatus, BacktestStep};
    pub use crate::core::{ClockSample, CoreDiagnostics, CoreOptions, EffectLease, TqCore};
    pub use crate::export::{
        ColumnDtype, ColumnLease, ColumnPlan, Continuity, ExportWindow, PreparedExports,
        PreparedWindow,
    };
    pub use crate::history::RangeSet;
    pub use crate::market::{AdjustKind, DividendTable, MetadataMode};
    pub use crate::model::ConnectionInput;
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub use crate::native::{
        HistoryCache, HistoryCacheFormat, HistoryCacheOptions, HttpExecutor, HttpResponse,
        PumpOutcome, Session, SessionOptions,
    };
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub use crate::offline::OfflineCase;
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    #[doc(hidden)]
    pub use crate::replay::{ImmediateOrder, ImmediateReplay, ReplayExport, replay_for_export};
    #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
    pub use crate::replay::{
        ReplayAction, ReplayCommand, ReplayCommandRecord, ReplayDiagnostics, ReplayOrderRecord,
        ReplayResult, ReplayRun, replay_orders,
    };
    pub use crate::task::{
        ChaseSpec, InsertSpec, TargetPosSpec, TaskAction, TaskChannels, TaskClock, TaskError,
        TaskId, TaskOutcome, TaskPrice, TaskReply,
    };
    pub use crate::transport::Outbound;

    pub mod auth {
        #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
        pub use crate::auth::Provider;
        pub use crate::auth::{
            AccessReason, AccessScope, AuthAccess, AuthRequest, Endpoint, HandshakeAuth,
            ServiceKind, UnixMillis,
        };
        #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
        pub use crate::native::{AuthOptions, GrantInfo, grant_info_blocking};
    }

    pub mod transport {
        #[cfg(all(feature = "native", not(target_arch = "wasm32")))]
        pub use crate::native::{FixtureHttpExecutor, YawcTransport};
        pub use crate::transport::{
            CloseReason, EffectId, FixtureAccount, FixtureNext, FixtureScript, FixtureTransport,
            HistoryFault, HistoryResponder, Incoming, IoRequest, LinkId, Rejected, Transport,
            TransportError, TransportErrorKind, TransportEvent, VirtualClock, WriteResult,
        };
    }
    pub use crate::protocol::WirePacket;
    pub use crate::query::{
        ContinuousTable, DividendRecord, EdbFill, EdbTable, GraphqlRequest, HolidayTable,
        HttpEndpoints, HttpMethod, HttpQuery, HttpRequestSpec, OptionFilter, QuerySlot, RankingRow,
        RequestId, RequestKind, RequestState, RequestStatus, SettlementRow, SymbolFilter,
        atm_options, cont_symbols_query_text, edb_align_daily, filter_options,
        option_chain_query_text, option_levels, symbol_info_query_text, symbols_query_text,
    };
    pub mod combination {
        pub use crate::combination::{translate_inbound, translate_outbound};
    }
    pub mod option {
        pub use crate::option::{
            bs_price, delta, gamma, implied_volatility, rho, theta, vega, years_to_expiry,
        };
    }

    pub mod sim {
        pub use crate::sim::{
            SimAccount, SimControl, SimDayLog, SimEventCause, SimFact, SimLedger, SimMarginSet,
            SimOrder, SimOrderEvent, SimOrderExtra, SimOrderInput, SimOutput, SimPosition,
            SimPositionExtra, SimQuote, SimStat, SimTime, SimTrade, SimTradeExtra, SimValue,
            in_trading_time, python_timestamp_ns, sim_stat,
        };
    }
}
