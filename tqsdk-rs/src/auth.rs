use std::fmt;

use crate::model::{AccountKey, Error, Result, SecretString, Symbol};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ServiceKind {
    Market,
    Trade,
    TradingStatus,
    QueryHttp,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessReason {
    Initial,
    Refresh,
    Reconnect,
    ScopeChange,
}

#[derive(Clone, Debug, Default)]
pub struct AccessScope {
    pub account: Option<AccountKey>,
}

#[derive(Clone, Debug)]
pub struct AuthRequest {
    pub service: ServiceKind,
    pub scope: AccessScope,
    pub reason: AccessReason,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Endpoint(String);

impl std::str::FromStr for Endpoint {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        let (scheme, rest) = s
            .split_once("://")
            .ok_or_else(|| Error::InvalidRequest(format!("地址缺少协议：{s}")))?;
        if !matches!(scheme, "ws" | "wss" | "http" | "https") || rest.is_empty() {
            return Err(Error::InvalidRequest(format!("不支持的地址：{s}")));
        }
        Ok(Self(s.to_owned()))
    }
}

impl Endpoint {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shown = self.0.split(['?', '#']).next().unwrap_or_default();
        write!(f, "Endpoint({shown})")
    }
}

#[derive(Clone, Default)]
pub struct HandshakeAuth(Vec<(String, SecretString)>);

impl HandshakeAuth {
    pub fn none() -> Self {
        Self::default()
    }
    pub fn with_header(mut self, name: impl Into<String>, value: SecretString) -> Self {
        self.0.push((name.into(), value));
        self
    }
    pub fn headers(&self) -> impl Iterator<Item = (&str, &SecretString)> {
        self.0.iter().map(|(n, v)| (n.as_str(), v))
    }
}

impl fmt::Debug for HandshakeAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|(n, _)| n))
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AccessRights {
    Unrestricted,
    Grants {
        features: Vec<String>,
        accounts: Vec<String>,
    },
}

impl AccessRights {
    pub fn has_feature(&self, feature: &str) -> bool {
        match self {
            AccessRights::Unrestricted => true,
            AccessRights::Grants { features, .. } => features.iter().any(|f| f == feature),
        }
    }
    pub fn has_account(&self, account: &str) -> bool {
        match self {
            AccessRights::Unrestricted => true,
            AccessRights::Grants { accounts, .. } => accounts.iter().any(|a| a == account),
        }
    }

    pub fn check_market(&self, symbol: &Symbol) -> Result<()> {
        if *self == AccessRights::Unrestricted {
            return Ok(());
        }
        let exchange = symbol.exchange_id();
        let futures =
            FUTURE_EXCHANGES.contains(&exchange) || ["SSWE", "KQ", "KQD"].contains(&exchange);
        let stocks = exchange == "CSI" || STOCK_EXCHANGES.contains(&exchange);
        let ok = (futures && self.has_feature("futr"))
            || (stocks && self.has_feature("sec"))
            || (LIMITED_INDEXES.contains(&symbol.as_str()) && self.has_feature("lmt_idx"));
        let required = if futures {
            "futr"
        } else if stocks {
            "sec"
        } else {
            "行情权限"
        };
        denied_unless(ok, symbol, required)
    }

    pub fn check_trade(&self, symbol: &Symbol) -> Result<()> {
        if *self == AccessRights::Unrestricted {
            return Ok(());
        }
        let exchange = symbol.exchange_id();
        let stocks = STOCK_EXCHANGES.contains(&exchange);
        let futures = FUTURE_EXCHANGES.contains(&exchange) || exchange == "KQ";
        let ok = (stocks && self.has_feature("sec")) || (futures && self.has_feature("futr"));
        let required = if stocks {
            "sec"
        } else if futures {
            "futr"
        } else {
            "交易权限"
        };
        denied_unless(ok, symbol, required)
    }
}

fn denied_unless(ok: bool, symbol: &Symbol, required: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Error::PermissionDenied {
            target: symbol.as_str().to_owned(),
            required: required.to_owned(),
        })
    }
}

const FUTURE_EXCHANGES: [&str; 6] = ["CFFEX", "SHFE", "DCE", "CZCE", "INE", "GFEX"];
const STOCK_EXCHANGES: [&str; 2] = ["SSE", "SZSE"];
const LIMITED_INDEXES: [&str; 4] = ["SSE.000016", "SSE.000300", "SSE.000905", "SSE.000852"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnixMillis(pub i64);

#[derive(Clone, Debug)]
pub struct AuthAccess {
    pub endpoint: Endpoint,
    pub handshake: HandshakeAuth,
    pub expires_at: Option<UnixMillis>,
    pub rights: AccessRights,
}

impl AuthAccess {
    pub fn anonymous(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            handshake: HandshakeAuth::none(),
            expires_at: None,
            rights: AccessRights::Unrestricted,
        }
    }
}

#[derive(Clone)]
pub enum Access {
    UserPassword {
        user: String,
        password: SecretString,
    },
    Token(SecretString),
}

impl fmt::Debug for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Access::UserPassword { user, .. } => f
                .debug_struct("UserPassword")
                .field("user", user)
                .finish_non_exhaustive(),
            Access::Token(_) => f.write_str("Token(..)"),
        }
    }
}

#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
pub use native_auth::*;

#[cfg(all(feature = "native", not(target_arch = "wasm32")))]
mod native_auth {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::Duration;

    use super::{AuthAccess, AuthRequest, Endpoint};
    use crate::Access;
    use crate::model::{ReconnectPolicy, Result};
    use crate::native::AuthSession;

    type AuthFuture = Pin<Box<dyn Future<Output = Result<AuthAccess>> + Send + 'static>>;

    #[derive(Clone)]
    pub struct Provider {
        authorize: Arc<dyn Fn(AuthRequest) -> AuthFuture + Send + Sync>,
    }

    impl Provider {
        pub fn new<F, Fut>(f: F) -> Self
        where
            F: Fn(AuthRequest) -> Fut + Send + Sync + 'static,
            Fut: Future<Output = Result<AuthAccess>> + Send + 'static,
        {
            Self {
                authorize: Arc::new(move |request| Box::pin(f(request))),
            }
        }

        pub fn authorize(&self, request: AuthRequest) -> AuthFuture {
            (self.authorize)(request)
        }
    }

    impl std::fmt::Debug for Provider {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Provider(..)")
        }
    }

    #[derive(Clone, Debug)]
    pub enum AuthSource {
        Login(Access),
        Existing(AuthSession),
        Provider(Provider),
    }

    #[derive(Clone, Debug, Default)]
    pub struct EndpointOverrides {
        pub market: Option<Endpoint>,
        pub trading: Option<Endpoint>,
    }

    #[derive(Clone, Debug)]
    pub struct ConnectOptions {
        pub auth: AuthSource,
        pub endpoints: EndpointOverrides,
        pub reconnect: ReconnectPolicy,
        pub connect_timeout: Duration,
    }

    impl ConnectOptions {
        pub fn new(auth: AuthSource) -> Self {
            Self {
                auth,
                endpoints: EndpointOverrides::default(),
                reconnect: ReconnectPolicy::default(),
                connect_timeout: Duration::from_secs(60),
            }
        }
    }
}
