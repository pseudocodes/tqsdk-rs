use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use futures_sink::Sink;
use tokio::sync::{Mutex, Semaphore, mpsc};
use yawc::{Frame, OpCode, WebSocket, WebSocketError};

use crate::auth::{
    Access, AccessReason, AccessRights, AuthAccess, AuthRequest, Endpoint, HandshakeAuth, Provider,
    ServiceKind, UnixMillis,
};
use crate::model::{ConnectionGeneration, Error, Result, SecretString};
use crate::protocol::WirePacket;
use crate::transport::{
    CloseReason, EffectId, Incoming, IoRequest, LinkId, Rejected, Transport, TransportError,
    TransportErrorKind, TransportEvent, WriteResult,
};

const CLIENT_ID: &str = "shinny_tq";
const CLIENT_SECRET: &str = "be30b9f4-6862-488a-99ad-21bde0400081";
pub(crate) const DEFAULT_USER_AGENT: &str = "tqsdk-python 3.10.6";
const AUTH_URL: &str = "https://auth.shinnytech.com";
const NAME_SERVICE_URL: &str = "https://api.shinnytech.com/ns";
const TD_SERVICE_URL: &str = "https://files.shinnytech.com";
const REFRESH_MARGIN_SECS: i64 = 60;

#[derive(Clone, Debug)]
pub struct AuthOptions {
    pub auth_url: Option<String>,
    pub name_service_url: Option<String>,
    pub td_service_url: Option<String>,
    pub user_agent: String,
    pub http_timeout: Duration,
    pub backtest: bool,
}

impl Default for AuthOptions {
    fn default() -> Self {
        Self {
            auth_url: None,
            name_service_url: None,
            td_service_url: None,
            user_agent: DEFAULT_USER_AGENT.to_owned(),
            http_timeout: Duration::from_secs(30),
            backtest: false,
        }
    }
}

struct Tokens {
    access: SecretString,
    refresh: Option<SecretString>,
    exp: Option<i64>,
    auth_id: Option<SecretString>,
    rights: AccessRights,
}

#[derive(Clone, Debug)]
pub(crate) struct TradeTarget {
    pub(crate) broker_id: String,
    pub(crate) login: String,
}

struct AuthInner {
    login: Access,
    options: AuthOptions,
    http: reqwest::Client,
    tokens: Mutex<Tokens>,
    rights: std::sync::Mutex<AccessRights>,
    auth_id: std::sync::Mutex<Option<SecretString>>,
}

#[derive(Clone)]
pub struct AuthSession {
    inner: Arc<AuthInner>,
}

impl std::fmt::Debug for AuthSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthSession")
            .field("login", &self.inner.login)
            .finish_non_exhaustive()
    }
}

impl AuthSession {
    pub async fn login(access: Access, options: AuthOptions) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(options.http_timeout)
            .build()
            .map_err(|e| Error::Connection(format!("无法建立 HTTP 客户端：{e}")))?;
        let empty = SecretString::new("");
        let tokens = match &access {
            Access::UserPassword { user, password } => {
                let form = [
                    ("grant_type", "password"),
                    ("username", user.as_str()),
                    ("password", password.expose()),
                ];
                request_token(&http, &options, &empty, &form).await?
            }
            Access::Token(token) => decode_tokens(token.clone(), None)?,
        };
        let rights = tokens.rights.clone();
        let auth_id = tokens.auth_id.clone();
        Ok(Self {
            inner: Arc::new(AuthInner {
                login: access,
                options,
                http,
                tokens: Mutex::new(tokens),
                rights: std::sync::Mutex::new(rights),
                auth_id: std::sync::Mutex::new(auth_id),
            }),
        })
    }

    pub fn rights(&self) -> AccessRights {
        self.inner.rights.lock().expect("锁未被毒化").clone()
    }

    pub(crate) fn auth_id(&self) -> Option<SecretString> {
        self.inner.auth_id.lock().expect("锁未被毒化").clone()
    }

    pub(crate) async fn add_account(&self, login: &str) -> Result<()> {
        let inner = &self.inner;
        let mut tokens = inner.tokens.lock().await;
        if tokens.rights.has_account(login) {
            return Ok(());
        }
        let base = inner.options.auth_url.as_deref().unwrap_or(AUTH_URL);
        let url = format!("{base}/auth/realms/shinnytech/rest/update-grant-accounts/{login}");
        let response = with_headers(inner.http.put(url), &inner.options, &tokens.access)
            .send()
            .await
            .map_err(|e| Error::Rejected(format!("添加期货账户失败。{}", e.without_url())))?;
        let status = response.status().as_u16();
        if status != 200 {
            let body = response.text().await.unwrap_or_default();
            return Err(Error::Rejected(format!(
                "添加期货账户失败。{status}, {body}"
            )));
        }
        let Some(refresh) = tokens.refresh.clone() else {
            return Err(Error::Authentication(
                "没有 refresh token，无法刷新授权".into(),
            ));
        };
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh.expose()),
        ];
        *tokens = request_token(&inner.http, &inner.options, &tokens.access, &form).await?;
        *inner.rights.lock().expect("锁未被毒化") = tokens.rights.clone();
        Ok(())
    }

    pub fn provider(&self) -> Provider {
        let session = self.clone();
        Provider::new(move |request| {
            let session = session.clone();
            async move { session.authorize(request, None, None).await }
        })
    }

    fn user(&self) -> String {
        match &self.inner.login {
            Access::UserPassword { user, .. } => user.clone(),
            Access::Token(_) => String::new(),
        }
    }

    pub(crate) async fn authorize(
        &self,
        request: AuthRequest,
        fixed: Option<&Endpoint>,
        trade: Option<&TradeTarget>,
    ) -> Result<AuthAccess> {
        if !matches!(
            request.service,
            ServiceKind::Market | ServiceKind::Trade | ServiceKind::TradingStatus
        ) {
            return Err(Error::UnsupportedService);
        }
        let inner = &self.inner;
        let mut tokens = inner.tokens.lock().await;
        if matches!(
            request.reason,
            AccessReason::Refresh | AccessReason::Reconnect
        ) && tokens
            .exp
            .is_some_and(|exp| exp - unix_now() < REFRESH_MARGIN_SECS)
        {
            *tokens = self.renew(&tokens).await?;
            *inner.rights.lock().expect("锁未被毒化") = tokens.rights.clone();
        }
        let endpoint = match (fixed, request.service, trade) {
            (Some(endpoint), _, _) => endpoint.clone(),
            (None, ServiceKind::Trade, Some(target)) => {
                td_service(
                    &inner.http,
                    &inner.options,
                    &tokens.access,
                    target,
                    &self.user(),
                )
                .await?
            }
            (None, ServiceKind::Trade | ServiceKind::TradingStatus, None) => {
                return Err(Error::UnsupportedService);
            }
            _ => name_service(&inner.http, &inner.options, &tokens.access).await?,
        };
        Ok(AuthAccess {
            endpoint,
            handshake: handshake(&inner.options, &tokens.access),
            expires_at: tokens.exp.map(|exp| UnixMillis(exp * 1000)),
            rights: tokens.rights.clone(),
        })
    }

    pub async fn http_auth(&self) -> Result<HandshakeAuth> {
        let inner = &self.inner;
        let mut tokens = inner.tokens.lock().await;
        if tokens
            .exp
            .is_some_and(|exp| exp - unix_now() < REFRESH_MARGIN_SECS)
        {
            *tokens = self.renew(&tokens).await?;
            *inner.rights.lock().expect("锁未被毒化") = tokens.rights.clone();
        }
        Ok(handshake(&inner.options, &tokens.access))
    }

    pub async fn grant_info(&self) -> Result<GrantInfo> {
        let inner = &self.inner;
        let token = inner.tokens.lock().await.access.clone();
        let base = inner.options.auth_url.as_deref().unwrap_or(AUTH_URL);
        let url = format!("{base}/auth/realms/shinnytech/rest/get-grant/tq");
        let failed = || Error::Rejected("查询快期账户授权到期日期失败".into());
        let response = with_headers(inner.http.get(url), &inner.options, &token)
            .send()
            .await
            .map_err(|_| failed())?;
        let body = response.bytes().await.map_err(|_| failed())?;
        let content: serde_json::Value = serde_json::from_slice(&body).map_err(|_| failed())?;
        Ok(GrantInfo {
            expire_at_s: content["exp"].as_f64().ok_or_else(failed)? as i64,
            days_left: content["daysleft"].as_i64().ok_or_else(failed)?,
            product_type: content["account_type"]
                .as_str()
                .ok_or_else(failed)?
                .to_owned(),
        })
    }

    async fn renew(&self, tokens: &Tokens) -> Result<Tokens> {
        let inner = &self.inner;
        if let Some(refresh) = &tokens.refresh {
            let form = [
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh.expose()),
            ];
            match request_token(&inner.http, &inner.options, &tokens.access, &form).await {
                Ok(renewed) => return Ok(renewed),
                Err(e) => tracing::debug!(error = %e, "刷新 token 失败，改为重新登录"),
            }
        }
        match &inner.login {
            Access::UserPassword { user, password } => {
                let form = [
                    ("grant_type", "password"),
                    ("username", user.as_str()),
                    ("password", password.expose()),
                ];
                request_token(&inner.http, &inner.options, &tokens.access, &form).await
            }
            Access::Token(_) => Err(Error::Authentication("token 已过期且无法刷新".into())),
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}

fn base_headers(options: &AuthOptions, token: &SecretString) -> [(&'static str, String); 3] {
    [
        ("User-Agent", options.user_agent.clone()),
        ("Accept", "application/json".to_owned()),
        ("Authorization", format!("Bearer {}", token.expose())),
    ]
}

fn handshake(options: &AuthOptions, token: &SecretString) -> HandshakeAuth {
    base_headers(options, token)
        .into_iter()
        .fold(HandshakeAuth::none(), |h, (name, value)| {
            h.with_header(name, SecretString::new(value))
        })
}

pub fn grant_info_blocking(access: Access, options: AuthOptions) -> Result<GrantInfo> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| Error::Connection(format!("无法建立运行时：{e}")))?;
    runtime.block_on(async {
        let session = AuthSession::login(access, options).await?;
        session.grant_info().await
    })
}

#[derive(Clone, Debug)]
pub struct GrantInfo {
    pub expire_at_s: i64,
    pub days_left: i64,
    pub product_type: String,
}

fn with_headers(
    mut builder: reqwest::RequestBuilder,
    options: &AuthOptions,
    token: &SecretString,
) -> reqwest::RequestBuilder {
    for (name, value) in base_headers(options, token) {
        builder = builder.header(name, value);
    }
    builder
}

async fn request_token(
    http: &reqwest::Client,
    options: &AuthOptions,
    current: &SecretString,
    payload: &[(&str, &str)],
) -> Result<Tokens> {
    let mut form = vec![("client_id", CLIENT_ID), ("client_secret", CLIENT_SECRET)];
    form.extend_from_slice(payload);
    let base = options.auth_url.as_deref().unwrap_or(AUTH_URL);
    let url = format!("{base}/auth/realms/shinnytech/protocol/openid-connect/token");
    let response = with_headers(http.post(url), options, current)
        .form(&form)
        .send()
        .await
        .map_err(|e| Error::Authentication(format!("用户权限认证失败：{}", e.without_url())))?;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if status != 200 {
        return Err(Error::Authentication(format!(
            "用户权限认证失败 ({status},{body})"
        )));
    }
    let content: serde_json::Value = serde_json::from_str(&body)
        .map_err(|_| Error::Authentication("认证应答不是 JSON".into()))?;
    let token = |key: &str| {
        content[key]
            .as_str()
            .map(SecretString::new)
            .ok_or_else(|| Error::Authentication(format!("认证应答缺少 {key}")))
    };
    decode_tokens(token("access_token")?, Some(token("refresh_token")?))
}

fn decode_tokens(access: SecretString, refresh: Option<SecretString>) -> Result<Tokens> {
    let bad = || Error::Authentication("token 不是可解析的 JWT".into());
    let payload = access.expose().split('.').nth(1).ok_or_else(bad)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .map_err(|_| bad())?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| bad())?;
    let strings = |key: &str| -> Vec<String> {
        claims["grants"][key]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    Ok(Tokens {
        rights: AccessRights::Grants {
            features: strings("features"),
            accounts: strings("accounts"),
        },
        exp: claims["exp"].as_i64(),
        auth_id: claims["sub"].as_str().map(SecretString::new),
        access,
        refresh,
    })
}

async fn td_service(
    http: &reqwest::Client,
    options: &AuthOptions,
    token: &SecretString,
    target: &TradeTarget,
    user: &str,
) -> Result<Endpoint> {
    let base = options.td_service_url.as_deref().unwrap_or(TD_SERVICE_URL);
    let broker = &target.broker_id;
    let url = format!("{base}/{broker}.json");
    let unsupported =
        || Error::Connection(format!("不支持该期货公司 - {broker}，请联系期货公司。"));
    let response = with_headers(http.get(url), options, token)
        .query(&[("account_id", target.login.as_str()), ("auth", user)])
        .send()
        .await
        .map_err(|_| unsupported())?;
    if response.status().as_u16() != 200 {
        return Err(unsupported());
    }
    let body = response.text().await.unwrap_or_default();
    let content: serde_json::Value = serde_json::from_str(&body).map_err(|_| unsupported())?;
    let entry = &content[broker.as_str()];
    let tq = entry["category"]
        .as_array()
        .is_some_and(|c| c.iter().any(|x| x == "TQ"));
    if !tq {
        return Err(Error::Connection(format!(
            "该期货公司 - {broker} 暂不支持 TqSdk 登录，请联系期货公司。"
        )));
    }
    if entry["broker_type"].as_str().is_some_and(|t| t != "FUTURE") {
        return Err(Error::UnsupportedService);
    }
    entry["url"].as_str().ok_or_else(unsupported)?.parse()
}

async fn name_service(
    http: &reqwest::Client,
    options: &AuthOptions,
    token: &SecretString,
) -> Result<Endpoint> {
    let url = options
        .name_service_url
        .as_deref()
        .unwrap_or(NAME_SERVICE_URL);
    let failed = |reason: String| Error::Connection(format!("调用名称服务失败: {reason}"));
    let response = with_headers(http.get(url), options, token)
        .query(&[
            ("stock", "true"),
            ("backtest", if options.backtest { "true" } else { "false" }),
        ])
        .send()
        .await
        .map_err(|e| failed(e.without_url().to_string()))?;
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    if status != 200 {
        return Err(failed(format!("{status}, {body}")));
    }
    let content: serde_json::Value =
        serde_json::from_str(&body).map_err(|_| failed(body.clone()))?;
    match content["mdurl"].as_str() {
        Some(url) => url.parse(),
        None => Err(failed(body)),
    }
}

const DEFAULT_MAX_MESSAGES: usize = 1024;
const DEFAULT_MAX_BYTES: usize = 64 << 20;

enum Command {
    Write(EffectId, WirePacket),
    Close,
}

struct LinkState {
    generation: ConnectionGeneration,
    commands: mpsc::UnboundedSender<Command>,
}

pub(crate) type Notify = Arc<std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>>;

pub struct YawcTransport {
    runtime: tokio::runtime::Handle,
    notify: Notify,
    max_message_bytes: usize,
    events_tx: mpsc::Sender<TransportEvent>,
    events_rx: mpsc::Receiver<TransportEvent>,
    budget: Arc<Semaphore>,
    max_bytes: usize,
    links: HashMap<LinkId, LinkState>,
}

impl YawcTransport {
    pub fn new(max_message_bytes: usize) -> Self {
        Self::with_budget(max_message_bytes, DEFAULT_MAX_MESSAGES, DEFAULT_MAX_BYTES)
    }

    pub(crate) fn with_budget(
        max_message_bytes: usize,
        max_messages: usize,
        max_bytes: usize,
    ) -> Self {
        let (events_tx, events_rx) = mpsc::channel(max_messages);
        Self {
            runtime: tokio::runtime::Handle::current(),
            notify: Notify::default(),
            max_message_bytes,
            events_tx,
            events_rx,
            budget: Arc::new(Semaphore::new(max_bytes)),
            max_bytes,
            links: HashMap::new(),
        }
    }
}

impl YawcTransport {
    pub(crate) fn notifier(&self) -> Notify {
        self.notify.clone()
    }
}

fn not_open() -> TransportError {
    TransportError::new(TransportErrorKind::Io, "连接没有打开")
}

impl Transport for YawcTransport {
    type Next<'a> = Pin<Box<dyn Future<Output = Result<Option<TransportEvent>>> + Send + 'a>>;

    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>> {
        match request {
            IoRequest::Open {
                link,
                generation,
                endpoint,
                handshake,
                timeout,
            } => {
                let (commands, rx) = mpsc::unbounded_channel();
                let task = LinkTask {
                    link,
                    generation,
                    events: self.events_tx.clone(),
                    budget: self.budget.clone(),
                    charge_cap: self.max_bytes,
                    commands: rx,
                    notify: self.notify.clone(),
                };
                let max = self.max_message_bytes;
                self.runtime
                    .spawn(task.run(endpoint, handshake, timeout, max));
                self.links.insert(
                    link,
                    LinkState {
                        generation,
                        commands,
                    },
                );
                Ok(())
            }
            IoRequest::Write {
                link,
                generation,
                id,
                packet,
            } => match self.links.get(&link) {
                Some(state) if state.generation == generation => {
                    match state.commands.send(Command::Write(id, packet)) {
                        Ok(()) => Ok(()),
                        Err(mpsc::error::SendError(Command::Write(id, packet))) => Err(Rejected {
                            request: IoRequest::Write {
                                link,
                                generation,
                                id,
                                packet,
                            },
                            error: not_open(),
                        }),
                        Err(_) => unreachable!("只发送了 Write"),
                    }
                }
                _ => Err(Rejected {
                    request: IoRequest::Write {
                        link,
                        generation,
                        id,
                        packet,
                    },
                    error: not_open(),
                }),
            },
            IoRequest::Close { link, generation } => {
                if let Some(state) = self.links.get(&link)
                    && state.generation == generation
                {
                    let _ = state.commands.send(Command::Close);
                }
                Ok(())
            }
        }
    }

    fn next_event(&mut self) -> Self::Next<'_> {
        Box::pin(async move {
            let event = self.events_rx.recv().await;
            if let Some(TransportEvent::Message(m)) = &event {
                self.budget
                    .add_permits(m.packet.as_bytes().len().min(self.max_bytes));
            }
            Ok(event)
        })
    }
}

struct LinkTask {
    link: LinkId,
    generation: ConnectionGeneration,
    events: mpsc::Sender<TransportEvent>,
    budget: Arc<Semaphore>,
    charge_cap: usize,
    commands: mpsc::UnboundedReceiver<Command>,
    notify: Notify,
}

type Socket = WebSocket<reqwest::Upgraded>;

enum Step {
    Command(Option<Command>),
    Frame(std::result::Result<Frame, WebSocketError>),
}

impl LinkTask {
    async fn emit(&self, event: TransportEvent) {
        let _ = self.events.send(event).await;
        let notify = self.notify.lock().expect("锁未被毒化").clone();
        if let Some(notify) = notify {
            notify();
        }
    }

    async fn run(
        mut self,
        endpoint: Endpoint,
        handshake: HandshakeAuth,
        timeout: Duration,
        max: usize,
    ) {
        let (link, generation) = (self.link, self.generation);
        let mut connect = Box::pin(tokio::time::timeout(
            timeout,
            connect(&endpoint, &handshake, max),
        ));
        let opened = poll_fn(|cx| {
            if let Poll::Ready(Some(Command::Close) | None) = self.commands.poll_recv(cx) {
                return Poll::Ready(Err(TransportError::new(
                    TransportErrorKind::Cancelled,
                    "建连被取消",
                )));
            }
            connect.as_mut().poll(cx).map(|r| match r {
                Ok(result) => result,
                Err(_) => Err(TransportError::new(TransportErrorKind::Timeout, "建连超时")),
            })
        })
        .await;
        drop(connect);
        let mut socket = match opened {
            Ok(socket) => socket,
            Err(reason) => {
                self.emit(TransportEvent::OpenFailed {
                    link,
                    generation,
                    reason,
                })
                .await;
                return self.drain().await;
            }
        };
        self.emit(TransportEvent::Opened { link, generation }).await;
        let reason = self.serve(&mut socket).await;
        self.emit(TransportEvent::Closed {
            link,
            generation,
            reason,
        })
        .await;
        self.drain().await;
    }

    async fn serve(&mut self, socket: &mut Socket) -> CloseReason {
        loop {
            let step = poll_fn(|cx| {
                if let Poll::Ready(command) = self.commands.poll_recv(cx) {
                    return Poll::Ready(Step::Command(command));
                }
                socket.poll_next_frame(cx).map(Step::Frame)
            })
            .await;
            match step {
                Step::Command(Some(Command::Write(id, packet))) => {
                    let text = String::from_utf8_lossy(packet.as_bytes()).into_owned();
                    let result = send(socket, Frame::text(text)).await;
                    let failed = result.is_err();
                    let result = match result {
                        Ok(()) => WriteResult::Written,
                        Err(e) => WriteResult::Unknown(TransportError::new(
                            TransportErrorKind::Io,
                            e.to_string(),
                        )),
                    };
                    self.emit(TransportEvent::WriteFinished { id, result })
                        .await;
                    if failed {
                        return CloseReason::Error(TransportError::new(
                            TransportErrorKind::Io,
                            "写入失败",
                        ));
                    }
                }
                Step::Command(Some(Command::Close) | None) => {
                    let _ = send(socket, Frame::close(yawc::close::CloseCode::Normal, b"")).await;
                    return CloseReason::Requested;
                }
                Step::Frame(Ok(frame)) => match frame.opcode() {
                    OpCode::Text => {
                        let bytes = frame.into_payload().to_vec();
                        let charge = bytes.len().min(self.charge_cap) as u32;
                        let permit = self
                            .budget
                            .acquire_many(charge)
                            .await
                            .expect("信号量不关闭");
                        permit.forget();
                        let packet = WirePacket::from_json(bytes);
                        let incoming = Incoming {
                            link: self.link,
                            generation: self.generation,
                            packet,
                        };
                        self.emit(TransportEvent::Message(incoming)).await;
                    }
                    OpCode::Binary => {
                        return CloseReason::Error(TransportError::new(
                            TransportErrorKind::Protocol,
                            "收到二进制消息",
                        ));
                    }
                    OpCode::Close => {
                        return CloseReason::Remote {
                            code: frame.close_code().map(u16::from),
                        };
                    }
                    _ => {}
                },
                Step::Frame(Err(WebSocketError::FrameTooLarge)) => {
                    return CloseReason::Error(TransportError::new(
                        TransportErrorKind::TooLarge,
                        "消息超过大小上限",
                    ));
                }
                Step::Frame(Err(WebSocketError::ConnectionClosed)) => {
                    return CloseReason::Remote { code: None };
                }
                Step::Frame(Err(e)) => {
                    let kind = if e.is_protocol_error() {
                        TransportErrorKind::Protocol
                    } else {
                        TransportErrorKind::Io
                    };
                    return CloseReason::Error(TransportError::new(kind, e.to_string()));
                }
            }
        }
    }

    async fn drain(mut self) {
        self.commands.close();
        while let Some(command) = self.commands.recv().await {
            if let Command::Write(id, _) = command {
                let result = WriteResult::NotWritten(not_open());
                self.emit(TransportEvent::WriteFinished { id, result })
                    .await;
            }
        }
    }
}

async fn send(socket: &mut Socket, frame: Frame) -> std::result::Result<(), WebSocketError> {
    let mut socket = Pin::new(socket);
    poll_fn(|cx| socket.as_mut().poll_ready(cx)).await?;
    socket.as_mut().start_send(frame)?;
    poll_fn(|cx| socket.as_mut().poll_flush(cx)).await
}

async fn connect(
    endpoint: &Endpoint,
    handshake: &HandshakeAuth,
    max: usize,
) -> std::result::Result<Socket, TransportError> {
    use base64::engine::general_purpose::STANDARD;
    use reqwest::header;
    use sha1::{Digest, Sha1};

    let invalid = |msg: &str| TransportError::new(TransportErrorKind::Handshake, msg);
    let mut url = reqwest::Url::parse(endpoint.as_str()).map_err(|_| invalid("无效的地址"))?;
    let scheme = match url.scheme() {
        "ws" => "http",
        "wss" => "https",
        _ => return Err(invalid("需要 ws 或 wss")),
    };
    url.set_scheme(scheme).map_err(|_| invalid("无效的地址"))?;
    let client = reqwest::Client::builder()
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|_| invalid("无法创建握手客户端"))?;
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(|_| invalid("无法生成 WebSocket key"))?;
    let key = STANDARD.encode(nonce);
    let mut request = client.get(url);
    for (name, value) in handshake.headers() {
        if name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("upgrade")
            || name.to_ascii_lowercase().starts_with("sec-websocket-")
        {
            return Err(invalid("重复的 WebSocket 握手头"));
        }
        request = request.header(name, value.expose());
    }
    let response = request
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_VERSION, "13")
        .header(header::SEC_WEBSOCKET_KEY, &key)
        .header(
            header::SEC_WEBSOCKET_EXTENSIONS,
            "permessage-deflate; server_no_context_takeover",
        )
        .send()
        .await
        .map_err(|e| {
            let kind = if e.is_connect() {
                TransportErrorKind::Connect
            } else {
                TransportErrorKind::Handshake
            };
            TransportError::new(kind, e.without_url().to_string())
        })?;
    if response.status() != reqwest::StatusCode::SWITCHING_PROTOCOLS {
        return Err(invalid(&format!("HTTP {}", response.status().as_u16())));
    }
    let headers = response.headers();
    let has = |name, token: &str| {
        headers
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|s| s.split(','))
            .any(|s| s.trim().eq_ignore_ascii_case(token))
    };
    let expected = STANDARD.encode(
        Sha1::new()
            .chain_update(key)
            .chain_update("258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
            .finalize(),
    );
    if !has(header::CONNECTION, "upgrade")
        || !has(header::UPGRADE, "websocket")
        || headers
            .get(header::SEC_WEBSOCKET_ACCEPT)
            .and_then(|v| v.to_str().ok())
            != Some(expected.as_str())
    {
        return Err(invalid("无效的 WebSocket 升级应答"));
    }
    let extensions = headers
        .get(header::SEC_WEBSOCKET_EXTENSIONS)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let io = response
        .upgrade()
        .await
        .map_err(|_| invalid("WebSocket 升级失败"))?;
    let options = yawc::Options::default()
        .with_limits(max, max)
        .with_balanced_compression()
        .server_no_context_takeover();
    WebSocket::from_stream_with_extensions(io, yawc::Role::Client, extensions.as_deref(), options)
        .map_err(|_| invalid("协商压缩失败"))
}

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Wake, Waker};
use std::time::Instant;

use crate::auth::{AccessScope, AuthSource, ConnectOptions};
use crate::backtest::BacktestStep;
use crate::core::{ClockSample, CoreOptions, DataPulse, TqCore};
use crate::history::{HistoryRequest, HistorySlice, RangeSet, Rows};
use crate::model::{ColumnKind, Kline, SeriesModel, SeriesSchema, Symbol, Tick, invalid};
use crate::query::{HttpMethod, HttpRequestSpec, RequestId};
use crate::store::{SeriesKey, default_bits};
const DATETIME: usize = 0;
use crate::model::{
    AccountKey, ConnectionInput, ConnectionSource, ConnectionState, TradingAccount, WaitState,
};
use crate::trade::AccountGrant;
use crate::transport::VirtualClock;

#[derive(Clone, Debug)]
pub struct SessionOptions {
    pub connect: ConnectOptions,
    pub core: CoreOptions,
    pub auth: AuthOptions,
    pub max_ingress_messages: usize,
    pub max_ingress_bytes: usize,
    pub max_absorb_envelopes: usize,
    pub sync_timeout: Option<Duration>,
    pub liveness_timeout: Option<Duration>,
    pub backoff_seed: Option<u64>,
    pub clock: Option<VirtualClock>,
    pub market: bool,
    pub status_endpoint: Option<String>,
    pub max_http_response_bytes: usize,
    pub max_concurrent_http: usize,
    pub http_executor: Option<Arc<dyn HttpExecutor>>,
}

impl SessionOptions {
    pub fn new(connect: ConnectOptions) -> Self {
        Self {
            connect,
            core: CoreOptions::default(),
            auth: AuthOptions::default(),
            max_ingress_messages: DEFAULT_MAX_MESSAGES,
            max_ingress_bytes: DEFAULT_MAX_BYTES,
            max_absorb_envelopes: 1,
            sync_timeout: None,
            liveness_timeout: None,
            backoff_seed: None,
            clock: None,
            market: true,
            status_endpoint: None,
            max_http_response_bytes: 64 << 20,
            max_concurrent_http: 4,
            http_executor: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum PumpOutcome {
    Updated,
    Connection,
    Deadline,
    Woken,
    Request,
    Finished,
}

trait DynTransport: Send {
    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>>;
    fn next(&mut self)
    -> Pin<Box<dyn Future<Output = Result<Option<TransportEvent>>> + Send + '_>>;
}

impl<T> DynTransport for T
where
    T: Transport + Send + 'static,
    for<'a> T::Next<'a>: Send,
{
    fn submit(&mut self, request: IoRequest) -> std::result::Result<(), Rejected<IoRequest>> {
        Transport::submit(self, request)
    }
    fn next(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<TransportEvent>>> + Send + '_>> {
        Box::pin(self.next_event())
    }
}

struct Background {
    handle: tokio::runtime::Handle,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    done: std::sync::mpsc::Receiver<()>,
}

impl Background {
    fn start() -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| Error::Connection(format!("无法建立后台运行时：{e}")))?;
        let handle = runtime.handle().clone();
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (finished, done) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name("tqsdk-io".into())
            .spawn(move || {
                let _ = runtime.block_on(stopped);
                drop(runtime);
                let _ = finished.send(());
            })
            .map_err(|e| Error::Connection(format!("无法建立后台线程：{e}")))?;
        Ok(Self {
            handle,
            stop: Some(stop),
            done,
        })
    }

    fn shutdown(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
            let _ = self.done.recv_timeout(Duration::from_secs(5));
        }
    }
}

struct PumpWaker {
    thread: std::sync::Mutex<Option<std::thread::Thread>>,
    woken: AtomicBool,
    requested: AtomicBool,
    host: Notify,
}

impl PumpWaker {
    fn request(&self) {
        self.requested.store(true, Ordering::Release);
        self.unpark();
    }
    fn unpark(&self) {
        self.woken.store(true, Ordering::Release);
        if let Some(thread) = &*self.thread.lock().expect("锁未被毒化") {
            thread.unpark();
        }
        let host = self.host.lock().expect("锁未被毒化").clone();
        if let Some(host) = host {
            host();
        }
    }
}

impl Wake for PumpWaker {
    fn wake(self: Arc<Self>) {
        self.unpark();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.unpark();
    }
}

type LoginTask = Pin<Box<dyn Future<Output = Result<AuthSession>> + Send>>;
type AuthTask = Pin<Box<dyn Future<Output = Result<AuthAccess>> + Send>>;

enum Phase {
    Idle,
    Authorizing(AuthTask),
    Opening,
    Open {
        opened_ns: u64,
        last_message_ns: u64,
    },
    Backoff(u64),
}

struct Route {
    source: ConnectionSource,
    link: LinkId,
    phase: Phase,
    generation: Option<ConnectionGeneration>,
    poisoned: Option<(ConnectionGeneration, String)>,
    endpoint: Option<Endpoint>,
    failures: u32,
    ever_ready: bool,
}

impl Route {
    fn new(source: ConnectionSource, link: LinkId) -> Self {
        Self {
            source,
            link,
            phase: Phase::Idle,
            generation: None,
            poisoned: None,
            endpoint: None,
            failures: 0,
            ever_ready: false,
        }
    }
}

pub struct Session {
    core: TqCore,
    transport: Box<dyn DynTransport>,
    background: Option<Background>,
    prefetch_history: bool,
    options: SessionOptions,
    auth: Option<AuthSession>,
    login: Option<LoginTask>,
    routes: Vec<Route>,
    writes: HashMap<EffectId, usize>,
    rng: u64,
    inbox: VecDeque<TransportEvent>,
    waker: Arc<PumpWaker>,
    host_waker: Notify,
    started: Option<u64>,
    ever_ready: bool,
    terminal: Option<Error>,
    closed: bool,
    epoch: Instant,
    http_done: HttpDone,
    http: Option<Arc<dyn HttpExecutor>>,
    http_outstanding: usize,
    cached: HashMap<RequestId, CachedJob>,
    cached_progress: u64,
}

impl Session {
    pub fn new(options: SessionOptions, accounts: &[TradingAccount]) -> Result<Self> {
        let background = Background::start()?;
        let transport = {
            let _guard = background.handle.enter();
            YawcTransport::with_budget(
                options.core.max_packet_bytes,
                options.max_ingress_messages,
                options.max_ingress_bytes,
            )
        };
        let notify = transport.notifier();
        Self::build(
            options,
            accounts,
            Box::new(transport),
            Some(background),
            notify,
        )
    }

    pub fn with_transport<T>(
        options: SessionOptions,
        accounts: &[TradingAccount],
        transport: T,
    ) -> Result<Self>
    where
        T: Transport + Send + 'static,
        for<'a> T::Next<'a>: Send,
    {
        Self::build(
            options,
            accounts,
            Box::new(transport),
            None,
            Notify::default(),
        )
    }

    fn build(
        mut options: SessionOptions,
        accounts: &[TradingAccount],
        transport: Box<dyn DynTransport>,
        background: Option<Background>,
        host_waker: Notify,
    ) -> Result<Self> {
        let mut rng = options.backoff_seed.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(1, |d| d.as_nanos() as u64)
        }) | 1;
        if options.core.session_nonce.is_empty() {
            options.core.session_nonce = format!("{:08x}", xorshift(&mut rng) as u32);
        }
        let mut core = TqCore::new(options.core.clone())?;
        let mut routes = Vec::new();
        if options.market {
            routes.push(Route::new(ConnectionSource::Market, LinkId::new(0)));
        }
        for (i, account) in accounts.iter().enumerate() {
            core.register_account(account)?;
            if !account.is_local_sim() {
                let link = LinkId::new(i as u32 + 1);
                routes.push(Route::new(
                    ConnectionSource::Trade(account.key().clone()),
                    link,
                ));
            }
        }
        let auth = match &options.connect.auth {
            AuthSource::Existing(session) => Some(session.clone()),
            _ => None,
        };
        Ok(Self {
            core,
            transport,
            prefetch_history: background.is_some(),
            background,
            options,
            auth,
            login: None,
            routes,
            writes: HashMap::new(),
            rng,
            inbox: VecDeque::new(),
            waker: Arc::new(PumpWaker {
                thread: std::sync::Mutex::new(None),
                woken: AtomicBool::new(false),
                requested: AtomicBool::new(false),
                host: host_waker.clone(),
            }),
            host_waker,
            started: None,
            ever_ready: false,
            terminal: None,
            closed: false,
            epoch: Instant::now(),
            http_done: HttpDone::default(),
            http: None,
            http_outstanding: 0,
            cached: HashMap::new(),
            cached_progress: 0,
        })
    }

    pub fn core(&self) -> &TqCore {
        &self.core
    }

    pub fn core_mut(&mut self) -> &mut TqCore {
        &mut self.core
    }

    pub fn set_waker(&mut self, waker: Arc<dyn Fn() + Send + Sync>) {
        *self.host_waker.lock().expect("锁未被毒化") = Some(waker);
    }

    pub fn wake(&self) {
        self.waker.request();
    }

    pub(crate) fn wake_handle(&self) -> Arc<dyn Fn() + Send + Sync> {
        let waker = self.waker.clone();
        Arc::new(move || waker.request())
    }

    pub(crate) fn connect_timeout(&self) -> Duration {
        self.options.connect.connect_timeout
    }

    pub fn ready(&self) -> bool {
        self.routes.iter().all(|r| {
            self.core
                .connection_status(&r.source)
                .is_ok_and(|s| s.state == ConnectionState::Ready)
        }) && self.core.all_accounts_ready()
    }

    pub fn endpoint(&self, source: &ConnectionSource) -> Option<String> {
        let route = self.routes.iter().find(|r| r.source == *source)?;
        route.endpoint.as_ref().map(|e| {
            e.as_str()
                .split(['?', '#'])
                .next()
                .unwrap_or_default()
                .to_owned()
        })
    }

    fn now(&self) -> ClockSample {
        match &self.options.clock {
            Some(clock) => clock.now(),
            None => ClockSample {
                monotonic_ns: self.epoch.elapsed().as_nanos() as u64,
                wall_ns: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos() as i64),
            },
        }
    }

    pub fn pump(&mut self, deadline: Option<Instant>) -> Result<PumpOutcome> {
        self.pump_from(deadline, 0)
    }

    pub(crate) fn pump_waiting(&mut self, deadline: Option<Instant>) -> Result<PumpOutcome> {
        let staged = self.core.staged_envelopes();
        self.pump_from(deadline, staged)
    }

    fn pump_from(
        &mut self,
        deadline: Option<Instant>,
        staged_before: usize,
    ) -> Result<PumpOutcome> {
        if self.closed {
            return Err(Error::Closed);
        }
        if let Some(e) = &self.terminal {
            return Err(e.clone());
        }
        *self.waker.thread.lock().expect("锁未被毒化") = Some(std::thread::current());
        let virtual_deadline = match (&self.options.clock, deadline) {
            (Some(clock), Some(d)) => Some(
                clock.now().monotonic_ns
                    + d.saturating_duration_since(Instant::now()).as_nanos() as u64,
            ),
            _ => None,
        };
        let events_before = self.core.connection_events_total();
        let finished_before = self.core.requests_finished();
        let progress_before = self.cached_progress;
        if self.started.is_none() {
            self.started = Some(self.now().monotonic_ns);
            if let Err(e) = self.start() {
                return Err(self.terminate(e));
            }
        }
        loop {
            let fed = match self.step() {
                Ok(fed) => fed,
                Err(e) => return Err(self.terminate(e)),
            };
            if self.core.staged_envelopes() > staged_before {
                return Ok(PumpOutcome::Updated);
            }
            if self.core.connection_events_total() != events_before {
                return Ok(PumpOutcome::Connection);
            }
            if self.core.requests_finished() != finished_before
                || self.cached_progress != progress_before
            {
                return Ok(PumpOutcome::Request);
            }
            if fed {
                continue;
            }
            match self.wait(deadline, virtual_deadline)? {
                Waited::More => {}
                Waited::Deadline => return Ok(PumpOutcome::Deadline),
                Waited::Woken => return Ok(PumpOutcome::Woken),
            }
        }
    }

    pub fn pump_backtest(&mut self, deadline: Option<Instant>) -> Result<PumpOutcome> {
        self.pump_backtest_from(deadline, 0)
    }

    pub(crate) fn pump_backtest_waiting(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<PumpOutcome> {
        let staged = self.core.staged_envelopes();
        self.pump_backtest_from(deadline, staged)
    }

    fn pump_backtest_from(
        &mut self,
        deadline: Option<Instant>,
        staged_before: usize,
    ) -> Result<PumpOutcome> {
        self.core.driver()?;
        if self.closed {
            return Err(Error::Closed);
        }
        if let Some(e) = &self.terminal {
            return Err(e.clone());
        }
        *self.waker.thread.lock().expect("锁未被毒化") = Some(std::thread::current());
        let virtual_deadline = match (&self.options.clock, deadline) {
            (Some(clock), Some(d)) => Some(
                clock.now().monotonic_ns
                    + d.saturating_duration_since(Instant::now()).as_nanos() as u64,
            ),
            _ => None,
        };
        if self.started.is_none() {
            self.started = Some(self.now().monotonic_ns);
            if let Err(e) = self.start() {
                return Err(self.terminate(e));
            }
        }
        loop {
            let fed = match self.step() {
                Ok(fed) => fed,
                Err(e) => return Err(self.terminate(e)),
            };
            if self.core.staged_envelopes() > staged_before {
                return Ok(PumpOutcome::Updated);
            }
            let progress = if fed && self.prefetch_history {
                self.advance_with_prefetch()
            } else {
                self.core.backtest_advance()
            };
            match progress {
                Ok(BacktestStep::Admitted) => return Ok(PumpOutcome::Updated),
                Ok(BacktestStep::Finished) => return Ok(PumpOutcome::Finished),
                Ok(BacktestStep::NeedData | BacktestStep::Idle) => {}
                Err(e) => return Err(self.terminate(e)),
            }
            if let Err(e) = self.flush_outbound().and_then(|()| self.dispatch_http()) {
                return Err(self.terminate(e));
            }
            if fed {
                continue;
            }
            match self.wait(deadline, virtual_deadline)? {
                Waited::More => {}
                Waited::Deadline => return Ok(PumpOutcome::Deadline),
                Waited::Woken => return Ok(PumpOutcome::Woken),
            }
        }
    }

    fn advance_with_prefetch(&mut self) -> Result<BacktestStep> {
        use crate::backtest::Prepared;
        let mut batch = self.core.prepare_backtest(true)?;
        if matches!(batch, Prepared::Prefetch) {
            let pages = self.core.take_history_prefetch();
            self.send_packets(pages);
            batch = self.core.prepare_backtest(false)?;
        }
        if matches!(batch, Prepared::Batch { .. } | Prepared::Minute(_)) {
            let pages = self.core.take_history_prefetch();
            self.send_packets(pages);
        }
        self.core.admit_backtest(batch)
    }

    fn start(&mut self) -> Result<()> {
        if let (AuthSource::Login(access), None) = (&self.options.connect.auth, &self.auth) {
            let task: LoginTask = Box::pin(AuthSession::login(
                access.clone(),
                self.options.auth.clone(),
            ));
            let background = match &mut self.background {
                Some(b) => b,
                b @ None => b.insert(Background::start()?),
            };
            let handle = background.handle.spawn(task);
            self.login = Some(Box::pin(async move {
                handle
                    .await
                    .unwrap_or_else(|e| Err(Error::Connection(format!("登录任务异常结束：{e}"))))
            }));
            return Ok(());
        }
        self.begin_all()
    }

    fn begin_all(&mut self) -> Result<()> {
        for i in 0..self.routes.len() {
            self.begin_attempt(i, AccessReason::Initial)?;
        }
        Ok(())
    }

    fn terminate(&mut self, error: Error) -> Error {
        for i in 0..self.routes.len() {
            self.close_route(i);
            let source = self.routes[i].source.clone();
            let _ = self
                .core
                .connection_input(&source, ConnectionInput::Terminated);
            self.routes[i].phase = Phase::Idle;
        }
        self.terminal = Some(error.clone());
        error
    }

    fn step(&mut self) -> Result<bool> {
        self.poll_login()?;
        self.check_timers()?;
        self.poll_auth()?;
        self.drain_transport()?;
        self.handle_events();
        let now = self.now();
        self.core.set_clock(now);
        let staged = self.core.staged_envelopes();
        if let Err(e) = self.core.run_local() {
            if !matches!(e, Error::ResourceExhausted(_)) || self.core.staged_envelopes() == 0 {
                return Err(e);
            }
        }
        self.core.request_updates();
        self.open_status_route()?;
        self.flush_outbound()?;
        self.dispatch_http()?;
        self.collect_http()?;
        let local = usize::from(self.core.staged_envelopes() > staged);
        let fed = self.absorb(self.options.max_absorb_envelopes.saturating_sub(local));
        self.advance_cached();
        self.note_ready();
        Ok(fed)
    }

    fn note_ready(&mut self) {
        for route in &mut self.routes {
            let ready = self
                .core
                .connection_status(&route.source)
                .is_ok_and(|s| s.state == ConnectionState::Ready);
            if ready {
                route.ever_ready = true;
                route.failures = 0;
            }
        }
        if self.ready() {
            self.ever_ready = true;
        }
    }

    fn poll_login(&mut self) -> Result<()> {
        let Some(task) = &mut self.login else {
            return Ok(());
        };
        let waker = Waker::from(self.waker.clone());
        let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(&waker)) else {
            return Ok(());
        };
        self.login = None;
        self.auth = Some(result?);
        self.begin_all()
    }

    pub fn describe_pending(&self) -> String {
        let pending = self.routes.iter().find(|r| match &r.source {
            ConnectionSource::Trade(key) => !self.core.account_ready(key).unwrap_or(false),
            source => self
                .core
                .connection_status(source)
                .is_ok_and(|s| s.state != ConnectionState::Ready),
        });
        let Some(route) = pending else {
            return "本地模拟账户在 connect_timeout 内没有就绪".to_owned();
        };
        let what = match &route.source {
            ConnectionSource::Trade(key) => format!("账户 {}", self.core.describe_account(key)),
            ConnectionSource::Market => "行情".to_owned(),
            ConnectionSource::TradingStatus => "交易状态".to_owned(),
        };
        let mut notices: Vec<String> = self
            .core
            .recent_notifications()
            .items
            .iter()
            .rev()
            .filter(|n| n.source == route.source)
            .take(8)
            .map(|n| {
                let text = n.value.content.as_deref().unwrap_or_default().to_owned();
                match n.value.code {
                    Some(code) if text.is_empty() => code.to_string(),
                    Some(code) => format!("{code} {text}"),
                    None => text,
                }
            })
            .collect();
        notices.reverse();
        let failure = self
            .core
            .connection_status(&route.source)
            .ok()
            .and_then(|s| s.last_failure);
        let stage = match route.phase {
            Phase::Idle | Phase::Authorizing(_) => "授权",
            Phase::Opening => "握手",
            Phase::Backoff(_) => "重试",
            Phase::Open { .. } => "截面同步",
        };
        format!(
            "{what} 在 connect_timeout 内没有就绪，阶段={stage}，代次={:?}，失败次数={}，最近失败={}，通知={notices:?}",
            route.generation,
            route.failures,
            failure.as_deref().unwrap_or("无")
        )
    }

    fn check_timers(&mut self) -> Result<()> {
        let now = self.now().monotonic_ns;
        if !self.ever_ready
            && let Some(started) = self.started
            && now.saturating_sub(started) > self.options.connect.connect_timeout.as_nanos() as u64
        {
            return Err(Error::Timeout(self.describe_pending()));
        }
        for i in 0..self.routes.len() {
            match self.routes[i].phase {
                Phase::Backoff(at) if now >= at => {
                    self.begin_attempt(i, AccessReason::Reconnect)?
                }
                Phase::Open {
                    opened_ns,
                    last_message_ns,
                } => {
                    let route = &self.routes[i];
                    let reconnecting = route.ever_ready
                        && self.core.connection_status(&route.source)?.state
                            != ConnectionState::Ready;
                    let unsynced = self
                        .options
                        .sync_timeout
                        .is_some_and(|t| now.saturating_sub(opened_ns) > t.as_nanos() as u64);
                    let stale = self
                        .options
                        .liveness_timeout
                        .is_some_and(|t| now.saturating_sub(last_message_ns) > t.as_nanos() as u64);
                    if (reconnecting && unsynced) || stale {
                        self.close_route(i);
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn arm(&self, at_ns: u64) {
        let (None, Some(background)) = (&self.options.clock, &self.background) else {
            return;
        };
        let waker = self.waker.clone();
        let when = self.epoch + Duration::from_nanos(at_ns);
        background.handle.spawn(async move {
            tokio::time::sleep_until(when.into()).await;
            waker.unpark();
        });
    }

    fn close_route(&mut self, i: usize) {
        let route = &self.routes[i];
        if let Some(generation) = route.generation {
            let _ = self.transport.submit(IoRequest::Close {
                link: route.link,
                generation,
            });
        }
    }

    fn begin_attempt(&mut self, i: usize, reason: AccessReason) -> Result<()> {
        let route = &mut self.routes[i];
        let generation = route
            .generation
            .map_or(ConnectionGeneration::INITIAL, ConnectionGeneration::next);
        route.generation = Some(generation);
        let source = route.source.clone();
        self.core
            .connection_input(&source, ConnectionInput::Authenticating { generation })?;
        let (service, account) = match &source {
            ConnectionSource::Trade(key) => (ServiceKind::Trade, Some(key.clone())),
            ConnectionSource::TradingStatus => (ServiceKind::TradingStatus, None),
            ConnectionSource::Market => (ServiceKind::Market, None),
        };
        let request = AuthRequest {
            service,
            scope: AccessScope {
                account: account.clone(),
            },
            reason,
        };
        let (fixed, target, grant) = match &account {
            None if service == ServiceKind::TradingStatus => {
                let url = self
                    .options
                    .status_endpoint
                    .as_deref()
                    .unwrap_or(STATUS_URL);
                (Some(url.parse()?), None, None)
            }
            None => (self.options.connect.endpoints.market.clone(), None, None),
            Some(key) => {
                if let Some(auth) = &self.auth {
                    self.core.set_rights(auth.rights());
                    if let Some(id) = auth.auth_id() {
                        self.core.set_auth_id(id);
                    }
                }
                let route = self.core.trade_route(key)?;
                if route.sm {
                    return Err(Error::UnsupportedService);
                }
                let fixed = match route.td_url {
                    Some(url) => Some(url.parse()?),
                    None => self.options.connect.endpoints.trading.clone(),
                };
                let target = TradeTarget {
                    broker_id: route.broker_id,
                    login: route.login,
                };
                let grant = match self.auth {
                    Some(_) => Some(self.core.account_grant(key)?),
                    None => None,
                };
                (fixed, Some(target), grant)
            }
        };
        let task: AuthTask = match (&self.options.connect.auth, &self.auth) {
            (AuthSource::Provider(provider), _) => {
                let future = provider.authorize(request);
                Box::pin(async move {
                    let mut access = future.await?;
                    if let Some(endpoint) = fixed {
                        access.endpoint = endpoint;
                    }
                    Ok(access)
                })
            }
            (_, Some(session)) => {
                let session = session.clone();
                let task = async move {
                    if let Some(AccountGrant::NeedsGrant(login)) = &grant {
                        session.add_account(login).await?;
                    }
                    session
                        .authorize(request, fixed.as_ref(), target.as_ref())
                        .await
                };
                let background = match &mut self.background {
                    Some(b) => b,
                    b @ None => b.insert(Background::start()?),
                };
                spawned(background, Box::pin(task))
            }
            (_, None) => unreachable!("登录完成之后才开始授权"),
        };
        self.routes[i].phase = Phase::Authorizing(task);
        Ok(())
    }

    fn poll_auth(&mut self) -> Result<()> {
        let waker = Waker::from(self.waker.clone());
        for i in 0..self.routes.len() {
            let Phase::Authorizing(task) = &mut self.routes[i].phase else {
                continue;
            };
            let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(&waker)) else {
                continue;
            };
            let route = &self.routes[i];
            let (source, generation) = (
                route.source.clone(),
                route.generation.expect("授权前已分配代次"),
            );
            match result {
                Ok(access) => {
                    self.core.set_rights(access.rights.clone());
                    if let ConnectionSource::Trade(key) = &source
                        && self.core.account_grant(key)? != AccountGrant::Granted
                    {
                        return Err(Error::PermissionDenied {
                            target: self.core.describe_account(key),
                            required: "账户授权".into(),
                        });
                    }
                    self.core
                        .connection_input(&source, ConnectionInput::Connecting { generation })?;
                    let route = &mut self.routes[i];
                    route.endpoint = Some(access.endpoint.clone());
                    route.phase = Phase::Opening;
                    let open = IoRequest::Open {
                        link: route.link,
                        generation,
                        endpoint: access.endpoint,
                        handshake: access.handshake,
                        timeout: self.options.connect.connect_timeout,
                    };
                    if let Err(rejected) = self.transport.submit(open) {
                        self.failed(i, generation, rejected.error.message, false)?;
                    }
                }
                Err(
                    e @ (Error::Authentication(_)
                    | Error::UnsupportedService
                    | Error::PermissionDenied { .. }
                    | Error::Rejected(_)),
                ) => return Err(e),
                Err(e) => self.failed(i, generation, e.to_string(), false)?,
            }
        }
        Ok(())
    }

    fn failed(
        &mut self,
        i: usize,
        generation: ConnectionGeneration,
        reason: String,
        was_open: bool,
    ) -> Result<()> {
        let route = &mut self.routes[i];
        route.failures += 1;
        let failures = route.failures;
        let source = route.source.clone();
        let policy = &self.options.connect.reconnect;
        let retrying = policy.max_attempts.is_none_or(|max| failures <= max);
        let input = if was_open {
            ConnectionInput::Closed {
                generation,
                reason: reason.clone(),
                retrying,
            }
        } else {
            ConnectionInput::OpenFailed {
                generation,
                reason: reason.clone(),
                retrying,
            }
        };
        self.core.connection_input(&source, input)?;
        if !retrying {
            return Err(Error::Connection(reason));
        }
        let delay = if failures == 1 {
            Duration::ZERO
        } else {
            let factor = 1u32 << (failures - 1).min(6);
            let jitter = 1.0 + (xorshift(&mut self.rng) >> 11) as f64 / (1u64 << 53) as f64;
            (policy.initial_backoff * factor)
                .min(policy.max_backoff)
                .mul_f64(jitter)
        };
        let at = self.now().monotonic_ns + delay.as_nanos() as u64;
        self.core.connection_input(
            &source,
            ConnectionInput::BackingOff {
                attempt: failures,
                retry_at_monotonic_ns: at,
            },
        )?;
        self.routes[i].phase = Phase::Backoff(at);
        self.arm(at);
        Ok(())
    }

    fn drain_transport(&mut self) -> Result<()> {
        let waker = Waker::from(self.waker.clone());
        let mut cx = Context::from_waker(&waker);
        loop {
            match self.transport.next().as_mut().poll(&mut cx) {
                Poll::Ready(Ok(Some(event))) => self.inbox.push_back(event),
                Poll::Ready(Ok(None)) => return Err(Error::Connection("事件源已结束".into())),
                Poll::Ready(Err(e)) => return Err(e),
                Poll::Pending => return Ok(()),
            }
        }
    }

    fn handle_events(&mut self) {
        while let Some(event) = self.inbox.front() {
            if matches!(event, TransportEvent::Message(_)) {
                return;
            }
            let event = self.inbox.pop_front().expect("刚看到");
            if let Err(e) = self.handle_event(event) {
                self.terminal.get_or_insert(e);
            }
        }
    }

    fn route_of(&self, link: LinkId) -> Option<usize> {
        self.routes.iter().position(|r| r.link == link)
    }

    fn handle_event(&mut self, event: TransportEvent) -> Result<()> {
        let now = self.now().monotonic_ns;
        let (link, generation) = match &event {
            TransportEvent::Opened { link, generation }
            | TransportEvent::OpenFailed {
                link, generation, ..
            }
            | TransportEvent::Closed {
                link, generation, ..
            } => (*link, *generation),
            TransportEvent::WriteFinished { id, result } => {
                let route = self.writes.remove(id);
                self.core.effect_finished(*id, result.clone())?;
                if let Some(i) = route
                    && !matches!(self.routes[i].source, ConnectionSource::Trade(_))
                    && matches!(result, WriteResult::NotWritten(_) | WriteResult::Unknown(_))
                {
                    self.close_route(i);
                }
                return Ok(());
            }
            TransportEvent::Message(_) => unreachable!("消息在 absorb 中处理"),
        };
        let Some(i) = self
            .route_of(link)
            .filter(|i| self.routes[*i].generation == Some(generation))
        else {
            return Ok(());
        };
        let source = self.routes[i].source.clone();
        match event {
            TransportEvent::Opened { .. } => {
                self.core
                    .connection_input(&source, ConnectionInput::Opened { generation })?;
                self.routes[i].phase = Phase::Open {
                    opened_ns: now,
                    last_message_ns: now,
                };
                if let Some(sync) = self.options.sync_timeout
                    && self.routes[i].ever_ready
                {
                    self.arm(now + sync.as_nanos() as u64);
                }
            }
            TransportEvent::OpenFailed { reason, .. } => {
                let description = match reason
                    .message
                    .strip_prefix("HTTP ")
                    .and_then(|s| s.parse::<u16>().ok())
                {
                    Some(code) => format!("WebSocket 握手 HTTP {code}"),
                    None => format!("建连失败 {:?}", reason.kind),
                };
                self.failed(i, generation, description, false)?;
            }
            TransportEvent::Closed { reason, .. } => {
                let reason = match self.routes[i].poisoned.take() {
                    Some((g, cause)) if g == generation => cause,
                    _ => match reason {
                        CloseReason::Requested => "主动关闭".into(),
                        CloseReason::Remote { code } => format!("远端关闭 {code:?}"),
                        CloseReason::Error(e) => format!("传输失败 {:?}", e.kind),
                    },
                };
                self.failed(i, generation, reason, true)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn send_packets(&mut self, packets: Vec<crate::transport::Outbound>) {
        for outbound in packets {
            let Some(i) = self.routes.iter().position(|r| r.source == outbound.source) else {
                continue;
            };
            let id = self.core.alloc_effect_id();
            let write = IoRequest::Write {
                link: self.routes[i].link,
                generation: outbound.generation,
                id,
                packet: outbound.packet,
            };
            if self.transport.submit(write).is_err() {
                self.close_route(i);
                break;
            }
            self.writes.insert(id, i);
        }
    }

    fn flush_outbound(&mut self) -> Result<()> {
        let packets = self.core.take_outbound()?;
        self.send_packets(packets);
        for i in 0..self.routes.len() {
            let source = self.routes[i].source.clone();
            if !matches!(source, ConnectionSource::Trade(_)) {
                continue;
            }
            while let Some(lease) = self.core.next_effect(&source)? {
                let write = IoRequest::Write {
                    link: self.routes[i].link,
                    generation: lease.generation(),
                    id: lease.id(),
                    packet: lease.packet().clone(),
                };
                if self.transport.submit(write).is_err() {
                    self.core.release_effect(lease);
                    self.close_route(i);
                    break;
                }
                let id = self.core.effect_submitted(lease);
                self.writes.insert(id, i);
            }
        }
        Ok(())
    }

    fn absorb(&mut self, budget: usize) -> bool {
        let mut absorbed = 0;
        let mut fed = false;
        while absorbed < budget {
            let Some(TransportEvent::Message(_)) = self.inbox.front() else {
                self.handle_events();
                if !matches!(self.inbox.front(), Some(TransportEvent::Message(_))) {
                    return fed;
                }
                continue;
            };
            fed = true;
            let Some(TransportEvent::Message(incoming)) = self.inbox.pop_front() else {
                unreachable!("刚看到")
            };
            let Some(i) = self.route_of(incoming.link) else {
                continue;
            };
            let generation = incoming.generation;
            if self.routes[i]
                .poisoned
                .as_ref()
                .is_some_and(|(g, _)| *g == generation)
            {
                continue;
            }
            let now = self.now().monotonic_ns;
            if let Phase::Open {
                last_message_ns, ..
            } = &mut self.routes[i].phase
            {
                *last_message_ns = now;
            }
            let before = self.core.staged_envelopes();
            let source = self.routes[i].source.clone();
            match self
                .core
                .feed_from_source(&source, generation, incoming.packet)
            {
                Ok(()) => {
                    if self.core.staged_envelopes() > before {
                        absorbed += 1;
                    }
                }
                Err(e) => {
                    let reason = match e {
                        Error::Protocol(text) if text.starts_with("trade.*.") => text,
                        Error::ResourceExhausted(_) => "入站报文超出资源限制".into(),
                        _ => "入站报文解码失败".into(),
                    };
                    tracing::warn!(%reason, ?source, ?generation, "关闭当前连接并重试");
                    self.routes[i].poisoned = Some((generation, reason));
                    self.close_route(i);
                }
            }
        }
        fed
    }

    fn wait(&mut self, deadline: Option<Instant>, virtual_deadline: Option<u64>) -> Result<Waited> {
        if self.waker.requested.swap(false, Ordering::AcqRel) {
            return Ok(Waited::Woken);
        }
        let timer = self
            .routes
            .iter()
            .filter_map(|r| match r.phase {
                Phase::Backoff(at) => Some(at),
                _ => None,
            })
            .min();
        if let Err(e) = self.drain_transport() {
            return Err(self.terminate(e));
        }
        if !self.inbox.is_empty() {
            return Ok(Waited::More);
        }
        if let Some(clock) = self
            .options
            .clock
            .as_ref()
            .filter(|_| self.http_outstanding == 0)
        {
            let now = clock.now().monotonic_ns;
            return match (timer, virtual_deadline) {
                (Some(at), d) if d.is_none_or(|d| at <= d) => {
                    clock.advance(at.saturating_sub(now));
                    Ok(Waited::More)
                }
                (_, Some(d)) => {
                    clock.advance(d.saturating_sub(now));
                    Ok(Waited::Deadline)
                }
                _ => Err(Error::InvalidRequest("fixture 已用完".into())),
            };
        }
        let until = [
            deadline,
            timer.map(|at| self.epoch + Duration::from_nanos(at)),
        ]
        .into_iter()
        .flatten()
        .min()
        .filter(|_| self.options.clock.is_none());
        loop {
            if let Err(e) = self.drain_transport() {
                return Err(self.terminate(e));
            }
            if self.waker.requested.swap(false, Ordering::AcqRel) {
                return Ok(Waited::Woken);
            }
            if !self.inbox.is_empty() || self.waker.woken.swap(false, Ordering::AcqRel) {
                return Ok(Waited::More);
            }
            match until {
                Some(until) => {
                    let now = Instant::now();
                    if now >= until {
                        return Ok(if deadline.is_some_and(|d| d <= now) {
                            Waited::Deadline
                        } else {
                            Waited::More
                        });
                    }
                    std::thread::park_timeout(until - now);
                }
                None => std::thread::park(),
            }
        }
    }

    pub fn finish(&mut self, state: WaitState) -> DataPulse {
        let now = self.now();
        self.core.set_clock(now);
        if self.core.export_pending() {
            return self.core.empty_pulse(state);
        }
        let pulse = self.core.finish_update(state);
        self.note_ready();
        pulse
    }

    pub fn trade_accounts(&self) -> Vec<AccountKey> {
        self.routes
            .iter()
            .filter_map(|r| match &r.source {
                ConnectionSource::Trade(key) => Some(key.clone()),
                _ => None,
            })
            .collect()
    }

    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        for i in 0..self.routes.len() {
            self.close_route(i);
            let source = self.routes[i].source.clone();
            let terminated = self
                .core
                .connection_status(&source)
                .is_ok_and(|s| s.state == ConnectionState::Closed);
            if !terminated {
                let _ = self
                    .core
                    .connection_input(&source, ConnectionInput::Terminated);
            }
            self.routes[i].phase = Phase::Idle;
        }
        if let Some(background) = &mut self.background {
            background.shutdown();
        }
        self.core.close();
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.close();
    }
}

enum Waited {
    More,
    Deadline,
    Woken,
}

fn spawned(background: &Background, task: AuthTask) -> AuthTask {
    let handle = background.handle.spawn(task);
    Box::pin(async move {
        handle
            .await
            .unwrap_or_else(|e| Err(Error::Connection(format!("授权任务异常结束：{e}"))))
    })
}

fn xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

const STATUS_URL: &str = "wss://trading-status.shinnytech.com/status";
pub(crate) const STATUS_LINK: LinkId = LinkId::new(u32::MAX);

#[derive(Clone, Debug)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

type HttpCallback = Box<dyn FnOnce(std::result::Result<HttpResponse, TransportError>) + Send>;

pub trait HttpExecutor: Send + Sync + std::fmt::Debug {
    fn execute(&self, request: HttpRequestSpec, auth: HandshakeAuth, done: HttpCallback);
}

#[derive(Debug)]
struct ReqwestExecutor {
    client: reqwest::Client,
    handle: tokio::runtime::Handle,
    permits: Arc<Semaphore>,
    max_bytes: usize,
}

impl HttpExecutor for ReqwestExecutor {
    fn execute(&self, request: HttpRequestSpec, auth: HandshakeAuth, done: HttpCallback) {
        let (client, permits, max_bytes) =
            (self.client.clone(), self.permits.clone(), self.max_bytes);
        self.handle.spawn(async move {
            let _permit = permits.acquire_owned().await;
            done(fetch(&client, request, auth, max_bytes).await);
        });
    }
}

async fn fetch(
    client: &reqwest::Client,
    request: HttpRequestSpec,
    auth: HandshakeAuth,
    max_bytes: usize,
) -> std::result::Result<HttpResponse, TransportError> {
    let failed = |e: reqwest::Error| {
        let kind = if e.is_timeout() {
            TransportErrorKind::Timeout
        } else if e.is_connect() {
            TransportErrorKind::Connect
        } else {
            TransportErrorKind::Io
        };
        TransportError::new(kind, e.without_url().to_string())
    };
    let mut builder = match request.method {
        HttpMethod::Get => client.get(&request.url),
        HttpMethod::Post => client.post(&request.url),
    }
    .timeout(request.timeout)
    .query(&request.query);
    if let Some(body) = request.json_body {
        builder = builder
            .header("Content-Type", "application/json")
            .body(body);
    }
    for (name, value) in auth.headers() {
        builder = builder.header(name, value.expose());
    }
    let mut response = builder.send().await.map_err(failed)?;
    let status = response.status().as_u16();
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(failed)? {
        if body.len() + chunk.len() > max_bytes {
            return Err(TransportError::new(
                TransportErrorKind::TooLarge,
                format!("HTTP 应答体超过 {max_bytes} 字节"),
            ));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(HttpResponse { status, body })
}

type HttpDone = Arc<std::sync::Mutex<Vec<(RequestId, Result<HttpResponse>)>>>;

type HttpAuthTask = Pin<Box<dyn Future<Output = Result<HandshakeAuth>> + Send>>;

impl Session {
    fn background(&mut self) -> Result<&Background> {
        Ok(match &mut self.background {
            Some(b) => b,
            b @ None => b.insert(Background::start()?),
        })
    }

    fn open_status_route(&mut self) -> Result<()> {
        if self.login.is_some()
            || !self.core.trading_status_needed()
            || self
                .routes
                .iter()
                .any(|r| r.source == ConnectionSource::TradingStatus)
        {
            return Ok(());
        }
        self.routes
            .push(Route::new(ConnectionSource::TradingStatus, STATUS_LINK));
        self.begin_attempt(self.routes.len() - 1, AccessReason::Initial)
    }

    fn http_auth_task(&self, with_auth: bool) -> HttpAuthTask {
        match (with_auth, &self.auth, &self.options.connect.auth) {
            (false, _, _) => Box::pin(std::future::ready(Ok(HandshakeAuth::none()))),
            (true, Some(session), _) => {
                let session = session.clone();
                Box::pin(async move { session.http_auth().await })
            }
            (true, None, AuthSource::Provider(provider)) => {
                let future = provider.authorize(AuthRequest {
                    service: ServiceKind::QueryHttp,
                    scope: AccessScope { account: None },
                    reason: AccessReason::Initial,
                });
                Box::pin(async move { future.await.map(|a| a.handshake) })
            }
            (true, None, _) => Box::pin(std::future::ready(Ok(HandshakeAuth::none()))),
        }
    }

    fn dispatch_http(&mut self) -> Result<()> {
        let specs = self.core.take_http_requests();
        if specs.is_empty() {
            return Ok(());
        }
        let (max_concurrent, max_bytes) = (
            self.options.max_concurrent_http,
            self.options.max_http_response_bytes,
        );
        let custom = self.options.http_executor.clone();
        let handle = self.background()?.handle.clone();
        let executor = match (&self.http, custom) {
            (Some(e), _) => e.clone(),
            (None, Some(e)) => e,
            (None, None) => Arc::new(ReqwestExecutor {
                client: reqwest::Client::new(),
                handle: handle.clone(),
                permits: Arc::new(Semaphore::new(max_concurrent)),
                max_bytes,
            }),
        };
        self.http = Some(executor.clone());
        for spec in specs {
            let id = spec.request;
            let auth = self.http_auth_task(spec.with_auth);
            let (done, waker, executor) =
                (self.http_done.clone(), self.waker.clone(), executor.clone());
            self.http_outstanding += 1;
            handle.spawn(async move {
                let push = move |result: Result<HttpResponse>| {
                    done.lock().expect("锁未被毒化").push((id, result));
                    waker.unpark();
                };
                match auth.await {
                    Ok(auth) => executor.execute(
                        spec,
                        auth,
                        Box::new(move |result| push(result.map_err(http_error))),
                    ),
                    Err(e) => push(Err(e)),
                }
            });
        }
        Ok(())
    }

    fn collect_http(&mut self) -> Result<()> {
        let done = std::mem::take(&mut *self.http_done.lock().expect("锁未被毒化"));
        self.http_outstanding -= done.len();
        for (id, result) in done {
            match result {
                Ok(response) => self
                    .core
                    .complete_http(id, response.status, &response.body)?,
                Err(e) => self.core.fail_http(id, e),
            }
        }
        Ok(())
    }
}

fn http_error(e: TransportError) -> Error {
    match e.kind {
        TransportErrorKind::TooLarge => Error::ResourceExhausted(e.message),
        TransportErrorKind::Timeout => Error::Timeout(e.message),
        _ => Error::Connection(e.message),
    }
}

const CACHE_MAGIC: &[u8; 8] = b"TQRSHIS1";
const CACHE_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryCacheFormat {
    Native,
    PythonCompat,
}

#[derive(Clone, Debug)]
pub struct HistoryCacheOptions {
    pub format: HistoryCacheFormat,
    pub dir: Option<std::path::PathBuf>,
    pub lock_timeout: Option<Duration>,
}

impl Default for HistoryCacheOptions {
    fn default() -> Self {
        Self {
            format: HistoryCacheFormat::Native,
            dir: None,
            lock_timeout: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct HistoryCache {
    format: HistoryCacheFormat,
    dir: std::path::PathBuf,
    lock_timeout: Option<Duration>,
}

struct Segment {
    start: i64,
    end: i64,
    path: std::path::PathBuf,
}

fn storage(what: impl std::fmt::Display) -> Error {
    Error::Storage(what.to_string())
}

fn data_cols(key: &SeriesKey) -> Vec<String> {
    match key {
        SeriesKey::Kline(_) => [
            "open", "high", "low", "close", "volume", "open_oi", "close_oi",
        ]
        .map(str::to_owned)
        .to_vec(),
        SeriesKey::Tick(k) => {
            let mut cols: Vec<String> = [
                "last_price",
                "highest",
                "lowest",
                "average",
                "volume",
                "amount",
                "open_interest",
            ]
            .map(str::to_owned)
            .to_vec();
            let levels = match k.symbol.exchange_id() {
                "SHFE" | "SSE" | "SZSE" => 5,
                _ => 1,
            };
            for i in 1..=levels {
                for x in ["bid_price", "bid_volume", "ask_price", "ask_volume"] {
                    cols.push(format!("{x}{i}"));
                }
            }
            cols
        }
    }
}

fn col_codes(key: &SeriesKey) -> Vec<usize> {
    let code = |name: &str| match key {
        SeriesKey::Kline(_) => Kline::field_from_name(name).map(|f| Kline::field_code(f) as usize),
        SeriesKey::Tick(_) => Tick::field_from_name(name).map(|f| Tick::field_code(f) as usize),
    };
    data_cols(key)
        .iter()
        .map(|c| code(c).expect("数据列都是行类型的字段"))
        .collect()
}

fn duration_of(key: &SeriesKey) -> i64 {
    match key {
        SeriesKey::Kline(k) => k.duration_ns,
        SeriesKey::Tick(_) => 0,
    }
}

fn schema_id(key: &SeriesKey) -> String {
    let kind = match key {
        SeriesKey::Kline(_) => "Kline",
        SeriesKey::Tick(_) => "Tick",
    };
    format!("{kind};{}", data_cols(key).join(","))
}

#[derive(Clone, Copy)]
struct Fnv(u64);

impl Fnv {
    fn new() -> Self {
        Fnv(0xcbf2_9ce4_8422_2325)
    }
    fn update(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

struct TempWriter {
    file: std::io::BufWriter<std::fs::File>,
    path: std::path::PathBuf,
    hash: Fnv,
    first: Option<i64>,
    last: i64,
    count_at: u64,
}

impl HistoryCache {
    pub fn open(options: HistoryCacheOptions) -> Result<Self> {
        let dir = match options.dir {
            Some(dir) => dir,
            None => {
                let home = std::env::home_dir().ok_or_else(|| storage("找不到用户主目录"))?;
                match options.format {
                    HistoryCacheFormat::Native => home.join(".tqsdk3").join("history_1"),
                    HistoryCacheFormat::PythonCompat => home.join(".tqsdk").join("data_series_1"),
                }
            }
        };
        std::fs::create_dir_all(&dir).map_err(|e| storage(format!("无法建立缓存目录：{e}")))?;
        Ok(Self {
            format: options.format,
            dir,
            lock_timeout: options.lock_timeout,
        })
    }

    fn stem(key: &SeriesKey) -> String {
        format!("{}.{}", key.symbol(), duration_of(key))
    }

    fn record_len(&self, key: &SeriesKey) -> usize {
        let extra = usize::from(self.format == HistoryCacheFormat::Native);
        8 * (2 + extra + data_cols(key).len())
    }

    fn lock(&self, key: &SeriesKey) -> Result<std::fs::File> {
        let path = self.dir.join(format!(".{}.lock", Self::stem(key)));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| storage(format!("无法打开锁文件：{e}")))?;
        let Some(timeout) = self.lock_timeout else {
            file.lock().map_err(|e| storage(format!("无法加锁：{e}")))?;
            return Ok(file);
        };
        let until = Instant::now() + timeout;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(std::fs::TryLockError::WouldBlock) if Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(std::fs::TryLockError::WouldBlock) => {
                    return Err(Error::Timeout(format!(
                        "{} 秒内没有取得缓存锁",
                        timeout.as_secs_f64()
                    )));
                }
                Err(std::fs::TryLockError::Error(e)) => {
                    return Err(storage(format!("无法加锁：{e}")));
                }
            }
        }
    }

    fn segments(&self, key: &SeriesKey) -> Result<Vec<Segment>> {
        let prefix = format!("{}.", Self::stem(key));
        let mut out = Vec::new();
        let entries =
            std::fs::read_dir(&self.dir).map_err(|e| storage(format!("无法读取缓存目录：{e}")))?;
        for entry in entries {
            let entry = entry.map_err(storage)?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let Some(rest) = name
                .strip_prefix(&prefix)
                .filter(|_| !name.contains("temp"))
            else {
                continue;
            };
            let ids: Vec<&str> = rest.rsplitn(2, '.').collect();
            let parsed = match ids.as_slice() {
                [end, start] => start.parse::<i64>().ok().zip(end.parse::<i64>().ok()),
                _ => None,
            };
            let Some((start, end)) = parsed.filter(|(s, e)| s < e) else {
                return Err(storage(format!("缓存文件名不符：{name}")));
            };
            out.push(Segment {
                start,
                end,
                path: entry.path(),
            });
        }
        out.sort_by_key(|s| (s.start, s.end));
        Ok(out)
    }

    fn load(&self, key: &SeriesKey, segment: &Segment) -> Result<Rows> {
        let bytes =
            std::fs::read(&segment.path).map_err(|e| storage(format!("无法读取缓存文件：{e}")))?;
        let bad = |why: &str| storage(format!("缓存文件 {} {why}", segment.path.display()));
        let body = match self.format {
            HistoryCacheFormat::PythonCompat => &bytes[..],
            HistoryCacheFormat::Native => {
                let header = native_header(key, segment.start);
                let fixed = header.len() + 8;
                if bytes.len() < fixed + 8 || !bytes.starts_with(&header[..8]) {
                    return Err(bad("的文件头不符"));
                }
                if bytes[..header.len()] != header[..] {
                    return Err(bad("的版本、schema、合约、周期或首行行号与预期不符"));
                }
                let count =
                    u64::from_le_bytes(bytes[header.len()..fixed].try_into().expect("8 字节"));
                if count != (segment.end - segment.start) as u64 {
                    return Err(bad("的行数与文件名不符"));
                }
                let (content, sum) = bytes.split_at(bytes.len() - 8);
                let mut hash = Fnv::new();
                hash.update(&content[..header.len()]);
                hash.update(&content[fixed..]);
                if sum != hash.0.to_le_bytes() {
                    return Err(bad("的校验和不符"));
                }
                &content[fixed..]
            }
        };
        let record = self.record_len(key);
        let rows = (segment.end - segment.start) as usize;
        if body.len() % record != 0 || body.len() / record != rows {
            return Err(bad("的长度与行数不符"));
        }
        let codes = col_codes(key);
        let kinds = crate::history::kinds(key);
        let mut out = Rows::new(kinds.len());
        let mut values: Vec<u64> = kinds.iter().map(|k| default_bits(*k)).collect();
        for (i, rec) in body.chunks_exact(record).enumerate() {
            let word =
                |n: usize| u64::from_ne_bytes(rec[n * 8..n * 8 + 8].try_into().expect("8 字节"));
            let id = word(0) as i64;
            if id != segment.start + i as i64 {
                return Err(bad("的行号与文件名不符"));
            }
            values
                .iter_mut()
                .zip(kinds)
                .for_each(|(v, k)| *v = default_bits(*k));
            let mut valid;
            match self.format {
                HistoryCacheFormat::Native => {
                    valid = word(1);
                    values[DATETIME] = word(2);
                    for (n, code) in codes.iter().enumerate() {
                        values[*code] = word(3 + n);
                    }
                }
                HistoryCacheFormat::PythonCompat => {
                    valid = 1 << DATETIME;
                    values[DATETIME] = word(1);
                    for (n, code) in codes.iter().enumerate() {
                        let v = f64::from_bits(word(2 + n));
                        if v.is_nan() {
                            continue;
                        }
                        valid |= 1 << code;
                        values[*code] = match kinds[*code] {
                            ColumnKind::I64(_) => v as i64 as u64,
                            ColumnKind::F64(_) => v.to_bits(),
                        };
                    }
                }
            }
            out.push(id, valid, &values);
        }
        Ok(out)
    }

    fn time_range(key: &SeriesKey, rows: &Rows) -> (i64, i64) {
        let dt = |i: usize| rows.cell(i, DATETIME) as i64;
        let step = match duration_of(key) {
            0 => 100,
            d => d,
        };
        (dt(0), dt(rows.len() - 1) + step)
    }

    fn load_all(&self, key: &SeriesKey) -> Result<Vec<(Segment, Rows)>> {
        self.segments(key)?
            .into_iter()
            .map(|s| {
                let rows = self.load(key, &s)?;
                Ok((s, rows))
            })
            .collect()
    }

    pub fn coverage(&self, symbol: &Symbol, duration_ns: i64) -> Result<RangeSet> {
        let key = crate::history::series_key(symbol, duration_ns);
        let _lock = self.lock(&key)?;
        self.planning_coverage(&key)
    }

    fn planning_coverage(&self, key: &SeriesKey) -> Result<RangeSet> {
        let mut ranges: Vec<(i64, i64)> = self
            .load_all(key)?
            .iter()
            .map(|(_, rows)| Self::time_range(key, rows))
            .collect();
        if let Some(last) = ranges.last_mut() {
            last.1 -= duration_of(key);
            if last.0 == last.1 {
                ranges.pop();
            }
        }
        RangeSet::from_sorted(ranges).map_err(|_| storage("缓存的各段时间范围不是升序、不相交的"))
    }

    pub fn read<T: SeriesSchema>(&self, request: &HistoryRequest) -> Result<HistorySlice<T>> {
        let key = request.key();
        if matches!(key, SeriesKey::Tick(_)) != (T::NAME == "Tick") {
            return invalid(format!("请求的行类型不是 {}", T::NAME));
        }
        let _lock = self.lock(&key)?;
        self.read_locked(&key, request).map(HistorySlice::new)
    }

    fn read_locked(&self, key: &SeriesKey, request: &HistoryRequest) -> Result<Rows> {
        let segments = self.load_all(key)?;
        let ranges: Vec<(i64, i64)> = segments
            .iter()
            .map(|(_, rows)| Self::time_range(key, rows))
            .collect();
        let covered = RangeSet::from_sorted(ranges.clone())
            .map_err(|_| storage("缓存的各段时间范围不是升序、不相交的"))?;
        let wanted = RangeSet::from_sorted(vec![(request.start_ns, request.end_ns)])?;
        let target = wanted.intersection(&covered);
        let empty = Rows::new(crate::history::kinds(key).len());
        let (start, end) = match target.ranges() {
            [] => return Ok(empty),
            [one] => *one,
            _ => return Err(storage("请求的时间范围跨过了缓存的多个段")),
        };
        let (_, rows) = ranges
            .iter()
            .zip(&segments)
            .find(|((s, e), _)| *s <= start && end <= *e)
            .map(|(_, seg)| seg)
            .expect("交集落在某一段里");
        let dt = |i: usize| rows.cell(i, DATETIME) as i64;
        let first = (0..rows.len())
            .rev()
            .find(|i| dt(*i) <= start)
            .expect("首行不晚于段的起点");
        let last = (0..rows.len())
            .rev()
            .find(|i| dt(*i) < end)
            .expect("末行早于段的终点");
        let mut out = empty;
        out.extend(rows, first..last + 1);
        Ok(out)
    }

    fn temp(&self, key: &SeriesKey) -> Result<TempWriter> {
        let path = self.dir.join(format!("{}.temp", Self::stem(key)));
        let file =
            std::fs::File::create(&path).map_err(|e| storage(format!("无法建立临时文件：{e}")))?;
        Ok(TempWriter {
            file: std::io::BufWriter::new(file),
            path,
            hash: Fnv::new(),
            first: None,
            last: 0,
            count_at: 0,
        })
    }

    fn write_rows(&self, key: &SeriesKey, writer: &mut TempWriter, rows: &Rows) -> Result<()> {
        use std::io::Write;
        let codes = col_codes(key);
        let kinds = crate::history::kinds(key);
        let mut buf = Vec::with_capacity(self.record_len(key) * rows.len());
        for i in 0..rows.len() {
            let id = rows.id(i);
            if writer.first.is_none() {
                writer.first = Some(id);
                if self.format == HistoryCacheFormat::Native {
                    let header = native_header(key, id);
                    writer.hash.update(&header);
                    writer.file.write_all(&header).map_err(storage)?;
                    writer.count_at = header.len() as u64;
                    writer
                        .file
                        .write_all(&0u64.to_le_bytes())
                        .map_err(storage)?;
                }
            }
            writer.last = id;
            let valid = rows.valid(i);
            buf.extend_from_slice(&id.to_ne_bytes());
            match self.format {
                HistoryCacheFormat::Native => {
                    buf.extend_from_slice(&valid.to_ne_bytes());
                    buf.extend_from_slice(&rows.cell(i, DATETIME).to_ne_bytes());
                    for code in &codes {
                        buf.extend_from_slice(&rows.cell(i, *code).to_ne_bytes());
                    }
                }
                HistoryCacheFormat::PythonCompat => {
                    buf.extend_from_slice(&rows.cell(i, DATETIME).to_ne_bytes());
                    for code in &codes {
                        let bits = rows.cell(i, *code);
                        let v = match (valid & (1 << code) != 0, kinds[*code]) {
                            (false, _) => f64::NAN,
                            (true, ColumnKind::I64(_)) => bits as i64 as f64,
                            (true, ColumnKind::F64(_)) => f64::from_bits(bits),
                        };
                        buf.extend_from_slice(&v.to_ne_bytes());
                    }
                }
            }
        }
        writer.hash.update(&buf);
        writer
            .file
            .write_all(&buf)
            .map_err(|e| storage(format!("写缓存失败：{e}")))
    }

    fn finish_temp(&self, key: &SeriesKey, mut writer: TempWriter) -> Result<()> {
        use std::io::Write;
        let Some(first) = writer.first else {
            drop(writer.file);
            return std::fs::remove_file(&writer.path).map_err(storage);
        };
        if self.format == HistoryCacheFormat::Native {
            use std::io::{Seek, SeekFrom};
            let sum = writer.hash.0.to_le_bytes();
            writer.file.write_all(&sum).map_err(storage)?;
            let rows = (writer.last + 1 - first) as u64;
            writer
                .file
                .seek(SeekFrom::Start(writer.count_at))
                .map_err(storage)?;
            writer
                .file
                .write_all(&rows.to_le_bytes())
                .map_err(storage)?;
        }
        writer.file.flush().map_err(storage)?;
        let target = self
            .dir
            .join(format!("{}.{first}.{}", Self::stem(key), writer.last + 1));
        std::fs::rename(&writer.path, target).map_err(|e| storage(format!("无法改名缓存段：{e}")))
    }

    fn discard_temp(writer: TempWriter) {
        drop(writer.file);
        let _ = std::fs::remove_file(&writer.path);
    }

    fn merge(&self, key: &SeriesKey) -> Result<()> {
        let segments = self.segments(key)?;
        let n = segments.len();
        let mut groups: Vec<Vec<(usize, i64)>> = Vec::new();
        for (i, s) in segments.iter().enumerate() {
            let rows = s.end - s.start;
            let Some(prev) = i.checked_sub(1).map(|p| &segments[p]) else {
                groups.push(vec![(i, rows)]);
                continue;
            };
            let last = groups.last_mut().expect("已有一组");
            if prev.end == s.start {
                last.push((i, rows));
            } else if i == n - 1 && prev.end - 1 == s.start {
                last.last_mut().expect("非空").1 -= 1;
                last.push((i, rows));
            } else if prev.end <= s.start {
                groups.push(vec![(i, rows)]);
            } else {
                return Err(storage("缓存段的行号区间重叠"));
            }
        }
        for group in groups.into_iter().filter(|g| g.len() > 1) {
            let mut writer = self.temp(key)?;
            for (i, rows) in &group {
                let loaded = self.load(key, &segments[*i])?;
                let mut part = Rows::new(crate::history::kinds(key).len());
                part.extend(&loaded, 0..*rows as usize);
                self.write_rows(key, &mut writer, &part)?;
            }
            self.finish_temp(key, writer)?;
            for (i, _) in &group {
                std::fs::remove_file(&segments[*i].path).map_err(storage)?;
            }
        }
        Ok(())
    }
}

fn native_header(key: &SeriesKey, first_id: i64) -> Vec<u8> {
    let mut h = CACHE_MAGIC.to_vec();
    h.extend_from_slice(&CACHE_VERSION.to_le_bytes());
    for text in [schema_id(key), key.symbol().to_string()] {
        h.extend_from_slice(&(text.len() as u32).to_le_bytes());
        h.extend_from_slice(text.as_bytes());
    }
    h.extend_from_slice(&duration_of(key).to_le_bytes());
    h.extend_from_slice(&first_id.to_le_bytes());
    h
}

struct CachedJob {
    cache: HistoryCache,
    request: HistoryRequest,
    lock: Option<std::fs::File>,
    gaps: VecDeque<(i64, i64)>,
    current: Option<(RequestId, TempWriter)>,
    outcome: Option<Result<()>>,
}

impl Session {
    pub fn begin_cached_history(
        &mut self,
        cache: &HistoryCache,
        request: HistoryRequest,
    ) -> Result<RequestId> {
        self.core.ensure_open()?;
        let id = self.core.requests.alloc();
        self.cached.insert(
            id,
            CachedJob {
                cache: cache.clone(),
                request,
                lock: None,
                gaps: VecDeque::new(),
                current: None,
                outcome: None,
            },
        );
        self.advance_cached();
        Ok(id)
    }

    pub fn cached_history_state(&self, id: RequestId) -> Option<crate::query::RequestState> {
        use crate::query::RequestState;
        self.cached.get(&id).map(|j| match &j.outcome {
            None => RequestState::Pending,
            Some(Ok(())) => RequestState::Ready,
            Some(Err(_)) => RequestState::Failed,
        })
    }

    pub fn cancel_cached_history(&mut self, id: RequestId) {
        let Some(job) = self.cached.remove(&id) else {
            return;
        };
        if let Some((request, writer)) = job.current {
            self.core.release_request(request);
            HistoryCache::discard_temp(writer);
        }
    }

    pub fn take_cached_history<T: SeriesSchema>(
        &mut self,
        cache: &HistoryCache,
        id: RequestId,
    ) -> Result<HistorySlice<T>> {
        let job = self
            .cached
            .get(&id)
            .ok_or_else(|| Error::InvalidRequest(format!("请求 {id:?} 不存在或已取走")))?;
        if matches!(job.request.key(), SeriesKey::Tick(_)) != (T::NAME == "Tick") {
            return invalid(format!("请求的行类型不是 {}", T::NAME));
        }
        match &job.outcome {
            None => return invalid(format!("请求 {id:?} 尚未完成")),
            Some(Err(_)) => {
                let job = self.cached.remove(&id).expect("上面已确认");
                return Err(job.outcome.expect("上面已确认").expect_err("上面已确认"));
            }
            Some(Ok(())) => {}
        }
        let job = self.cached.remove(&id).expect("上面已确认");
        let rows = cache.read_locked(&job.request.key(), &job.request);
        drop(job);
        rows.map(HistorySlice::new)
    }

    fn advance_cached(&mut self) {
        let ids: Vec<RequestId> = self.cached.keys().copied().collect();
        for id in ids {
            let result = self.advance_job(id);
            let job = self.cached.get_mut(&id).expect("上面取出");
            if let Err(e) = result {
                job.outcome = Some(Err(e));
                job.lock = None;
            }
        }
    }

    fn advance_job(&mut self, id: RequestId) -> Result<()> {
        let busy = |cached: &HashMap<RequestId, CachedJob>, key: &SeriesKey| {
            cached
                .iter()
                .any(|(other, j)| *other != id && j.lock.is_some() && j.request.key() == *key)
        };
        let job = &self.cached[&id];
        if job.outcome.is_some() {
            return Ok(());
        }
        let key = job.request.key();
        if job.lock.is_none() {
            if busy(&self.cached, &key) {
                return Ok(());
            }
            let job = self.cached.get_mut(&id).expect("存在");
            job.lock = Some(job.cache.lock(&key)?);
            let wanted = RangeSet::from_sorted(vec![(job.request.start_ns, job.request.end_ns)])?;
            let covered = job.cache.planning_coverage(&key)?;
            job.gaps = wanted
                .difference(&covered)
                .ranges()
                .iter()
                .copied()
                .collect();
        }
        loop {
            let job = self.cached.get_mut(&id).expect("存在");
            let Some((request, mut writer)) = job.current.take() else {
                let Some((start, end)) = job.gaps.pop_front() else {
                    job.cache.merge(&key)?;
                    job.outcome = Some(Ok(()));
                    return Ok(());
                };
                let gap = HistoryRequest {
                    start_ns: start,
                    end_ns: end,
                    ..job.request.clone()
                };
                let cache = job.cache.clone();
                let request = self.core.begin_history(gap)?;
                let writer = match cache.temp(&key) {
                    Ok(w) => w,
                    Err(e) => {
                        self.core.release_request(request);
                        return Err(e);
                    }
                };
                self.cached.get_mut(&id).expect("存在").current = Some((request, writer));
                return Ok(());
            };
            let cache = job.cache.clone();
            match self.drain_pages(&cache, &key, request, &mut writer) {
                Err(e) => {
                    HistoryCache::discard_temp(writer);
                    return Err(e);
                }
                Ok(false) => {
                    self.cached.get_mut(&id).expect("存在").current = Some((request, writer));
                    return Ok(());
                }
                Ok(true) => cache.finish_temp(&key, writer)?,
            }
        }
    }

    fn drain_pages(
        &mut self,
        cache: &HistoryCache,
        key: &SeriesKey,
        request: RequestId,
        writer: &mut TempWriter,
    ) -> Result<bool> {
        if let Some(rows) = self.core.take_history_rows(request)? {
            cache.write_rows(key, writer, &rows)?;
            self.cached_progress += 1;
        }
        let state = self.core.request_status(request).map(|s| s.state);
        if state != Some(crate::query::RequestState::Ready) {
            return Ok(false);
        }
        let rows = self.core.take_history_all(request)?;
        cache.write_rows(key, writer, &rows)?;
        Ok(true)
    }
}

#[derive(Debug)]
pub struct FixtureHttpExecutor {
    steps: std::sync::Mutex<Vec<serde_json::Value>>,
    endpoints: crate::query::HttpEndpoints,
    base: std::path::PathBuf,
}

impl FixtureHttpExecutor {
    pub fn new(
        steps: &[serde_json::Value],
        endpoints: crate::query::HttpEndpoints,
        base: std::path::PathBuf,
    ) -> Self {
        Self {
            steps: std::sync::Mutex::new(steps.to_vec()),
            endpoints,
            base,
        }
    }

    fn placeholder(&self, url: &str) -> &'static str {
        let e = &self.endpoints;
        match url {
            u if u == e.settlement => "$settlement",
            u if u == e.ranking => "$ranking",
            u if u == e.edb => "$edb",
            u if u == e.holidays => "$holidays",
            u if u == e.continuous_table => "$cont_table",
            u if u == e.stock_dividend => "$stock_dividend",
            _ => "",
        }
    }

    fn matches(&self, step: &serde_json::Value, request: &HttpRequestSpec) -> bool {
        let m = &step["match"];
        let method = match request.method {
            HttpMethod::Get => "GET",
            HttpMethod::Post => "POST",
        };
        let query: serde_json::Map<String, serde_json::Value> = request
            .query
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
            .collect();
        let json = request
            .json_body
            .as_deref()
            .and_then(|b| serde_json::from_str::<serde_json::Value>(b).ok());
        m["method"] == method
            && m["url"] == self.placeholder(&request.url)
            && m.get("query")
                .is_none_or(|q| *q == serde_json::Value::Object(query))
            && m.get("json").is_none_or(|j| Some(j) == json.as_ref())
    }

    fn reply(
        &self,
        request: &HttpRequestSpec,
    ) -> std::result::Result<HttpResponse, TransportError> {
        let mut steps = self.steps.lock().expect("锁未被毒化");
        let ordered = steps.iter().position(|s| s["unordered"] != true);
        let at = steps
            .iter()
            .enumerate()
            .find(|(i, s)| {
                (s["unordered"] == true || Some(*i) == ordered) && self.matches(s, request)
            })
            .map(|(i, _)| i)
            .ok_or_else(|| {
                TransportError::new(
                    TransportErrorKind::Protocol,
                    "fixture 没有预期这条 HTTP 请求",
                )
            })?;
        let step = steps.remove(at);
        let reply = &step["reply"];
        if let Some(error) = reply["error"].as_str() {
            return Err(TransportError::new(TransportErrorKind::Connect, error));
        }
        let path = self
            .base
            .join(reply["body_file"].as_str().unwrap_or_default());
        let body = std::fs::read(&path)
            .map_err(|e| TransportError::new(TransportErrorKind::Io, e.to_string()))?;
        Ok(HttpResponse {
            status: reply["status"].as_u64().unwrap_or(200) as u16,
            body,
        })
    }
}

impl HttpExecutor for FixtureHttpExecutor {
    fn execute(&self, request: HttpRequestSpec, _auth: HandshakeAuth, done: HttpCallback) {
        done(self.reply(&request));
    }
}

impl Session {
    pub fn run_http(
        &mut self,
        query: crate::query::HttpQuery,
        timeout: Duration,
    ) -> Result<RequestId> {
        let id = self.core.begin_http(query)?;
        *self.waker.thread.lock().expect("锁未被毒化") = Some(std::thread::current());
        self.dispatch_http()?;
        let until = Instant::now() + timeout;
        loop {
            self.collect_http()?;
            let pending = self
                .core
                .request_status(id)
                .is_some_and(|s| s.state == crate::query::RequestState::Pending);
            if !pending {
                return Ok(id);
            }
            let now = Instant::now();
            if now >= until {
                self.core.cancel_request(id)?;
                return Err(Error::Timeout("HTTP 请求超时".into()));
            }
            std::thread::park_timeout(until - now);
        }
    }
}
