use std::{collections::BTreeMap, sync::Arc};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use mu_core::{
    api::Request as ApiRequest,
    controller::Controller,
    error::{Error, Result},
    model::*,
};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::{
    auth::{Access, Auth, secret},
    mcp::Server,
};

type Tickets = Arc<Mutex<BTreeMap<String, (String, Id, u64)>>>;

const BODY_LIMIT: usize = 32 * 1024 * 1024;

#[derive(Clone)]
pub struct App {
    pub controller: Controller,
    pub auth: Auth,
    pub origin: String,
    tickets: Tickets,
}

pub struct ApiError(pub Error);
impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self(error)
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self.0 {
            Error::Invalid(_) | Error::Json(_) => StatusCode::BAD_REQUEST,
            Error::Unsupported(_) => StatusCode::UNPROCESSABLE_ENTITY,
            Error::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Error::Denied(_) => StatusCode::FORBIDDEN,
            Error::Conflict(_) => StatusCode::CONFLICT,
            Error::NotFound(_) => StatusCode::NOT_FOUND,
            Error::Timeout(_) => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(json!({"code":self.0.code(),"error":self.0.to_string()})),
        )
            .into_response()
    }
}

impl App {
    pub fn new(controller: Controller, auth: Auth, origin: String) -> Self {
        Self {
            controller,
            auth,
            origin,
            tickets: Arc::default(),
        }
    }

    pub fn router(self, expose_capabilities: bool, shutdown: CancellationToken) -> Router {
        let controller = self.controller.clone();
        let mut config = StreamableHttpServerConfig::default()
            .with_cancellation_token(shutdown)
            .with_max_request_body_bytes(BODY_LIMIT)
            .with_allowed_origins([self.origin.clone()]);
        if let Ok(url) = reqwest::Url::parse(&self.origin)
            && let Some(host) = url.host_str()
        {
            config.allowed_hosts.push(host.to_owned());
        }
        let service = StreamableHttpService::new(
            move || {
                Ok(Server {
                    controller: controller.clone(),
                    expose_capabilities,
                })
            },
            Arc::new(LocalSessionManager::default()),
            config,
        );
        let protected = Router::new()
            .route("/api", post(api))
            .nest_service("/mcp", service)
            .route("/artifacts/{id}", get(artifact))
            .route("/views/{id}/ticket", post(ticket))
            .route("/views/{id}/api", post(view_api))
            .route("/views/{id}/files/{*file}", get(view_file))
            .route("/views/{id}/artifacts/{artifact}", get(view_artifact))
            .route_layer(middleware::from_fn_with_state(self.clone(), authenticate));
        protected
            .route("/views/{id}/enter", get(enter))
            .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
            .with_state(self)
    }

    async fn view_artifact_allowed(&self, view: &View, id: Id) -> Result<()> {
        if view.assets.values().any(|asset| *asset == id) {
            return Ok(());
        }
        let artifact = self
            .controller
            .store()
            .get::<Artifact>(&id.to_string())
            .await?;
        let operation = artifact.operation.ok_or_else(|| {
            Error::Denied("artifact is not attached to this view's operation".into())
        })?;
        self.operation_allowed(view, operation).await
    }

    async fn operation_allowed(&self, view: &View, id: Id) -> Result<()> {
        let operation = self
            .controller
            .store()
            .get::<Operation>(&id.to_string())
            .await?;
        let owner = self
            .controller
            .store()
            .get::<Operation>(&view.operation.to_string())
            .await?;
        if operation.root != owner.root {
            return Err(Error::Denied("operation is outside this view".into()));
        }
        Ok(())
    }

    async fn view_request_allowed(&self, view: &View, request: &ApiRequest) -> Result<()> {
        match request {
            ApiRequest::Operation { id }
            | ApiRequest::OperationFamily { id }
            | ApiRequest::OperationVerify { id, .. }
            | ApiRequest::Wait { id, .. }
            | ApiRequest::Cancel { id } => self.operation_allowed(view, *id).await,
            ApiRequest::Events {
                operation: Some(id),
                ..
            } => self.operation_allowed(view, *id).await,
            ApiRequest::Observe { machine, .. } if view.machines.contains(machine) => Ok(()),
            ApiRequest::ObserveWait { condition, .. }
                if view.machines.contains(&condition.machine) =>
            {
                Ok(())
            }
            ApiRequest::Invoke { definition, .. } if view.controls.contains(definition) => Ok(()),
            ApiRequest::DefinitionGet { reference } if view.controls.contains(reference) => Ok(()),
            ApiRequest::ArtifactGet { id, .. } => self.view_artifact_allowed(view, *id).await,
            _ => Err(Error::Denied(
                "method is outside this view's declared access".into(),
            )),
        }
    }
}

async fn authenticate(State(app): State<App>, mut request: Request, next: Next) -> Response {
    let path = request.uri().path().to_owned();
    let headers = request.headers().clone();
    let checked: Result<Access> = async {
        if let Some(origin) = headers.get(header::ORIGIN)
            && origin.to_str().ok() != Some(app.origin.as_str())
        {
            return Err(Error::Denied("origin is not allowed".into()));
        }
        let bearer = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "));
        let cookie = headers
            .get(header::COOKIE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                value
                    .split(';')
                    .find_map(|part| part.trim().strip_prefix("mu_view="))
            });
        let token = bearer
            .or_else(|| path.starts_with("/views/").then_some(cookie).flatten())
            .ok_or_else(|| Error::Denied("authentication is required".into()))?;
        let mut access = app.auth.verify(token).await?;
        if access.principal.session.is_some() {
            access.principal.execution = headers
                .get("x-machine-use-execution")
                .map(|value| {
                    let value = value
                        .to_str()
                        .map_err(|_| Error::Invalid("execution header is not text".into()))?;
                    Id::parse_str(value)
                        .map_err(|_| Error::Invalid("execution header must be a UUID".into()))
                })
                .transpose()?;
        }
        if let Some(view) = access.view
            && !path.starts_with(&format!("/views/{view}/"))
        {
            return Err(Error::Denied(
                "view credentials cannot access the controller API".into(),
            ));
        }
        Ok(access)
    }
    .await;
    match checked {
        Ok(access) => {
            request.extensions_mut().insert(access);
            next.run(request).await
        }
        Err(error) => {
            // Closing a connection with unread request bytes resets it, and Windows then
            // discards this response before the client reads it.
            let _ = axum::body::to_bytes(request.into_body(), BODY_LIMIT).await;
            ApiError(error).into_response()
        }
    }
}

async fn api(
    State(app): State<App>,
    axum::Extension(access): axum::Extension<Access>,
    Json(request): Json<ApiRequest>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    Ok(Json(
        json!({"value":app.controller.call(&access.principal,request).await?}),
    ))
}

async fn artifact_response(app: &App, id: Id, html: bool) -> Result<Response> {
    let (artifact, path) = app.controller.store().artifact_path(id).await?;
    let mime = HeaderValue::from_str(&artifact.mime)
        .map_err(|_| Error::Invalid("invalid artifact MIME type".into()))?;
    let stream = tokio_util::io::ReaderStream::new(tokio::fs::File::open(path).await?);
    let mut response = Response::new(Body::from_stream(stream));
    response.headers_mut().insert(header::CONTENT_TYPE, mime);
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=31536000, immutable"),
    );
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    if html {
        response.headers_mut().insert(header::CONTENT_SECURITY_POLICY,HeaderValue::from_static("default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"));
    }
    Ok(response)
}

async fn artifact(
    State(app): State<App>,
    Path(id): Path<Id>,
) -> std::result::Result<Response, ApiError> {
    Ok(artifact_response(&app, id, false).await?)
}

async fn ticket(
    State(app): State<App>,
    Path(id): Path<Id>,
    axum::Extension(access): axum::Extension<Access>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    if access.view.is_some() {
        return Err(Error::Denied("view access cannot issue tickets".into()).into());
    }
    let _ = app.controller.store().get::<View>(&id.to_string()).await?;
    let token = app
        .auth
        .issue(Access {
            principal: Principal {
                actor: access.principal.actor,
                operator: false,
                session: None,
                execution: None,
            },
            view: Some(id),
            expires_at: Some(now() + 3600000),
        })
        .await;
    let ticket = secret();
    let mut tickets = app.tickets.lock().await;
    tickets.retain(|_, (_, _, expires)| *expires > now());
    tickets.insert(ticket.clone(), (token, id, now() + 60000));
    Ok(Json(
        json!({"url":format!("{}/views/{id}/enter?ticket={ticket}",app.origin)}),
    ))
}

#[derive(Deserialize)]
struct TicketQuery {
    ticket: String,
}

async fn enter(
    State(app): State<App>,
    Path(id): Path<Id>,
    Query(query): Query<TicketQuery>,
) -> std::result::Result<Response, ApiError> {
    let (token, view, expires) = app
        .tickets
        .lock()
        .await
        .remove(&query.ticket)
        .ok_or_else(|| Error::Denied("ticket is invalid or already used".into()))?;
    if id != view || expires <= now() {
        return Err(Error::Denied("ticket is invalid or expired".into()).into());
    }
    let cookie = format!(
        "mu_view={token}; HttpOnly; SameSite=Strict; Path=/views/{id}/; Max-Age=3600{}",
        if app.origin.starts_with("https://") {
            "; Secure"
        } else {
            ""
        }
    );
    let mut response =
        axum::response::Redirect::to(&format!("/views/{id}/files/index.html")).into_response();
    response.headers_mut().insert(
        header::SET_COOKIE,
        HeaderValue::from_str(&cookie).map_err(|_| Error::Backend("invalid cookie".into()))?,
    );
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

async fn view_api(
    State(app): State<App>,
    Path(id): Path<Id>,
    axum::Extension(access): axum::Extension<Access>,
    Json(request): Json<ApiRequest>,
) -> std::result::Result<Json<serde_json::Value>, ApiError> {
    let view = app.controller.store().get::<View>(&id.to_string()).await?;
    app.view_request_allowed(&view, &request).await?;
    Ok(Json(
        json!({"value":app.controller.call(&access.principal,request).await?}),
    ))
}

async fn view_file(
    State(app): State<App>,
    Path((id, file)): Path<(Id, String)>,
) -> std::result::Result<Response, ApiError> {
    let view = app.controller.store().get::<View>(&id.to_string()).await?;
    let artifact = view
        .assets
        .get(&file)
        .ok_or_else(|| Error::NotFound("view file".into()))?;
    Ok(artifact_response(&app, *artifact, true).await?)
}

async fn view_artifact(
    State(app): State<App>,
    Path((id, artifact)): Path<(Id, Id)>,
) -> std::result::Result<Response, ApiError> {
    let view = app.controller.store().get::<View>(&id.to_string()).await?;
    app.view_artifact_allowed(&view, artifact).await?;
    Ok(artifact_response(&app, artifact, false).await?)
}

pub fn bearer_headers(token: &str) -> anyhow::Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        format!("Bearer {}", token.trim()).parse()?,
    );
    Ok(headers)
}
