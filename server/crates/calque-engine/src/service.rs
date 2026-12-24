use std::{
    collections::BTreeSet,
    future::Future as _,
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock,
    },
    task::{Context, Poll},
    time::Duration,
};

use axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{header, HeaderValue, Method, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Router,
};
use http_body::{Body as _, Frame, SizeHint};
use pin_project_lite::pin_project;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::Sleep,
};
use tower::ServiceExt as _;

use crate::{
    limits::REQUEST_BODY_BOUND, AllowedOrigin, ArtifactService, HttpBinding, LocalBackend,
    LocalMutationBackend, LocalSourceHealth, MovingBackend, OperationErrorClass, OperationsMetrics,
};

type DependencyProbe = Arc<dyn Fn() -> Result<(), OperationErrorClass> + Send + Sync>;

const ALLOWED_REQUEST_HEADERS: &[&str] = &[
    "accept-encoding",
    "authorization",
    "content-type",
    "x-calque-artifact-profile",
];

/// Distinct refused values logged per kind. A flood of different values stops
/// at this bound, after one line saying so.
const MAX_LOGGED_REFUSALS: usize = 32;
/// Characters of a refused value that are kept and logged.
const MAX_LOGGED_VALUE_CHARS: usize = 100;

const HOST_REFUSAL_BODY: &str = "Host not served by this calque\n";
const ORIGIN_REFUSAL_BODY: &str = "Origin not allowed\n";

/// The refused values of one kind already logged, bounded in count and size.
#[derive(Default)]
struct RefusedValues {
    seen: Mutex<(BTreeSet<String>, bool)>,
}

enum Refusal {
    First,
    Repeated,
    FirstBeyondTheBound,
}

impl RefusedValues {
    fn note(&self, value: &str) -> Refusal {
        let value: String = value.chars().take(MAX_LOGGED_VALUE_CHARS).collect();
        let (seen, capped) = &mut *self
            .seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if seen.contains(&value) {
            Refusal::Repeated
        } else if seen.len() < MAX_LOGGED_REFUSALS {
            seen.insert(value);
            Refusal::First
        } else if std::mem::replace(capped, true) {
            Refusal::Repeated
        } else {
            Refusal::FirstBeyondTheBound
        }
    }
}

/// How a refused `Host` or `Origin` is received: the value as text, with
/// anything that is not printable escaped.
fn received(value: Option<&HeaderValue>) -> String {
    match value {
        Some(value) => format!(
            "\"{}\"",
            String::from_utf8_lossy(value.as_bytes())
                .chars()
                .take(MAX_LOGGED_VALUE_CHARS)
                .flat_map(char::escape_debug)
                .collect::<String>()
        ),
        None => "missing".to_owned(),
    }
}

#[derive(Clone, Default)]
struct RefusedRequests {
    hosts: Arc<RefusedValues>,
    origins: Arc<RefusedValues>,
}

impl RefusedRequests {
    fn host(&self, request: &Request, binding: &HttpBinding, flag: &str) {
        let value = request.headers().get(header::HOST);
        let received = received(value);
        match self.hosts.note(&received) {
            Refusal::First => tracing::warn!(
                "refused a request whose Host is {received}: this listener answers only Host \"{}\". \
                 Send that Host, or, with calque serve, set {flag} to the Host your proxy forwards",
                binding.expected_host()
            ),
            Refusal::Repeated => {}
            Refusal::FirstBeyondTheBound => tracing::warn!(
                "refused requests with more than {MAX_LOGGED_REFUSALS} different Host values; \
                 further ones are refused without a log line"
            ),
        }
    }

    fn origin(&self, request: &Request, allowed: &BTreeSet<String>) {
        let received = received(request.headers().get(header::ORIGIN));
        match self.origins.note(&received) {
            Refusal::First => tracing::warn!(
                "refused a request from Origin {received}: it is not an allowed origin ({}). \
                 Add the page's origin, as scheme://host[:port] with no path, with --allow-origin",
                allowed
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            Refusal::Repeated => {}
            Refusal::FirstBeyondTheBound => tracing::warn!(
                "refused requests with more than {MAX_LOGGED_REFUSALS} different Origin values; \
                 further ones are refused without a log line"
            ),
        }
    }
}

#[derive(Clone)]
struct LocalHttpPolicy {
    binding: HttpBinding,
    origins: Arc<BTreeSet<String>>,
    refused: RefusedRequests,
    request_permits: Arc<Semaphore>,
    body_bound: Duration,
}

#[derive(Clone)]
struct MetricsPolicy {
    binding: HttpBinding,
    refused: RefusedRequests,
}

pin_project! {
    struct RequestPermitBody {
        #[pin]
        inner: Body,
        permit: Option<OwnedSemaphorePermit>,
    }
}

impl http_body::Body for RequestPermitBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let mut this = self.project();
        let result = this.inner.as_mut().poll_frame(context);
        let finished = matches!(&result, Poll::Ready(None | Some(Err(_))));
        if finished {
            this.permit.take();
        }
        result
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

pin_project! {
    /// A request body whose read fails once it has waited out `bound`,
    /// counted from its first read, and that sets `expired` when it does.
    struct BoundedRequestBody {
        #[pin]
        inner: Body,
        bound: Duration,
        deadline: Option<Pin<Box<Sleep>>>,
        expired: Arc<AtomicBool>,
    }
}

impl http_body::Body for BoundedRequestBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        let bound = *this.bound;
        let deadline = this
            .deadline
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(bound)));
        let polled = this.inner.poll_frame(context);
        if polled.is_ready() || deadline.as_mut().poll(context).is_pending() {
            return polled;
        }
        this.expired.store(true, Ordering::Relaxed);
        Poll::Ready(Some(Err(axum::Error::new(io::Error::new(
            io::ErrorKind::TimedOut,
            "the request body did not arrive within its bound",
        )))))
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// Every application route, the mutation route included, inside one protection
/// layer. `/metrics` is not among them: it is served only by
/// [`metrics_router`], on a listener of its own.
#[allow(clippy::too_many_arguments)]
pub fn local_router(
    backend: LocalBackend,
    mutations: LocalMutationBackend,
    artifacts: ArtifactService,
    health: LocalSourceHealth,
    metrics: OperationsMetrics,
    binding: HttpBinding,
    origins: impl IntoIterator<Item = AllowedOrigin>,
    max_inflight_requests: usize,
) -> Router {
    protect_local_router(
        generation_routes(
            backend,
            &mutations,
            MountedWrites::Commands,
            artifacts,
            health,
            metrics,
        ),
        binding,
        origins,
        max_inflight_requests,
        REQUEST_BODY_BOUND,
    )
}

/// The routes of the schema generation a source serves, swapped as it moves.
/// A request goes to the routes current when it arrives; one in
/// flight on routes swapped out finishes on them.
#[derive(Clone)]
pub struct GenerationRoutes {
    current: Arc<RwLock<Router>>,
}

impl GenerationRoutes {
    pub fn new(routes: Router) -> Self {
        Self {
            current: Arc::new(RwLock::new(routes)),
        }
    }

    pub fn replace(&self, routes: Router) {
        *self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = routes;
    }

    fn current(&self) -> Router {
        self.current
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Whether a deployment mounts the mutation route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountedWrites {
    /// It advertises no `crud` command.
    None,
    Commands,
}

/// One generation's application routes, with the mutation route when the
/// deployment mounts a command, and the catch-up route always. While
/// the runtime's replication session is not connected, the bootstrap answers
/// `503 INTERNAL_RETRYABLE`, which the client asks again for, artifact objects
/// are served, and every other `/v1/` route answers an empty `503`.
pub fn generation_routes(
    backend: LocalBackend,
    mutations: &LocalMutationBackend,
    writes: MountedWrites,
    artifacts: ArtifactService,
    health: LocalSourceHealth,
    metrics: OperationsMetrics,
) -> Router {
    let mut routes = application_router(backend, artifacts, health.clone(), metrics);
    routes = routes.merge(mutation_http::catch_up_router(mutations.catch_up()));
    if writes == MountedWrites::Commands {
        routes = routes.merge(mutation_http::router(mutations.clone()));
    }
    routes.layer(middleware::from_fn_with_state(health, refuse_unconnected))
}

async fn refuse_unconnected(
    axum::extract::State(health): axum::extract::State<LocalSourceHealth>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path();
    if !path.starts_with("/v1/")
        || path.starts_with(crate::artifacts::ARTIFACT_OBJECTS_PREFIX)
        || health.is_connected()
    {
        return next.run(request).await;
    }
    let bootstrap = path == bootstrap_http::BOOTSTRAP_PATH;
    // A socket closed with request bytes unread is reset, and the client never reads the answer.
    let body = request.into_body();
    let drained = body.size_hint().lower() <= mutation_http::MAX_REQUEST_BYTES as u64
        && axum::body::to_bytes(body, mutation_http::MAX_REQUEST_BYTES)
            .await
            .is_ok();
    let mut response = if bootstrap {
        bootstrap_http::unavailable_response()
    } else {
        empty_response(StatusCode::SERVICE_UNAVAILABLE)
    };
    if !drained {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

/// The routes served while no schema generation is: the bootstrap, change and
/// mutation routes, the catch-up one included, answer as [`MovingBackend`] says, every other `/v1/` route
/// `503`, `/readyz` `503` and `/healthz` `204`.
pub fn moving_routes(backend: MovingBackend) -> Router {
    Router::new()
        .route(
            "/healthz",
            get(|| async { empty_response(StatusCode::NO_CONTENT) }),
        )
        .route(
            "/readyz",
            get(|| async { empty_response(StatusCode::SERVICE_UNAVAILABLE) }),
        )
        .merge(bootstrap_http::router(backend.clone()))
        .merge(change_http::router(backend.clone()))
        .merge(mutation_http::router(backend.clone()))
        .merge(mutation_http::catch_up_router(backend))
        .fallback(|request: Request| async move {
            if request.uri().path().starts_with("/v1/") {
                empty_response(StatusCode::SERVICE_UNAVAILABLE)
            } else {
                empty_response(StatusCode::NOT_FOUND)
            }
        })
}

/// The routes `routes` holds when each request arrives, inside one protection
/// layer, for a process whose source moves between schema generations.
pub fn switched_local_router(
    routes: GenerationRoutes,
    binding: HttpBinding,
    origins: impl IntoIterator<Item = AllowedOrigin>,
    max_inflight_requests: usize,
) -> Router {
    let dispatch = Router::new().fallback(move |request: Request| {
        let current = routes.current();
        async move {
            let Ok(response): Result<Response, std::convert::Infallible> =
                current.oneshot(request).await;
            response
        }
    });
    protect_local_router(
        dispatch,
        binding,
        origins,
        max_inflight_requests,
        REQUEST_BODY_BOUND,
    )
}

fn application_router(
    backend: LocalBackend,
    artifacts: ArtifactService,
    health: LocalSourceHealth,
    metrics: OperationsMetrics,
) -> Router {
    let dependency_backend = backend.clone();
    let dependency_probe: DependencyProbe =
        Arc::new(move || dependency_backend.probe_operational_dependencies());
    control_router(health, metrics, dependency_probe)
        .merge(bootstrap_http::router(backend.clone()))
        .merge(change_http::router(backend.clone()))
        .merge(crate::revocation::router(backend.clone()))
        .merge(crate::tenants::router(backend))
        .merge(artifacts.router())
}

fn control_router(
    health: LocalSourceHealth,
    metrics: OperationsMetrics,
    dependency_probe: DependencyProbe,
) -> Router {
    Router::new()
        .route(
            "/healthz",
            get(|| async { empty_response(StatusCode::NO_CONTENT) }),
        )
        .route(
            "/readyz",
            get(move || {
                let health = health.clone();
                let metrics = metrics.clone();
                let dependency_probe = Arc::clone(&dependency_probe);
                async move {
                    if !health.is_current() {
                        metrics.record_error(OperationErrorClass::Cdc);
                        return empty_response(StatusCode::SERVICE_UNAVAILABLE);
                    }
                    let result = tokio::task::spawn_blocking(move || dependency_probe()).await;
                    match result {
                        Ok(Ok(())) => empty_response(StatusCode::NO_CONTENT),
                        Ok(Err(class)) => {
                            metrics.record_error(class);
                            empty_response(StatusCode::SERVICE_UNAVAILABLE)
                        }
                        Err(_) => {
                            metrics.record_error(OperationErrorClass::Internal);
                            empty_response(StatusCode::SERVICE_UNAVAILABLE)
                        }
                    }
                }
            }),
        )
}

/// The metrics listener's routes: `/metrics` and nothing else, answering only
/// the `Host` its own binding expects, with 421 for any other. A process
/// that is given no metrics listener serves no scrape at all, because the
/// application listener has no such route.
pub fn metrics_router(metrics: OperationsMetrics, binding: HttpBinding) -> Router {
    Router::new()
        .route(
            "/metrics",
            get(move || {
                let metrics = metrics.clone();
                async move { metrics_response(&metrics) }
            }),
        )
        .layer(middleware::from_fn_with_state(
            MetricsPolicy {
                binding,
                refused: RefusedRequests::default(),
            },
            enforce_metrics_host,
        ))
        .layer(middleware::map_response(declare_nosniff))
}

async fn enforce_metrics_host(
    axum::extract::State(policy): axum::extract::State<MetricsPolicy>,
    request: Request,
    next: Next,
) -> Response {
    if !has_expected_host(&request, &policy.binding) {
        policy
            .refused
            .host(&request, &policy.binding, "--metrics-expected-host");
        return text_response(StatusCode::MISDIRECTED_REQUEST, HOST_REFUSAL_BODY);
    }
    next.run(request).await
}

fn has_expected_host(request: &Request, binding: &HttpBinding) -> bool {
    request
        .headers()
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| binding.validate_host_header(value).is_ok())
}

fn protect_local_router(
    router: Router,
    binding: HttpBinding,
    origins: impl IntoIterator<Item = AllowedOrigin>,
    max_inflight_requests: usize,
    body_bound: Duration,
) -> Router {
    let policy = LocalHttpPolicy {
        binding,
        origins: Arc::new(
            origins
                .into_iter()
                .map(|origin| origin.as_str().to_owned())
                .collect(),
        ),
        refused: RefusedRequests::default(),
        request_permits: Arc::new(Semaphore::new(max_inflight_requests)),
        body_bound,
    };
    router
        .layer(middleware::from_fn_with_state(
            policy,
            enforce_local_request,
        ))
        .layer(middleware::map_response(declare_nosniff))
}

/// Calque can be served under the application's own origin, where a response
/// a browser sniffed as HTML would run as the application's page. Every
/// response declares `nosniff`, including axum's own `404` and `405` and the
/// routes that set no headers of their own.
async fn declare_nosniff(mut response: Response) -> Response {
    response
        .headers_mut()
        .entry("x-content-type-options")
        .or_insert(HeaderValue::from_static("nosniff"));
    response
}

async fn enforce_local_request(
    axum::extract::State(policy): axum::extract::State<LocalHttpPolicy>,
    request: Request,
    next: Next,
) -> Response {
    if !has_expected_host(&request, &policy.binding) {
        policy
            .refused
            .host(&request, &policy.binding, "--expected-host");
        return text_response(StatusCode::MISDIRECTED_REQUEST, HOST_REFUSAL_BODY);
    }
    let origin = match request.headers().get(header::ORIGIN) {
        Some(value) => match value.to_str() {
            Ok(value) if policy.origins.contains(value) => Some(value.to_owned()),
            _ => {
                policy.refused.origin(&request, &policy.origins);
                return text_response(StatusCode::FORBIDDEN, ORIGIN_REFUSAL_BODY);
            }
        },
        None => None,
    };

    let Ok(request_permit) = policy.request_permits.clone().try_acquire_owned() else {
        let response = overloaded_response();
        return match origin {
            Some(origin) => cors_response(response, &origin, false),
            None => response,
        };
    };

    let preflight = request.method() == Method::OPTIONS;
    let response = if preflight {
        let Some(origin) = origin.as_deref() else {
            return hold_request_permit(empty_response(StatusCode::FORBIDDEN), request_permit);
        };
        if !valid_preflight(&request) {
            empty_response(StatusCode::FORBIDDEN)
        } else {
            cors_response(empty_response(StatusCode::NO_CONTENT), origin, true)
        }
    } else {
        run_with_bounded_body(request, next, policy.body_bound).await
    };
    let response = match (origin, preflight) {
        (Some(_), true) => response,
        (Some(origin), false) => cors_response(response, &origin, false),
        (None, _) => response,
    };
    hold_request_permit(response, request_permit)
}

/// Runs `request` with its body read under `bound`. A request whose body did
/// not arrive within it is answered `408`, whatever its route made of the
/// failed read, and its connection is closed, as the rest of its body is never
/// read.
async fn run_with_bounded_body(request: Request, next: Next, bound: Duration) -> Response {
    let expired = Arc::new(AtomicBool::new(false));
    let request = request.map(|inner| {
        Body::new(BoundedRequestBody {
            inner,
            bound,
            deadline: None,
            expired: expired.clone(),
        })
    });
    let response = next.run(request).await;
    if !expired.load(Ordering::Relaxed) {
        return response;
    }
    let mut response = empty_response(StatusCode::REQUEST_TIMEOUT);
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

/// Holds `permit` until the body ends. An open change stream holds one of the
/// backend's open streams instead, so its request permit ends as it opens.
fn hold_request_permit(response: Response, permit: OwnedSemaphorePermit) -> Response {
    if response.body().is_end_stream()
        || response
            .extensions()
            .get::<change_http::OpenChangeStream>()
            .is_some()
    {
        drop(permit);
        return response;
    }
    let (parts, inner) = response.into_parts();
    Response::from_parts(
        parts,
        Body::new(RequestPermitBody {
            inner,
            permit: Some(permit),
        }),
    )
}

fn valid_preflight(request: &Request) -> bool {
    let method = request
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_METHOD)
        .and_then(|value| value.to_str().ok());
    if !matches!(method, Some("GET" | "POST")) {
        return false;
    }
    request
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
        .and_then(|value| value.to_str().ok())
        .is_none_or(|headers| {
            headers.split(',').all(|name| {
                let name = name.trim();
                !name.is_empty()
                    && ALLOWED_REQUEST_HEADERS
                        .iter()
                        .any(|allowed| name.eq_ignore_ascii_case(allowed))
            })
        })
}

fn cors_response(mut response: Response, origin: &str, preflight: bool) -> Response {
    let Ok(origin) = HeaderValue::from_str(origin) else {
        return empty_response(StatusCode::FORBIDDEN);
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static(
            "Content-Encoding, Content-Length, Content-Type, Retry-After, X-Calque-Registers-Writes",
        ),
    );
    if preflight {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST"),
        );
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static(
                "Accept-Encoding, Authorization, Content-Type, X-Calque-Artifact-Profile",
            ),
        );
        // Chrome's cap, two hours. A cached preflight admits nothing new:
        // enforce_local_request checks every request's Origin against the
        // allow list, preflighted or not, and a header outside the cached
        // list preflights again.
        headers.insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from_static("7200"),
        );
    }
    response
}

fn text_response(status: StatusCode, body: &'static str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-content-type-options", "nosniff")
        .header("referrer-policy", "no-referrer")
        .body(Body::from(body))
        .expect("static local response")
}

fn empty_response(status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-content-type-options", "nosniff")
        .header("referrer-policy", "no-referrer")
        .body(Body::empty())
        .expect("static local response")
}

fn overloaded_response() -> Response {
    let mut response = empty_response(StatusCode::SERVICE_UNAVAILABLE);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

fn metrics_response(metrics: &OperationsMetrics) -> Response {
    match metrics.encode() {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )
            .header(header::CACHE_CONTROL, "no-store")
            .header("x-content-type-options", "nosniff")
            .header("referrer-policy", "no-referrer")
            .body(Body::from(body))
            .expect("static metrics response"),
        Err(_) => empty_response(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DEFAULT_MAX_INFLIGHT_REQUESTS;
    use std::{convert::Infallible, time::Duration};

    use axum::body::to_bytes;
    use tower::ServiceExt;

    struct PendingBody;

    struct FinalFrameThenPending {
        emitted: bool,
    }

    impl http_body::Body for PendingBody {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            Poll::Pending
        }
    }

    impl http_body::Body for FinalFrameThenPending {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _context: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            if self.emitted {
                Poll::Pending
            } else {
                self.emitted = true;
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"last-frame")))))
            }
        }

        fn is_end_stream(&self) -> bool {
            self.emitted
        }
    }

    /// The protection layer over `router` with its `/v1/` routes refused
    /// while `health` is not connected, as [`generation_routes`] refuses them.
    fn protect_local_router(
        router: Router,
        health: LocalSourceHealth,
        binding: HttpBinding,
        origins: impl IntoIterator<Item = AllowedOrigin>,
        max_inflight_requests: usize,
    ) -> Router {
        super::protect_local_router(
            router.layer(middleware::from_fn_with_state(health, refuse_unconnected)),
            binding,
            origins,
            max_inflight_requests,
            REQUEST_BODY_BOUND,
        )
    }

    fn router(healthy: bool) -> Router {
        router_with_probe(healthy, Arc::new(|| Ok(())))
    }

    fn router_with_probe(healthy: bool, dependency_probe: DependencyProbe) -> Router {
        let metrics = OperationsMetrics::new();
        protect_local_router(
            control_router(
                LocalSourceHealth::for_test(healthy),
                metrics,
                dependency_probe,
            ),
            LocalSourceHealth::for_test(healthy),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        )
    }

    fn request(path: &str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri(path)
            .header(header::HOST, "127.0.0.1:8787")
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn readiness_fails_closed_when_cdc_is_unhealthy() {
        let response = router(false).oneshot(request("/readyz")).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let response = router(true).oneshot(request("/readyz")).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);

        let response = router(false)
            .oneshot({
                let mut request = request("/v1/bootstrap");
                request.headers_mut().insert(
                    header::ORIGIN,
                    HeaderValue::from_static("http://127.0.0.1:5173"),
                );
                request
            })
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static("http://127.0.0.1:5173"))
        );
        // The client asks again for a bootstrap answered with this code.
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], "INTERNAL_RETRYABLE");

        let response = router(false).oneshot(request("/v1/changes")).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        // An artifact object is served without the replication session: the
        // control router has no `/v1/` routes, so the gate let it through to
        // the 404 behind it.
        let response = router(false)
            .oneshot(request("/v1/artifact-objects/sha256:00"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    /// Served under the application's origin, an answer a browser read as
    /// HTML would run as the application's page: every answer, whichever
    /// layer or route made it, declares `nosniff`, and none is HTML.
    #[tokio::test]
    async fn every_answer_declares_nosniff_and_none_is_html() {
        let routes = control_router(
            LocalSourceHealth::for_test(true),
            OperationsMetrics::new(),
            Arc::new(|| Ok(())),
        )
        // A route that sets no header of its own, as the fence and tenant
        // routes answer.
        .route(
            "/v1/bare",
            get(|| async { axum::Json(serde_json::json!({ "code": "BARE" })) }),
        );
        let app = protect_local_router(
            routes,
            LocalSourceHealth::for_test(true),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );
        let host = "127.0.0.1:8787";
        let allowed = Some("http://127.0.0.1:5173");
        let cases = [
            (Method::GET, "/v1/bare", host, None, StatusCode::OK),
            (Method::GET, "/readyz", host, None, StatusCode::NO_CONTENT),
            (Method::GET, "/nowhere", host, None, StatusCode::NOT_FOUND),
            (
                Method::POST,
                "/readyz",
                host,
                None,
                StatusCode::METHOD_NOT_ALLOWED,
            ),
            (
                Method::GET,
                "/readyz",
                "localhost:8787",
                None,
                StatusCode::MISDIRECTED_REQUEST,
            ),
            (
                Method::GET,
                "/readyz",
                host,
                Some("https://elsewhere.example"),
                StatusCode::FORBIDDEN,
            ),
            (
                Method::OPTIONS,
                "/v1/bare",
                host,
                allowed,
                StatusCode::NO_CONTENT,
            ),
            (Method::GET, "/v1/bare", host, allowed, StatusCode::OK),
        ];
        for (method, path, host, origin, status) in cases {
            let mut request = axum::http::Request::builder()
                .method(method.clone())
                .uri(path)
                .header(header::HOST, host);
            if let Some(origin) = origin {
                request = request.header(header::ORIGIN, origin);
            }
            if method == Method::OPTIONS {
                request = request.header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST");
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), status, "{method} {path} from {origin:?}");
            assert_declares_nosniff_and_is_not_html(
                &response,
                &format!("{method} {path} from {origin:?}"),
            );
        }
        // The metrics listener is never on the application's origin, but it
        // declares the same, its own 404 and 405 included.
        let cases = [
            (Method::GET, "/metrics", "127.0.0.1:8788", StatusCode::OK),
            (
                Method::GET,
                "/nowhere",
                "127.0.0.1:8788",
                StatusCode::NOT_FOUND,
            ),
            (
                Method::POST,
                "/metrics",
                "127.0.0.1:8788",
                StatusCode::METHOD_NOT_ALLOWED,
            ),
            (
                Method::GET,
                "/metrics",
                "localhost:8788",
                StatusCode::MISDIRECTED_REQUEST,
            ),
        ];
        for (method, path, host, status) in cases {
            let response = metrics_listener()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method.clone())
                        .uri(path)
                        .header(header::HOST, host)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                status,
                "metrics {method} {path} at {host}"
            );
            assert_declares_nosniff_and_is_not_html(
                &response,
                &format!("metrics {method} {path} at {host}"),
            );
        }
        // Through the entry point `calque serve` and `calque dev` use, with
        // the routes between generations swapped in.
        let token = crate::SecretToken::generate().unwrap();
        let routes = GenerationRoutes::new(moving_routes(MovingBackend::new(
            crate::LocalCredentialPolicy::DevelopmentSharedBearer {
                token: *token.as_bytes(),
                principal: authz::Principal::new(
                    crate::LOCAL_DEVELOPMENT_SUBJECT,
                    std::collections::BTreeMap::new(),
                )
                .unwrap(),
            },
            1,
            crate::BetweenGenerations::Preparing,
        )));
        let switched = switched_local_router(
            routes,
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );
        for (path, status) in [
            ("/healthz", StatusCode::NO_CONTENT),
            ("/readyz", StatusCode::SERVICE_UNAVAILABLE),
            ("/v1/tenants", StatusCode::SERVICE_UNAVAILABLE),
            ("/elsewhere", StatusCode::NOT_FOUND),
        ] {
            let response = switched.clone().oneshot(request(path)).await.unwrap();
            assert_eq!(response.status(), status, "switched {path}");
            assert_declares_nosniff_and_is_not_html(&response, &format!("switched {path}"));
        }
    }

    fn assert_declares_nosniff_and_is_not_html(response: &Response, label: &str) {
        assert_eq!(
            response.headers().get("x-content-type-options"),
            Some(&HeaderValue::from_static("nosniff")),
            "{label}"
        );
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_ascii_lowercase());
        assert!(
            !content_type.as_deref().unwrap_or_default().contains("html"),
            "{label} answered {content_type:?}"
        );
    }

    async fn refused_over_tcp(declared: usize, body: &[u8]) -> (bool, String) {
        use std::future::IntoFuture as _;
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(axum::serve(listener, router(false)).into_future());
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(
                format!(
                    "POST /v1/bootstrap HTTP/1.1\r\nhost: 127.0.0.1:8787\r\n\
                     content-length: {declared}\r\nconnection: close\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut first = [0_u8; 1];
        let answered_early =
            tokio::time::timeout(Duration::from_millis(200), stream.peek(&mut first))
                .await
                .is_ok();
        if stream.write_all(body).await.is_err() {
            return (answered_early, String::new());
        }
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        (answered_early, String::from_utf8_lossy(&raw).into_owned())
    }

    #[tokio::test]
    async fn a_refusal_reads_the_request_body_so_the_connection_is_answered_not_reset() {
        let (answered_early, response) = refused_over_tcp(2, b"{}").await;
        assert!(!answered_early, "answered before the body arrived");
        assert!(response.starts_with("HTTP/1.1 503 "), "{response}");
        assert!(response.contains("INTERNAL_RETRYABLE"), "{response}");

        let (answered_early, response) =
            refused_over_tcp(mutation_http::MAX_REQUEST_BYTES + 1, b"").await;
        assert!(answered_early, "waited for a body past the bound");
        assert!(response.starts_with("HTTP/1.1 503 "), "{response}");
        assert!(response.contains("connection: close"), "{response}");
    }

    /// Admits every bearer and plans or writes nothing: a body that does not
    /// arrive is refused before either is asked.
    #[derive(Clone)]
    struct NeverAsked;

    impl mutation_http::MutationHttpBackend for NeverAsked {
        async fn admit(
            &self,
            _: &mutation_http::BearerToken,
        ) -> Result<(), mutation_http::MutationHttpError> {
            Ok(())
        }

        async fn execute(
            &self,
            _: mutation_http::BearerToken,
            _: sync_protocol::mutation::MutationBatchRequest,
        ) -> Result<sync_protocol::mutation::MutationBatchResponse, mutation_http::MutationHttpError>
        {
            Err(mutation_http::MutationHttpError::Unavailable)
        }
    }

    impl bootstrap_http::BootstrapHttpBackend for NeverAsked {
        async fn execute(
            &self,
            _: bootstrap_http::BearerToken,
            _: bootstrap_http::BootstrapHttpRequest,
        ) -> Result<bootstrap_api::BootstrapPlan, bootstrap_http::BootstrapHttpError> {
            Err(bootstrap_http::BootstrapHttpError::Unavailable)
        }
    }

    /// The protection layer over the control routes and `routes`, refused
    /// while unhealthy as [`generation_routes`] refuses them, with one request
    /// in flight at a time and request bodies read under `bound`.
    fn with_body_bound(routes: Router, healthy: bool, bound: Duration) -> Router {
        let health = LocalSourceHealth::for_test(healthy);
        super::protect_local_router(
            control_router(
                health.clone(),
                OperationsMetrics::new(),
                Arc::new(|| Ok(())),
            )
            .merge(routes)
            .layer(middleware::from_fn_with_state(health, refuse_unconnected)),
            HttpBinding::loopback(8787).unwrap(),
            std::iter::empty(),
            1,
            bound,
        )
    }

    async fn served_over_tcp(router: Router) -> u16 {
        use std::future::IntoFuture as _;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(axum::serve(listener, router).into_future());
        port
    }

    async fn status_of(port: u16, path: &str) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nhost: 127.0.0.1:8787\r\nconnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).await.unwrap();
        answer.lines().next().unwrap_or_default().to_owned()
    }

    /// Sends `head`, then one byte of the body it declares every `pace`, and
    /// returns what the server answered once it closed or reset the
    /// connection, and when, or `None` if it has done neither after `wait`.
    async fn trickled_body(
        port: u16,
        head: String,
        pace: Duration,
        wait: Duration,
    ) -> Option<(String, std::time::Instant)> {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (mut reader, mut writer) = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap()
            .into_split();
        writer.write_all(head.as_bytes()).await.unwrap();
        let trickle = async {
            loop {
                tokio::time::sleep(pace).await;
                if writer.write_all(b"x").await.is_err() {
                    break;
                }
            }
            std::future::pending::<()>().await;
        };
        let mut answer = Vec::new();
        let read = async {
            match reader.read_to_end(&mut answer).await {
                Ok(_) => {}
                // A peer that closes with bytes it never read resets instead.
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
            }
        };
        // Read first, so no byte is written after the answer is in.
        let answered = tokio::time::timeout(wait, async {
            tokio::select! {
                biased;
                () = read => {}
                () = trickle => unreachable!(),
            }
        })
        .await;
        answered.ok().map(|()| {
            (
                String::from_utf8_lossy(&answer).into_owned(),
                std::time::Instant::now(),
            )
        })
    }

    /// A body that has not arrived whole within the bound is answered 408 and
    /// its connection closed, however steadily its bytes trickle in, on the
    /// mutation and bootstrap routes and on the refusal a source that is not
    /// connected answers with; until then it holds its request's permit, and
    /// then gives it back.
    #[tokio::test]
    async fn a_body_that_does_not_arrive_within_the_bound_is_answered_408_and_gives_back_its_permit(
    ) {
        let bound = Duration::from_millis(1500);
        let routes = || mutation_http::router(NeverAsked).merge(bootstrap_http::router(NeverAsked));
        let mut cases = Vec::new();
        for (connected, path) in [
            (true, "/v1/mutations"),
            (true, bootstrap_http::BOOTSTRAP_PATH),
            (false, "/v1/mutations"),
            (false, bootstrap_http::BOOTSTRAP_PATH),
        ] {
            let port = served_over_tcp(with_body_bound(routes(), connected, bound)).await;
            cases.push(tokio::spawn(async move {
                let head = format!(
                    "POST {path} HTTP/1.1\r\nhost: 127.0.0.1:8787\r\n\
                     authorization: Bearer token\r\ncontent-length: 4096\r\n\r\n"
                );
                let started = std::time::Instant::now();
                let slow = tokio::spawn(trickled_body(port, head, bound / 8, 10 * bound));
                tokio::time::timeout(10 * bound, async {
                    while !status_of(port, "/healthz")
                        .await
                        .starts_with("HTTP/1.1 503 ")
                    {
                        assert!(
                            !slow.is_finished(),
                            "{path} does not hold its permit while its body arrives"
                        );
                        tokio::time::sleep(bound / 100).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{path} never took its permit"));
                let (answer, closed) = slow
                    .await
                    .unwrap()
                    .unwrap_or_else(|| panic!("{path} still reads its body"));
                assert!(answer.starts_with("HTTP/1.1 408 "), "{path}: {answer}");
                assert!(answer.contains("connection: close"), "{path}: {answer}");
                assert!(closed - started >= bound, "{path}");
                assert!(
                    status_of(port, "/healthz")
                        .await
                        .starts_with("HTTP/1.1 204 "),
                    "{path} did not give back its permit"
                );
            }));
        }
        for case in cases {
            case.await.unwrap();
        }
    }

    /// Opens every stream with no batch and sends it the batches the test
    /// gives it.
    #[derive(Clone)]
    struct HeldStream(Arc<Mutex<Option<tokio::sync::mpsc::Receiver<Vec<Bytes>>>>>);

    impl change_http::ChangeHttpBackend for HeldStream {
        async fn execute(
            &self,
            _: change_api::IncomingChangeRequest,
        ) -> Result<change_api::ChangeBatch, change_api::ChangeBatchError> {
            Err(change_api::ChangeBatchError::InvalidLimits)
        }

        async fn execute_stream(
            &self,
            _: change_api::IncomingChangeRequest,
        ) -> Result<change_http::ChangeStream, change_api::ChangeBatchError> {
            Ok(change_http::ChangeStream {
                first: None,
                rest: self.0.lock().unwrap().take(),
                registers_writes: false,
            })
        }
    }

    /// The body bound ends with the request's body: a change stream sends its
    /// batches for as long as it stays open.
    #[tokio::test]
    async fn an_open_change_stream_outlasts_the_body_bound() {
        use prost::Message as _;
        use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _};

        let bound = Duration::from_millis(500);
        let (send, batches) = tokio::sync::mpsc::channel(1);
        let port = served_over_tcp(with_body_bound(
            change_http::router(HeldStream(Arc::new(Mutex::new(Some(batches))))),
            true,
            bound,
        ))
        .await;
        let request = sync_protocol::change::ChangeRequest {
            protocol_version: 1,
            from_cursor_exclusive: Some(sync_protocol::change::Cursor {
                token: b"cursor".to_vec(),
            }),
            tables: vec![sync_protocol::change::TableSubscription {
                table_id: "table-1".to_owned(),
                shard_snapshot_cursor: None,
            }],
            authorization_scope_token: b"scope".to_vec(),
            max_batch_bytes: 1024 * 1024,
            max_transactions: 100,
            long_poll_timeout_ms: 30_000,
            client_instance_id: "client-1".to_owned(),
            device_id: "device-1".to_owned(),
            plan_id: "plan-1".to_owned(),
            stream: true,
            ..Default::default()
        }
        .encode_to_vec();
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        stream
            .write_all(
                format!(
                    "POST /v1/changes HTTP/1.1\r\nhost: 127.0.0.1:8787\r\n\
                     connection: close\r\n\
                     content-type: application/vnd.calque.change.v1+protobuf\r\n\
                     content-length: {}\r\n\r\n",
                    request.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stream.write_all(&request).await.unwrap();
        let mut stream = tokio::io::BufReader::new(stream);
        let mut head = String::new();
        tokio::time::timeout(10 * bound, async {
            while !head.ends_with("\r\n\r\n") {
                let read = stream.read_line(&mut head).await.unwrap();
                assert_ne!(read, 0, "closed after {head}");
            }
        })
        .await
        .expect("no head");
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");

        tokio::time::sleep(3 * bound).await;
        send.send(vec![Bytes::from_static(b"later-batch")])
            .await
            .unwrap();
        drop(send);
        let mut rest = Vec::new();
        tokio::time::timeout(10 * bound, stream.read_to_end(&mut rest))
            .await
            .expect("the stream ends once its batches do")
            .unwrap();
        let rest = String::from_utf8_lossy(&rest);
        assert!(rest.contains("later-batch"), "{rest}");
        assert!(rest.ends_with("0\r\n\r\n"), "{rest}");
    }

    /// A source whose last CDC cycle did not catch up is behind: not ready,
    /// but its application requests still reach the routes, which serve the
    /// canonical log at its own cursor.
    #[tokio::test]
    async fn a_source_that_is_behind_is_unready_but_still_served() {
        let router = || {
            protect_local_router(
                control_router(
                    LocalSourceHealth::behind_for_test(),
                    OperationsMetrics::new(),
                    Arc::new(|| Ok(())),
                ),
                LocalSourceHealth::behind_for_test(),
                HttpBinding::loopback(8787).unwrap(),
                [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
                DEFAULT_MAX_INFLIGHT_REQUESTS,
            )
        };
        let response = router().oneshot(request("/readyz")).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        // The control router has no `/v1/` routes, so a request the gate lets
        // through is answered 404 by the router behind it.
        let response = router().oneshot(request("/v1/bootstrap")).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn readiness_fails_closed_when_a_durable_dependency_is_unavailable() {
        let response =
            router_with_probe(true, Arc::new(|| Err(OperationErrorClass::ArtifactCatalog)))
                .oneshot(request("/readyz"))
                .await
                .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    /// The application listener has no scrape: `/metrics` is answered like
    /// any path it does not route.
    #[tokio::test]
    async fn the_application_router_serves_no_metrics() {
        let response = router(true).oneshot(request("/metrics")).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    fn metrics_listener() -> Router {
        metrics_router(
            OperationsMetrics::new(),
            HttpBinding::loopback(8788).unwrap(),
        )
    }

    fn metrics_request(path: &str, host: &'static str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri(path)
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn metrics_uses_openmetrics_content_type_and_eof() {
        let response = metrics_listener()
            .oneshot(metrics_request("/metrics", "127.0.0.1:8788"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static(
                "application/openmetrics-text; version=1.0.0; charset=utf-8"
            ))
        );
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(body.ends_with(b"# EOF\n"));
    }

    /// The metrics listener answers its own binding's `Host` and no other,
    /// the application listener's included, and routes nothing but the
    /// scrape.
    #[tokio::test]
    async fn the_metrics_listener_answers_only_its_own_host_and_only_the_scrape() {
        for host in ["127.0.0.1:8787", "localhost:8788", "127.0.0.1"] {
            let response = metrics_listener()
                .oneshot(metrics_request("/metrics", host))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::MISDIRECTED_REQUEST, "{host}");
        }
        let no_host = axum::http::Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            metrics_listener().oneshot(no_host).await.unwrap().status(),
            StatusCode::MISDIRECTED_REQUEST
        );
        for path in ["/healthz", "/readyz", "/v1/bootstrap"] {
            let response = metrics_listener()
                .oneshot(metrics_request(path, "127.0.0.1:8788"))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        }
    }

    #[tokio::test]
    async fn host_and_origin_are_exactly_allowlisted() {
        let wrong_host = axum::http::Request::builder()
            .uri("/healthz")
            .header(header::HOST, "localhost:8787")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            router(true).oneshot(wrong_host).await.unwrap().status(),
            StatusCode::MISDIRECTED_REQUEST
        );

        let mut wrong_origin = request("/healthz");
        wrong_origin.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://localhost:5173"),
        );
        assert_eq!(
            router(true).oneshot(wrong_origin).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;

        fn make_writer(&'a self) -> Captured {
            self.clone()
        }
    }

    impl Captured {
        fn lines(&self) -> Vec<String> {
            String::from_utf8(self.0.lock().unwrap().clone())
                .unwrap()
                .lines()
                .map(str::to_owned)
                .collect()
        }
    }

    /// Logs on this thread, which a current-thread test runtime shares with
    /// the middleware it drives, until the guard drops.
    fn capture_logs() -> (Captured, tracing::subscriber::DefaultGuard) {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(captured.clone())
            .with_ansi(false)
            .finish();
        (captured, tracing::subscriber::set_default(subscriber))
    }

    async fn body_text(response: Response) -> String {
        String::from_utf8(to_bytes(response.into_body(), 4096).await.unwrap().to_vec()).unwrap()
    }

    fn from_host(host: &str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .uri("/healthz")
            .header(header::HOST, host)
            .body(Body::empty())
            .unwrap()
    }

    fn from_origin(origin: &str) -> axum::http::Request<Body> {
        let mut request = request("/healthz");
        request
            .headers_mut()
            .insert(header::ORIGIN, HeaderValue::from_str(origin).unwrap());
        request
    }

    #[tokio::test]
    async fn a_refused_host_or_origin_gets_a_short_text_body_that_hides_the_allow_list() {
        let (_logs, _guard) = capture_logs();
        let host = router(true)
            .oneshot(from_host("evil.example"))
            .await
            .unwrap();
        assert_eq!(host.status(), StatusCode::MISDIRECTED_REQUEST);
        assert_eq!(
            host.headers().get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        assert_eq!(body_text(host).await, "Host not served by this calque\n");

        let origin = router(true)
            .oneshot(from_origin("https://evil.example"))
            .await
            .unwrap();
        assert_eq!(origin.status(), StatusCode::FORBIDDEN);
        assert_eq!(body_text(origin).await, "Origin not allowed\n");

        let metrics = metrics_listener()
            .oneshot(metrics_request("/metrics", "evil.example"))
            .await
            .unwrap();
        assert_eq!(metrics.status(), StatusCode::MISDIRECTED_REQUEST);
        assert_eq!(body_text(metrics).await, "Host not served by this calque\n");
    }

    /// The warning names what was received, what is expected and the flag
    /// that sets it, once per distinct value.
    #[tokio::test]
    async fn a_refused_value_is_logged_once_with_what_is_expected_and_its_flag() {
        let (logs, _guard) = capture_logs();
        let router = router(true);
        for _ in 0..3 {
            router
                .clone()
                .oneshot(from_host("evil.example"))
                .await
                .unwrap();
            router
                .clone()
                .oneshot(from_origin("https://evil.example"))
                .await
                .unwrap();
        }
        router
            .clone()
            .oneshot(from_host("other.example"))
            .await
            .unwrap();
        let lines = logs.lines();
        assert_eq!(lines.len(), 3, "{lines:#?}");
        assert!(
            lines[0].contains("Host is \"evil.example\"")
                && lines[0].contains("answers only Host \"127.0.0.1:8787\"")
                && lines[0].contains("--expected-host"),
            "{}",
            lines[0]
        );
        assert!(
            lines[1].contains("Origin \"https://evil.example\"")
                && lines[1].contains("http://127.0.0.1:5173")
                && lines[1].contains("--allow-origin"),
            "{}",
            lines[1]
        );
        assert!(
            lines[2].contains("Host is \"other.example\""),
            "{}",
            lines[2]
        );

        let (logs, _guard) = capture_logs();
        metrics_listener()
            .oneshot(metrics_request("/metrics", "evil.example"))
            .await
            .unwrap();
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(
            lines[0].contains("answers only Host \"127.0.0.1:8788\"")
                && lines[0].contains("--metrics-expected-host"),
            "{}",
            lines[0]
        );
    }

    /// A flood of different values grows neither memory nor the log without
    /// bound: past the bound one line says so, and nothing more is written.
    #[tokio::test]
    async fn a_flood_of_different_refused_values_is_logged_to_a_bound() {
        let (logs, _guard) = capture_logs();
        let router = router(true);
        let long = "h".repeat(10_000);
        for index in 0..(MAX_LOGGED_REFUSALS * 3) {
            router
                .clone()
                .oneshot(from_host(&format!("flood-{index}.example")))
                .await
                .unwrap();
        }
        router.clone().oneshot(from_host(&long)).await.unwrap();
        let lines = logs.lines();
        assert_eq!(lines.len(), MAX_LOGGED_REFUSALS + 1, "{}", lines.len());
        assert!(lines.last().unwrap().contains("without a log line"));
        assert!(lines.iter().all(|line| line.len() < 600));

        let values = RefusedValues::default();
        for index in 0..1_000 {
            values.note(&format!("{index}{long}"));
        }
        let (seen, capped) = &*values.seen.lock().unwrap();
        assert_eq!(seen.len(), MAX_LOGGED_REFUSALS);
        assert!(*capped);
        assert!(seen
            .iter()
            .all(|value| value.chars().count() <= MAX_LOGGED_VALUE_CHARS));
    }

    #[tokio::test]
    async fn a_refused_origin_that_is_not_utf8_is_logged_lossily_on_one_line() {
        let (logs, _guard) = capture_logs();
        let mut refused = request("/healthz");
        refused.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_bytes(b"https://a\xff.example").unwrap(),
        );
        router(true).oneshot(refused).await.unwrap();
        let lines = logs.lines();
        assert_eq!(lines.len(), 1, "{lines:#?}");
        assert!(lines[0].contains("Origin \"https://a"), "{}", lines[0]);
    }

    /// The shape `docker-compose.selfhost.yml` puts behind Caddy: a wildcard
    /// bind answering only the public host the proxy forwards, called from the
    /// application's HTTPS origin.
    #[tokio::test]
    async fn a_proxied_listener_answers_the_public_host_and_an_https_origin() {
        let router = protect_local_router(
            control_router(
                LocalSourceHealth::for_test(true),
                OperationsMetrics::new(),
                Arc::new(|| Ok(())),
            ),
            LocalSourceHealth::for_test(true),
            HttpBinding::configured(
                std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED),
                8787,
                Some("sync.example.com"),
            )
            .unwrap(),
            [AllowedOrigin::parse_https_or_loopback("https://app.example.com").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );
        let proxied = |host: &'static str, origin: &'static str| {
            axum::http::Request::builder()
                .uri("/readyz")
                .header(header::HOST, host)
                .header(header::ORIGIN, origin)
                .body(Body::empty())
                .unwrap()
        };

        let response = router
            .clone()
            .oneshot(proxied("sync.example.com", "https://app.example.com"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static("https://app.example.com"))
        );
        for (host, origin, status) in [
            // What the proxy would forward had it kept the browser's port.
            (
                "sync.example.com:443",
                "https://app.example.com",
                StatusCode::MISDIRECTED_REQUEST,
            ),
            (
                "calque:8787",
                "https://app.example.com",
                StatusCode::MISDIRECTED_REQUEST,
            ),
            (
                "sync.example.com",
                "http://app.example.com",
                StatusCode::FORBIDDEN,
            ),
            (
                "sync.example.com",
                "https://evil.example.com",
                StatusCode::FORBIDDEN,
            ),
        ] {
            assert_eq!(
                router
                    .clone()
                    .oneshot(proxied(host, origin))
                    .await
                    .unwrap()
                    .status(),
                status,
                "{host} {origin}"
            );
        }
    }

    #[tokio::test]
    async fn preflight_is_bounded_and_echoes_only_the_allowed_origin() {
        let mut allowed = request("/v1/bootstrap");
        *allowed.method_mut() = Method::OPTIONS;
        allowed.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:5173"),
        );
        allowed.headers_mut().insert(
            header::ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("POST"),
        );
        allowed.headers_mut().insert(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            HeaderValue::from_static("authorization, content-type"),
        );
        let response = router(true).oneshot(allowed).await.unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static("http://127.0.0.1:5173"))
        );

        let mut forbidden = request("/v1/bootstrap");
        *forbidden.method_mut() = Method::OPTIONS;
        forbidden.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:5173"),
        );
        forbidden.headers_mut().insert(
            header::ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("POST"),
        );
        forbidden.headers_mut().insert(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            HeaderValue::from_static("x-unbounded"),
        );
        assert_eq!(
            router(true).oneshot(forbidden).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn only_an_allowed_preflight_may_be_cached_and_for_chromes_two_hours() {
        let preflight = |origin: &'static str, headers: &'static str| {
            let mut request = request("/v1/changes");
            *request.method_mut() = Method::OPTIONS;
            request
                .headers_mut()
                .insert(header::ORIGIN, HeaderValue::from_static(origin));
            request.headers_mut().insert(
                header::ACCESS_CONTROL_REQUEST_METHOD,
                HeaderValue::from_static("POST"),
            );
            request.headers_mut().insert(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                HeaderValue::from_static(headers),
            );
            request
        };

        let allowed = router(true)
            .oneshot(preflight("http://127.0.0.1:5173", "content-type"))
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            allowed.headers().get(header::ACCESS_CONTROL_MAX_AGE),
            Some(&HeaderValue::from_static("7200"))
        );

        for (origin, headers) in [
            ("http://127.0.0.1:5173", "x-unbounded"),
            ("http://127.0.0.1:5174", "content-type"),
        ] {
            let refused = router(true)
                .oneshot(preflight(origin, headers))
                .await
                .unwrap();
            assert_eq!(
                refused.status(),
                StatusCode::FORBIDDEN,
                "{origin} {headers}"
            );
            assert_eq!(refused.headers().get(header::ACCESS_CONTROL_MAX_AGE), None);
        }

        let mut simple = request("/readyz");
        simple.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:5173"),
        );
        let simple = router(true).oneshot(simple).await.unwrap();
        assert_eq!(simple.status(), StatusCode::NO_CONTENT);
        assert_eq!(simple.headers().get(header::ACCESS_CONTROL_MAX_AGE), None);
    }

    #[tokio::test]
    async fn global_request_limit_follows_streaming_response_until_drop() {
        // Not the default, so a router that ignored its bound would fail.
        let bound = 3;
        let application = Router::new().route(
            "/hold",
            get(|| async {
                Response::builder()
                    .status(StatusCode::OK)
                    .header("x-held-response", "yes")
                    .body(Body::new(PendingBody))
                    .unwrap()
            }),
        );
        let router = protect_local_router(
            application,
            LocalSourceHealth::for_test(true),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            bound,
        );

        let mut responses = Vec::with_capacity(bound);
        for _ in 0..bound {
            let response = tokio::time::timeout(
                Duration::from_secs(1),
                router.clone().oneshot(request("/hold")),
            )
            .await
            .expect("admitted request should return its response promptly")
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                response.headers().get("x-held-response"),
                Some(&HeaderValue::from_static("yes"))
            );
            responses.push(response);
        }

        let mut excess = request("/hold");
        excess.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:5173"),
        );
        let response = tokio::time::timeout(Duration::from_secs(1), router.clone().oneshot(excess))
            .await
            .expect("overload must fail without waiting")
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers().get(header::RETRY_AFTER),
            Some(&HeaderValue::from_static("1"))
        );
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static("http://127.0.0.1:5173"))
        );

        let mut preflight = request("/v1/bootstrap");
        *preflight.method_mut() = Method::OPTIONS;
        preflight.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://127.0.0.1:5173"),
        );
        preflight.headers_mut().insert(
            header::ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("POST"),
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), router.clone().oneshot(preflight))
                .await
                .expect("accepted preflight must share the immediate global limit")
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        drop(responses.pop());
        let replacement = tokio::time::timeout(
            Duration::from_secs(1),
            router.clone().oneshot(request("/hold")),
        )
        .await
        .expect("dropping a response body must release global capacity")
        .unwrap();
        assert_eq!(replacement.status(), StatusCode::OK);
        responses.push(replacement);
    }

    #[tokio::test]
    async fn global_request_limit_releases_at_eof_and_preserves_response() {
        let application = Router::new().route(
            "/finite",
            get(|| async {
                Response::builder()
                    .status(StatusCode::CREATED)
                    .header("x-finite-response", "preserved")
                    .body(Body::from("exact-body"))
                    .unwrap()
            }),
        );
        let router = protect_local_router(
            application,
            LocalSourceHealth::for_test(true),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );

        let mut responses = Vec::with_capacity(DEFAULT_MAX_INFLIGHT_REQUESTS);
        for _ in 0..DEFAULT_MAX_INFLIGHT_REQUESTS {
            let response = router.clone().oneshot(request("/finite")).await.unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            responses.push(response);
        }
        assert_eq!(
            router
                .clone()
                .oneshot(request("/finite"))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        let response = responses.pop().unwrap();
        assert_eq!(
            response.headers().get("x-finite-response"),
            Some(&HeaderValue::from_static("preserved"))
        );
        let body = to_bytes(response.into_body(), 64)
            .await
            .expect("finite response body should remain readable");
        assert_eq!(body, Bytes::from_static(b"exact-body"));

        assert_eq!(
            router.oneshot(request("/finite")).await.unwrap().status(),
            StatusCode::CREATED
        );
    }

    #[tokio::test]
    async fn final_ok_frame_does_not_release_capacity_before_eof_or_drop() {
        let application = Router::new().route(
            "/final-frame",
            get(|| async {
                Response::builder()
                    .status(StatusCode::OK)
                    .body(Body::new(FinalFrameThenPending { emitted: false }))
                    .unwrap()
            }),
        );
        let router = protect_local_router(
            application,
            LocalSourceHealth::for_test(true),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );
        let mut responses = Vec::with_capacity(DEFAULT_MAX_INFLIGHT_REQUESTS);
        for _ in 0..DEFAULT_MAX_INFLIGHT_REQUESTS {
            let mut response = router
                .clone()
                .oneshot(request("/final-frame"))
                .await
                .unwrap();
            let frame =
                std::future::poll_fn(|context| Pin::new(response.body_mut()).poll_frame(context))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(
                frame.into_data().unwrap(),
                Bytes::from_static(b"last-frame")
            );
            responses.push(response);
        }

        assert_eq!(
            router
                .clone()
                .oneshot(request("/final-frame"))
                .await
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(responses.pop());
        assert_eq!(
            router
                .oneshot(request("/final-frame"))
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }

    /// A request goes to the routes current when it arrives: a generation's
    /// routes until a move swaps in the routes between generations, which
    /// answer `/readyz` `503`, `/healthz` `204` and every other `/v1/` route
    /// `503`, then the next generation's once they are swapped in.
    #[tokio::test]
    async fn the_switched_router_serves_the_routes_current_when_a_request_arrives() {
        let generation = |healthy| {
            control_router(
                LocalSourceHealth::for_test(healthy),
                OperationsMetrics::new(),
                Arc::new(|| Ok(())),
            )
        };
        let routes = GenerationRoutes::new(generation(true));
        let router = switched_local_router(
            routes.clone(),
            HttpBinding::loopback(8787).unwrap(),
            [AllowedOrigin::parse("http://127.0.0.1:5173").unwrap()],
            DEFAULT_MAX_INFLIGHT_REQUESTS,
        );
        let status = |path: &'static str| {
            let router = router.clone();
            async move { router.oneshot(request(path)).await.unwrap().status() }
        };
        assert_eq!(status("/readyz").await, StatusCode::NO_CONTENT);

        let token = crate::SecretToken::generate().unwrap();
        routes.replace(moving_routes(MovingBackend::new(
            crate::LocalCredentialPolicy::DevelopmentSharedBearer {
                token: *token.as_bytes(),
                principal: authz::Principal::new(
                    crate::LOCAL_DEVELOPMENT_SUBJECT,
                    std::collections::BTreeMap::new(),
                )
                .unwrap(),
            },
            1,
            crate::BetweenGenerations::Preparing,
        )));
        assert_eq!(status("/readyz").await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("/healthz").await, StatusCode::NO_CONTENT);
        assert_eq!(status("/v1/tenants").await, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("/elsewhere").await, StatusCode::NOT_FOUND);

        routes.replace(generation(true));
        assert_eq!(status("/readyz").await, StatusCode::NO_CONTENT);
    }
}
