use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::get,
    Router,
};
use reqwest::{redirect, Client};
use serde_json;
use tokio::sync::Mutex;
use tracing::{info, warn};

// ─── Middleware ───────────────────────────────────────────────────────────────

async fn log_requests(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let uri = req.uri().to_string();

    info!(%method, %uri, "→ incoming request");

    let response = next.run(req).await;

    info!(%method, %uri, status = %response.status(), "← response sent");

    response
}

// ─── Rate Limiter ─────────────────────────────────────────────────────────────

struct RateLimiter {
    window: VecDeque<Instant>,
    rpm_limit: usize,
}

impl RateLimiter {
    fn new(rpm_limit: usize) -> Self {
        Self {
            window: VecDeque::new(),
            rpm_limit,
        }
    }

    fn purge(&mut self) {
        let cutoff = Instant::now() - Duration::from_secs(60);
        while self.window.front().is_some_and(|t| *t < cutoff) {
            self.window.pop_front();
        }
    }

    fn wait_time(&mut self) -> Option<Duration> {
        self.purge();
        if self.window.len() < self.rpm_limit {
            return None;
        }
        let oldest = *self.window.front()?;
        let until =
            oldest + Duration::from_secs(60) + Duration::from_millis(50);
        let now = Instant::now();
        if until > now {
            Some(until - now)
        } else {
            None
        }
    }

    fn record(&mut self) {
        self.purge();
        self.window.push_back(Instant::now());
    }

    fn count(&self) -> usize {
        self.window.len()
    }
}

// ─── App State ────────────────────────────────────────────────────────────────

struct AppState {
    limiter: Mutex<RateLimiter>,
    client: Client,
    upstream_base: String,
    api_key: String,
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn err_response(status: StatusCode, msg: &str) -> Response {
    warn!("{msg}");
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(format!(r#"{{"error":"{msg}"}}"#)))
        .unwrap()
}

// ─── Proxy Handler ────────────────────────────────────────────────────────────

async fn proxy_handler(
    State(state): State<Arc<AppState>>, req: Request,
) -> Response {
    // Step 1 — Throttle
    loop {
        let wait = state.limiter.lock().await.wait_time();
        match wait {
            Some(d) => {
                warn!(wait_ms = d.as_millis(), "RPM limit reached — sleeping");
                tokio::time::sleep(d).await;
            },
            None => break,
        }
    }

    // Step 2 — Capture request metadata and body
    let path = req.uri().path().to_string();
    let mut pq = req
        .uri()
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    if pq.starts_with("/v1/messages") {
        pq = pq.replacen("/v1/messages", "/v1/chat/completions", 1);
    }
    let method = req.method().clone();
    let headers = req.headers().clone();
    let body_bytes =
        match axum::body::to_bytes(req.into_body(), 50 * 1024 * 1024).await {
            Ok(b) => b,
            Err(e) => {
                return err_response(
                    StatusCode::BAD_REQUEST,
                    &format!("body read error: {e}"),
                );
            },
        };
    // Attempt to pretty‑print JSON payload; fallback to raw string if not valid JSON.
    let payload_pretty =
        match serde_json::from_slice::<serde_json::Value>(&body_bytes) {
            Ok(json) => {
                serde_json::to_string_pretty(&json).unwrap_or_else(|_| {
                    String::from_utf8_lossy(&body_bytes).to_string()
                })
            },
            Err(_) => String::from_utf8_lossy(&body_bytes).to_string(),
        };

    // Step 3 — Record + log
    let rpm_now = {
        let mut lim = state.limiter.lock().await;
        lim.record();
        lim.count()
    };
    info!(rpm = rpm_now, %path, payload = %payload_pretty, "→ forwarding to upstream");

    // Step 4 — Build upstream URL
    let upstream_url = format!("{}{}", state.upstream_base, pq);

    // Step 5 — Build upstream request
    const SKIP_REQ: &[&str] = &[
        "host",
        "authorization",
        "content-length",
        "transfer-encoding",
        "connection",
    ];

    let mut builder = state
        .client
        .request(method, &upstream_url)
        .header("authorization", format!("Bearer {}", state.api_key))
        .body(body_bytes);

    for (name, value) in &headers {
        if !SKIP_REQ.contains(&name.as_str()) {
            builder = builder.header(name.as_str(), value);
        }
    }

    let upstream_resp = match builder.send().await {
        Ok(r) => r,
        Err(e) => {
            return err_response(
                StatusCode::BAD_GATEWAY,
                &format!("upstream error: {e}"),
            )
        },
    };

    // Step 6 — Stream response back
    let status = upstream_resp.status();
    let resp_headers = upstream_resp.headers().clone();
    let resp_length = match upstream_resp.content_length() {
        Some(cl_) => cl_,
        None => 0,
    };

    if status == StatusCode::TOO_MANY_REQUESTS {
        warn!(
            "Upstream returned 429 despite local throttle — NIM hard limit hit"
        );
    }
    info!(%status, %resp_length, "← upstream response");

    const SKIP_RESP: &[&str] = &["transfer-encoding", "connection"];

    let body = Body::from_stream(upstream_resp.bytes_stream());
    let mut response = Response::new(body);
    *response.status_mut() = status;

    for (name, value) in &resp_headers {
        if !SKIP_RESP.contains(&name.as_str()) {
            response.headers_mut().insert(name.clone(), value.clone());
        }
    }

    response
}

// ─── Main ─────────────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_target(false)
        .compact()
        .init();

    let api_key = std::env::var("UPSTREAM_API_KEY")
        .expect("UPSTREAM_API_KEY must be set");

    let upstream =
        env_or("UPSTREAM_BASE_URL", "https://integrate.api.nvidia.com");
    let listen = env_or("LISTEN_ADDR", "127.0.0.1:8080");
    let rpm: usize = env_or("RPM_LIMIT", "35")
        .parse()
        .expect("RPM_LIMIT must be a valid integer");

    info!(rpm_limit = rpm, %upstream, %listen, "nim-proxy starting");

    let state = Arc::new(AppState {
        limiter: Mutex::new(RateLimiter::new(rpm)),
        client: Client::builder()
            .timeout(Duration::from_secs(300))
            .build()
            .unwrap(),
        upstream_base: upstream,
        api_key,
    });

    let app = Router::new()
        .route("/health", get(|| async { "OK" }))
        .fallback(proxy_handler)
        .layer(middleware::from_fn(log_requests))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&listen).await.unwrap();
    info!("Ready — point Hermes at http://{listen}/v1");

    axum::serve(listener, app).await.unwrap();
}
