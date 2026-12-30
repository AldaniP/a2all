//! `a2all-gui` — a modern web dashboard for the a2all engine.
//!
//! A self-contained axum HTTP server that:
//!   * exposes `/api/*` JSON endpoints backed by the engine's JSON-RPC layer,
//!   * serves a responsive single-page app from `dist/` at the root path `/`.
//!
//! Start it with the engine daemon running, then open the URL printed on
//! startup.

pub mod api;

pub use api::AppState;

use axum::http::StatusCode;
use axum::middleware::from_fn;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::Router;
use std::net::SocketAddr;

/// Build the GUI router.
pub fn router(state: api::AppState) -> Router<()> {
    api::routes(state)
        .route("/", get(api::root_handler))
        .route("/assets/{name}", get(api::asset_handler))
        .layer(from_fn(auth_middleware))
}

fn tokens_match(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Token‑based auth (only enforced when `A2ALL_GUI_TOKEN` is set).
async fn auth_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if !req.uri().path().starts_with("/api/") {
        return next.run(req).await;
    }
    let token = match std::env::var("A2ALL_GUI_TOKEN").ok() {
        Some(t) if !t.is_empty() => t,
        _ => return next.run(req).await,
    };
    let header = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|h| h.strip_prefix("Bearer ").unwrap_or(h))
        .unwrap_or("");
    if !tokens_match(header, &token) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(serde_json::json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    next.run(req).await
}

/// Bind and serve the dashboard on `addr`.
pub async fn serve(state: api::AppState, addr: SocketAddr) -> std::io::Result<()> {
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("a2all-gui listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await
}
