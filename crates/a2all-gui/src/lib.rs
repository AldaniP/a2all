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
use axum::routing::get;
use axum::Router;
use std::net::SocketAddr;

/// Build the GUI router.
pub fn router(state: api::AppState) -> Router<()> {
    api::routes(state.clone())
        .route("/", get(api::root_handler))
        .layer(from_fn(auth_middleware))
}

/// Token‑based auth (only enforced when `A2ALL_GUI_TOKEN` is set).
async fn auth_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<axum::response::Response, StatusCode> {
    if !req.uri().path().starts_with("/api/") {
        return Ok(next.run(req).await);
    }
    let token = match std::env::var("A2ALL_GUI_TOKEN").ok() {
        Some(t) if !t.is_empty() => t,
        _ => return Ok(next.run(req).await),
    };
    let header = req
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(|h| h.strip_prefix("Bearer ").unwrap_or(h))
        .unwrap_or("");
    if header != token {
        return Err(StatusCode::UNAUTHORIZED);
    }
    Ok(next.run(req).await)
}

/// Bind and serve the dashboard on `addr`.
pub async fn serve(state: api::AppState, addr: SocketAddr) -> std::io::Result<()> {
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    println!("a2all-gui listening on http://{}", listener.local_addr()?);
    axum::serve(listener, app).await
}
