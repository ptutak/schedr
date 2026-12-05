//! The UI's static files, embedded in the binary.

use axum::http::header;
use axum::response::IntoResponse;

/// The stylesheet: light and dark themes as CSS variables (see `assets/style.css`).
pub const STYLE: &str = include_str!("../assets/style.css");

/// htmx, vendored (see archive/PROJECT.md, Libraries): its version in its path, so it is cached for
/// good.
pub const HTMX: &str = include_str!("../assets/htmx.min.js");

/// Where htmx is served (the version in the name: a new one is a new URL).
pub const HTMX_PATH: &str = "/assets/htmx-2.0.11.min.js";

/// `GET /assets/htmx-<version>.min.js`.
pub async fn htmx() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
        ],
        HTMX,
    )
}

/// The live pages' `SharedWorker` (decision 175): it holds a browser's one stream of changes.
/// Not cached without asking (its URL, the worker's identity, stays the same).
pub const LIVE: &str = include_str!("../assets/live.js");

/// `GET /assets/live.js`.
pub async fn live() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        LIVE,
    )
}

/// Panzoom 4.6.2 (MIT, vendored as htmx is): the Postmen map's and the Deployments graph's pan
/// and zoom (decision note 98; the user chose a library over a script of our own).
pub const PANZOOM: &str = include_str!("../assets/panzoom-4.6.2.min.js");

/// Where Panzoom is served (the version in the name: a new one is a new URL).
pub const PANZOOM_PATH: &str = "/assets/panzoom-4.6.2.min.js";

/// `GET /assets/panzoom-<version>.min.js`.
pub async fn panzoom() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
        ],
        PANZOOM,
    )
}

/// The glue around Panzoom for the Postmen map and the Deployments graph (decision note 98).
pub const PAN_ZOOM: &str = include_str!("../assets/pan-zoom.js");

/// `GET /assets/pan-zoom.js`.
pub async fn pan_zoom() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        PAN_ZOOM,
    )
}

/// `GET /assets/style.css`.
pub async fn style() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/css; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        STYLE,
    )
}
