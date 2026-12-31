//! `{"error", "message", "retry_after_ms"}` for every failure, whichever layer it comes from.

use axum::{
    Json,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::json;
use trk_core::Error;

#[derive(Debug)]
pub enum ApiError {
    Store(Error),
    Unauthorized,
    Forbidden(&'static str),
    /// Failures found while reading the request, before any handler ran.
    Request(StatusCode, String),
}

impl From<Error> for ApiError {
    fn from(e: Error) -> Self {
        Self::Store(e)
    }
}

pub type ApiResult<T> = Result<T, ApiError>;

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code, message) = match self {
            Self::Store(e) => {
                let status = StatusCode::from_u16(e.http_status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                if status.is_server_error() && status != StatusCode::NOT_IMPLEMENTED {
                    tracing::error!("{e}");
                }
                (status, e.code(), e.to_string())
            }
            Self::Unauthorized => (StatusCode::UNAUTHORIZED, "Unauthorized", "a valid token is required".into()),
            Self::Forbidden(m) => (StatusCode::FORBIDDEN, "Forbidden", m.into()),
            Self::Request(status, message) => {
                let code = match status {
                    StatusCode::PAYLOAD_TOO_LARGE => "TooLarge",
                    StatusCode::NOT_FOUND => "NotFound",
                    _ => "Invalid",
                };
                (status, code, message)
            }
        };
        let retry = matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE);
        let body = json!({ "error": code, "message": message, "retry_after_ms": retry.then_some(1000) });
        let mut response = (status, Json(body)).into_response();
        if retry {
            response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        if status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}
