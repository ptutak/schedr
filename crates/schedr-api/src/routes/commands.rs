//! Commands: submitted once per request key, and read.

use super::{
    Accepted, ApiError, ApiResult, ApiState, Command, CommandView, ErrorBody, Json, Path, State,
    StatusCode, Submitted, User, parse_uuid,
};

/// A command and the master's decision about it.
#[utoipa::path(get, path = "/api/v1/commands/{command_id}", tag = "commands",
    params(("command_id" = String, Path, description = "The command's ID")),
    responses((status = 200, body = CommandView), (status = 404, body = ErrorBody)))]
pub async fn get_command(
    State(state): State<ApiState>,
    Path(command_id): Path<String>,
) -> ApiResult<CommandView> {
    let command_id = parse_uuid(&command_id, "command")?;
    let command = state
        .db
        .command(&command_id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no command `{command_id}`")))?;
    Ok(Json(CommandView::from(&command)))
}

pub(super) async fn submit(
    state: &ApiState,
    user: &User,
    key: RequestKey,
    command: Command,
) -> Accepted {
    let submitted = state
        .db
        .submit_command(&command, &user.0, key.0.as_deref(), (state.clock)())
        .await?;
    let id = match submitted {
        Submitted::New(id) | Submitted::Again(id) => id,
        Submitted::KeyTaken => {
            return Err(ApiError::Unprocessable(
                "this `Idempotency-Key` was sent before with another command: use a new key \
                 for each command"
                    .to_owned(),
            ));
        }
    };
    let record = state
        .db
        .command(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no command `{id}`")))?;
    Ok((StatusCode::ACCEPTED, Json(CommandView::from(&record))))
}

/// The longest `Idempotency-Key` taken.
pub const MAX_REQUEST_KEY: usize = 128;

/// A command request's `Idempotency-Key` header, if sent (B140): the client's key for this
/// request, so one sent again after its answer was lost is stored once. 1 to
/// [`MAX_REQUEST_KEY`] visible ASCII characters (a UUID, say).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestKey(pub Option<String>);

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for RequestKey {
    type Rejection = ApiError;

    fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> impl Future<Output = Result<Self, Self::Rejection>> + Send {
        std::future::ready(Self::read(parts))
    }
}

impl RequestKey {
    /// The key in `parts`' headers, if any, or why it isn't one.
    pub(super) fn read(parts: &axum::http::request::Parts) -> Result<Self, ApiError> {
        let Some(value) = parts.headers.get("idempotency-key") else {
            return Ok(Self(None));
        };
        let key = value
            .to_str()
            .ok()
            .filter(|k| {
                (1..=MAX_REQUEST_KEY).contains(&k.len()) && k.bytes().all(|b| b.is_ascii_graphic())
            })
            .ok_or_else(|| {
                ApiError::BadRequest(format!(
                    "`Idempotency-Key` must be 1 to {MAX_REQUEST_KEY} visible ASCII characters"
                ))
            })?;
        Ok(Self(Some(key.to_owned())))
    }
}
