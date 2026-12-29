//! API clients: machine callers of the session API, such as eval runners.
//!
//! Console stores each client, its hashed secret, scopes, and the principals it
//! may run sessions as. api-rs exchanges the client id and secret for a
//! short-lived access token (OAuth 2.0 `client_credentials`), re-reads the
//! client on every request so disabling it takes effect immediately, and
//! confines it to the `api:<client id>:` thread-key namespace.
//!
//! A scope `workflows:run:<workflow_name>` also lets the client start that
//! workflow and read the runs that it started.

use std::{
    collections::BTreeSet,
    convert::Infallible,
    future::{Future, ready},
    ops::RangeInclusive,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    extract::{State, rejection::FormRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response, sse::Event},
};
use base64::{Engine as _, engine::general_purpose};
use centaur_console_db::{ApiClient, ApiClientPrincipal, decode_oid, oid};
use centaur_session_core::ThreadKey;
use futures_util::{Stream, StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use subtle::ConstantTimeEq;

use crate::{
    ApiError,
    auth::{
        API_CLIENT_TOKEN_TTL_SECONDS, AuthenticatedCaller, Capability, api_client_workflow_scope,
    },
    routes::AppState,
    types::stream_error_sse,
};

/// The length of the part of an API client id after `acl_`. The id generator
/// (`centaur_console_db::oid`) gives 8 characters for a small row id and 12
/// for the largest one.
const API_CLIENT_ID_CODE_LENGTH: RangeInclusive<usize> = 8..=12;
const API_CLIENT_OID_PREFIX: &str = "acl";
/// How often an open event stream re-checks the API client reading it.
const EVENT_STREAM_RECHECK_INTERVAL: Duration = Duration::from_secs(30);
/// What a log line shows in place of a text that is not a client id.
const MALFORMED_CLIENT_ID: &str = "<malformed>";
const PRINCIPAL_OID_PREFIX: &str = "prn";

/// The client a request authenticated as, after its live record was checked.
#[derive(Clone, Debug)]
pub(crate) struct ApiClientContext {
    id: i64,
    client_id: String,
    /// The workflows this client may start: those that its token names and
    /// that its live scopes still name.
    workflows: BTreeSet<String>,
}

impl ApiClientContext {
    /// Every thread key this client may touch starts with this prefix.
    pub(crate) fn thread_key_prefix(&self) -> String {
        thread_key_prefix(&self.client_id)
    }

    /// Whether `thread_key` is in this client's namespace.
    pub(crate) fn owns_thread_key(&self, thread_key: &ThreadKey) -> bool {
        thread_key
            .as_str()
            .strip_prefix(self.thread_key_prefix().as_str())
            .is_some_and(|rest| !rest.is_empty())
    }

    pub(crate) fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Whether this client may start `workflow_name` and read its own runs of
    /// that workflow.
    pub(crate) fn may_run_workflow(&self, workflow_name: &str) -> bool {
        self.workflows.contains(workflow_name.trim())
    }

    /// Whether this client may start at least one workflow.
    pub(crate) fn names_a_workflow(&self) -> bool {
        !self.workflows.is_empty()
    }

    /// `key` in this client's namespace. All workflow runs share one
    /// idempotency key space, so a bare key could match, or take, the key of
    /// another caller's run.
    pub(crate) fn idempotency_key(&self, key: &str) -> String {
        format!("{}{key}", self.thread_key_prefix())
    }

    #[cfg(test)]
    pub(crate) fn testing(client_id: &str, workflows: &[&str]) -> Self {
        Self {
            id: 1,
            client_id: client_id.to_owned(),
            workflows: workflows.iter().map(|name| (*name).to_owned()).collect(),
        }
    }

    pub(crate) async fn principals(
        &self,
        pool: &PgPool,
    ) -> Result<Vec<ApiClientPrincipal>, ApiError> {
        centaur_console_db::api_client_principals(pool, self.id)
            .await
            .map_err(|error| ApiError::Internal(format!("failed to read API client: {error}")))
    }
}

fn thread_key_prefix(client_id: &str) -> String {
    format!("api:{client_id}:")
}

/// Re-reads the client behind an API client access token. A deleted or
/// disabled client, or a token issued for a secret since rotated, is
/// rejected, and the caller keeps only the capabilities the client still has.
pub(crate) async fn refresh_api_client(
    pool: &PgPool,
    caller: &mut AuthenticatedCaller,
) -> Result<ApiClientContext, ApiError> {
    let client = find_client(pool, caller.identity()).await?;
    admit_api_client(client, caller)
}

/// Checks `caller` against `client`, the live record of its API client, and
/// narrows the caller to what the client still has.
fn admit_api_client(
    client: Option<ApiClient>,
    caller: &mut AuthenticatedCaller,
) -> Result<ApiClientContext, ApiError> {
    let client = client
        .filter(|client| !client.disabled)
        .ok_or_else(|| ApiError::Unauthorized("API client is disabled or deleted".to_owned()))?;
    let current = secret_fingerprint(&client.secret_digest);
    let presented = caller
        .api_client_token()
        .map(|token| token.secret_fingerprint.as_str())
        .unwrap_or_default();
    if !bool::from(current.as_bytes().ct_eq(presented.as_bytes())) {
        return Err(ApiError::Unauthorized(
            "API client secret was rotated; request a new token".to_owned(),
        ));
    }
    let live: Vec<Capability> = client
        .scopes
        .iter()
        .flat_map(|scope| Capability::from_api_client_scope(scope))
        .copied()
        .collect();
    // A workflow is allowed only while both the token and the live scopes
    // name it, so removing the scope takes effect on the next request.
    let workflows: BTreeSet<String> = caller
        .api_client_token()
        .into_iter()
        .flat_map(|token| &token.workflows)
        .filter(|workflow_name| {
            client
                .scopes
                .iter()
                .any(|scope| api_client_workflow_scope(scope) == Some(workflow_name.as_str()))
        })
        .cloned()
        .collect();
    caller.retain_capabilities(|capability| {
        live.contains(&capability)
            && (capability != Capability::ApiClientWorkflowRuns || !workflows.is_empty())
    });
    Ok(ApiClientContext {
        id: client.id,
        client_id: caller.identity().to_owned(),
        workflows,
    })
}

/// Resolves once the API client behind `caller` may no longer read session
/// events: its token expired, or the client was disabled, deleted, or lost
/// `sessions:read`, or its secret was rotated. A failed lookup leaves access
/// as it was until the next check.
pub(crate) async fn api_client_read_access_ended(pool: PgPool, caller: AuthenticatedCaller) {
    let Some(expires_at) = caller.api_client_token().map(|token| token.expires_at) else {
        return;
    };
    loop {
        let remaining = expires_at - time::OffsetDateTime::now_utc().unix_timestamp();
        let Ok(remaining @ 1..) = u64::try_from(remaining) else {
            return;
        };
        tokio::time::sleep(EVENT_STREAM_RECHECK_INTERVAL.min(Duration::from_secs(remaining))).await;
        let mut refreshed = caller.clone();
        match refresh_api_client(&pool, &mut refreshed).await {
            Ok(_) if refreshed.has_capability(Capability::SessionsRead) => {}
            Ok(_) | Err(ApiError::Unauthorized(_)) => return,
            Err(error) => {
                tracing::warn!(error = %error, "failed to re-check API client on an event stream");
            }
        }
    }
}

/// `events`, ended with a stream error event once `ended` resolves.
pub(crate) fn end_events_when<S>(
    events: S,
    ended: impl Future<Output = ()> + Send + 'static,
) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static
where
    S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    let cut = Arc::new(AtomicBool::new(false));
    let ended = {
        let cut = cut.clone();
        async move {
            ended.await;
            cut.store(true, Ordering::SeqCst);
        }
    };
    events.take_until(ended).chain(
        stream::once(async move { cut.load(Ordering::SeqCst) }).filter_map(|cut| {
            ready(cut.then(|| {
                Ok(stream_error_sse(
                    "API client access ended; request a new token",
                ))
            }))
        }),
    )
}

async fn find_client(pool: &PgPool, client_id: &str) -> Result<Option<ApiClient>, ApiError> {
    let Some(id) = decode_oid(API_CLIENT_OID_PREFIX, client_id) else {
        return Ok(None);
    };
    centaur_console_db::find_api_client(pool, id)
        .await
        .map_err(|error| ApiError::Internal(format!("failed to read API client: {error}")))
}

/// The principal OID a session should run as.
///
/// `requested` (an OID or foreign ID) must be attached to the client. Without
/// one, an existing session keeps its `bound` principal, which must still be
/// attached; a new session uses the client's default principal, or its only one.
pub(crate) fn select_principal(
    attached: &[ApiClientPrincipal],
    requested: Option<&str>,
    bound: Option<&str>,
) -> Result<String, ApiError> {
    let matching = |ident: &str| {
        attached.iter().find(|principal| {
            principal_oid(principal) == ident || principal.foreign_id.as_deref() == Some(ident)
        })
    };
    let selected = match (requested.map(str::trim), bound) {
        (Some(requested), _) => matching(requested).ok_or_else(|| {
            ApiError::Forbidden("principal is not attached to this API client".to_owned())
        })?,
        (None, Some(bound)) => matching(bound).ok_or_else(|| {
            ApiError::Forbidden(
                "the session's principal is no longer attached to this API client".to_owned(),
            )
        })?,
        (None, None) => match attached.iter().find(|principal| principal.default) {
            Some(principal) => principal,
            None if attached.len() == 1 => &attached[0],
            None => {
                return Err(ApiError::BadRequest(
                    "principal is required: this API client has no default principal".to_owned(),
                ));
            }
        },
    };
    Ok(principal_oid(selected))
}

fn principal_oid(principal: &ApiClientPrincipal) -> String {
    oid(PRINCIPAL_OID_PREFIX, principal.principal_id)
}

/// Caller-supplied metadata from an API client, nested so none of its keys
/// can pose as an identity assertion (Slack user, requester principal, ...)
/// that the runtime trusts from chat ingresses.
pub(crate) fn api_client_metadata(client_id: &str, metadata: Option<Value>) -> Value {
    let mut wrapped = json!({ "api_client_id": client_id });
    if let Some(metadata) = metadata.filter(|metadata| !metadata.is_null()) {
        wrapped["client_metadata"] = metadata;
    }
    wrapped
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct TokenRequest {
    grant_type: Option<String>,
    scope: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
}

/// `POST /oauth/token`: the OAuth 2.0 client credentials grant (RFC 6749
/// section 4.4). The client authenticates with HTTP Basic or form fields.
pub(crate) async fn issue_api_client_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    form: Result<axum::Form<TokenRequest>, FormRejection>,
) -> Response {
    match issue_token(&state, &headers, form).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    }
}

async fn issue_token(
    state: &AppState,
    headers: &HeaderMap,
    form: Result<axum::Form<TokenRequest>, FormRejection>,
) -> Result<Response, OAuthError> {
    let axum::Form(request) = form.map_err(|_| {
        OAuthError::invalid_request("expected an application/x-www-form-urlencoded body")
    })?;
    if request.grant_type.as_deref() != Some("client_credentials") {
        return Err(OAuthError {
            status: StatusCode::BAD_REQUEST,
            error: "unsupported_grant_type",
            description: "only the client_credentials grant is supported",
        });
    }
    let (client_id, secret) = client_credentials(headers, &request)?;
    let pool = state.console_db().map_err(|_| OAuthError::unavailable())?;
    let client = find_client(&pool, &client_id).await.map_err(|error| {
        tracing::error!(error = %error, "API client lookup failed");
        OAuthError::unavailable()
    })?;
    let Some(client) = client.filter(|client| secret_matches(&client.secret_digest, &secret))
    else {
        log_refused_sign_in(&client_id);
        return Err(OAuthError::invalid_client());
    };
    if client.disabled {
        tracing::info!(client_id, "disabled API client requested a token");
        return Err(OAuthError::invalid_client());
    }
    let scopes = granted_scopes(&client.scopes, request.scope.as_deref())?;
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let access_token = state
        .auth()
        .mint_api_client_token(
            &client_id,
            &secret_fingerprint(&client.secret_digest),
            &scopes,
            now,
        )
        .map_err(|error| {
            tracing::error!(error = %error, "failed to mint API client token");
            OAuthError::unavailable()
        })?;
    tracing::info!(client_id, scope = %scopes.join(" "), "issued API client token");
    Ok((
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::PRAGMA, "no-cache"),
        ],
        Json(json!({
            "access_token": access_token,
            "token_type": "Bearer",
            "expires_in": API_CLIENT_TOKEN_TTL_SECONDS,
            "scope": scopes.join(" "),
        })),
    )
        .into_response())
}

/// The client id and secret, from HTTP Basic or the form (not both).
fn client_credentials(
    headers: &HeaderMap,
    request: &TokenRequest,
) -> Result<(String, String), OAuthError> {
    let basic = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Basic"))
        .map(|(_, encoded)| encoded.trim());
    let form = request.client_id.is_some() || request.client_secret.is_some();
    let (client_id, secret) = match (basic, form) {
        (Some(_), true) => {
            return Err(OAuthError::invalid_request(
                "use one client authentication method",
            ));
        }
        (Some(encoded), false) => {
            let decoded = general_purpose::STANDARD
                .decode(encoded)
                .ok()
                .and_then(|decoded| String::from_utf8(decoded).ok())
                .ok_or_else(OAuthError::invalid_client)?;
            let (id, secret) = decoded
                .split_once(':')
                .ok_or_else(OAuthError::invalid_client)?;
            // RFC 6749 section 2.3.1 form-encodes both before Basic encoding.
            let decode = |value: &str| {
                urlencoding::decode(&value.replace('+', " "))
                    .map(|value| value.into_owned())
                    .map_err(|_| OAuthError::invalid_client())
            };
            (decode(id)?, decode(secret)?)
        }
        (None, _) => (
            request.client_id.clone().unwrap_or_default(),
            request.client_secret.clone().unwrap_or_default(),
        ),
    };
    if client_id.is_empty() || secret.is_empty() {
        return Err(OAuthError::invalid_client());
    }
    Ok((client_id, secret))
}

/// Whether `text` has the shape of an API client id: `acl_`, then 8 to 12
/// ASCII letters and digits. That is the prefix, the alphabet and the lengths
/// of the id generator (`centaur_console_db::oid`). A client with this id does
/// not have to exist.
fn has_client_id_shape(text: &str) -> bool {
    text.strip_prefix(API_CLIENT_OID_PREFIX)
        .and_then(|rest| rest.strip_prefix('_'))
        .is_some_and(|code| {
            API_CLIENT_ID_CODE_LENGTH.contains(&code.len())
                && code.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

/// Logs a sign-in that the token endpoint refused. `client_id` is the text
/// that the request sent as the client id, and no lookup proved it. A caller
/// can send any text there, for example a client secret. So the log line shows
/// the text only when it has the shape of a client id. For each other text,
/// the line shows a fixed marker and the length of the text, and no part of
/// the text.
fn log_refused_sign_in(client_id: &str) {
    if has_client_id_shape(client_id) {
        tracing::info!(client_id, "API client authentication failed");
    } else {
        tracing::info!(
            client_id = MALFORMED_CLIENT_ID,
            client_id_length = client_id.len(),
            "API client authentication failed"
        );
    }
}

/// Identifies a client secret in its access tokens without revealing its
/// digest.
fn secret_fingerprint(secret_digest: &str) -> String {
    let digest = Sha256::digest(format!("centaur-api-client-token:{secret_digest}").as_bytes());
    hex::encode(&digest[..16])
}

fn secret_matches(stored_digest: &str, secret: &str) -> bool {
    let digest = hex::encode(Sha256::digest(secret.as_bytes()));
    bool::from(digest.as_bytes().ct_eq(stored_digest.as_bytes()))
}

/// The requested scopes, which must all belong to the client; all of the
/// client's scopes when none are requested.
fn granted_scopes(
    client_scopes: &[String],
    requested: Option<&str>,
) -> Result<Vec<String>, OAuthError> {
    let requested: Vec<&str> = requested.unwrap_or_default().split_whitespace().collect();
    if requested.is_empty() {
        return Ok(client_scopes.to_vec());
    }
    if requested
        .iter()
        .any(|scope| !client_scopes.iter().any(|allowed| allowed == scope))
    {
        return Err(OAuthError {
            status: StatusCode::BAD_REQUEST,
            error: "invalid_scope",
            description: "a requested scope is not granted to this client",
        });
    }
    let mut scopes: Vec<String> = requested.into_iter().map(str::to_owned).collect();
    scopes.sort();
    scopes.dedup();
    Ok(scopes)
}

/// An RFC 6749 section 5.2 error response.
#[derive(Debug)]
struct OAuthError {
    status: StatusCode,
    error: &'static str,
    description: &'static str,
}

impl OAuthError {
    fn invalid_request(description: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error: "invalid_request",
            description,
        }
    }

    fn invalid_client() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            error: "invalid_client",
            description: "client authentication failed",
        }
    }

    fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error: "temporarily_unavailable",
            description: "the token endpoint is unavailable",
        }
    }
}

impl IntoResponse for OAuthError {
    fn into_response(self) -> Response {
        let mut response = (
            self.status,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({ "error": self.error, "error_description": self.description })),
        )
            .into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Basic realm=\"centaur-api\""),
            );
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn principal(id: i64, foreign_id: Option<&str>, default: bool) -> ApiClientPrincipal {
        ApiClientPrincipal {
            principal_id: id,
            foreign_id: foreign_id.map(str::to_owned),
            default,
        }
    }

    #[test]
    fn select_principal_honors_request_binding_and_default() {
        let attached = [
            principal(1, Some("eval-default"), true),
            principal(2, Some("eval-other"), false),
        ];
        let default = oid(PRINCIPAL_OID_PREFIX, 1);
        let other = oid(PRINCIPAL_OID_PREFIX, 2);

        assert_eq!(select_principal(&attached, None, None).unwrap(), default);
        assert_eq!(
            select_principal(&attached, Some("eval-other"), None).unwrap(),
            other
        );
        assert_eq!(
            select_principal(&attached, Some(&other), Some(&default)).unwrap(),
            other,
            "an explicit request wins so the runtime can report the principal conflict"
        );
        assert_eq!(
            select_principal(&attached, None, Some(&other)).unwrap(),
            other
        );
    }

    #[test]
    fn select_principal_rejects_unattached_principals() {
        let attached = [principal(1, Some("eval-default"), true)];
        let unattached = oid(PRINCIPAL_OID_PREFIX, 9);

        for (requested, bound) in [
            (Some("slack-user-t1-u1"), None),
            (Some(unattached.as_str()), None),
            (None, Some(unattached.as_str())),
        ] {
            assert!(matches!(
                select_principal(&attached, requested, bound),
                Err(ApiError::Forbidden(_))
            ));
        }
    }

    #[test]
    fn select_principal_requires_a_choice_without_a_default() {
        let single = [principal(1, None, false)];
        assert_eq!(
            select_principal(&single, None, None).unwrap(),
            oid(PRINCIPAL_OID_PREFIX, 1)
        );

        let several = [principal(1, None, false), principal(2, None, false)];
        assert!(matches!(
            select_principal(&several, None, None),
            Err(ApiError::BadRequest(_))
        ));
        assert!(matches!(
            select_principal(&[], None, None),
            Err(ApiError::BadRequest(_))
        ));
    }

    #[test]
    fn clients_own_only_their_thread_key_namespace() {
        let client = ApiClientContext::testing("acl_abc", &[]);
        let owns = |key: &str| client.owns_thread_key(&ThreadKey::parse(key).unwrap());

        assert!(owns("api:acl_abc:eval-1"));
        for key in [
            "api:acl_abc:",
            "api:acl_abcd:eval-1",
            "api:acl_ab:c:eval-1",
            "api:eval-1",
            "slack:T1:C1:1.2",
        ] {
            assert!(!owns(key), "{key}");
        }
    }

    #[test]
    fn clients_release_only_sandboxes_of_their_own_sessions() {
        let client = ApiClientContext::testing("acl_abc", &[]);
        let may_release = |key: &str| {
            crate::routes::api_client_may_touch(
                &client,
                "/api/session/{thread_key}/sandbox",
                Some(ThreadKey::parse(key).unwrap()),
            )
        };

        assert!(may_release("api:acl_abc:eval-1"));
        assert!(!may_release("api:acl_other:eval-1"));
        assert!(!may_release("slack:T1:C1:1.2"));
    }

    const TEST_SECRET_DIGEST: &str = "test-secret-digest";

    /// The live record of the client `acl_test`.
    fn client_record(scopes: &[&str]) -> ApiClient {
        ApiClient {
            id: 7,
            name: "client".to_owned(),
            secret_digest: TEST_SECRET_DIGEST.to_owned(),
            scopes: scopes.iter().map(|scope| (*scope).to_owned()).collect(),
            disabled: false,
        }
    }

    /// The caller that a token of `acl_test` with `scopes` authenticates as.
    fn token_caller(scopes: &[&str]) -> AuthenticatedCaller {
        let auth = crate::ApiAuthConfig::testing("jwt-secret");
        let scopes: Vec<String> = scopes.iter().map(|scope| (*scope).to_owned()).collect();
        let token = auth
            .mint_api_client_token(
                "acl_test",
                &secret_fingerprint(TEST_SECRET_DIGEST),
                &scopes,
                time::OffsetDateTime::now_utc().unix_timestamp(),
            )
            .unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        auth.authenticate(&headers).unwrap()
    }

    #[test]
    fn a_workflow_scope_admits_only_the_workflow_it_names() {
        let scopes = ["sessions:read", "workflows:run:nightly_report"];
        let mut caller = token_caller(&scopes);
        let client = admit_api_client(Some(client_record(&scopes)), &mut caller).unwrap();

        assert!(caller.has_capability(Capability::WorkflowRunStart));
        assert!(caller.has_capability(Capability::WorkflowRunRead));
        assert!(client.names_a_workflow());
        assert!(client.may_run_workflow("nightly_report"));
        // api-rs trims the workflow name of a run request.
        assert!(client.may_run_workflow(" nightly_report "));
        for other in ["weekly_report", "nightly_report_v2", "nightly", "*", ""] {
            assert!(!client.may_run_workflow(other), "{other:?}");
        }
    }

    #[test]
    fn a_workflow_named_by_a_pattern_is_no_wildcard() {
        let scopes = ["workflows:run:*", "workflows:run:nightly_*"];
        let mut caller = token_caller(&scopes);
        let client = admit_api_client(Some(client_record(&scopes)), &mut caller).unwrap();
        for workflow_name in ["nightly_report", "weekly_report"] {
            assert!(!client.may_run_workflow(workflow_name), "{workflow_name}");
        }
    }

    #[test]
    fn a_client_with_only_session_scopes_reaches_no_workflow_route() {
        let scopes = ["sessions:read", "sessions:write"];
        let mut caller = token_caller(&scopes);
        let client = admit_api_client(Some(client_record(&scopes)), &mut caller).unwrap();

        assert!(!caller.has_capability(Capability::WorkflowRunStart));
        assert!(!caller.has_capability(Capability::WorkflowRunRead));
        assert!(!client.names_a_workflow());
        assert!(!client.may_run_workflow("nightly_report"));
        assert!(caller.has_capability(Capability::SessionsWrite));
    }

    #[test]
    fn a_removed_workflow_scope_is_refused_on_the_next_request() {
        let token_scopes = [
            "workflows:run:nightly_report",
            "workflows:run:weekly_report",
        ];

        // The admin removed one of the 2 workflows after the token was issued.
        let mut caller = token_caller(&token_scopes);
        let client = admit_api_client(
            Some(client_record(&["workflows:run:weekly_report"])),
            &mut caller,
        )
        .unwrap();
        assert!(!client.may_run_workflow("nightly_report"));
        assert!(client.may_run_workflow("weekly_report"));
        assert!(caller.has_capability(Capability::WorkflowRunStart));

        // The admin removed each workflow: the guard refuses the 2 routes.
        for live_scopes in [&["sessions:read"][..], &[][..]] {
            let mut caller = token_caller(&token_scopes);
            let client = admit_api_client(Some(client_record(live_scopes)), &mut caller).unwrap();
            assert!(!caller.has_capability(Capability::WorkflowRunStart));
            assert!(!caller.has_capability(Capability::WorkflowRunRead));
            assert!(!client.names_a_workflow());
            assert!(!client.may_run_workflow("nightly_report"));
        }

        // The admin changed the workflow to another one: the token names
        // only the old one, so it starts nothing until the client gets a new
        // token.
        let mut caller = token_caller(&["workflows:run:nightly_report"]);
        let client = admit_api_client(
            Some(client_record(&["workflows:run:weekly_report"])),
            &mut caller,
        )
        .unwrap();
        assert!(!caller.has_capability(Capability::WorkflowRunStart));
        assert!(!caller.has_capability(Capability::WorkflowRunRead));
        assert!(!client.may_run_workflow("nightly_report"));
        assert!(!client.may_run_workflow("weekly_report"));
    }

    #[test]
    fn a_token_does_not_get_a_workflow_that_it_did_not_ask_for() {
        // The token asked for a subset of the client's scopes.
        let mut caller = token_caller(&["workflows:run:nightly_report"]);
        let client = admit_api_client(
            Some(client_record(&[
                "sessions:write",
                "workflows:run:nightly_report",
                "workflows:run:weekly_report",
            ])),
            &mut caller,
        )
        .unwrap();
        assert!(client.may_run_workflow("nightly_report"));
        assert!(!client.may_run_workflow("weekly_report"));
        assert!(!caller.has_capability(Capability::SessionsWrite));
    }

    #[test]
    fn a_disabled_deleted_or_rotated_client_is_refused() {
        let scopes = ["workflows:run:nightly_report"];

        let disabled = ApiClient {
            disabled: true,
            ..client_record(&scopes)
        };
        let rotated = ApiClient {
            secret_digest: "another-secret-digest".to_owned(),
            ..client_record(&scopes)
        };
        for record in [Some(disabled), None, Some(rotated)] {
            let mut caller = token_caller(&scopes);
            assert!(matches!(
                admit_api_client(record, &mut caller),
                Err(ApiError::Unauthorized(_))
            ));
        }
    }

    #[test]
    fn a_workflow_scope_opens_only_the_run_start_and_run_read_routes() {
        let client = ApiClientContext::testing("acl_abc", &["nightly_report"]);
        let touches = |route: &str, thread_key: Option<&str>| {
            crate::routes::api_client_may_touch(
                &client,
                route,
                thread_key.map(|key| ThreadKey::parse(key).unwrap()),
            )
        };

        assert!(touches("/api/workflows/runs", None));
        assert!(touches("/api/workflows/runs/{run_id}", None));
        for route in [
            "/api/workflows/runs/{run_id}/cancel",
            "/api/workflows/schedules",
            "/api/workflows/events",
            "/api/workflows/actions/invoke",
            "/api/workflows",
            "/api/workflows/runs/",
            "/api/sandboxes/drain",
            "/api/slack/external-team-ids",
            "/api/provider-health",
            "/api/v1/console/workflows/{id}/runs",
        ] {
            assert!(!touches(route, None), "{route}");
        }

        // The session rule does not change: own thread keys only.
        assert!(touches(
            "/api/session/{thread_key}",
            Some("api:acl_abc:eval-1")
        ));
        for key in ["api:acl_other:eval-1", "slack:T1:C1:1.2"] {
            assert!(!touches("/api/session/{thread_key}", Some(key)), "{key}");
            assert!(
                !touches("/api/session/{thread_key}/events", Some(key)),
                "{key}"
            );
        }
        assert!(!touches("/api/session/{thread_key}", None));

        // A client that names no workflow reaches no workflow route.
        let session_only = ApiClientContext::testing("acl_abc", &[]);
        for route in ["/api/workflows/runs", "/api/workflows/runs/{run_id}"] {
            assert!(
                !crate::routes::api_client_may_touch(&session_only, route, None),
                "{route}"
            );
        }
    }

    #[test]
    fn idempotency_keys_stay_in_the_namespace_of_the_client() {
        let client = ApiClientContext::testing("acl_abc", &["nightly_report"]);
        assert_eq!(client.idempotency_key("job-1"), "api:acl_abc:job-1");
        assert_ne!(
            client.idempotency_key("job-1"),
            ApiClientContext::testing("acl_other", &["nightly_report"]).idempotency_key("job-1")
        );
    }

    #[test]
    fn api_client_metadata_nests_caller_keys() {
        assert_eq!(
            api_client_metadata(
                "acl_x",
                Some(json!({ "slack_user_id": "U1", "requester_principal_foreign_id": "p" }))
            ),
            json!({
                "api_client_id": "acl_x",
                "client_metadata": { "slack_user_id": "U1", "requester_principal_foreign_id": "p" }
            })
        );
        assert_eq!(
            api_client_metadata("acl_x", None),
            json!({ "api_client_id": "acl_x" })
        );
    }

    #[test]
    fn client_credentials_accepts_basic_or_form_but_not_both() {
        let mut headers = HeaderMap::new();
        let encoded = general_purpose::STANDARD.encode("acl_x:acs_s%2Bcret");
        headers.insert(
            header::AUTHORIZATION,
            format!("Basic {encoded}").parse().unwrap(),
        );
        assert_eq!(
            client_credentials(&headers, &TokenRequest::default()).unwrap(),
            ("acl_x".to_owned(), "acs_s+cret".to_owned())
        );

        let form = TokenRequest {
            client_id: Some("acl_x".to_owned()),
            client_secret: Some("acs_secret".to_owned()),
            ..TokenRequest::default()
        };
        assert_eq!(
            client_credentials(&HeaderMap::new(), &form).unwrap(),
            ("acl_x".to_owned(), "acs_secret".to_owned())
        );
        assert_eq!(
            client_credentials(&headers, &form).unwrap_err().error,
            "invalid_request"
        );
        assert_eq!(
            client_credentials(&HeaderMap::new(), &TokenRequest::default())
                .unwrap_err()
                .error,
            "invalid_client"
        );
    }

    /// A client secret as the Console makes one: `acs_`, then 64 hex digits.
    fn client_secret() -> String {
        format!("acs_{}", "0123456789abcdef".repeat(4))
    }

    /// Keeps the fields of each event that this thread logs, as `name=value`
    /// in the order of the names.
    #[derive(Clone, Default)]
    struct EventLog(Arc<Mutex<Vec<String>>>);

    impl tracing::Subscriber for EventLog {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeSet::new();
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    fields.insert(format!("{}={value:?}", field.name()));
                },
            );
            let fields: Vec<String> = fields.into_iter().collect();
            self.0.lock().unwrap().push(fields.join(" "));
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// The fields of the log line that a refused sign-in with `client_id`
    /// writes.
    fn refused_sign_in_log(client_id: &str) -> String {
        let log = EventLog::default();
        tracing::subscriber::with_default(log.clone(), || {
            // tracing keeps, for each log line, whether a subscriber wants
            // it. A test on another thread can get to the line first, with no
            // subscriber, and then tracing keeps "no". So get to the line,
            // make tracing ask this subscriber, and then log again.
            log_refused_sign_in(client_id);
            tracing::callsite::rebuild_interest_cache();
            log.0.lock().unwrap().clear();
            log_refused_sign_in(client_id);
        });
        let mut events = log.0.lock().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        events.remove(0)
    }

    #[test]
    fn a_client_id_has_the_shape_that_the_id_generator_gives() {
        for row_id in [1, 2, 61, 62, 3_844, 1_000_000, i64::MAX] {
            let client_id = oid(API_CLIENT_OID_PREFIX, row_id);
            assert!(has_client_id_shape(&client_id), "{client_id}");
        }
        // The 2 ends of the length range are those of the generator.
        let code_length = |row_id| oid(API_CLIENT_OID_PREFIX, row_id).len() - "acl_".len();
        assert_eq!(code_length(1), *API_CLIENT_ID_CODE_LENGTH.start());
        assert_eq!(code_length(i64::MAX), *API_CLIENT_ID_CODE_LENGTH.end());

        for text in [
            "",
            "acl_",
            "acl_abcd123",
            "acl_abcd123456789",
            "aclabcd12345",
            "acl-abcd1234",
            "ACL_abcd1234",
            "prn_abcd1234",
            "acs_abcd1234",
            " acl_abcd1234",
            "acl_abcd1234\n",
            "acl_abcd_234",
            "acl_abcd:234",
            "acl_abcd123é",
        ] {
            assert!(!has_client_id_shape(text), "{text:?}");
        }
    }

    #[test]
    fn a_refused_sign_in_logs_a_client_id_that_has_the_shape() {
        let client_id = oid(API_CLIENT_OID_PREFIX, 7);
        assert_eq!(
            refused_sign_in_log(&client_id),
            format!("client_id={client_id:?} message=API client authentication failed")
        );
    }

    #[test]
    fn a_refused_sign_in_logs_no_part_of_a_text_that_is_not_a_client_id() {
        let secret = client_secret();
        let client_id = oid(API_CLIENT_OID_PREFIX, 7);
        for text in [
            // A secret in the place of the client id.
            secret.clone(),
            // A secret and then the client id, as one text.
            format!("{secret}{client_id}"),
            // The client id and then a secret, as one text.
            format!("{client_id}{secret}"),
            String::new(),
            // A very long text that starts as a client id starts.
            format!("acl_{}", "a".repeat(1 << 20)),
        ] {
            // The line has these 3 fields and no other field.
            assert_eq!(
                refused_sign_in_log(&text),
                format!(
                    "client_id=\"<malformed>\" client_id_length={} \
                     message=API client authentication failed",
                    text.len()
                )
            );
        }
    }

    #[tokio::test]
    async fn a_sign_in_with_a_text_that_is_not_a_client_id_gets_invalid_client() {
        // No database is at this address. The lookup of a text that is not a
        // client id does not use the database.
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://127.0.0.1:1/none")
            .unwrap();
        let state =
            AppState::unready(crate::ApiAuthConfig::testing("jwt-secret")).with_console_db(pool);
        let secret = client_secret();
        let request = TokenRequest {
            grant_type: Some("client_credentials".to_owned()),
            client_id: Some(format!("{secret}{}", oid(API_CLIENT_OID_PREFIX, 7))),
            client_secret: Some(secret),
            scope: None,
        };

        let error = issue_token(&state, &HeaderMap::new(), Ok(axum::Form(request)))
            .await
            .unwrap_err();
        assert_eq!(
            (error.status, error.error),
            (StatusCode::UNAUTHORIZED, "invalid_client")
        );
    }

    #[tokio::test]
    async fn event_streams_end_with_an_error_only_when_access_ends() {
        let cut: Vec<_> =
            end_events_when(stream::pending::<Result<Event, Infallible>>(), ready(()))
                .collect()
                .await;
        assert_eq!(cut.len(), 1, "a revoked stream ends with one error event");

        let finished: Vec<_> = end_events_when(
            stream::iter([Ok(Event::default().data("line"))]),
            std::future::pending(),
        )
        .collect()
        .await;
        assert_eq!(
            finished.len(),
            1,
            "a stream that finishes on its own adds nothing"
        );
    }

    #[test]
    fn rotating_the_secret_changes_its_fingerprint() {
        let original = hex::encode(Sha256::digest(b"acs_original"));
        let rotated = hex::encode(Sha256::digest(b"acs_rotated"));
        assert_eq!(secret_fingerprint(&original), secret_fingerprint(&original));
        assert_ne!(secret_fingerprint(&original), secret_fingerprint(&rotated));
        assert!(!original.contains(&secret_fingerprint(&original)));
    }

    #[test]
    fn secret_matches_only_the_stored_digest() {
        let digest = hex::encode(Sha256::digest(b"acs_secret"));
        assert!(secret_matches(&digest, "acs_secret"));
        assert!(!secret_matches(&digest, "acs_other"));
        assert!(!secret_matches("", "acs_secret"));
    }

    #[test]
    fn granted_scopes_must_belong_to_the_client() {
        let client = vec!["sessions:read".to_owned(), "sessions:write".to_owned()];
        assert_eq!(granted_scopes(&client, None).unwrap(), client);
        assert_eq!(
            granted_scopes(&client, Some(" sessions:read sessions:read ")).unwrap(),
            vec!["sessions:read".to_owned()]
        );
        assert_eq!(
            granted_scopes(&client[..1], Some("sessions:write"))
                .unwrap_err()
                .error,
            "invalid_scope"
        );
    }
}
