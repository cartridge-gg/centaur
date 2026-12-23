//! Database-backed tests for the workflow scope of an API client
//! (`workflows:run:<workflow_name>`), through the real router: the token
//! endpoint, the guard, and the live record of the client.
//!
//! The runtime is not started here. So a request that the guard admits ends
//! with `503`, and a request that the guard refuses ends with `401` or `403`.
//! The unit tests in `routes.rs` and `api_clients.rs` cover the checks that the
//! handlers make after the guard. See `tests_db.rs` for the database rules.
//!
//! The Console route that lists the registered workflows needs a runtime. Its
//! checks are in `check_the_registered_workflows_route`, which the test in
//! `tests_db.rs` that starts a runtime calls.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
    response::Response,
};
use centaur_console_db::{
    areas::admin::{create_api_client, set_api_client_disabled, update_api_client},
    oid,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use tower::ServiceExt;

use super::tests_db::test_pool;
use crate::{ApiAuthConfig, AppState, build_router_with_app_state};

const ADMITTED: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const RUN_ID: &str = "00000000-0000-0000-0000-000000000001";

struct TestClient {
    id: i64,
    client_id: String,
    secret: String,
    name: String,
}

struct Fixture {
    pool: PgPool,
    app: Router,
    unique: String,
    admin: i64,
}

impl Fixture {
    async fn new() -> Option<Self> {
        let pool = test_pool().await?;
        let unique = unique();
        let admin: i64 = sqlx::query_scalar(
            "INSERT INTO users (email, admin, status, created_at, updated_at) \
             VALUES ($1, true, 'active', now(), now()) RETURNING id",
        )
        .bind(format!("api-client-workflows-{unique}@example.com"))
        .fetch_one(&pool)
        .await
        .unwrap();
        let state =
            AppState::unready(ApiAuthConfig::testing("test-secret")).with_console_db(pool.clone());
        Some(Self {
            pool,
            app: build_router_with_app_state(state),
            unique,
            admin,
        })
    }

    async fn client(&self, label: &str, scopes: &[&str]) -> TestClient {
        let name = format!("{label}-{}", self.unique);
        let secret = format!("acs_test_{name}");
        let id = create_api_client(
            &self.pool,
            &name,
            &owned(scopes),
            self.admin,
            &hex::encode(Sha256::digest(secret.as_bytes())),
            None,
        )
        .await
        .unwrap();
        TestClient {
            id,
            client_id: oid("acl", id),
            secret,
            name,
        }
    }

    /// The token endpoint's answer for `client`, asking for `scope` when given.
    async fn token_response(
        &self,
        client: &TestClient,
        scope: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut form = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}",
            client.client_id, client.secret
        );
        if let Some(scope) = scope {
            form.push_str(&format!("&scope={}", urlencoding::encode(scope)));
        }
        let response = self
            .app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/oauth/token")
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from(form))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap())
    }

    async fn token(&self, client: &TestClient) -> String {
        let (status, body) = self.token_response(client, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body["access_token"].as_str().unwrap().to_owned()
    }

    async fn status(&self, token: &str, method: Method, uri: &str) -> StatusCode {
        let body = if method == Method::POST {
            Body::from(
                r#"{"workflow_name":"nightly_report","event_name":"test.event","payload":{}}"#,
            )
        } else {
            Body::empty()
        };
        self.app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(body)
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }
}

fn unique() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("operating system randomness");
    hex::encode(bytes)
}

fn owned(scopes: &[&str]) -> Vec<String> {
    scopes.iter().map(|scope| (*scope).to_owned()).collect()
}

fn run_path() -> String {
    format!("/api/workflows/runs/{RUN_ID}")
}

fn session_path(thread_key: &str) -> String {
    format!("/api/session/{}", urlencoding::encode(thread_key))
}

/// Each route under `/api/workflows` and each other api-rs route family, apart
/// from the 2 routes that a workflow scope opens.
fn routes_that_stay_closed() -> Vec<(Method, String)> {
    vec![
        (Method::GET, "/api/workflows/runs".to_owned()),
        (Method::POST, format!("{}/cancel", run_path())),
        (Method::GET, "/api/workflows/schedules".to_owned()),
        (Method::POST, "/api/workflows/events".to_owned()),
        (Method::POST, "/api/workflows/actions/invoke".to_owned()),
        (Method::POST, "/api/sandboxes/drain".to_owned()),
        (Method::GET, "/api/slack/external-team-ids".to_owned()),
        (Method::GET, "/api/provider-health".to_owned()),
    ]
}

#[tokio::test]
async fn a_workflow_scope_opens_only_the_run_start_and_run_read_routes() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let client = fixture
        .client("workflow-only", &["workflows:run:nightly_report"])
        .await;
    let (status, body) = fixture.token_response(&client, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["scope"], "workflows:run:nightly_report");
    let token = body["access_token"].as_str().unwrap();

    assert_eq!(
        fixture
            .status(token, Method::POST, "/api/workflows/runs")
            .await,
        ADMITTED
    );
    assert_eq!(
        fixture.status(token, Method::GET, &run_path()).await,
        ADMITTED
    );
    for (method, uri) in routes_that_stay_closed() {
        assert_eq!(
            fixture.status(token, method.clone(), &uri).await,
            StatusCode::FORBIDDEN,
            "{method} {uri}"
        );
    }
    // The client has no session scope, so it reaches no session, also not
    // one in its own namespace.
    let own = session_path(&format!("api:{}:job-1", client.client_id));
    for method in [Method::GET, Method::POST] {
        assert_eq!(
            fixture.status(token, method.clone(), &own).await,
            StatusCode::FORBIDDEN,
            "{method}"
        );
    }
}

#[tokio::test]
async fn a_client_with_only_session_scopes_cannot_start_or_read_a_workflow_run() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let client = fixture
        .client("session-only", &["sessions:read", "sessions:write"])
        .await;
    let token = fixture.token(&client).await;

    assert_eq!(
        fixture
            .status(&token, Method::POST, "/api/workflows/runs")
            .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture.status(&token, Method::GET, &run_path()).await,
        StatusCode::FORBIDDEN
    );
    // The client cannot ask for a workflow scope that it does not have.
    let (status, body) = fixture
        .token_response(&client, Some("workflows:run:nightly_report"))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "invalid_scope");
}

#[tokio::test]
async fn a_workflow_scope_does_not_change_the_session_rule() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let client = fixture
        .client(
            "sessions-and-workflow",
            &[
                "sessions:read",
                "sessions:write",
                "workflows:run:nightly_report",
            ],
        )
        .await;
    let other = fixture
        .client("other", &["sessions:read", "workflows:run:nightly_report"])
        .await;
    let token = fixture.token(&client).await;

    let own = session_path(&format!("api:{}:job-1", client.client_id));
    assert_eq!(fixture.status(&token, Method::GET, &own).await, ADMITTED);
    for thread_key in [
        format!("api:{}:job-1", other.client_id),
        "slack:T1:C1:1.2".to_owned(),
        format!("workflow:nightly_report:{}", client.client_id),
    ] {
        assert_eq!(
            fixture
                .status(&token, Method::GET, &session_path(&thread_key))
                .await,
            StatusCode::FORBIDDEN,
            "{thread_key}"
        );
    }
    assert_eq!(
        fixture
            .status(&token, Method::POST, "/api/workflows/runs")
            .await,
        ADMITTED
    );
    for (method, uri) in routes_that_stay_closed() {
        assert_eq!(
            fixture.status(&token, method.clone(), &uri).await,
            StatusCode::FORBIDDEN,
            "{method} {uri}"
        );
    }

    // A token that asked for the session scopes only has no workflow access.
    let (status, body) = fixture
        .token_response(&client, Some("sessions:read sessions:write"))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let narrow = body["access_token"].as_str().unwrap();
    assert_eq!(
        fixture
            .status(narrow, Method::POST, "/api/workflows/runs")
            .await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        fixture.status(narrow, Method::GET, &run_path()).await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn a_removed_workflow_scope_and_a_disabled_client_are_refused_on_the_next_request() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let client = fixture
        .client(
            "revoked",
            &["sessions:read", "workflows:run:nightly_report"],
        )
        .await;
    let token = fixture.token(&client).await;
    let start = || fixture.status(&token, Method::POST, "/api/workflows/runs");
    let read = || async { fixture.status(&token, Method::GET, &run_path()).await };
    assert_eq!(start().await, ADMITTED);
    assert_eq!(read().await, ADMITTED);

    // The admin removes the workflow scope. The token is still valid for the
    // session scope, and it starts and reads no workflow run.
    update_api_client(
        &fixture.pool,
        client.id,
        &client.name,
        &owned(&["sessions:read"]),
    )
    .await
    .unwrap();
    assert_eq!(start().await, StatusCode::FORBIDDEN);
    assert_eq!(read().await, StatusCode::FORBIDDEN);
    let own = session_path(&format!("api:{}:job-1", client.client_id));
    assert_eq!(fixture.status(&token, Method::GET, &own).await, ADMITTED);

    // The admin gives the scope back, then disables the client.
    update_api_client(
        &fixture.pool,
        client.id,
        &client.name,
        &owned(&["sessions:read", "workflows:run:nightly_report"]),
    )
    .await
    .unwrap();
    assert_eq!(start().await, ADMITTED);
    set_api_client_disabled(&fixture.pool, client.id, true)
        .await
        .unwrap();
    assert_eq!(start().await, StatusCode::UNAUTHORIZED);
    assert_eq!(read().await, StatusCode::UNAUTHORIZED);
    let (status, body) = fixture.token_response(&client, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
}

const WORKFLOW_LIST: &str = "/api/v1/console/api_clients/workflows";
const CONSOLE_HOST: &str = "console.example.test";
const CONSOLE_ORIGIN: &str = "https://console.example.test";
const MEMBER_PASSWORD: &str = "fake-test-password";

/// A request to the Console host, with the session cookie when given.
fn console_request(
    method: Method,
    uri: &str,
    cookie: Option<&str>,
) -> axum::http::request::Builder {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::HOST, CONSOLE_HOST);
    match cookie {
        Some(cookie) => request.header(header::COOKIE, cookie),
        None => request,
    }
}

fn session_cookie(response: &Response) -> Option<String> {
    response
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .find(|value| value.starts_with("_centaur_console_session="))
        .map(|value| value.split(';').next().unwrap().to_owned())
}

/// The session cookie of a new active Console user that is not an admin.
async fn member_cookie(app: &Router, pool: &PgPool) -> String {
    let email = format!("api-client-workflows-member-{}@example.com", unique());
    sqlx::query(
        "INSERT INTO users (email, admin, status, password_digest, created_at, updated_at) \
         VALUES ($1, false, 'active', $2, now(), now())",
    )
    .bind(&email)
    .bind(bcrypt::hash(MEMBER_PASSWORD, 4).unwrap())
    .execute(pool)
    .await
    .unwrap();
    let login_page = console_request(Method::GET, "/login", None)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(login_page).await.unwrap();
    let login_cookie = session_cookie(&response).expect("the login page sets a session cookie");
    let form = format!(
        "email={}&password={MEMBER_PASSWORD}",
        urlencoding::encode(&email)
    );
    let sign_in = console_request(Method::POST, "/login", Some(&login_cookie))
        .header(header::ORIGIN, CONSOLE_ORIGIN)
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(form))
        .unwrap();
    let response = app.clone().oneshot(sign_in).await.unwrap();
    assert_eq!(response.status(), StatusCode::FOUND);
    session_cookie(&response).expect("the member signs in")
}

/// The Console route that lists the registered workflows for the API client
/// form. It needs a workflow runtime, so the test in `tests_db.rs` that starts
/// one calls this function. `app` has the Console routes for API clients, and
/// its workflow discovery found `weekly_report` and `nightly_report`.
pub(super) async fn check_the_registered_workflows_route(
    app: &Router,
    pool: &PgPool,
    admin: i64,
    admin_cookie: &str,
) {
    let list = |cookie: Option<String>| async move {
        let request = console_request(Method::GET, WORKFLOW_LIST, cookie.as_deref())
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request).await.unwrap()
    };

    // A Console admin gets the names in sorted order.
    let response = list(Some(admin_cookie.to_owned())).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "data": ["nightly_report", "weekly_report"] })
    );

    // A caller with no credential is refused.
    assert_eq!(list(None).await.status(), StatusCode::UNAUTHORIZED);

    // A signed-in Console user that is not an admin is refused.
    let member = member_cookie(app, pool).await;
    assert_eq!(list(Some(member)).await.status(), StatusCode::FORBIDDEN);

    // An API client is refused, also a client that can start a workflow.
    let fixture = Fixture {
        pool: pool.clone(),
        app: app.clone(),
        unique: unique(),
        admin,
    };
    let client = fixture
        .client(
            "lists-workflows",
            &["sessions:read", "workflows:run:nightly_report"],
        )
        .await;
    let token = fixture.token(&client).await;
    assert_eq!(
        fixture.status(&token, Method::GET, WORKFLOW_LIST).await,
        StatusCode::FORBIDDEN
    );
}
