//! How `/mcp` decides who is calling.
//!
//! `CENTAUR_MCP_AUTH` selects one of two modes:
//!
//! - `oauth` (the default): the caller sends the bearer that Console's MCP
//!   OAuth pages issue. api-rs checks it with `CENTAUR_JWT_SIGNING_SECRET`.
//! - `iap`: the deployment puts `/mcp` behind Google Cloud IAP. IAP signs in
//!   the person and adds a signed header to the request. api-rs checks that
//!   header (see [`super::iap`]) and takes the identity from it. No MCP bearer
//!   exists in this mode: the bearer is not read, and the pages that issue it
//!   are not served.
//!
//! IAP mode fails closed. A request with no valid header for the configured
//! audience is refused on every host, so a caller that reaches api-rs without
//! going through IAP gets nothing. api-rs does not start in IAP mode without an
//! audience and an email domain list.
//!
//! `CENTAUR_MCP_IAP_HOSTED_DOMAIN` selects the rule for an assertion that
//! states no Google Workspace domain (`hd`):
//!
//! - `required` (the default): the assertion is refused.
//! - `optional`: the assertion is admitted when the domain of its email address
//!   is allowed. IAP signs no `hd` for a request that it authenticated with an
//!   OAuth access token, so a client that sends an access token needs this
//!   rule.
//!
//! An `hd` that is present must be an allowed domain with each rule.
//!
//! `CENTAUR_MCP_IAP_RESOURCE_METADATA=google` makes api-rs serve the
//! protected-resource metadata of `/mcp` (RFC 9728) in IAP mode. The metadata
//! names Google as the authorization server, so an MCP client that has an OAuth
//! client of its own can sign in to Google and send the access token. The
//! metadata holds no secret and gives no access: IAP and the checks above
//! decide on each request.

use std::{
    collections::HashMap,
    env,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

use axum::{
    Json,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use centaur_console_db::{
    ConsoleUserStatus,
    areas::auth_pages::{
        IdentityLinkState, SsoIdentity, identity_link_state, link_or_provision_user,
        provision_user_principal,
    },
    model::{self, ConsoleModel},
};
use serde_json::json;
use sqlx::PgPool;
use time::OffsetDateTime;

use super::{
    McpPrincipal,
    iap::{IAP_ASSERTION_HEADER, IAP_JWKS_URL, IapError, IapIdentity, IapVerifier},
};
use crate::routes::AppState;

const MCP_AUTH_ENV: &str = "CENTAUR_MCP_AUTH";
const MCP_IAP_AUDIENCE_ENV: &str = "CENTAUR_MCP_IAP_AUDIENCE";
const MCP_IAP_HOSTED_DOMAIN_ENV: &str = "CENTAUR_MCP_IAP_HOSTED_DOMAIN";
const MCP_IAP_RESOURCE_METADATA_ENV: &str = "CENTAUR_MCP_IAP_RESOURCE_METADATA";
const EMAIL_DOMAINS_ENV: &str = "CENTAUR_CONSOLE_SSO_EMAIL_DOMAINS";

/// The `user_identities.provider` of an identity IAP signed in. It is not the
/// key of Console's Google sign-in: IAP names an account in its own form
/// (`accounts.google.com:<id>`), and the two are never compared. The person is
/// still one Console user, linked by the verified email address.
const IAP_IDENTITY_PROVIDER: &str = "google-iap";

/// A resolved identity is trusted for this long. After that the next request
/// reads the Console database again, so a disabled user stops within this time.
const IDENTITY_MAX_AGE: Duration = Duration::from_secs(60);
/// Most identities kept. Only a person IAP let through gets an entry.
const IDENTITY_CACHE_LIMIT: usize = 4096;
/// Time limit of one request for Google's IAP keys.
const KEY_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// The issuer of Google's OAuth 2.0 authorization server.
const GOOGLE_ISSUER: &str = "https://accounts.google.com";
/// The scopes of an access token that IAP accepts: IAP reads the account and
/// its email address from the token.
const GOOGLE_SCOPES: [&str; 2] = ["openid", "email"];

/// The log line of every request refused in IAP mode. Alerts match this text:
/// behind IAP no refusal is expected, so one line means that a caller got
/// around IAP, or that the audience setting is wrong.
const REFUSED_LOG: &str = "refused an MCP request in IAP mode";
/// The log line of a Console user made by a first `/mcp` call in IAP mode.
/// Alerts match this text.
const USER_CREATED_LOG: &str = "created a Console user from an IAP sign-in";

/// How `/mcp` authenticates, read from the environment at startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpAuthConfig {
    /// The bearer that Console's MCP OAuth pages issue.
    OAuth,
    /// Google Cloud IAP's signed header.
    Iap(McpIapConfig),
}

/// The settings of the IAP mode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpIapConfig {
    audience: String,
    email_domains: Vec<String>,
    hosted_domain: HostedDomainRule,
    resource_metadata: ResourceMetadata,
}

impl McpIapConfig {
    /// The rule for an assertion with no hosted domain, as
    /// `CENTAUR_MCP_IAP_HOSTED_DOMAIN` spells it.
    pub fn hosted_domain_rule(&self) -> &'static str {
        self.hosted_domain.name()
    }

    /// The protected-resource metadata that api-rs serves, as
    /// `CENTAUR_MCP_IAP_RESOURCE_METADATA` spells it.
    pub fn resource_metadata(&self) -> &'static str {
        self.resource_metadata.name()
    }
}

/// The protected-resource metadata of `/mcp` in IAP mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResourceMetadata {
    /// Not served: the metadata paths answer 404.
    None,
    /// Served, with Google as the authorization server. An MCP client that
    /// follows it signs in to Google with its own OAuth client and sends the
    /// access token. IAP accepts that token only from a client in its
    /// programmatic access list.
    Google,
}

impl ResourceMetadata {
    fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Google => "google",
        }
    }
}

/// The rule for an assertion that states no Google Workspace domain (`hd`).
///
/// IAP signs `hd` for a Workspace account that signed in through the browser
/// or with a Google ID token. It signs no `hd` for a request that it
/// authenticated with an OAuth access token, also for a Workspace account.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HostedDomainRule {
    /// Refuse the assertion.
    Required,
    /// Admit the assertion when the domain of its email address is allowed.
    /// The deployment must then make sure by other means that only accounts of
    /// its organization get through IAP.
    Optional,
}

impl HostedDomainRule {
    fn name(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Optional => "optional",
        }
    }
}

impl McpAuthConfig {
    /// Reads `CENTAUR_MCP_AUTH`, `CENTAUR_MCP_IAP_AUDIENCE`,
    /// `CENTAUR_MCP_IAP_HOSTED_DOMAIN`, `CENTAUR_MCP_IAP_RESOURCE_METADATA` and
    /// `CENTAUR_CONSOLE_SSO_EMAIL_DOMAINS`. An error is a startup error: a
    /// wrong or half-set configuration must not select a mode by accident.
    pub fn from_env() -> Result<Self, String> {
        Self::from_settings(
            env_setting(MCP_AUTH_ENV)?.as_deref(),
            env_setting(MCP_IAP_AUDIENCE_ENV)?.as_deref(),
            env_setting(MCP_IAP_HOSTED_DOMAIN_ENV)?.as_deref(),
            env_setting(MCP_IAP_RESOURCE_METADATA_ENV)?.as_deref(),
            crate::console::areas::auth_pages::sso_email_domains(),
        )
    }

    fn from_settings(
        mode: Option<&str>,
        audience: Option<&str>,
        hosted_domain: Option<&str>,
        resource_metadata: Option<&str>,
        email_domains: Vec<String>,
    ) -> Result<Self, String> {
        let audience = audience.map(str::trim).filter(|value| !value.is_empty());
        let hosted_domain = hosted_domain
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty());
        let resource_metadata = resource_metadata
            .map(|value| value.trim().to_ascii_lowercase())
            .filter(|value| !value.is_empty());
        let iap = match mode
            .map(|value| value.trim().to_ascii_lowercase())
            .as_deref()
        {
            None | Some("oauth") => false,
            Some("iap") => true,
            Some(other) => {
                return Err(format!(
                    "{MCP_AUTH_ENV} must be 'oauth' or 'iap'; got '{other}'"
                ));
            }
        };
        if !iap {
            // An audience with no IAP mode is a lost or misspelled mode
            // setting. Starting would accept the bearer again without a sign.
            if audience.is_some() {
                return Err(format!(
                    "{MCP_IAP_AUDIENCE_ENV} is set, but {MCP_AUTH_ENV} is not 'iap'"
                ));
            }
            // The same for the other settings of the IAP mode.
            if hosted_domain.is_some() {
                return Err(format!(
                    "{MCP_IAP_HOSTED_DOMAIN_ENV} is set, but {MCP_AUTH_ENV} is not 'iap'"
                ));
            }
            if resource_metadata.is_some() {
                return Err(format!(
                    "{MCP_IAP_RESOURCE_METADATA_ENV} is set, but {MCP_AUTH_ENV} is not 'iap'"
                ));
            }
            return Ok(Self::OAuth);
        }
        // A value that is not one of the 2 names is an error: a spelling
        // mistake must not select a rule.
        let hosted_domain = match hosted_domain.as_deref() {
            None | Some("required") => HostedDomainRule::Required,
            Some("optional") => HostedDomainRule::Optional,
            Some(other) => {
                return Err(format!(
                    "{MCP_IAP_HOSTED_DOMAIN_ENV} must be 'required' or 'optional'; got '{other}'"
                ));
            }
        };
        let resource_metadata = match resource_metadata.as_deref() {
            None | Some("none") => ResourceMetadata::None,
            Some("google") => ResourceMetadata::Google,
            Some(other) => {
                return Err(format!(
                    "{MCP_IAP_RESOURCE_METADATA_ENV} must be 'none' or 'google'; got '{other}'"
                ));
            }
        };
        // A client that follows the metadata sends an OAuth access token, and
        // IAP signs no hosted domain for that token. With the default rule
        // each such client would sign in and then be refused.
        if resource_metadata == ResourceMetadata::Google
            && hosted_domain != HostedDomainRule::Optional
        {
            return Err(format!(
                "{MCP_IAP_RESOURCE_METADATA_ENV}=google requires \
                 {MCP_IAP_HOSTED_DOMAIN_ENV}=optional: a client that follows the metadata \
                 sends an OAuth access token, and IAP signs no hosted domain for it"
            ));
        }
        let Some(audience) = audience else {
            return Err(format!(
                "{MCP_AUTH_ENV}=iap requires {MCP_IAP_AUDIENCE_ENV} \
                 (/projects/<number>/global/backendServices/<id>)"
            ));
        };
        if !audience.starts_with("/projects/") {
            return Err(format!(
                "{MCP_IAP_AUDIENCE_ENV} must be the audience IAP signs for \
                 (/projects/<number>/global/backendServices/<id>); got '{audience}'"
            ));
        }
        let email_domains = email_domains
            .into_iter()
            .map(|domain| domain.trim().to_ascii_lowercase())
            .filter(|domain| !domain.is_empty())
            .collect::<Vec<_>>();
        if email_domains.is_empty() {
            return Err(format!(
                "{MCP_AUTH_ENV}=iap requires {EMAIL_DOMAINS_ENV}: \
                 the Google Workspace domains that may call /mcp"
            ));
        }
        Ok(Self::Iap(McpIapConfig {
            audience: audience.to_owned(),
            email_domains,
            hosted_domain,
            resource_metadata,
        }))
    }

    /// The mode's name, as `CENTAUR_MCP_AUTH` spells it.
    pub fn mode(&self) -> &'static str {
        match self {
            Self::OAuth => "oauth",
            Self::Iap(_) => "iap",
        }
    }
}

/// An environment setting. A value that is not UTF-8 is an error, not "unset".
fn env_setting(name: &str) -> Result<Option<String>, String> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid UTF-8")),
    }
}

/// Admits `/mcp` callers by Google IAP's signed header.
///
/// IAP decides who gets in (its IAM grants on the backend service). This proves
/// that a request came through IAP for this backend, limits it to the
/// configured Google Workspace domains, and maps the account to a Console user
/// and its principal. A first call creates the user: active, never an admin.
pub struct McpIapAuth {
    verifier: IapVerifier,
    email_domains: Vec<String>,
    hosted_domain: HostedDomainRule,
    resource_metadata: ResourceMetadata,
    identities: Mutex<HashMap<String, ResolvedIdentity>>,
}

/// The principal of a subject, as last read from the Console database.
struct ResolvedIdentity {
    email: String,
    principal: McpPrincipal,
    resolved_at: Instant,
}

impl std::fmt::Debug for McpIapAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("McpIapAuth")
            .field("verifier", &self.verifier)
            .field("email_domains", &self.email_domains)
            .field("hosted_domain", &self.hosted_domain)
            .field("resource_metadata", &self.resource_metadata)
            .finish_non_exhaustive()
    }
}

impl McpIapAuth {
    /// Checks assertions against Google's published IAP keys.
    pub fn new(config: McpIapConfig) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(KEY_FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| format!("could not build the IAP key client: {error}"))?;
        Ok(Self::with_key_source(config, IAP_JWKS_URL.to_owned(), http))
    }

    fn with_key_source(config: McpIapConfig, jwks_url: String, http: reqwest::Client) -> Self {
        Self {
            verifier: IapVerifier::new(config.audience, jwks_url, http),
            email_domains: config.email_domains,
            hosted_domain: config.hosted_domain,
            resource_metadata: config.resource_metadata,
            identities: Mutex::new(HashMap::new()),
        }
    }

    /// Whether this deployment serves protected-resource metadata in IAP mode.
    pub(crate) fn serves_resource_metadata(&self) -> bool {
        self.resource_metadata != ResourceMetadata::None
    }

    /// The protected-resource metadata (RFC 9728) of the `/mcp` endpoint at
    /// the public URL `resource`, or `None` when this deployment serves none.
    ///
    /// The metadata is public and gives no access. It tells an MCP client
    /// where a person signs in (Google) and which scopes to ask for. The
    /// client needs an OAuth client of its own, because Google registers no
    /// client on request.
    pub(crate) fn protected_resource_metadata(&self, resource: &str) -> Option<serde_json::Value> {
        match self.resource_metadata {
            ResourceMetadata::None => None,
            ResourceMetadata::Google => Some(json!({
                "resource": resource,
                "authorization_servers": [GOOGLE_ISSUER],
                "bearer_methods_supported": ["header"],
                "scopes_supported": GOOGLE_SCOPES,
            })),
        }
    }

    /// Fetches Google's IAP keys now and logs the result. Without the keys
    /// every `/mcp` request gets 503, so a deployment that cannot reach the key
    /// server shows it in the startup log and not at the first call.
    pub async fn load_keys(&self) {
        match self.verifier.load_keys().await {
            Ok(keys) => tracing::info!(keys, "loaded the IAP signing keys"),
            Err(_) => tracing::warn!(
                "could not load the IAP signing keys at startup; \
                 /mcp answers 503 until a fetch works"
            ),
        }
    }

    /// The principal of the person IAP signed in, or the response that refuses
    /// the request. Every refusal is logged, never with any part of the header.
    #[allow(clippy::result_large_err)] // The error is the HTTP response that refuses the request.
    pub(super) async fn authenticate(
        &self,
        state: &AppState,
        headers: &HeaderMap,
    ) -> Result<McpPrincipal, Response> {
        let mut verified = None;
        match self.admit(state, headers, &mut verified).await {
            Ok(principal) => Ok(principal),
            Err(refusal) => {
                // An identity is logged only when its signature held.
                match &verified {
                    Some(identity) => tracing::warn!(
                        reason = refusal.reason(),
                        email = %identity.email,
                        subject = %identity.subject,
                        "{REFUSED_LOG}"
                    ),
                    None => tracing::warn!(reason = refusal.reason(), "{REFUSED_LOG}"),
                }
                Err(refusal.into_response())
            }
        }
    }

    async fn admit(
        &self,
        state: &AppState,
        headers: &HeaderMap,
        verified: &mut Option<IapIdentity>,
    ) -> Result<McpPrincipal, Refusal> {
        let assertion = single_assertion(headers)?;
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let identity = self
            .verifier
            .verify(assertion, now)
            .await
            .map_err(Refusal::Assertion)?;
        let identity = verified.insert(identity);
        self.check_domains(identity)?;
        if let Some(principal) = self.remembered(identity) {
            return Ok(principal);
        }
        let pool = state.console_session_db().map_err(|_| {
            tracing::error!("the IAP mode of /mcp needs the Console database");
            Refusal::Unavailable
        })?;
        let principal = resolve_principal(&pool, identity).await?;
        self.remember(identity, &principal);
        Ok(principal)
    }

    /// Both the Workspace domain Google states and the domain of the address
    /// must be allowed. An address in an allowed domain that belongs to another
    /// Workspace, or the reverse, is refused.
    ///
    /// An assertion that states no Workspace domain is refused as one that
    /// names no account that can be admitted, unless the rule is `optional`.
    /// With that rule the domain of the address decides alone.
    fn check_domains(&self, identity: &IapIdentity) -> Result<(), Refusal> {
        let allowed = |domain: &str| self.email_domains.iter().any(|entry| entry == domain);
        match (identity.hosted_domain.as_deref(), self.hosted_domain) {
            (Some(domain), _) if !allowed(domain) => return Err(Refusal::Domain),
            (Some(_), _) | (None, HostedDomainRule::Optional) => {}
            (None, HostedDomainRule::Required) => {
                return Err(Refusal::Assertion(IapError::Identity));
            }
        }
        if email_domain(&identity.email).is_some_and(allowed) {
            Ok(())
        } else {
            Err(Refusal::Domain)
        }
    }

    fn remembered(&self, identity: &IapIdentity) -> Option<McpPrincipal> {
        let identities = self
            .identities
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        identities
            .get(&identity.subject)
            .filter(|known| {
                known.email == identity.email && known.resolved_at.elapsed() < IDENTITY_MAX_AGE
            })
            .map(|known| known.principal.clone())
    }

    fn remember(&self, identity: &IapIdentity, principal: &McpPrincipal) {
        let mut identities = self
            .identities
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if identities.len() >= IDENTITY_CACHE_LIMIT {
            identities.retain(|_, known| known.resolved_at.elapsed() < IDENTITY_MAX_AGE);
        }
        if identities.len() >= IDENTITY_CACHE_LIMIT {
            identities.clear();
        }
        identities.insert(
            identity.subject.clone(),
            ResolvedIdentity {
                email: identity.email.clone(),
                principal: principal.clone(),
                resolved_at: Instant::now(),
            },
        );
    }

    /// Drops every remembered identity, so the next request reads the database.
    #[cfg(test)]
    fn forget_identities(&self) {
        self.identities
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }
}

/// Why a request is refused in IAP mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// The request has no IAP header: it did not come through IAP.
    NoAssertion,
    /// The request has more than one IAP header.
    RepeatedAssertion,
    /// The header is not a valid assertion for this backend.
    Assertion(IapError),
    /// The account is not in an allowed Google Workspace domain.
    Domain,
    /// The address is linked to another IAP subject: the address moved to a
    /// different account than the one Console knows.
    SubjectConflict,
    /// The Console user is disabled.
    Disabled,
    /// Console does not accept the address for a user.
    Email,
    /// The Console database is not configured, or a read or write failed.
    Unavailable,
}

impl Refusal {
    /// A stable word for logs and alerts.
    fn reason(self) -> &'static str {
        match self {
            Self::NoAssertion => "no_assertion",
            Self::RepeatedAssertion => "repeated_assertion",
            Self::Assertion(error) => error.reason(),
            Self::Domain => "domain",
            Self::SubjectConflict => "subject_conflict",
            Self::Disabled => "disabled",
            Self::Email => "email",
            Self::Unavailable => "unavailable",
        }
    }

    fn status(self) -> StatusCode {
        match self {
            Self::Assertion(IapError::KeysUnavailable) | Self::Unavailable => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Self::NoAssertion | Self::RepeatedAssertion | Self::Assertion(_) => {
                StatusCode::UNAUTHORIZED
            }
            Self::Domain | Self::SubjectConflict | Self::Disabled | Self::Email => {
                StatusCode::FORBIDDEN
            }
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Assertion(IapError::KeysUnavailable) | Self::Unavailable => {
                "MCP sign-in is not available at this time"
            }
            Self::NoAssertion | Self::RepeatedAssertion | Self::Assertion(_) => {
                "missing or invalid IAP assertion"
            }
            Self::Domain => "this account is not in an allowed domain",
            Self::SubjectConflict => {
                "this address is linked to a different account; ask an operator"
            }
            Self::Disabled => "this account is disabled",
            Self::Email => "this address cannot have an account",
        }
    }

    /// The refusal as a response. A 401 carries no `WWW-Authenticate`: there is
    /// no token a client can get, and a challenge would start an OAuth flow.
    fn into_response(self) -> Response {
        (
            self.status(),
            Json(json!({ "ok": false, "error": self.message() })),
        )
            .into_response()
    }
}

/// The one IAP header of the request. IAP sets exactly one; zero means the
/// request did not come through IAP, and more than one is never IAP's work.
fn single_assertion(headers: &HeaderMap) -> Result<&str, Refusal> {
    let mut values = headers.get_all(IAP_ASSERTION_HEADER).iter();
    let Some(value) = values.next() else {
        return Err(Refusal::NoAssertion);
    };
    if values.next().is_some() {
        return Err(Refusal::RepeatedAssertion);
    }
    value
        .to_str()
        .map_err(|_| Refusal::Assertion(IapError::Malformed))
}

/// The domain of an email address: the text after the last `@`.
fn email_domain(email: &str) -> Option<&str> {
    let (local, domain) = email.rsplit_once('@')?;
    (!local.is_empty() && !domain.is_empty()).then_some(domain)
}

/// Maps the account to its Console user and principal, creating them on a
/// first call. Two first calls of one person can race to create the user; the
/// loser sees a unique violation and finds the winner's rows on a second try.
async fn resolve_principal(pool: &PgPool, identity: &IapIdentity) -> Result<McpPrincipal, Refusal> {
    match resolve_principal_once(pool, identity).await {
        Err(Resolution::Database(error)) if is_unique_violation(&error) => {
            resolve_principal_once(pool, identity).await
        }
        result => result,
    }
    .map_err(|resolution| match resolution {
        Resolution::Refused(refusal) => refusal,
        Resolution::Database(error) => {
            tracing::error!(error = %error, "could not resolve an IAP identity");
            Refusal::Unavailable
        }
    })
}

enum Resolution {
    Refused(Refusal),
    Database(centaur_console_db::Error),
}

impl From<centaur_console_db::Error> for Resolution {
    fn from(error: centaur_console_db::Error) -> Self {
        Self::Database(error)
    }
}

fn is_unique_violation(error: &centaur_console_db::Error) -> bool {
    matches!(
        error,
        centaur_console_db::Error::Database(sqlx::Error::Database(database))
            if database.code().as_deref() == Some("23505")
    )
}

async fn resolve_principal_once(
    pool: &PgPool,
    identity: &IapIdentity,
) -> Result<McpPrincipal, Resolution> {
    let link = identity_link_state(
        pool,
        IAP_IDENTITY_PROVIDER,
        &identity.subject,
        &identity.email,
    )
    .await?;
    if link == IdentityLinkState::Conflict {
        return Err(Resolution::Refused(Refusal::SubjectConflict));
    }
    let sign_in = SsoIdentity {
        subject: identity.subject.clone(),
        email: Some(identity.email.clone()),
        // IAP signed the address of the Google account it authenticated.
        email_verified: true,
        name: None,
        team_id: None,
    };
    // Never an admin: `CENTAUR_CONSOLE_BOOTSTRAP_ADMINS` is for the Console's
    // own sign-in.
    let user = match link_or_provision_user(pool, IAP_IDENTITY_PROVIDER, &sign_in, false).await {
        Ok(user) => user,
        Err(centaur_console_db::Error::InvalidData(_)) => {
            return Err(Resolution::Refused(Refusal::Email));
        }
        Err(error) => return Err(error.into()),
    };
    if link == (IdentityLinkState::Unlinked { user_exists: false }) {
        tracing::info!(
            email = %identity.email,
            subject = %identity.subject,
            "{USER_CREATED_LOG}"
        );
    }
    if user.status != ConsoleUserStatus::Active {
        return Err(Resolution::Refused(Refusal::Disabled));
    }
    let principal = provision_user_principal(pool, &user).await?;
    let console_user_name = user
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_owned);
    Ok(McpPrincipal {
        token_id: format!("iap:{}", identity.subject),
        principal_id: model::Principal::oid(principal.id),
        name: console_user_name
            .clone()
            .unwrap_or_else(|| user.email.clone()),
        console_user_email: Some(user.email),
        console_user_name,
        scopes: vec!["mcp:tools".to_owned()],
        // Every request is authenticated by its own assertion.
        expires_at: None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::PoisonError;

    use axum::{
        Router,
        body::{Body, to_bytes},
        http::{Method, Request, header},
    };
    use serde_json::Value;
    use tower::ServiceExt;

    use super::{
        super::{
            MCP_ENV_LOCK,
            iap::testing::{
                AUDIENCE, KeyServer, Signer, claims, claims_without_hosted_domain, key_server,
            },
            mcp_tests::{EnvGuard, test_jwt},
        },
        *,
    };
    use crate::{ApiAuthConfig, ConsoleSessionConfig, build_router_with_app_state};

    const DOMAIN: &str = "example.com";

    fn domains() -> Vec<String> {
        vec![DOMAIN.to_owned()]
    }

    /// `hosted_domain` is the value of `CENTAUR_MCP_IAP_HOSTED_DOMAIN`.
    fn iap_config(hosted_domain: Option<&str>) -> McpIapConfig {
        iap_config_with(hosted_domain, None)
    }

    /// The arguments are the values of `CENTAUR_MCP_IAP_HOSTED_DOMAIN` and
    /// `CENTAUR_MCP_IAP_RESOURCE_METADATA`.
    fn iap_config_with(
        hosted_domain: Option<&str>,
        resource_metadata: Option<&str>,
    ) -> McpIapConfig {
        match McpAuthConfig::from_settings(
            Some("iap"),
            Some(AUDIENCE),
            hosted_domain,
            resource_metadata,
            domains(),
        )
        .unwrap()
        {
            McpAuthConfig::Iap(config) => config,
            McpAuthConfig::OAuth => unreachable!("the mode is iap"),
        }
    }

    fn now() -> i64 {
        OffsetDateTime::now_utc().unix_timestamp()
    }

    /// An api-rs in IAP mode whose keys come from a local key server.
    struct Harness {
        app: Router,
        state: AppState,
        signer: Signer,
        _keys: KeyServer,
    }

    impl Harness {
        async fn new(state: AppState) -> Self {
            Self::with_hosted_domain_rule(state, None).await
        }

        /// `rule` is the value of `CENTAUR_MCP_IAP_HOSTED_DOMAIN`.
        async fn with_hosted_domain_rule(state: AppState, rule: Option<&str>) -> Self {
            Self::with_config(state, iap_config(rule)).await
        }

        async fn with_config(state: AppState, config: McpIapConfig) -> Self {
            let signer = Signer::new("k1");
            let keys = key_server(vec![signer.jwk()]).await;
            let auth =
                McpIapAuth::with_key_source(config, keys.url.clone(), reqwest::Client::new());
            let state = state.with_mcp_iap(auth);
            Self {
                app: build_router_with_app_state(state.clone()),
                state,
                signer,
                _keys: keys,
            }
        }

        fn auth(&self) -> &McpIapAuth {
            self.state.mcp_iap().expect("the harness is in IAP mode")
        }

        async fn without_database() -> Self {
            Self::new(AppState::unready(ApiAuthConfig::testing("test-secret"))).await
        }

        async fn without_database_and_optional_hosted_domain() -> Self {
            Self::with_hosted_domain_rule(
                AppState::unready(ApiAuthConfig::testing("test-secret")),
                Some("optional"),
            )
            .await
        }

        fn assertion(&self, subject: &str, email: &str, hosted_domain: &str) -> String {
            self.signer
                .assertion(claims(now(), subject, email, hosted_domain))
        }

        /// An assertion as IAP signs it for a request that it authenticated
        /// with an OAuth access token: with no `hd`.
        fn assertion_without_hosted_domain(&self, subject: &str, email: &str) -> String {
            self.signer
                .assertion(claims_without_hosted_domain(now(), subject, email))
        }

        async fn post(&self, headers: &[(&str, &str)], body: Value) -> Response {
            let mut request = Request::builder()
                .method(Method::POST)
                .uri("/mcp")
                .header(header::HOST, "mcp.example.test")
                .header(header::CONTENT_TYPE, "application/json");
            for (name, value) in headers {
                request = request.header(*name, *value);
            }
            self.app
                .clone()
                .oneshot(request.body(Body::from(body.to_string())).unwrap())
                .await
                .unwrap()
        }

        async fn ping(&self, headers: &[(&str, &str)]) -> Response {
            self.post(
                headers,
                json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
            )
            .await
        }

        async fn get(&self, path: &str) -> Response {
            self.app
                .clone()
                .oneshot(
                    Request::builder()
                        .uri(path)
                        .header(header::HOST, "mcp.example.test")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
        }
    }

    async fn body_json(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    fn assert_refused(response: &Response, status: StatusCode) {
        assert_eq!(response.status(), status);
        assert!(
            !response.headers().contains_key(header::WWW_AUTHENTICATE),
            "a refusal in IAP mode starts no OAuth flow"
        );
    }

    #[test]
    fn the_default_mode_is_oauth() {
        assert_eq!(
            McpAuthConfig::from_settings(None, None, None, None, Vec::new()).unwrap(),
            McpAuthConfig::OAuth
        );
        assert_eq!(
            McpAuthConfig::from_settings(Some("oauth"), None, None, None, domains()).unwrap(),
            McpAuthConfig::OAuth
        );
        assert_eq!(McpAuthConfig::OAuth.mode(), "oauth");
    }

    #[test]
    fn iap_mode_needs_an_audience_and_a_domain_list() {
        let config =
            McpAuthConfig::from_settings(Some(" IAP "), Some(AUDIENCE), None, None, domains())
                .unwrap();
        assert_eq!(config.mode(), "iap");
        assert_eq!(
            config,
            McpAuthConfig::Iap(McpIapConfig {
                audience: AUDIENCE.to_owned(),
                email_domains: domains(),
                hosted_domain: HostedDomainRule::Required,
                resource_metadata: ResourceMetadata::None,
            })
        );

        for audience in [None, Some(""), Some("  ")] {
            let error = McpAuthConfig::from_settings(Some("iap"), audience, None, None, domains())
                .unwrap_err();
            assert!(error.contains("CENTAUR_MCP_IAP_AUDIENCE"), "{error}");
        }
        // A client id or a URL is not the audience IAP signs for.
        for audience in [
            "1234.apps.googleusercontent.com",
            "https://mcp.example.test/mcp",
        ] {
            let error =
                McpAuthConfig::from_settings(Some("iap"), Some(audience), None, None, domains())
                    .unwrap_err();
            assert!(error.contains("backendServices"), "{error}");
        }
        for empty in [Vec::new(), vec![String::new(), "  ".to_owned()]] {
            let error =
                McpAuthConfig::from_settings(Some("iap"), Some(AUDIENCE), None, None, empty)
                    .unwrap_err();
            assert!(
                error.contains("CENTAUR_CONSOLE_SSO_EMAIL_DOMAINS"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_wrong_or_half_set_mode_is_a_startup_error() {
        for mode in ["", "  ", "IAP-only", "true", "bearer"] {
            let error =
                McpAuthConfig::from_settings(Some(mode), Some(AUDIENCE), None, None, domains())
                    .unwrap_err();
            assert!(error.contains("CENTAUR_MCP_AUTH"), "{mode:?}: {error}");
        }
        // The mode setting was lost, the audience stayed: do not go back to the
        // bearer without a sign.
        for mode in [None, Some("oauth")] {
            let error = McpAuthConfig::from_settings(mode, Some(AUDIENCE), None, None, domains())
                .unwrap_err();
            assert!(error.contains("is not 'iap'"), "{mode:?}: {error}");
        }
    }

    #[test]
    fn the_hosted_domain_rule_is_required_unless_it_is_set_to_optional() {
        let rule = |value: Option<&str>| {
            McpAuthConfig::from_settings(Some("iap"), Some(AUDIENCE), value, None, domains()).map(
                |config| match config {
                    McpAuthConfig::Iap(config) => config.hosted_domain,
                    McpAuthConfig::OAuth => unreachable!("the mode is iap"),
                },
            )
        };
        for value in [
            None,
            Some(""),
            Some("  "),
            Some("required"),
            Some(" Required "),
        ] {
            assert_eq!(rule(value), Ok(HostedDomainRule::Required), "{value:?}");
        }
        for value in [Some("optional"), Some(" OPTIONAL ")] {
            assert_eq!(rule(value), Ok(HostedDomainRule::Optional), "{value:?}");
        }
        // A value that is not one of the 2 names selects no rule.
        for value in ["false", "true", "off", "none", "opt", "optional,required"] {
            let error = rule(Some(value)).unwrap_err();
            assert!(
                error.contains("CENTAUR_MCP_IAP_HOSTED_DOMAIN"),
                "{value:?}: {error}"
            );
        }
        // The rule is a setting of the IAP mode only.
        for mode in [None, Some("oauth")] {
            let error = McpAuthConfig::from_settings(mode, None, Some("optional"), None, domains())
                .unwrap_err();
            assert!(
                error.contains("CENTAUR_MCP_IAP_HOSTED_DOMAIN") && error.contains("is not 'iap'"),
                "{mode:?}: {error}"
            );
            // A blank value is a setting that is not set.
            assert_eq!(
                McpAuthConfig::from_settings(mode, None, Some("  "), None, domains()).unwrap(),
                McpAuthConfig::OAuth
            );
        }
        assert_eq!(iap_config(None).hosted_domain_rule(), "required");
        assert_eq!(
            iap_config(Some("optional")).hosted_domain_rule(),
            "optional"
        );
    }

    #[test]
    fn the_resource_metadata_is_not_served_unless_it_is_set_to_google() {
        let metadata = |hosted_domain: Option<&str>, value: Option<&str>| {
            McpAuthConfig::from_settings(
                Some("iap"),
                Some(AUDIENCE),
                hosted_domain,
                value,
                domains(),
            )
            .map(|config| match config {
                McpAuthConfig::Iap(config) => config.resource_metadata,
                McpAuthConfig::OAuth => unreachable!("the mode is iap"),
            })
        };
        for value in [None, Some(""), Some("  "), Some("none"), Some(" None ")] {
            for hosted_domain in [None, Some("optional")] {
                assert_eq!(
                    metadata(hosted_domain, value),
                    Ok(ResourceMetadata::None),
                    "{value:?}"
                );
            }
        }
        for value in [Some("google"), Some(" Google ")] {
            assert_eq!(
                metadata(Some("optional"), value),
                Ok(ResourceMetadata::Google),
                "{value:?}"
            );
        }
        // A value that is not one of the 2 names selects nothing.
        for value in [
            "true",
            "on",
            "https://accounts.google.com",
            "console",
            "google,none",
        ] {
            let error = metadata(Some("optional"), Some(value)).unwrap_err();
            assert!(
                error.contains("CENTAUR_MCP_IAP_RESOURCE_METADATA"),
                "{value:?}: {error}"
            );
        }
        // The metadata leads a client to send an access token, which has no
        // hosted domain: the default rule would refuse each such client.
        for hosted_domain in [None, Some("required")] {
            let error = metadata(hosted_domain, Some("google")).unwrap_err();
            assert!(
                error.contains("CENTAUR_MCP_IAP_RESOURCE_METADATA")
                    && error.contains("CENTAUR_MCP_IAP_HOSTED_DOMAIN=optional"),
                "{hosted_domain:?}: {error}"
            );
        }
        // The metadata is a setting of the IAP mode only.
        for mode in [None, Some("oauth")] {
            let error = McpAuthConfig::from_settings(mode, None, None, Some("google"), domains())
                .unwrap_err();
            assert!(
                error.contains("CENTAUR_MCP_IAP_RESOURCE_METADATA")
                    && error.contains("is not 'iap'"),
                "{mode:?}: {error}"
            );
        }
        assert_eq!(iap_config(None).resource_metadata(), "none");
        assert_eq!(
            iap_config_with(Some("optional"), Some("google")).resource_metadata(),
            "google"
        );
    }

    #[test]
    fn email_domains_are_read_after_the_last_at_sign() {
        assert_eq!(email_domain("a@example.com"), Some("example.com"));
        assert_eq!(email_domain("a@b@example.com"), Some("example.com"));
        assert_eq!(email_domain("example.com"), None);
        assert_eq!(email_domain("@example.com"), None);
        assert_eq!(email_domain("a@"), None);
    }

    #[tokio::test]
    async fn a_request_with_no_assertion_is_refused_with_no_challenge() {
        let harness = Harness::without_database().await;
        let response = harness.ping(&[]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);
        assert_eq!(body_json(response).await["ok"], false);
    }

    // The handler reads the env on every request, so the env lock must cover
    // the call.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn a_valid_mcp_bearer_is_refused_in_iap_mode() {
        let _lock = MCP_ENV_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let _env = EnvGuard::set(&[
            ("CENTAUR_JWT_SIGNING_SECRET", "test-secret"),
            ("CENTAUR_MCP_PUBLIC_URL", "http://localhost:3000/mcp"),
            ("CENTAUR_CONSOLE_PUBLIC_URL", "http://localhost:3001"),
        ]);
        let token = test_jwt(
            "test-secret",
            json!({
                "iss": "http://localhost:3001",
                "sub": "usr_test",
                "aud": "http://localhost:3000/mcp",
                "exp": now() + 3600,
                "iat": now(),
                "jti": "mcpjwt_test",
                "scope": "mcp:tools",
                "principal_id": "prn_test",
                "email": "test@example.com",
                "name": "Test User",
            }),
        );
        let bearer = format!("Bearer {token}");
        // The same bearer is a principal in the default mode.
        assert!(
            super::super::authenticate_mcp_bearer(&super::super::mcp_tests::mcp_auth_headers(
                &token
            ))
            .unwrap()
            .is_some()
        );

        let harness = Harness::without_database().await;
        let response = harness.ping(&[("authorization", &bearer)]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);
        // Nor does the bearer pass as an assertion.
        let response = harness
            .ping(&[("authorization", &bearer), (IAP_ASSERTION_HEADER, &token)])
            .await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn two_assertions_are_refused_even_when_each_is_valid() {
        let harness = Harness::without_database().await;
        let assertion = harness.assertion("accounts.google.com:1", "a@example.com", DOMAIN);
        let response = harness
            .ping(&[
                (IAP_ASSERTION_HEADER, &assertion),
                (IAP_ASSERTION_HEADER, &assertion),
            ])
            .await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_assertion_that_iap_did_not_sign_for_this_backend_is_refused() {
        let harness = Harness::without_database().await;
        let (subject, email) = ("accounts.google.com:1", "a@example.com");

        // Signed by a key Google did not publish.
        let forged = Signer::new("k1").assertion(claims(now(), subject, email, DOMAIN));
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &forged)]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);

        // Signed by IAP for another backend of the same project.
        let mut other = claims(now(), subject, email, DOMAIN);
        other["aud"] = json!("/projects/123/global/backendServices/999");
        let other = harness.signer.assertion(other);
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &other)]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);

        let expired = harness
            .signer
            .assertion(claims(now() - 3600, subject, email, DOMAIN));
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &expired)]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);

        let response = harness.ping(&[(IAP_ASSERTION_HEADER, "not-a-jwt")]).await;
        assert_refused(&response, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn an_account_outside_the_allowed_domains_is_forbidden() {
        let harness = Harness::without_database().await;
        // Another Workspace.
        let assertion = harness.assertion("accounts.google.com:1", "a@other.test", "other.test");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
        // An allowed address that another Workspace holds.
        let assertion = harness.assertion("accounts.google.com:1", "a@example.com", "other.test");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
        // The allowed Workspace, with an address in another domain.
        let assertion = harness.assertion("accounts.google.com:1", "a@other.test", DOMAIN);
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn an_assertion_with_no_hosted_domain_is_refused_by_default() {
        let harness = Harness::without_database().await;
        let assertion =
            harness.assertion_without_hosted_domain("accounts.google.com:1", "a@example.com");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        // The answer of an assertion that is not valid.
        assert_refused(&response, StatusCode::UNAUTHORIZED);
        assert_eq!(
            body_json(response).await["error"],
            "missing or invalid IAP assertion"
        );
    }

    #[tokio::test]
    async fn the_optional_rule_admits_no_hosted_domain_only_with_an_allowed_address() {
        let harness = Harness::without_database_and_optional_hosted_domain().await;
        // Admitted: the request gets as far as the Console database, which this
        // harness does not have.
        let assertion =
            harness.assertion_without_hosted_domain("accounts.google.com:1", "a@example.com");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::SERVICE_UNAVAILABLE);
        // The address decides alone, so an address in another domain is refused.
        let assertion =
            harness.assertion_without_hosted_domain("accounts.google.com:1", "a@other.test");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn the_optional_rule_still_checks_a_hosted_domain_that_is_present() {
        let harness = Harness::without_database_and_optional_hosted_domain().await;
        // An allowed address that another Workspace holds.
        let assertion = harness.assertion("accounts.google.com:1", "a@example.com", "other.test");
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
        // The allowed Workspace, with an address in another domain.
        let assertion = harness.assertion("accounts.google.com:1", "a@other.test", DOMAIN);
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::FORBIDDEN);
        // The allowed Workspace and an allowed address pass, as with the
        // default rule.
        let assertion = harness.assertion("accounts.google.com:1", "a@example.com", DOMAIN);
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn a_valid_assertion_with_no_console_database_is_unavailable() {
        let harness = Harness::without_database().await;
        let assertion = harness.assertion("accounts.google.com:1", "a@example.com", DOMAIN);
        let response = harness.ping(&[(IAP_ASSERTION_HEADER, &assertion)]).await;
        assert_refused(&response, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn no_keys_means_unavailable_not_admitted() {
        let signer = Signer::new("k1");
        let auth = McpIapAuth::with_key_source(
            iap_config(None),
            "http://127.0.0.1:9/unreachable".to_owned(),
            reqwest::Client::new(),
        );
        let app = build_router_with_app_state(
            AppState::unready(ApiAuthConfig::testing("test-secret")).with_mcp_iap(auth),
        );
        let assertion = signer.assertion(claims(
            now(),
            "accounts.google.com:1",
            "a@example.com",
            DOMAIN,
        ));
        let response = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/mcp")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(IAP_ASSERTION_HEADER, assertion)
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_refused(&response, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn iap_mode_serves_no_oauth_metadata() {
        let harness = Harness::without_database().await;
        // The Streamable HTTP rule for a server with no stream on GET.
        assert_eq!(
            harness.get("/mcp").await.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        for path in [
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
        ] {
            assert_eq!(
                harness.get(path).await.status(),
                StatusCode::NOT_FOUND,
                "{path}"
            );
        }

        // The default mode still serves them.
        let app =
            build_router_with_app_state(AppState::unready(ApiAuthConfig::testing("test-secret")));
        for path in [
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
        ] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
        }
    }

    // The handler reads the env on every request, so the env lock must cover
    // the call.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn iap_mode_serves_the_selected_resource_metadata_and_nothing_else() {
        let _lock = MCP_ENV_LOCK.lock().unwrap_or_else(PoisonError::into_inner);
        let _env = EnvGuard::set(&[("CENTAUR_MCP_PUBLIC_URL", "https://mcp.example.test/mcp")]);
        let harness = Harness::with_config(
            AppState::unready(ApiAuthConfig::testing("test-secret")),
            iap_config_with(Some("optional"), Some("google")),
        )
        .await;
        for path in [
            "/.well-known/oauth-protected-resource",
            "/.well-known/oauth-protected-resource/mcp",
        ] {
            let response = harness.get(path).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            // The document names Google and the scopes of a token that IAP
            // accepts. It names no part of the Console.
            assert_eq!(
                body_json(response).await,
                json!({
                    "resource": "https://mcp.example.test/mcp",
                    "authorization_servers": ["https://accounts.google.com"],
                    "bearer_methods_supported": ["header"],
                    "scopes_supported": ["openid", "email"],
                }),
                "{path}"
            );
        }
        // The other paths of the bearer flow stay off, and `/mcp` still admits
        // only an IAP assertion.
        for path in [
            "/.well-known/oauth-authorization-server",
            "/.well-known/openid-configuration",
            "/mcp/oauth/authorize",
            "/mcp/oauth/token",
            "/mcp/oauth/register",
        ] {
            assert_eq!(
                harness.get(path).await.status(),
                StatusCode::NOT_FOUND,
                "{path}"
            );
        }
        assert_refused(&harness.ping(&[]).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn iap_mode_does_not_mount_the_console_mcp_oauth_pages() {
        const CONSOLE_HOST: &str = "console.example.test";
        let console = || {
            ConsoleSessionConfig::from_settings(
                Some("test-only-console-session-secret"),
                Some("https://console.example.test"),
            )
            .unwrap()
            .unwrap()
        };
        let status = async |app: &Router, method: Method, path: &str| {
            app.clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .header(header::HOST, CONSOLE_HOST)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        };
        let pages = [
            (Method::GET, "/.well-known/oauth-authorization-server"),
            (Method::GET, "/.well-known/openid-configuration"),
            (Method::POST, "/mcp/oauth/register"),
            (Method::GET, "/mcp/oauth/authorize"),
            (Method::POST, "/mcp/oauth/token"),
        ];

        let iap = Harness::new(
            AppState::unready(ApiAuthConfig::testing("test-secret"))
                .with_console_session(console()),
        )
        .await;
        for (method, path) in &pages {
            assert_eq!(
                status(&iap.app, method.clone(), path).await,
                StatusCode::NOT_FOUND,
                "{method} {path}"
            );
        }
        // `/mcp` itself is not a Console page: on the Console host it is a 404
        // in both modes, and on any other host IAP mode guards it.
        assert_eq!(
            status(&iap.app, Method::POST, "/mcp").await,
            StatusCode::NOT_FOUND
        );
        assert_refused(&iap.ping(&[]).await, StatusCode::UNAUTHORIZED);

        let oauth = build_router_with_app_state(
            AppState::unready(ApiAuthConfig::testing("test-secret"))
                .with_console_session(console()),
        );
        for (method, path) in &pages {
            assert_ne!(
                status(&oauth, method.clone(), path).await,
                StatusCode::NOT_FOUND,
                "{method} {path}"
            );
        }
    }

    /// Database-backed tests. They need `CONSOLE_DB_TEST_DATABASE_URL`, as the
    /// other Console database tests do, and skip without it outside CI.
    mod database {
        use super::*;
        use crate::console::tests_db::test_pool;

        fn unique() -> String {
            let mut bytes = [0; 8];
            getrandom::fill(&mut bytes).expect("operating system randomness");
            hex::encode(bytes)
        }

        struct Fixture {
            harness: Harness,
            pool: PgPool,
            unique: String,
        }

        impl Fixture {
            async fn new() -> Option<Self> {
                Self::with_hosted_domain_rule(None).await
            }

            /// `rule` is the value of `CENTAUR_MCP_IAP_HOSTED_DOMAIN`.
            async fn with_hosted_domain_rule(rule: Option<&str>) -> Option<Self> {
                let pool = test_pool().await?;
                let state = AppState::unready(ApiAuthConfig::testing("test-secret"))
                    .with_console_write_db(pool.clone());
                Some(Self {
                    harness: Harness::with_hosted_domain_rule(state, rule).await,
                    pool,
                    unique: unique(),
                })
            }

            fn subject(&self, label: &str) -> String {
                format!("accounts.google.com:{label}{}", self.unique)
            }

            fn email(&self, label: &str) -> String {
                format!("{label}-{}@example.com", self.unique)
            }

            async fn ping(&self, subject: &str, email: &str) -> Response {
                let assertion = self.harness.assertion(subject, email, DOMAIN);
                self.harness
                    .ping(&[(IAP_ASSERTION_HEADER, &assertion)])
                    .await
            }

            /// The `principal_id` that `centaur_whoami` reports.
            async fn whoami(&self, subject: &str, email: &str) -> String {
                let assertion = self.harness.assertion(subject, email, DOMAIN);
                let response = self
                    .harness
                    .post(
                        &[(IAP_ASSERTION_HEADER, &assertion)],
                        json!({
                            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                            "params": {"name": "centaur_whoami", "arguments": {}},
                        }),
                    )
                    .await;
                assert_eq!(response.status(), StatusCode::OK);
                let body = body_json(response).await;
                let text = body["result"]["content"][0]["text"]
                    .as_str()
                    .unwrap_or_else(|| panic!("whoami answered {body}"));
                let whoami: Value = serde_json::from_str(text).unwrap();
                assert_eq!(whoami["token_id"], format!("iap:{subject}"));
                assert_eq!(whoami["scopes"], json!(["mcp:tools"]));
                whoami["principal_id"].as_str().unwrap().to_owned()
            }

            /// `(id, status, admin)` of each user with `email`.
            async fn users(&self, email: &str) -> Vec<(i64, String, bool)> {
                sqlx::query_as("SELECT id, status, admin FROM users WHERE email = $1 ORDER BY id")
                    .bind(email)
                    .fetch_all(&self.pool)
                    .await
                    .unwrap()
            }

            /// `(provider, subject)` of each identity of user `id`.
            async fn identities(&self, user_id: i64) -> Vec<(String, String)> {
                sqlx::query_as(
                    "SELECT provider, subject FROM user_identities WHERE user_id = $1 ORDER BY id",
                )
                .bind(user_id)
                .fetch_all(&self.pool)
                .await
                .unwrap()
            }

            /// The opaque ids of the principals of Console user `id`.
            async fn principals(&self, user_id: i64) -> Vec<String> {
                let ids: Vec<i64> = sqlx::query_scalar(
                    "SELECT id FROM principals WHERE console_user_id = $1 ORDER BY id",
                )
                .bind(user_id)
                .fetch_all(&self.pool)
                .await
                .unwrap();
                ids.into_iter().map(model::Principal::oid).collect()
            }

            async fn insert_user(&self, email: &str, status: &str, admin: bool) -> i64 {
                sqlx::query_scalar(
                    "INSERT INTO users (email, status, admin, created_at, updated_at) \
                     VALUES ($1, $2, $3, now(), now()) RETURNING id",
                )
                .bind(email)
                .bind(status)
                .bind(admin)
                .fetch_one(&self.pool)
                .await
                .unwrap()
            }

            fn forget(&self) {
                self.harness.auth().forget_identities();
            }
        }

        #[tokio::test]
        async fn a_first_call_creates_an_active_user_that_is_not_an_admin() {
            let Some(fixture) = Fixture::new().await else {
                return;
            };
            let (subject, email) = (fixture.subject("new"), fixture.email("new"));
            assert!(fixture.users(&email).await.is_empty());

            let response = fixture.ping(&subject, &email).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(body_json(response).await["result"], json!({}));

            let users = fixture.users(&email).await;
            assert_eq!(users.len(), 1);
            let (user_id, status, admin) = users[0].clone();
            assert_eq!(status, "active");
            assert!(!admin, "a first MCP call never makes an admin");
            assert_eq!(
                fixture.identities(user_id).await,
                vec![(IAP_IDENTITY_PROVIDER.to_owned(), subject.clone())]
            );
            let principals = fixture.principals(user_id).await;
            assert_eq!(principals.len(), 1);
            assert_eq!(fixture.whoami(&subject, &email).await, principals[0]);

            // A later call, with nothing remembered, finds the same rows.
            fixture.forget();
            assert_eq!(fixture.whoami(&subject, &email).await, principals[0]);
            assert_eq!(fixture.users(&email).await.len(), 1);
            assert_eq!(fixture.identities(user_id).await.len(), 1);
            assert_eq!(fixture.principals(user_id).await, principals);
        }

        #[tokio::test]
        async fn an_account_is_the_same_user_with_and_without_a_hosted_domain() {
            let Some(fixture) = Fixture::with_hosted_domain_rule(Some("optional")).await else {
                return;
            };
            let (subject, email) = (fixture.subject("token"), fixture.email("token"));

            // A first call with no hosted domain creates the user.
            let assertion = fixture
                .harness
                .assertion_without_hosted_domain(&subject, &email);
            let response = fixture
                .harness
                .ping(&[(IAP_ASSERTION_HEADER, &assertion)])
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let users = fixture.users(&email).await;
            assert_eq!(users.len(), 1);
            let (user_id, status, admin) = users[0].clone();
            assert_eq!(status, "active");
            assert!(!admin, "a first MCP call never makes an admin");
            let principals = fixture.principals(user_id).await;
            assert_eq!(principals.len(), 1);

            // The same account with a hosted domain is the same user, with the
            // same identity and principal.
            fixture.forget();
            assert_eq!(fixture.whoami(&subject, &email).await, principals[0]);
            assert_eq!(fixture.users(&email).await.len(), 1);
            assert_eq!(
                fixture.identities(user_id).await,
                vec![(IAP_IDENTITY_PROVIDER.to_owned(), subject.clone())]
            );
            assert_eq!(fixture.principals(user_id).await, principals);
        }

        #[tokio::test]
        async fn a_user_console_already_knows_is_linked_not_duplicated() {
            let Some(fixture) = Fixture::new().await else {
                return;
            };
            let (subject, email) = (fixture.subject("known"), fixture.email("known"));
            let user_id = fixture.insert_user(&email, "active", true).await;
            sqlx::query(
                "INSERT INTO user_identities \
                 (user_id, provider, subject, email, email_verified, created_at, updated_at) \
                 VALUES ($1, 'google', $2, $3, true, now(), now())",
            )
            .bind(user_id)
            .bind(format!("console-{}", fixture.unique))
            .bind(&email)
            .execute(&fixture.pool)
            .await
            .unwrap();

            // The address in another letter case is the same person.
            let response = fixture.ping(&subject, &email.to_uppercase()).await;
            assert_eq!(response.status(), StatusCode::OK);

            // The Console sign-in identity stays; the IAP identity is added.
            assert_eq!(
                fixture.users(&email).await,
                vec![(user_id, "active".to_owned(), true)]
            );
            let identities = fixture.identities(user_id).await;
            assert_eq!(identities.len(), 2);
            assert_eq!(
                identities[1],
                (IAP_IDENTITY_PROVIDER.to_owned(), subject.clone())
            );
        }

        #[tokio::test]
        async fn a_disabled_user_is_forbidden() {
            let Some(fixture) = Fixture::new().await else {
                return;
            };
            let (subject, email) = (fixture.subject("off"), fixture.email("off"));
            assert_eq!(
                fixture.ping(&subject, &email).await.status(),
                StatusCode::OK
            );
            let user_id = fixture.users(&email).await[0].0;

            sqlx::query("UPDATE users SET status = 'disabled' WHERE id = $1")
                .bind(user_id)
                .execute(&fixture.pool)
                .await
                .unwrap();
            // The answer of the last minute is remembered; after that the
            // database decides.
            fixture.forget();
            let response = fixture.ping(&subject, &email).await;
            assert_refused(&response, StatusCode::FORBIDDEN);
            // A sign-in never re-enables the user.
            assert_eq!(fixture.users(&email).await[0].1, "disabled");

            // A user who was disabled before the first call gets no way in.
            let (subject, email) = (fixture.subject("never"), fixture.email("never"));
            fixture.insert_user(&email, "disabled", false).await;
            let response = fixture.ping(&subject, &email).await;
            assert_refused(&response, StatusCode::FORBIDDEN);
        }

        #[tokio::test]
        async fn an_address_that_moved_to_another_account_is_forbidden() {
            let Some(fixture) = Fixture::new().await else {
                return;
            };
            let (subject, email) = (fixture.subject("first"), fixture.email("moved"));
            assert_eq!(
                fixture.ping(&subject, &email).await.status(),
                StatusCode::OK
            );
            let user_id = fixture.users(&email).await[0].0;

            // The same address, signed in by IAP as a different account.
            let other = fixture.subject("second");
            let response = fixture.ping(&other, &email).await;
            assert_refused(&response, StatusCode::FORBIDDEN);
            assert_eq!(
                fixture.identities(user_id).await,
                vec![(IAP_IDENTITY_PROVIDER.to_owned(), subject.clone())]
            );
            assert_eq!(fixture.users(&email).await.len(), 1);

            // The first account still gets in.
            fixture.forget();
            assert_eq!(
                fixture.ping(&subject, &email).await.status(),
                StatusCode::OK
            );
        }

        #[tokio::test]
        async fn a_known_account_with_a_new_address_is_the_same_user() {
            let Some(fixture) = Fixture::new().await else {
                return;
            };
            let (subject, email) = (fixture.subject("renamed"), fixture.email("before"));
            let principal = fixture.whoami(&subject, &email).await;

            let renamed = fixture.email("after");
            assert_eq!(fixture.whoami(&subject, &renamed).await, principal);
            assert!(
                fixture.users(&renamed).await.is_empty(),
                "the account is the user; a new address makes no second user"
            );
        }
    }
}
