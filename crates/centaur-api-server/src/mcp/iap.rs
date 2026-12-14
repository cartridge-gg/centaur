//! Verification of the signed header Google Cloud IAP adds to every request it
//! lets through (`x-goog-iap-jwt-assertion`).
//!
//! The header alone proves nothing: anything that can reach the server can send
//! it. An assertion is admitted only when its ES256 signature checks against
//! Google's IAP keys and its issuer, audience and lifetime are right. The
//! audience is the one backend IAP signs for
//! (`/projects/<number>/global/backendServices/<id>`), so an assertion IAP made
//! for another backend of the same project is refused here.
//!
//! Who may pass is IAP's decision (its IAM grants on the backend service). This
//! module proves that a request came through IAP for this backend, and reads
//! the Google account IAP signed in. It reads the Google Workspace domain of
//! the account (`hd`) when the assertion states one. The caller decides if an
//! account with no stated domain is admitted.

use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey};
use serde::Deserialize;
use tokio::sync::{Mutex, RwLock};

/// Header IAP adds to each request it forwards.
pub(crate) const IAP_ASSERTION_HEADER: &str = "x-goog-iap-jwt-assertion";
/// Issuer of every IAP assertion.
pub(crate) const IAP_ISSUER: &str = "https://cloud.google.com/iap";
/// Google's published IAP signing keys, as a JWK set.
pub(crate) const IAP_JWKS_URL: &str = "https://www.gstatic.com/iap/verify/public_key-jwk";
/// Prefix of the `sub` claim of a Google account.
const GOOGLE_SUBJECT_PREFIX: &str = "accounts.google.com:";

/// Clock skew tolerated on `exp` and `iat`.
const LEEWAY_SECONDS: i64 = 30;
/// Longest lifetime accepted. IAP signs an assertion for 10 minutes; one that
/// claims to live longer did not come from IAP as it works today.
const MAX_LIFETIME_SECONDS: i64 = 660;
/// Keys are refetched at least this often.
const KEYS_MAX_AGE: Duration = Duration::from_secs(60 * 60);
/// When refetching fails, the last good keys still serve for this long after
/// they were fetched. After that every assertion is refused.
const KEYS_MAX_STALE: Duration = Duration::from_secs(24 * 60 * 60);
/// The key set is fetched at most this often, whatever the reason. A flood of
/// assertions that name made-up key ids, or a key server that is down, cannot
/// make every request fetch.
const REFETCH_INTERVAL: Duration = Duration::from_secs(60);
/// Time limit of one fetch of the key set.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
/// Largest assertion accepted, in bytes.
const MAX_ASSERTION_LEN: usize = 8 * 1024;
/// Largest key set accepted, in bytes.
const MAX_JWKS_LEN: usize = 64 * 1024;

/// Why an assertion was refused. Never carries any part of the assertion.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum IapError {
    #[error("malformed IAP assertion")]
    Malformed,
    #[error("IAP assertion uses an unsupported algorithm")]
    Algorithm,
    #[error("IAP assertion names an unknown signing key")]
    UnknownKey,
    #[error("IAP assertion signature is invalid")]
    Signature,
    #[error("IAP assertion has the wrong issuer")]
    Issuer,
    #[error("IAP assertion has the wrong audience")]
    Audience,
    #[error("IAP assertion is expired, not yet valid, or lives too long")]
    Lifetime,
    #[error("IAP assertion does not name an account that can be admitted")]
    Identity,
    #[error("IAP signing keys are unavailable")]
    KeysUnavailable,
}

impl IapError {
    /// A stable word for logs and alerts.
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::Algorithm => "algorithm",
            Self::UnknownKey => "unknown_key",
            Self::Signature => "signature",
            Self::Issuer => "issuer",
            Self::Audience => "audience",
            Self::Lifetime => "lifetime",
            Self::Identity => "identity",
            Self::KeysUnavailable => "keys_unavailable",
        }
    }
}

/// The Google account an IAP assertion carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IapIdentity {
    /// IAP's stable id of the account, `accounts.google.com:<id>`. An email
    /// address can move to another account; this cannot.
    pub(crate) subject: String,
    /// The account's email address, lowercased.
    pub(crate) email: String,
    /// The Google Workspace domain of the account (`hd`), lowercased. `None`
    /// when the assertion has no `hd` claim. IAP leaves the claim out for an
    /// account with no Workspace domain, and for each request that it
    /// authenticated with an OAuth access token (a Workspace account also).
    pub(crate) hosted_domain: Option<String>,
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    #[serde(default)]
    kid: Option<String>,
}

#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: String,
    sub: String,
    exp: i64,
    iat: i64,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    hd: Option<String>,
}

#[derive(Deserialize)]
struct JwkSet {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    #[serde(default)]
    kid: Option<String>,
    kty: String,
    #[serde(default)]
    crv: Option<String>,
    #[serde(default)]
    x: Option<String>,
    #[serde(default)]
    y: Option<String>,
}

#[derive(Default)]
struct KeyCache {
    /// P-256 public keys by key id.
    keys: HashMap<String, DecodingKey>,
    /// When `keys` was fetched.
    fetched_at: Option<Instant>,
    /// When a fetch was last tried, whether or not it worked.
    tried_at: Option<Instant>,
}

impl KeyCache {
    fn age(&self, now: Instant) -> Option<Duration> {
        self.fetched_at.map(|at| now.saturating_duration_since(at))
    }

    /// Whether a fetch must run before `kid` can be answered.
    fn needs_fetch(&self, kid: &str, now: Instant) -> bool {
        let tried_recently = self
            .tried_at
            .is_some_and(|at| now.saturating_duration_since(at) < REFETCH_INTERVAL);
        if tried_recently {
            return false;
        }
        let fresh = self.age(now).is_some_and(|age| age < KEYS_MAX_AGE);
        !(fresh && self.keys.contains_key(kid))
    }

    /// The answer for `kid` from the keys held now.
    fn key(&self, kid: &str, now: Instant) -> Result<DecodingKey, IapError> {
        if !self.age(now).is_some_and(|age| age < KEYS_MAX_STALE) {
            return Err(IapError::KeysUnavailable);
        }
        self.keys.get(kid).cloned().ok_or(IapError::UnknownKey)
    }
}

/// Checks IAP assertions for one audience, caching Google's keys.
pub(crate) struct IapVerifier {
    audience: String,
    jwks_url: String,
    http: reqwest::Client,
    cache: RwLock<KeyCache>,
    /// Held by the one request that fetches the key set. The cache lock is not
    /// held during the fetch.
    fetching: Mutex<()>,
    /// Seconds the tests have moved this verifier's clock ahead.
    #[cfg(test)]
    clock_ahead: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for IapVerifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IapVerifier")
            .field("audience", &self.audience)
            .field("jwks_url", &self.jwks_url)
            .finish_non_exhaustive()
    }
}

impl IapVerifier {
    pub(crate) fn new(audience: String, jwks_url: String, http: reqwest::Client) -> Self {
        Self {
            audience,
            jwks_url,
            http,
            cache: RwLock::new(KeyCache::default()),
            fetching: Mutex::new(()),
            #[cfg(test)]
            clock_ahead: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// The time the key cache is judged against.
    fn now(&self) -> Instant {
        #[cfg(test)]
        let ahead = Duration::from_secs(self.clock_ahead.load(std::sync::atomic::Ordering::SeqCst));
        #[cfg(not(test))]
        let ahead = Duration::ZERO;
        Instant::now() + ahead
    }

    /// Moves this verifier's clock ahead, as if `by` passed with no request.
    #[cfg(test)]
    fn advance_clock(&self, by: Duration) {
        self.clock_ahead
            .fetch_add(by.as_secs(), std::sync::atomic::Ordering::SeqCst);
    }

    /// Verify `assertion` as of `now` (seconds since the epoch).
    pub(crate) async fn verify(&self, assertion: &str, now: i64) -> Result<IapIdentity, IapError> {
        if assertion.len() > MAX_ASSERTION_LEN {
            return Err(IapError::Malformed);
        }
        let mut parts = assertion.split('.');
        let (Some(header_b64), Some(claims_b64), Some(signature_b64), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(IapError::Malformed);
        };
        let header: Header = decode_json(header_b64)?;
        if header.alg != "ES256" {
            return Err(IapError::Algorithm);
        }
        let kid = header
            .kid
            .filter(|kid| !kid.is_empty())
            .ok_or(IapError::Malformed)?;
        URL_SAFE_NO_PAD
            .decode(signature_b64)
            .map_err(|_| IapError::Malformed)?;

        let key = self.key(&kid).await?;
        let signed = &assertion[..header_b64.len() + 1 + claims_b64.len()];
        if !matches!(
            jsonwebtoken::crypto::verify(signature_b64, signed.as_bytes(), &key, Algorithm::ES256),
            Ok(true)
        ) {
            return Err(IapError::Signature);
        }

        // Claims are read only after the signature holds.
        let claims: Claims = decode_json(claims_b64)?;
        if claims.iss != IAP_ISSUER {
            return Err(IapError::Issuer);
        }
        if claims.aud != self.audience {
            return Err(IapError::Audience);
        }
        if claims.exp + LEEWAY_SECONDS < now
            || claims.iat - LEEWAY_SECONDS > now
            || claims.exp.saturating_sub(claims.iat) > MAX_LIFETIME_SECONDS
        {
            return Err(IapError::Lifetime);
        }
        let subject = claims.sub;
        if subject.len() <= GOOGLE_SUBJECT_PREFIX.len()
            || !subject.starts_with(GOOGLE_SUBJECT_PREFIX)
        {
            return Err(IapError::Identity);
        }
        let email = non_empty_lowercase(claims.email).ok_or(IapError::Identity)?;
        // An absent `hd` is not an error here: the caller has the rule for it.
        // A claim that is present must have a value.
        let hosted_domain = match claims.hd {
            None => None,
            Some(domain) => Some(non_empty_lowercase(Some(domain)).ok_or(IapError::Identity)?),
        };
        Ok(IapIdentity {
            subject,
            email,
            hosted_domain,
        })
    }

    async fn key(&self, kid: &str) -> Result<DecodingKey, IapError> {
        {
            let cache = self.cache.read().await;
            let now = self.now();
            if !cache.needs_fetch(kid, now) {
                return cache.key(kid, now);
            }
        }
        let _fetching = self.fetching.lock().await;
        // Another request may have fetched while this one waited.
        if self.cache.read().await.needs_fetch(kid, self.now()) {
            self.refresh().await;
        }
        self.cache.read().await.key(kid, self.now())
    }

    /// Fetches the key set now and returns the number of keys. A deployment
    /// whose egress to Google's key server is closed then shows it at startup,
    /// not at the first call.
    pub(crate) async fn load_keys(&self) -> Result<usize, IapError> {
        let _fetching = self.fetching.lock().await;
        self.refresh().await.ok_or(IapError::KeysUnavailable)
    }

    /// One fetch of the key set, by the holder of `fetching`. Returns the
    /// number of keys when the fetch worked.
    async fn refresh(&self) -> Option<usize> {
        let fetched = self.fetch().await;
        let mut cache = self.cache.write().await;
        let now = self.now();
        cache.tried_at = Some(now);
        match fetched {
            Ok(keys) => {
                let count = keys.len();
                cache.keys = keys;
                cache.fetched_at = Some(now);
                Some(count)
            }
            // The last good keys stay, until they are too old to trust.
            Err(error) => {
                tracing::warn!(error = %error, "could not fetch the IAP signing keys");
                None
            }
        }
    }

    async fn fetch(&self) -> Result<HashMap<String, DecodingKey>, String> {
        let response = self
            .http
            .get(&self.jwks_url)
            .timeout(FETCH_TIMEOUT)
            .send()
            .await
            .map_err(|error| error.to_string())?
            .error_for_status()
            .map_err(|error| error.to_string())?;
        let bytes = response.bytes().await.map_err(|error| error.to_string())?;
        if bytes.len() > MAX_JWKS_LEN {
            return Err("the IAP key set is too large".to_owned());
        }
        let set: JwkSet = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        let mut keys = HashMap::new();
        for jwk in set.keys {
            if jwk.kty != "EC" || jwk.crv.as_deref() != Some("P-256") {
                continue;
            }
            let (Some(kid), Some(x), Some(y)) = (jwk.kid, jwk.x, jwk.y) else {
                continue;
            };
            let (Ok(x_bytes), Ok(y_bytes)) =
                (URL_SAFE_NO_PAD.decode(&x), URL_SAFE_NO_PAD.decode(&y))
            else {
                continue;
            };
            if kid.is_empty() || x_bytes.len() != 32 || y_bytes.len() != 32 {
                continue;
            }
            let Ok(key) = DecodingKey::from_ec_components(&x, &y) else {
                continue;
            };
            keys.insert(kid, key);
        }
        if keys.is_empty() {
            return Err("the IAP key set holds no P-256 keys".to_owned());
        }
        Ok(keys)
    }
}

fn decode_json<T: for<'de> Deserialize<'de>>(part: &str) -> Result<T, IapError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(part)
        .map_err(|_| IapError::Malformed)?;
    serde_json::from_slice(&bytes).map_err(|_| IapError::Malformed)
}

fn non_empty_lowercase(value: Option<String>) -> Option<String> {
    let value = value?.trim().to_ascii_lowercase();
    (!value.is_empty()).then_some(value)
}

/// Signs assertions and serves a key set, for this module's tests and for the
/// tests of the `/mcp` admission that uses it.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use aws_lc_rs::{
        rand::SystemRandom,
        signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair, KeyPair},
    };
    use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::get};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use serde_json::{Value, json};

    use super::IAP_ISSUER;

    pub(crate) const AUDIENCE: &str = "/projects/123/global/backendServices/456";

    /// A P-256 key pair that signs as IAP does.
    pub(crate) struct Signer {
        pair: EcdsaKeyPair,
        kid: String,
    }

    impl Signer {
        pub(crate) fn new(kid: &str) -> Self {
            let pkcs8 = EcdsaKeyPair::generate_pkcs8(
                &ECDSA_P256_SHA256_FIXED_SIGNING,
                &SystemRandom::new(),
            )
            .unwrap();
            let pair =
                EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, pkcs8.as_ref()).unwrap();
            Self {
                pair,
                kid: kid.to_owned(),
            }
        }

        pub(crate) fn jwk(&self) -> Value {
            let point = self.pair.public_key().as_ref();
            json!({
                "kty": "EC", "crv": "P-256", "alg": "ES256", "use": "sig",
                "kid": self.kid,
                "x": URL_SAFE_NO_PAD.encode(&point[1..33]),
                "y": URL_SAFE_NO_PAD.encode(&point[33..65]),
            })
        }

        pub(crate) fn sign(&self, header: Value, claims: Value) -> String {
            let input = format!(
                "{}.{}",
                URL_SAFE_NO_PAD.encode(header.to_string()),
                URL_SAFE_NO_PAD.encode(claims.to_string())
            );
            let signature = self
                .pair
                .sign(&SystemRandom::new(), input.as_bytes())
                .unwrap();
            format!("{input}.{}", URL_SAFE_NO_PAD.encode(signature.as_ref()))
        }

        pub(crate) fn assertion(&self, claims: Value) -> String {
            self.sign(
                json!({"alg": "ES256", "kid": self.kid, "typ": "JWT"}),
                claims,
            )
        }
    }

    /// The claims IAP signs for `email`, as of `now`.
    pub(crate) fn claims(now: i64, subject: &str, email: &str, hosted_domain: &str) -> Value {
        json!({
            "iss": IAP_ISSUER, "aud": AUDIENCE, "sub": subject,
            "email": email, "hd": hosted_domain,
            "iat": now - 10, "exp": now + 590,
        })
    }

    /// The claims IAP signs with no `hd`, as for a request that it
    /// authenticated with an OAuth access token.
    pub(crate) fn claims_without_hosted_domain(now: i64, subject: &str, email: &str) -> Value {
        json!({
            "iss": IAP_ISSUER, "aud": AUDIENCE, "sub": subject,
            "email": email,
            "iat": now - 10, "exp": now + 590,
        })
    }

    /// A local key server. `hits` counts the fetches; while `down` is set it
    /// answers 503.
    pub(crate) struct KeyServer {
        pub(crate) url: String,
        pub(crate) hits: Arc<AtomicUsize>,
        pub(crate) down: Arc<AtomicBool>,
    }

    pub(crate) async fn key_server(keys: Vec<Value>) -> KeyServer {
        let hits = Arc::new(AtomicUsize::new(0));
        let down = Arc::new(AtomicBool::new(false));
        let (counter, failing) = (hits.clone(), down.clone());
        let app = Router::new().route(
            "/jwk",
            get(move || {
                counter.fetch_add(1, Ordering::SeqCst);
                let keys = keys.clone();
                let failing = failing.clone();
                async move {
                    if failing.load(Ordering::SeqCst) {
                        StatusCode::SERVICE_UNAVAILABLE.into_response()
                    } else {
                        Json(json!({ "keys": keys })).into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        KeyServer {
            url: format!("http://{address}/jwk"),
            hits,
            down,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use serde_json::{Value, json};

    use super::{
        testing::{AUDIENCE, KeyServer, Signer, key_server},
        *,
    };

    const NOW: i64 = 1_800_000_000;

    fn claims() -> Value {
        testing::claims(
            NOW,
            "accounts.google.com:1",
            "Operator@Example.com",
            "example.com",
        )
    }

    async fn verifier(signer: &Signer) -> (IapVerifier, KeyServer) {
        let server = key_server(vec![signer.jwk()]).await;
        (
            IapVerifier::new(
                AUDIENCE.to_owned(),
                server.url.clone(),
                reqwest::Client::new(),
            ),
            server,
        )
    }

    #[tokio::test]
    async fn admits_a_valid_assertion() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        let identity = verifier
            .verify(&signer.assertion(claims()), NOW)
            .await
            .unwrap();
        assert_eq!(identity.subject, "accounts.google.com:1");
        assert_eq!(identity.email, "operator@example.com");
        assert_eq!(identity.hosted_domain.as_deref(), Some("example.com"));
    }

    #[tokio::test]
    async fn refuses_a_key_google_did_not_publish() {
        let published = Signer::new("k1");
        let (verifier, _) = verifier(&published).await;
        // Same key id, different key: the signature cannot check.
        let forger = Signer::new("k1");
        assert_eq!(
            verifier
                .verify(&forger.assertion(claims()), NOW)
                .await
                .unwrap_err(),
            IapError::Signature
        );
    }

    #[tokio::test]
    async fn refuses_tampered_claims() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        let good = signer.assertion(claims());
        let mut parts: Vec<&str> = good.split('.').collect();
        let mut other = claims();
        other["email"] = json!("attacker@example.com");
        let forged_claims = URL_SAFE_NO_PAD.encode(other.to_string());
        parts[1] = &forged_claims;
        assert_eq!(
            verifier.verify(&parts.join("."), NOW).await.unwrap_err(),
            IapError::Signature
        );
    }

    #[tokio::test]
    async fn refuses_wrong_audience_issuer_and_lifetime() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        let refused = async |edit: &dyn Fn(&mut Value)| {
            let mut changed = claims();
            edit(&mut changed);
            verifier
                .verify(&signer.assertion(changed), NOW)
                .await
                .unwrap_err()
        };
        assert_eq!(
            refused(&|c| c["aud"] = json!("/projects/123/global/backendServices/999")).await,
            IapError::Audience
        );
        // A client id is the audience of a Google ID token, never of IAP.
        assert_eq!(
            refused(&|c| c["aud"] = json!("1234.apps.googleusercontent.com")).await,
            IapError::Audience
        );
        assert_eq!(
            refused(&|c| c["iss"] = json!("https://accounts.google.com")).await,
            IapError::Issuer
        );
        assert_eq!(
            refused(&|c| c["exp"] = json!(NOW - 60)).await,
            IapError::Lifetime
        );
        assert_eq!(
            refused(&|c| c["iat"] = json!(NOW + 600)).await,
            IapError::Lifetime
        );
        // Longer than IAP signs for.
        assert_eq!(
            refused(&|c| c["exp"] = json!(NOW + 3600)).await,
            IapError::Lifetime
        );
    }

    #[tokio::test]
    async fn reads_an_assertion_with_no_hosted_domain() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        // IAP signs no `hd` for a request that it authenticated with an OAuth
        // access token, and for an account with no Workspace domain. The
        // admission has the rule for such an account.
        let absent =
            testing::claims_without_hosted_domain(NOW, "accounts.google.com:1", "A@Example.com");
        let identity = verifier
            .verify(&signer.assertion(absent), NOW)
            .await
            .unwrap();
        assert_eq!(identity.subject, "accounts.google.com:1");
        assert_eq!(identity.email, "a@example.com");
        assert_eq!(identity.hosted_domain, None);

        let mut null = claims();
        null["hd"] = Value::Null;
        let identity = verifier.verify(&signer.assertion(null), NOW).await.unwrap();
        assert_eq!(identity.hosted_domain, None);
    }

    #[tokio::test]
    async fn refuses_an_identity_that_cannot_be_admitted() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        let refused = async |edit: &dyn Fn(&mut Value)| {
            let mut changed = claims();
            edit(&mut changed);
            verifier
                .verify(&signer.assertion(changed), NOW)
                .await
                .unwrap_err()
        };
        // A hosted domain that is present must have a value.
        assert_eq!(
            refused(&|c| c["hd"] = json!("  ")).await,
            IapError::Identity
        );
        assert_eq!(refused(&|c| c["hd"] = json!("")).await, IapError::Identity);
        assert_eq!(
            refused(&|c| {
                c.as_object_mut().unwrap().remove("email");
            })
            .await,
            IapError::Identity
        );
        // An external identity (Identity Platform) has another subject form.
        assert_eq!(
            refused(&|c| c["sub"] = json!("securetoken.google.com/project:abc")).await,
            IapError::Identity
        );
        assert_eq!(
            refused(&|c| c["sub"] = json!("accounts.google.com:")).await,
            IapError::Identity
        );
    }

    #[tokio::test]
    async fn refuses_other_algorithms_and_garbage() {
        let signer = Signer::new("k1");
        let (verifier, _) = verifier(&signer).await;
        let none = signer.sign(json!({"alg": "none", "kid": "k1"}), claims());
        assert_eq!(
            verifier.verify(&none, NOW).await.unwrap_err(),
            IapError::Algorithm
        );
        let hs = signer.sign(json!({"alg": "HS256", "kid": "k1"}), claims());
        assert_eq!(
            verifier.verify(&hs, NOW).await.unwrap_err(),
            IapError::Algorithm
        );
        let no_kid = signer.sign(json!({"alg": "ES256"}), claims());
        assert_eq!(
            verifier.verify(&no_kid, NOW).await.unwrap_err(),
            IapError::Malformed
        );
        for bad in ["", "a.b", "a.b.c.d", "!!.!!.!!"] {
            assert_eq!(
                verifier.verify(bad, NOW).await.unwrap_err(),
                IapError::Malformed
            );
        }
        let long = "a".repeat(MAX_ASSERTION_LEN + 1);
        assert_eq!(
            verifier.verify(&long, NOW).await.unwrap_err(),
            IapError::Malformed
        );
    }

    #[tokio::test]
    async fn unknown_key_ids_do_not_refetch_on_every_request() {
        let signer = Signer::new("k1");
        let (verifier, server) = verifier(&signer).await;
        verifier
            .verify(&signer.assertion(claims()), NOW)
            .await
            .unwrap();
        let stranger = Signer::new("k2");
        for _ in 0..5 {
            assert_eq!(
                verifier
                    .verify(&stranger.assertion(claims()), NOW)
                    .await
                    .unwrap_err(),
                IapError::UnknownKey
            );
        }
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn no_keys_means_refused() {
        let signer = Signer::new("k1");
        let verifier = IapVerifier::new(
            AUDIENCE.to_owned(),
            "http://127.0.0.1:9/unreachable".to_owned(),
            reqwest::Client::new(),
        );
        for _ in 0..2 {
            assert_eq!(
                verifier
                    .verify(&signer.assertion(claims()), NOW)
                    .await
                    .unwrap_err(),
                IapError::KeysUnavailable
            );
        }
    }

    #[tokio::test]
    async fn old_keys_serve_through_a_failed_refetch_but_not_for_ever() {
        let signer = Signer::new("k1");
        let (verifier, server) = verifier(&signer).await;
        let assertion = signer.assertion(claims());
        verifier.verify(&assertion, NOW).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);

        // Past the refetch age, with the key server down: one fetch is tried,
        // and the last good keys still serve.
        server.down.store(true, Ordering::SeqCst);
        verifier.advance_clock(KEYS_MAX_AGE + Duration::from_secs(1));
        verifier.verify(&assertion, NOW).await.unwrap();
        verifier.verify(&assertion, NOW).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);

        // Past the stale limit the keys are not trusted any more.
        verifier.advance_clock(KEYS_MAX_STALE);
        assert_eq!(
            verifier.verify(&assertion, NOW).await.unwrap_err(),
            IapError::KeysUnavailable
        );

        // The key server is back: the next fetch that is due admits again.
        server.down.store(false, Ordering::SeqCst);
        verifier.advance_clock(REFETCH_INTERVAL + Duration::from_secs(1));
        verifier.verify(&assertion, NOW).await.unwrap();
    }

    #[tokio::test]
    async fn keys_can_be_loaded_before_the_first_assertion() {
        let signer = Signer::new("k1");
        let (verifier, server) = verifier(&signer).await;
        assert_eq!(verifier.load_keys().await, Ok(1));
        // The first assertion uses the loaded keys.
        verifier
            .verify(&signer.assertion(claims()), NOW)
            .await
            .unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);

        let unreachable = IapVerifier::new(
            AUDIENCE.to_owned(),
            "http://127.0.0.1:9/unreachable".to_owned(),
            reqwest::Client::new(),
        );
        assert_eq!(
            unreachable.load_keys().await,
            Err(IapError::KeysUnavailable)
        );
    }

    #[tokio::test]
    async fn a_new_key_id_is_fetched_when_the_last_fetch_is_not_recent() {
        let old = Signer::new("k1");
        let (verifier, server) = verifier(&old).await;
        verifier
            .verify(&old.assertion(claims()), NOW)
            .await
            .unwrap();
        // Google rotated a key in. The set is fresh, but it was fetched more
        // than the refetch interval ago, so the unknown id fetches once.
        verifier.advance_clock(REFETCH_INTERVAL + Duration::from_secs(1));
        let stranger = Signer::new("k2");
        assert_eq!(
            verifier
                .verify(&stranger.assertion(claims()), NOW)
                .await
                .unwrap_err(),
            IapError::UnknownKey
        );
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    }
}
