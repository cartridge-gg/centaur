//! What Console has on record for a sign-in identity, against a Postgres
//! database holding Console's schema.
//!
//! Set `CONSOLE_DB_TEST_DATABASE_URL` to a database migrated with
//! `cargo run -p centaur-console-db --example migrate -- <url>`. Every test
//! creates uniquely named rows, so the tests share one database.
//!
//! `link_or_provision_user` links a verified email to an existing user,
//! whatever other identities that user has. `identity_link_state` is the
//! question a caller asks first when an address that moved to another account
//! of the same provider must be refused.

use centaur_console_db::areas::auth_pages::{
    IdentityLinkState, SsoIdentity, identity_link_state, link_or_provision_user,
};
use sqlx::PgPool;

mod common;

use common::database;

const PROVIDER: &str = "google-iap";

struct Fixture {
    pool: PgPool,
    unique: String,
}

impl Fixture {
    async fn new() -> Option<Self> {
        Some(Self {
            pool: database().await?,
            unique: format!("{:016x}", rand::random::<u64>()),
        })
    }

    fn subject(&self, label: &str) -> String {
        format!("accounts.google.com:{label}{}", self.unique)
    }

    fn email(&self, label: &str) -> String {
        format!("link-{label}-{}@example.com", self.unique)
    }

    async fn state(&self, provider: &str, subject: &str, email: &str) -> IdentityLinkState {
        identity_link_state(&self.pool, provider, subject, email)
            .await
            .unwrap()
    }

    /// Signs `subject` in as `email`, and returns the user's id.
    async fn sign_in(&self, provider: &str, subject: &str, email: &str) -> i64 {
        link_or_provision_user(
            &self.pool,
            provider,
            &SsoIdentity {
                subject: subject.to_owned(),
                email: Some(email.to_owned()),
                email_verified: true,
                name: None,
                team_id: None,
            },
            false,
        )
        .await
        .unwrap()
        .id
    }
}

#[tokio::test]
async fn a_new_subject_with_a_new_address_has_no_user() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    assert_eq!(
        fixture
            .state(PROVIDER, &fixture.subject("a"), &fixture.email("a"))
            .await,
        IdentityLinkState::Unlinked { user_exists: false }
    );
}

#[tokio::test]
async fn a_user_with_no_identity_of_the_provider_can_be_linked() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let email = fixture.email("b");
    // The user signed in with another provider only.
    let user_id = fixture
        .sign_in("google", &format!("console-{}", fixture.unique), &email)
        .await;

    let subject = fixture.subject("b");
    // The address is compared as Console stores it: trimmed and lowercased.
    assert_eq!(
        fixture
            .state(PROVIDER, &subject, &format!(" {} ", email.to_uppercase()))
            .await,
        IdentityLinkState::Unlinked { user_exists: true }
    );

    assert_eq!(fixture.sign_in(PROVIDER, &subject, &email).await, user_id);
    assert_eq!(
        fixture.state(PROVIDER, &subject, &email).await,
        IdentityLinkState::Linked
    );
}

#[tokio::test]
async fn another_subject_of_the_same_provider_is_a_conflict() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let email = fixture.email("c");
    let first = fixture.subject("first");
    fixture.sign_in(PROVIDER, &first, &email).await;

    // The same address, as a different account of the same provider.
    let second = fixture.subject("second");
    assert_eq!(
        fixture.state(PROVIDER, &second, &email).await,
        IdentityLinkState::Conflict
    );
    // The first account is still the linked one.
    assert_eq!(
        fixture.state(PROVIDER, &first, &email).await,
        IdentityLinkState::Linked
    );
    // Another provider has its own subjects: no conflict there.
    assert_eq!(
        fixture.state("okta", &second, &email).await,
        IdentityLinkState::Unlinked { user_exists: true }
    );
}

#[tokio::test]
async fn a_linked_subject_stays_linked_when_its_address_changes() {
    let Some(fixture) = Fixture::new().await else {
        return;
    };
    let subject = fixture.subject("d");
    fixture
        .sign_in(PROVIDER, &subject, &fixture.email("before"))
        .await;
    // The subject is the account. A new address does not make it a stranger,
    // even when another user holds that address.
    let taken = fixture.email("after");
    fixture
        .sign_in(PROVIDER, &fixture.subject("other"), &taken)
        .await;
    assert_eq!(
        fixture.state(PROVIDER, &subject, &taken).await,
        IdentityLinkState::Linked
    );
}
