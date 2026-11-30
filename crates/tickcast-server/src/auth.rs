//! Client token verification and publish API key checks.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::Deserialize;

/// Claims Tickcast reads from a connection token.
#[derive(Debug, Deserialize)]
struct Claims {
    /// Expiry, seconds since the Unix epoch. Checked by the JWT library on
    /// connect and enforced again for the lifetime of the connection.
    exp: u64,
    #[serde(default)]
    sub: Option<String>,
    #[serde(default)]
    channels: Option<Vec<String>>,
}

/// Why a connection was refused.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AuthError {
    #[error("missing connection token")]
    MissingToken,
    #[error("invalid connection token: {0}")]
    InvalidToken(#[from] jsonwebtoken::errors::Error),
}

/// What an authenticated connection may do.
///
/// Every connection keeps one for its whole life, so the fields are the
/// boxed forms, which are a third smaller than `String` and `Vec`.
#[derive(Debug, Clone)]
pub(crate) struct Grant {
    pub(crate) subject: Option<Box<str>>,
    /// `None` grants every channel.
    patterns: Option<Box<[String]>>,
    /// Token expiry, seconds since the Unix epoch. `None` never expires.
    expires_at: Option<u64>,
}

impl Grant {
    fn anonymous() -> Self {
        Self {
            subject: None,
            patterns: None,
            expires_at: None,
        }
    }

    /// Time left until the token expires; `None` if it never does.
    pub(crate) fn expires_in(&self) -> Option<Duration> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since_epoch| since_epoch.as_secs());
        self.expires_at
            .map(|at| Duration::from_secs(at.saturating_sub(now)))
    }

    pub(crate) fn allows(&self, channel: &str) -> bool {
        match &self.patterns {
            None => true,
            Some(patterns) => patterns.iter().any(|p| pattern_matches(p, channel)),
        }
    }
}

/// A pattern is an exact channel name, or a prefix followed by `*`.
fn pattern_matches(pattern: &str, channel: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => channel.starts_with(prefix),
        None => pattern == channel,
    }
}

/// Verifies connection tokens.
pub(crate) enum Authorizer {
    /// No secret configured (development mode): everyone is anonymous.
    Open,
    Jwt {
        key: DecodingKey,
        validation: Box<Validation>,
    },
}

impl Authorizer {
    pub(crate) fn new(secret: Option<&str>) -> Self {
        match secret {
            None => Self::Open,
            Some(secret) => {
                let mut validation = Validation::new(Algorithm::HS256);
                // A connection is closed the moment its token expires, so an
                // expired token must not be accepted on connect either.
                validation.leeway = 0;
                Self::Jwt {
                    key: DecodingKey::from_secret(secret.as_bytes()),
                    validation: Box::new(validation),
                }
            }
        }
    }

    pub(crate) fn authorize(&self, token: Option<&str>) -> Result<Grant, AuthError> {
        match self {
            Self::Open => Ok(Grant::anonymous()),
            Self::Jwt { key, validation } => {
                let token = token.ok_or(AuthError::MissingToken)?;
                let claims = decode::<Claims>(token, key, validation)?.claims;
                Ok(Grant {
                    subject: claims.sub.map(String::into_boxed_str),
                    patterns: claims.channels.map(Vec::into_boxed_slice),
                    expires_at: Some(claims.exp),
                })
            }
        }
    }
}

/// Checks the publish API key. With no key configured, publishing is open.
pub(crate) fn api_key_matches(expected: Option<&str>, provided: Option<&str>) -> bool {
    match (expected, provided) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(expected), Some(provided)) => {
            constant_time_eq(expected.as_bytes(), provided.as_bytes())
        }
    }
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patterns_match_exact_names_and_prefixes() {
        assert!(pattern_matches("match:1", "match:1"));
        assert!(!pattern_matches("match:1", "match:12"));
        assert!(pattern_matches("match:*", "match:12"));
        assert!(pattern_matches("*", "anything"));
        assert!(!pattern_matches("match:*", "odds:12"));
    }

    #[test]
    fn grant_without_patterns_allows_everything() {
        assert!(Grant::anonymous().allows("any"));
        let limited = Grant {
            subject: None,
            patterns: Some(vec!["a".into()].into_boxed_slice()),
            expires_at: None,
        };
        assert!(limited.allows("a"));
        assert!(!limited.allows("b"));
    }

    #[test]
    fn api_key_rules() {
        assert!(api_key_matches(None, None));
        assert!(api_key_matches(Some("k"), Some("k")));
        assert!(!api_key_matches(Some("k"), Some("x")));
        assert!(!api_key_matches(Some("k"), Some("kk")));
        assert!(!api_key_matches(Some("k"), None));
    }

    #[test]
    fn jwt_authorizer_requires_a_token() {
        let auth = Authorizer::new(Some("secret"));
        assert!(matches!(auth.authorize(None), Err(AuthError::MissingToken)));
        assert!(matches!(
            auth.authorize(Some("not-a-jwt")),
            Err(AuthError::InvalidToken(_))
        ));
    }
}
