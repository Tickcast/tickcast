//! Client token verification and publish API key checks.

use jsonwebtoken::{decode, Algorithm, DecodingKey, Validation};
use serde::Deserialize;

/// Claims Fanout reads from a connection token. `exp` is mandatory and is
/// checked by the JWT library.
#[derive(Debug, Deserialize)]
struct Claims {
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
#[derive(Debug, Clone)]
pub(crate) struct Grant {
    pub(crate) subject: Option<String>,
    /// `None` grants every channel.
    patterns: Option<Vec<String>>,
}

impl Grant {
    fn anonymous() -> Self {
        Self {
            subject: None,
            patterns: None,
        }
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
            Some(secret) => Self::Jwt {
                key: DecodingKey::from_secret(secret.as_bytes()),
                validation: Box::new(Validation::new(Algorithm::HS256)),
            },
        }
    }

    pub(crate) fn authorize(&self, token: Option<&str>) -> Result<Grant, AuthError> {
        match self {
            Self::Open => Ok(Grant::anonymous()),
            Self::Jwt { key, validation } => {
                let token = token.ok_or(AuthError::MissingToken)?;
                let claims = decode::<Claims>(token, key, validation)?.claims;
                Ok(Grant {
                    subject: claims.sub,
                    patterns: claims.channels,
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

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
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
            patterns: Some(vec!["a".into()]),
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
