/// Longest accepted channel name, in bytes.
pub const MAX_CHANNEL_LEN: usize = 128;

/// Why a channel name was rejected.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ChannelError {
    /// The name is empty.
    #[error("channel name is empty")]
    Empty,
    /// The name is longer than [`MAX_CHANNEL_LEN`].
    #[error("channel name is longer than {MAX_CHANNEL_LEN} bytes")]
    TooLong,
    /// The name contains a character outside the allowed set.
    #[error("channel name may only contain ASCII letters, digits and _ - : . = @ /")]
    InvalidCharacter,
}

/// Checks that `name` is a legal channel name.
///
/// Names are 1 to 128 bytes of ASCII letters, digits and `_ - : . = @ /`.
/// The `*` character is reserved for patterns in token claims.
pub fn validate_channel(name: &str) -> Result<(), ChannelError> {
    if name.is_empty() {
        return Err(ChannelError::Empty);
    }
    if name.len() > MAX_CHANNEL_LEN {
        return Err(ChannelError::TooLong);
    }
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b"_-:.=@/".contains(&b);
    if name.bytes().all(allowed) {
        Ok(())
    } else {
        Err(ChannelError::InvalidCharacter)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_typical_names() {
        for name in [
            "match:123",
            "odds/football/epl",
            "user@42",
            "a",
            "BTC-USD.trades",
        ] {
            assert_eq!(validate_channel(name), Ok(()), "{name}");
        }
    }

    #[test]
    fn rejects_bad_names() {
        assert_eq!(validate_channel(""), Err(ChannelError::Empty));
        assert_eq!(
            validate_channel(&"x".repeat(MAX_CHANNEL_LEN + 1)),
            Err(ChannelError::TooLong)
        );
        for name in ["match 1", "odds*", "матч", "a\"b", "a\nb"] {
            assert_eq!(
                validate_channel(name),
                Err(ChannelError::InvalidCharacter),
                "{name}"
            );
        }
    }
}
