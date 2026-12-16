use std::fmt;

#[derive(Debug, Clone)]
pub struct ParseError {
    message: String,
    incomplete: bool,
}

impl ParseError {
    #[must_use]
    pub fn new(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            incomplete: false,
        }
    }

    pub(crate) fn incomplete(msg: impl Into<String>) -> Self {
        Self {
            message: msg.into(),
            incomplete: true,
        }
    }

    /// Whether additional input could complete this parse.
    #[must_use]
    pub const fn is_incomplete(&self) -> bool {
        self.incomplete
    }

    /// The human-readable error message.
    #[inline]
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ParseError {}
