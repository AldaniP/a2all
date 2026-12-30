use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Harness error: {0}")]
    Harness(String),
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Message {
    pub role: String,
    pub content: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HarnessCapability {
    pub name: String,
    pub supported: bool,
}

pub async fn run_harness_check() -> Result<String> {
    Ok("a2all core initialized successfully".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_serde_roundtrip() {
        let msg = Message {
            role: "user".into(),
            content: "hello".into(),
        };
        let json = serde_json::to_string(&msg).expect("serialization");
        let parsed: Message = serde_json::from_str(&json).expect("deserialization");
        assert_eq!(msg, parsed);
    }

    #[test]
    fn capability_serde_roundtrip() {
        let cap = HarnessCapability {
            name: "steer".into(),
            supported: true,
        };
        let json = serde_json::to_string(&cap).expect("serialization");
        let parsed: HarnessCapability = serde_json::from_str(&json).expect("deserialization");
        assert_eq!(cap, parsed);
    }

    #[test]
    fn error_display() {
        let err = Error::Harness("boom".into());
        assert_eq!(err.to_string(), "Harness error: boom");
    }

    #[tokio::test]
    async fn harness_check_ok() {
        let msg = run_harness_check().await.expect("check succeeds");
        assert!(msg.contains("initialized"));
    }
}
