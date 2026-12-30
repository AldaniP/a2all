use a2all_core::{Error, Message, Result};

pub mod acp;
pub mod claude_code;
pub mod openai_compatible;

pub use acp::{AcpConfig, AcpDriver};
pub use claude_code::{parse_stream_json, ClaudeCodeConfig, ClaudeCodeDriver};
pub use openai_compatible::{OpenAiCompatibleConfig, OpenAiCompatibleDriver};

/// The universal Harness abstraction: one trait over all agent drivers.
#[async_trait::async_trait]
pub trait Harness: Send + Sync {
    fn id(&self) -> &str;
    fn name(&self) -> &str;
    /// Declare capabilities honestly; missing ones are false, never faked.
    async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>>;
    /// Run one turn.
    async fn run(&self, prompt: Message) -> Result<Message>;
    /// Optional steering; returns an error if unsupported (never emulated).
    async fn steer(&self, prompt: Message) -> Result<()> {
        let _ = prompt;
        Err(Error::Harness(format!(
            "steering not supported by {}",
            self.id()
        )))
    }
}

/// Deterministic in-memory harness used by tests and offline mode.
pub struct MockHarness {
    pub id: String,
    pub last_prompt: std::sync::Mutex<Option<Message>>,
}

impl MockHarness {
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            last_prompt: std::sync::Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl Harness for MockHarness {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "mock"
    }

    async fn capabilities(&self) -> Result<Vec<a2all_core::HarnessCapability>> {
        Ok(vec![
            a2all_core::HarnessCapability {
                name: "run".into(),
                supported: true,
            },
            a2all_core::HarnessCapability {
                name: "steer".into(),
                supported: false,
            },
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        *self.last_prompt.lock().unwrap() = Some(prompt.clone());
        Ok(Message {
            role: "assistant".into(),
            content: format!("[{} echo] {}", self.id, prompt.content),
        })
    }

    async fn steer(&self, prompt: Message) -> Result<()> {
        *self.last_prompt.lock().unwrap() = Some(prompt.clone());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_harness_runs_and_records_prompt() {
        let h = MockHarness::new("mock-1");
        let out = h
            .run(Message {
                role: "user".into(),
                content: "ping".into(),
            })
            .await
            .expect("run succeeds");
        assert_eq!(out.content, "[mock-1 echo] ping");
        let last = h.last_prompt.lock().unwrap().take();
        assert_eq!(last.unwrap().content, "ping");
    }

    #[tokio::test]
    async fn mock_harness_steering() {
        let h = MockHarness::new("mock-2");
        h.steer(Message {
            role: "user".into(),
            content: "stop".into(),
        })
        .await
        .expect("steer succeeds");
    }

    #[tokio::test]
    async fn capabilities_are_honest() {
        let h = MockHarness::new("mock-3");
        let caps = h.capabilities().await.expect("caps");
        assert!(caps.iter().any(|c| c.name == "run" && c.supported));
        assert!(caps.iter().any(|c| c.name == "steer" && !c.supported));
    }
}
