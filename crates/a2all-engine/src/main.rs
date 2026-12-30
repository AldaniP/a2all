use a2all_core::{Message, Result};
use a2all_harness::Harness;
use std::sync::Mutex;

/// Simple in-process harness for demonstration.
struct MockHarness {
    id: String,
    last_prompt: Mutex<Option<Message>>,
}

impl MockHarness {
    fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            last_prompt: Mutex::new(None),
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
        Ok(vec![a2all_core::HarnessCapability {
            name: "run".into(),
            supported: true,
        }])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        *self.last_prompt.lock().unwrap() = Some(prompt.clone());
        Ok(Message {
            role: "assistant".into(),
            content: format!("[{} echo] {}", self.id, prompt.content),
        })
    }
}

/// The engine runtime.
pub struct Engine {
    harness: Option<Box<dyn Harness>>,
}

impl Engine {
    pub fn new() -> Self {
        Self { harness: None }
    }

    pub fn with_mock(mut self, id: impl Into<String>) -> Self {
        self.harness = Some(Box::new(MockHarness::new(id)));
        self
    }

    pub async fn run_turn(&self, prompt: Message) -> Result<Message> {
        let h = self.harness.as_ref().expect("harness registered");
        h.run(prompt).await
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

#[tokio::main]
async fn main() {
    let engine = Engine::new().with_mock("engine-mock");
    let prompt = a2all_core::Message {
        role: "user".into(),
        content: "hello a2all".into(),
    };
    match engine.run_turn(prompt).await {
        Ok(msg) => println!("engine turn: {}", msg.content),
        Err(err) => {
            eprintln!("Error: {}", err);
            std::process::exit(1);
        }
    }
}
