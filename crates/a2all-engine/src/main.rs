use a2all_core::{Error as CoreError, Message, Result};
use a2all_doc::DocStore;
use a2all_harness::{Harness, MockHarness};
use std::path::Path;

/// The engine runtime.
pub struct Engine {
    harness: Option<Box<dyn Harness>>,
    store: DocStore,
}

impl Engine {
    pub fn new(store: DocStore) -> Self {
        Self {
            harness: None,
            store,
        }
    }

    pub fn with_mock(mut self, id: impl Into<String>) -> Self {
        self.harness = Some(Box::new(MockHarness::new(id)));
        self
    }

    pub fn store(&self) -> &DocStore {
        &self.store
    }

    /// Drive a single turn on the first registered harness.
    pub async fn run_turn(&self, session_id: i64, prompt: Message) -> Result<Message> {
        let h = self
            .harness
            .as_ref()
            .ok_or_else(|| CoreError::Harness("no harness registered".into()))?;
        // Persist the user's turn.
        self.store.append_message(session_id, &prompt)?;
        let out = h.run(prompt).await?;
        // Persist the assistant's response.
        self.store.append_message(session_id, &out)?;
        Ok(out)
    }
}

impl Default for Engine {
    fn default() -> Self {
        Self::new(DocStore::in_memory().expect("in-memory store"))
    }
}

#[tokio::main]
async fn main() {
    let path = std::env::args().nth(1);
    let store = match path {
        Some(p) => DocStore::open(Path::new(&p)).expect("open store"),
        None => DocStore::in_memory().expect("in-memory store"),
    };
    let engine = Engine::new(store).with_mock("engine-mock");

    let prompt = a2all_core::Message {
        role: "user".into(),
        content: "hello a2all".into(),
    };
    let session = engine
        .store()
        .create_session("demo", "engine-mock")
        .expect("session");
    match engine.run_turn(session, prompt).await {
        Ok(msg) => {
            let msgs = engine.store().list_messages(session).expect("messages");
            println!(
                "engine turn: {} ({} persisted messages)",
                msg.content,
                msgs.len()
            );
        }
        Err(err) => {
            eprintln!("Error: {}", err);
            std::process::exit(1);
        }
    }
}
