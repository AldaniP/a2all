//! OpenAI-compatible HTTP harness for gateways such as FreeLLMAPI.

use crate::Harness;
use a2all_core::{Error, HarnessCapability, Message, Result};
use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct OpenAiCompatibleConfig {
    pub base_url: String,
    pub api_key: String,
    pub model: String,
}

impl OpenAiCompatibleConfig {
    pub fn new(
        base_url: impl Into<String>,
        api_key: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key: api_key.into(),
            model: model.into(),
        }
    }
}

pub struct OpenAiCompatibleDriver {
    id: String,
    config: OpenAiCompatibleConfig,
    client: reqwest::Client,
}

impl OpenAiCompatibleDriver {
    pub fn new(id: impl Into<String>, config: OpenAiCompatibleConfig) -> Self {
        Self {
            id: id.into(),
            config,
            client: reqwest::Client::new(),
        }
    }
}

#[async_trait::async_trait]
impl Harness for OpenAiCompatibleDriver {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "free-llm-api"
    }

    async fn capabilities(&self) -> Result<Vec<HarnessCapability>> {
        Ok(vec![
            HarnessCapability {
                name: "run".into(),
                supported: true,
            },
            HarnessCapability {
                name: "steer".into(),
                supported: false,
            },
        ])
    }

    async fn run(&self, prompt: Message) -> Result<Message> {
        let url = format!("{}/chat/completions", self.config.base_url);
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.config.api_key)
            .json(&json!({
                "model": self.config.model,
                "messages": [{ "role": "user", "content": prompt.content }],
                "temperature": 0
            }))
            .send()
            .await
            .map_err(|e| Error::Harness(format!("FreeLLMAPI request failed: {e}")))?;

        let status = response.status();
        let body: Value = response
            .json()
            .await
            .map_err(|e| Error::Harness(format!("FreeLLMAPI response malformed: {e}")))?;

        if !status.is_success() {
            let detail = body
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("unknown upstream error");
            return Err(Error::Harness(format!(
                "FreeLLMAPI HTTP {}: {}",
                status.as_u16(),
                detail
            )));
        }

        let content = body
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| Error::Harness("FreeLLMAPI returned no assistant content".into()))?;

        Ok(Message {
            role: "assistant".into(),
            content,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_normalizes_base_url() {
        let config = OpenAiCompatibleConfig::new("http://127.0.0.1:31415/v1/", "test", "auto");
        assert_eq!(config.base_url, "http://127.0.0.1:31415/v1");
    }
}
