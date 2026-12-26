//! Client of the embedding service.

use crate::config::{EmbeddingConfig, EmbeddingProvider};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::time::Duration;

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

pub struct EmbedClient {
    http: reqwest::Client,
    config: EmbeddingConfig,
}

#[derive(Deserialize)]
struct OllamaResponse {
    embeddings: Vec<Vec<f32>>,
}

#[derive(Deserialize)]
struct OpenaiResponse {
    data: Vec<OpenaiEmbedding>,
}

#[derive(Deserialize)]
struct OpenaiEmbedding {
    embedding: Vec<f32>,
}

impl EmbedClient {
    pub fn new(config: &EmbeddingConfig) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_millis(config.timeout_ms))
                .build()?,
            config: config.clone(),
        })
    }

    /// The vector of one text.
    pub async fn embed(&self, text: &str) -> Result<Vec<f32>> {
        let path = match self.config.provider {
            EmbeddingProvider::Ollama => "api/embed",
            EmbeddingProvider::Openai => "v1/embeddings",
        };
        let url = format!("{}/{path}", self.config.base_url.trim_end_matches('/'));
        let mut request = self.http.post(url).json(&serde_json::json!({
            "model": self.config.model,
            "input": [text],
        }));
        if let Some(api_key_secret) = &self.config.api_key_secret {
            request = request.bearer_auth(api_key_secret);
        }
        let mut response = request
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .context("embedding request failed")?;
        let status = response.status();
        ensure!(status.is_success(), "embedding service answered {status}");

        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(reqwest::Error::without_url)
            .context("embedding response failed")?
        {
            ensure!(
                body.len() + chunk.len() <= MAX_RESPONSE_BYTES,
                "embedding response is too large"
            );
            body.extend_from_slice(&chunk);
        }
        let vector = match self.config.provider {
            EmbeddingProvider::Ollama => serde_json::from_slice::<OllamaResponse>(&body)
                .map(|response| response.embeddings.into_iter().next()),
            EmbeddingProvider::Openai => serde_json::from_slice::<OpenaiResponse>(&body)
                .map(|response| response.data.into_iter().next().map(|item| item.embedding)),
        }
        .context("embedding response has another form")?
        .context("embedding response is empty")?;
        ensure!(
            vector.len() == self.config.dimensions,
            "the model returned {} dimensions, {} are configured",
            vector.len(),
            self.config.dimensions
        );
        Ok(vector)
    }
}
