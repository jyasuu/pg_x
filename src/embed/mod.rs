//! Embedding API client and embeddable-text interpolation for the `consume`
//! pipeline.
//!
//! The wire format handling lives here as pure functions (request builders and
//! response parsers), so both Ollama and OpenAI-compatible formats are
//! unit-tested without a live server. The HTTP transport ([`EmbedClient`]) is
//! gated behind the `embed` feature.

#[cfg(feature = "embed")]
use anyhow::{anyhow, bail, Context, Result};
#[cfg(feature = "embed")]
use async_trait::async_trait;
#[cfg(feature = "embed")]
use serde_json::{json, Value};

/// The embedding API wire format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmbedApi {
    /// Ollama `POST {base}/api/embed`, response `embeddings[0]`.
    Ollama,
    /// OpenAI-compatible `POST {base}/v1/embeddings`, response `data[0].embedding`.
    Openai,
}

impl std::str::FromStr for EmbedApi {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "ollama" => Ok(Self::Ollama),
            "openai" => Ok(Self::Openai),
            other => Err(format!(
                "unknown embedding API '{other}'; expected ollama|openai"
            )),
        }
    }
}

impl std::fmt::Display for EmbedApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ollama => write!(f, "ollama"),
            Self::Openai => write!(f, "openai"),
        }
    }
}

/// An embedding provider. A sink-stage failure surfaces as `Err` and obeys the
/// consume session's existing error policy.
#[cfg(feature = "embed")]
#[async_trait]
pub trait Embed: Send + Sync {
    /// Embed `text`, returning the float vector.
    async fn embed(&self, text: &str) -> Result<Vec<f32>>;
}

// ── Pure wire-format builders and parsers ────────────────────────────────────

/// Ollama `/api/embed` request body.
#[cfg(feature = "embed")]
pub fn ollama_request(model: &str, text: &str) -> Value {
    json!({ "model": model, "input": text })
}

/// OpenAI-compatible `/v1/embeddings` request body.
#[cfg(feature = "embed")]
pub fn openai_request(model: &str, text: &str) -> Value {
    json!({ "model": model, "input": text })
}

/// Parse an Ollama `/api/embed` response body into the first embedding.
#[cfg(feature = "embed")]
pub fn parse_ollama_response(body: &Value) -> Result<Vec<f32>> {
    let embeddings = body
        .get("embeddings")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("ollama response missing 'embeddings' array"))?;
    let first = embeddings
        .first()
        .ok_or_else(|| anyhow!("ollama response 'embeddings' is empty"))?;
    parse_float_array(first)
}

/// Parse an OpenAI-compatible `/v1/embeddings` response body into the first
/// embedding.
#[cfg(feature = "embed")]
pub fn parse_openai_response(body: &Value) -> Result<Vec<f32>> {
    let data = body
        .get("data")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("openai response missing 'data' array"))?;
    let first = data
        .first()
        .ok_or_else(|| anyhow!("openai response 'data' is empty"))?;
    let embedding = first
        .get("embedding")
        .ok_or_else(|| anyhow!("openai response entry missing 'embedding'"))?;
    parse_float_array(embedding)
}

/// Largest embedding dimension accepted from a provider response. Real
/// models top out well below this (current large models are ~3k); the cap
/// exists because the 16 MiB response-body cap alone still allows millions
/// of numbers, which would then be cloned into the enriched document as a
/// `Value` tree several times larger. Past the cap the embed stage fails
/// and the consume error policy applies, same as an oversize render.
#[cfg(feature = "embed")]
pub const MAX_EMBEDDING_DIM: usize = 16_384;

#[cfg(feature = "embed")]
fn parse_float_array(value: &Value) -> Result<Vec<f32>> {
    let arr = value
        .as_array()
        .ok_or_else(|| anyhow!("expected a float array"))?;
    if arr.len() > MAX_EMBEDDING_DIM {
        bail!(
            "embedding dimension {} exceeds the {MAX_EMBEDDING_DIM} cap",
            arr.len()
        );
    }
    arr.iter()
        .map(|x| {
            let f = x
                .as_f64()
                .ok_or_else(|| anyhow!("expected a numeric embedding value"))?;
            // serde_json already rejects numbers beyond f64 range, but a
            // finite f64 like 1e300 still overflows f32 to infinity, which
            // would silently become null in the enriched document (and is
            // rejected by pgvector), so fail at the source instead.
            let f = f as f32;
            if !f.is_finite() {
                bail!("embedding value is not finite");
            }
            Ok(f)
        })
        .collect()
}

/// The HTTP transport shared by the embedding clients.
#[cfg(feature = "embed")]
pub struct EmbedClient {
    url: String,
    api: EmbedApi,
    model: String,
    client: reqwest::Client,
}

#[cfg(feature = "embed")]
impl EmbedClient {
    /// Build a client for `api` at `url`, embedding with `model`.
    pub fn new(url: &str, api: EmbedApi, model: &str) -> Result<Self> {
        let client = crate::utils::tls::http_client(std::time::Duration::from_secs(60))?;
        Ok(Self {
            url: url.trim_end_matches('/').to_string(),
            api,
            model: model.to_string(),
            client,
        })
    }
}

#[cfg(feature = "embed")]
#[async_trait]
impl Embed for EmbedClient {
    async fn embed(&self, text: &str) -> Result<Vec<f32>> {
        let (path, body, parse): (&str, Value, fn(&Value) -> Result<Vec<f32>>) = match self.api {
            EmbedApi::Ollama => (
                "/api/embed",
                ollama_request(&self.model, text),
                parse_ollama_response,
            ),
            EmbedApi::Openai => (
                "/v1/embeddings",
                openai_request(&self.model, text),
                parse_openai_response,
            ),
        };
        let url = format!("{}{}", self.url, path);
        let response = self
            .client
            .post(&url)
            .json(&body)
            .send()
            .await
            .with_context(|| {
                format!(
                    "embedding request failed to {}",
                    crate::utils::db::redact_url(&url)
                )
            })?;
        if !response.status().is_success() {
            let status = response.status();
            let text = crate::utils::tls::read_text_truncated(response, 64 * 1024).await;
            bail!(
                "embedding API {} returned HTTP {status}: {text}",
                crate::utils::db::redact_url(&url)
            );
        }
        let bytes = crate::utils::tls::read_body_capped(response, 16 * 1024 * 1024).await?;
        let body: Value = serde_json::from_slice(&bytes)?;
        parse(&body)
    }
}

// ── Embeddable-text template interpolation ───────────────────────────────────

/// Interpolate a Jinja2 template (`{{field}}`, dotted `{{a.b}}`) from `doc`.
/// Missing paths render empty; non-placeholder text is preserved. Fails only
/// when the template itself is malformed.
///
/// A built-in `toon(value)` function serializes any JSON value to TOON format:
/// `{{ toon(field) }}` serializes a sub-field; `{{ toon(doc) }}` serializes the
/// whole document (exposed via the implicit `doc` variable).
#[cfg(feature = "embed")]
pub fn interpolate(template: &str, doc: &Value) -> Result<String> {
    let mut env = minijinja::Environment::new();
    env.add_function(
        "toon",
        |value: minijinja::Value| -> std::result::Result<String, minijinja::Error> {
            toon_format::encode(&value, &toon_format::EncodeOptions::default()).map_err(|e| {
                minijinja::Error::new(minijinja::ErrorKind::InvalidOperation, e.to_string())
            })
        },
    );
    env.add_global("doc", minijinja::Value::from_serialize(doc));
    // The template is operator-supplied but the document is not: a loop
    // over a document array repeating a large field amplifies output far
    // beyond the (already capped) input message. Render through a capped
    // writer so the render aborts at the cap instead of materialising an
    // unbounded string first. 1 MiB is far beyond any embedding model's
    // input window; longer text would only be truncated downstream.
    const MAX_RENDERED_BYTES: usize = 1024 * 1024;
    struct CappedWriter {
        buf: Vec<u8>,
        cap: usize,
        exceeded: bool,
    }
    impl std::io::Write for CappedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if self.buf.len() + bytes.len() > self.cap {
                self.exceeded = true;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "rendered embed text exceeds 1 MiB cap",
                ));
            }
            self.buf.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let tmpl = env
        .template_from_str(template)
        .map_err(|e| anyhow!("invalid embed template: {e}"))?;
    let mut writer = CappedWriter {
        buf: Vec::new(),
        cap: MAX_RENDERED_BYTES,
        exceeded: false,
    };
    // minijinja collapses writer errors into a generic I/O error, so the
    // cap breach is reported from the writer's own flag.
    if let Err(e) = tmpl.render_captured_to(doc, &mut writer) {
        if writer.exceeded {
            bail!("rendered embed text exceeds 1 MiB cap");
        }
        return Err(anyhow!("invalid embed template: {e}"));
    }
    String::from_utf8(writer.buf).map_err(|e| anyhow!("embed template rendered non-UTF-8: {e}"))
}

/// The default template for embedding `field`: `{{field}}`.
pub fn default_template(field: &str) -> String {
    format!("{{{{{field}}}}}")
}

#[cfg(all(test, feature = "embed"))]
mod wire_format_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ollama_request_shape() {
        assert_eq!(
            ollama_request("bge-m3", "hello"),
            json!({ "model": "bge-m3", "input": "hello" })
        );
    }

    #[test]
    fn openai_request_shape() {
        assert_eq!(
            openai_request("text-embedding-3-small", "hello"),
            json!({ "model": "text-embedding-3-small", "input": "hello" })
        );
    }

    #[test]
    fn parse_ollama_happy_path() {
        let body = json!({ "embeddings": [[0.1, 0.2, 0.3]] });
        assert_eq!(parse_ollama_response(&body).unwrap(), vec![0.1, 0.2, 0.3]);
    }

    #[test]
    fn parse_openai_happy_path() {
        let body = json!({ "data": [{ "embedding": [0.1, 0.2] }] });
        assert_eq!(parse_openai_response(&body).unwrap(), vec![0.1, 0.2]);
    }

    #[test]
    fn parse_ollama_missing_embeddings() {
        assert!(parse_ollama_response(&json!({})).is_err());
    }

    #[test]
    fn parse_ollama_empty_embeddings() {
        assert!(parse_ollama_response(&json!({ "embeddings": [] })).is_err());
    }

    #[test]
    fn parse_openai_missing_embedding_field() {
        assert!(parse_openai_response(&json!({ "data": [{ "index": 0 }] })).is_err());
    }

    #[test]
    fn parse_rejects_non_numeric_values() {
        assert!(parse_float_array(&json!(["x", 1])).is_err());
    }

    #[test]
    fn parse_caps_dimension_and_rejects_non_finite() {
        let at_cap = json!(vec![0.5; MAX_EMBEDDING_DIM]);
        assert_eq!(parse_float_array(&at_cap).unwrap().len(), MAX_EMBEDDING_DIM);
        let over_cap = json!(vec![0.5; MAX_EMBEDDING_DIM + 1]);
        let err = parse_float_array(&over_cap).unwrap_err();
        assert!(format!("{err:#}").contains("cap"), "got: {err:#}");
        // 1e300 is finite f64 but overflows f32 to infinity; it must fail
        // here rather than become null downstream. (Beyond-f64 numbers
        // like 1e999 are already rejected by serde_json at body parse.)
        assert!(parse_float_array(&json!([1e300])).is_err());
    }

    #[test]
    fn embed_api_from_str() {
        assert_eq!("ollama".parse::<EmbedApi>().unwrap(), EmbedApi::Ollama);
        assert_eq!("openai".parse::<EmbedApi>().unwrap(), EmbedApi::Openai);
        assert!("azure".parse::<EmbedApi>().is_err());
    }
}

#[cfg(all(test, feature = "embed"))]
mod template_tests {
    use super::*;
    use serde_json::json;

    fn doc() -> Value {
        json!({
            "content": "premium cotton",
            "source": "catalog",
            "meta": { "status": "active", "rank": 2 }
        })
    }

    #[test]
    fn plain_field() {
        assert_eq!(
            interpolate("{{content}}", &doc()).unwrap(),
            "premium cotton"
        );
    }

    #[test]
    fn dotted_path() {
        assert_eq!(interpolate("{{meta.status}}", &doc()).unwrap(), "active");
        assert_eq!(interpolate("{{meta.rank}}", &doc()).unwrap(), "2");
    }

    #[test]
    fn missing_path_renders_empty() {
        assert_eq!(interpolate("{{missing}}", &doc()).unwrap(), "");
        assert_eq!(interpolate("{{meta.missing}}", &doc()).unwrap(), "");
    }

    #[test]
    fn mixed_text_preserved() {
        assert_eq!(
            interpolate("{{content}}\n-- {{source}} --", &doc()).unwrap(),
            "premium cotton\n-- catalog --"
        );
    }

    #[test]
    fn no_placeholders_passthrough() {
        assert_eq!(interpolate("literal text", &doc()).unwrap(), "literal text");
    }

    #[test]
    fn single_braces_pass_through() {
        assert_eq!(interpolate("a {content", &doc()).unwrap(), "a {content");
    }

    #[test]
    fn malformed_template_fails() {
        assert!(interpolate("{{unclosed", &doc()).is_err());
    }

    #[test]
    fn loop_amplification_is_capped() {
        // Small document, template loop repeats a field: output would be
        // ~2 MiB from a ~2 KiB document without the cap.
        let doc = json!({ "content": "x".repeat(1024), "items": vec![0; 2048] });
        let err = interpolate("{% for i in items %}{{content}}{% endfor %}", &doc).unwrap_err();
        assert!(format!("{err:#}").contains("1 MiB"), "got: {err:#}");
    }

    #[test]
    fn render_at_cap_boundary() {
        let doc = json!({ "content": "x".repeat(1024 * 1024) });
        assert_eq!(interpolate("{{content}}", &doc).unwrap().len(), 1024 * 1024);
        let doc = json!({ "content": "x".repeat(1024 * 1024 + 1) });
        assert!(interpolate("{{content}}", &doc).is_err());
    }

    #[test]
    fn default_template_is_field() {
        assert_eq!(default_template("content"), "{{content}}");
    }

    #[test]
    fn toon_serializes_field() {
        let doc = json!({ "sizes": [10, 20, 30] });
        let result = interpolate("{{ toon(sizes) }}", &doc).unwrap();
        assert!(result.contains("10"));
        assert!(result.contains("20"));
        assert!(result.contains("30"));
    }

    #[test]
    fn toon_serializes_whole_document() {
        let doc = json!({ "name": "test", "count": 42 });
        let result = interpolate("{{ toon(doc) }}", &doc).unwrap();
        assert!(result.contains("name: test"));
        assert!(result.contains("count: 42"));
    }

    #[test]
    fn toon_mixed_with_text() {
        let doc = json!({
            "name": "premium cotton",
            "attributes": { "weight": 180, "organic": true }
        });
        let result = interpolate("Material: {{name}}\n{{ toon(attributes) }}", &doc).unwrap();
        assert!(result.starts_with("Material: premium cotton"));
        assert!(result.contains("weight: 180"));
    }
}
