//! Minimal client for the loamd per-user Unix-socket admin protocol.
//!
//! The gateway never evaluates Soil itself. It asks the daemon that owns the
//! persistent image and gets one JSON result back.

use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

#[derive(Debug)]
pub enum LoamError {
    Io(String),
    Timeout,
    Remote(String),
    Shape(String),
}

impl std::fmt::Display for LoamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(value) => write!(f, "loam io: {value}"),
            Self::Timeout => write!(f, "loam image eval timed out"),
            Self::Remote(value) => write!(f, "loam remote: {value}"),
            Self::Shape(value) => write!(f, "loam response: {value}"),
        }
    }
}

impl LoamError {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Io(_) => "loam_unavailable",
            Self::Timeout => "timeout",
            Self::Remote(_) => "loam_error",
            Self::Shape(_) => "loam_bad_response",
        }
    }

    pub fn retryable(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Timeout)
    }
}

#[derive(Clone)]
pub struct LoamClient {
    socket: String,
    image: String,
    timeout: Duration,
}

impl LoamClient {
    pub fn new(socket: impl Into<String>, image: impl Into<String>, timeout: Duration) -> Self {
        Self {
            socket: socket.into(),
            image: image.into(),
            timeout,
        }
    }

    /// Evaluate one source expression in the persistent image.
    pub async fn eval(&self, source: &str) -> Result<Value, LoamError> {
        let request = json!({"op": "image-eval", "id": self.image, "source": source});
        let response = tokio::time::timeout(self.timeout, self.request(&request))
            .await
            .map_err(|_| LoamError::Timeout)??;
        let outer_ok = response.get("ok").and_then(Value::as_bool).unwrap_or(false);
        if !outer_ok {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        let data = response
            .get("data")
            .ok_or_else(|| LoamError::Shape("missing data".into()))?;
        let inner_ok = data.get("ok").and_then(Value::as_bool).unwrap_or(false);
        if !inner_ok {
            return Err(LoamError::Remote(
                data.get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("image runtime returned an error")
                    .to_string(),
            ));
        }
        let text = data
            .get("result")
            .and_then(|result| result.get("result"))
            .and_then(Value::as_str)
            .ok_or_else(|| LoamError::Shape("missing result string".into()))?;
        serde_json::from_str(text)
            .map_err(|error| LoamError::Shape(format!("result is not JSON: {error}")))
    }

    pub async fn raw_eval(&self, source: &str) -> Result<String, LoamError> {
        let request = json!({"op": "image-eval", "id": self.image, "source": source});
        let response = tokio::time::timeout(self.timeout, self.request(&request))
            .await
            .map_err(|_| LoamError::Timeout)??;
        if !response.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        response
            .get("data")
            .and_then(|data| data.get("result"))
            .and_then(|result| result.get("result"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| LoamError::Shape("missing result string".into()))
    }

    async fn request(&self, request: &Value) -> Result<Value, LoamError> {
        let stream = UnixStream::connect(&self.socket)
            .await
            .map_err(|error| LoamError::Io(format!("{}: {error}", self.socket)))?;
        let (reader, mut writer) = stream.into_split();
        let mut line = serde_json::to_vec(request).expect("request serializes");
        line.push(b'\n');
        writer
            .write_all(&line)
            .await
            .map_err(|error| LoamError::Io(error.to_string()))?;
        writer
            .flush()
            .await
            .map_err(|error| LoamError::Io(error.to_string()))?;
        let mut reader = BufReader::new(reader);
        let mut response = String::new();
        reader
            .read_line(&mut response)
            .await
            .map_err(|error| LoamError::Io(error.to_string()))?;
        if response.trim().is_empty() {
            return Err(LoamError::Shape("empty response".into()));
        }
        serde_json::from_str(&response)
            .map_err(|error| LoamError::Shape(format!("invalid JSON response: {error}")))
    }

    async fn request_data(&self, request: &Value) -> Result<Value, LoamError> {
        let response = tokio::time::timeout(self.timeout, self.request(request))
            .await
            .map_err(|_| LoamError::Timeout)??;
        if !response.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        Ok(response.get("data").cloned().unwrap_or(Value::Null))
    }

    /// Validate and plan a Spore manifest without starting an image.
    pub async fn plan_image(&self, spore: &str) -> Result<Value, LoamError> {
        self.request_data(&json!({"op": "image-plan", "spore": spore}))
            .await
    }

    /// Create and start a new live image from a Spore manifest path.
    pub async fn start_image(
        &self,
        id: &str,
        spore: &str,
        context: Option<&str>,
    ) -> Result<Value, LoamError> {
        let mut request = json!({"op": "image-start", "id": id, "spore": spore});
        if let Some(context) = context {
            request["context"] = json!(context);
        }
        self.request_data(&request).await
    }

    /// Stop and remove one live image owned by this loamd supervisor.
    pub async fn stop_image(&self, id: &str) -> Result<Value, LoamError> {
        self.request_data(&json!({"op": "image-stop", "id": id}))
            .await
    }

    /// List every image record owned by the loamd supervisor.
    pub async fn list_images(&self) -> Result<Value, LoamError> {
        let response =
            tokio::time::timeout(self.timeout, self.request(&json!({"op": "image-list"})))
                .await
                .map_err(|_| LoamError::Timeout)??;
        if !response.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        Ok(response.get("data").cloned().unwrap_or(Value::Null))
    }

    /// Read one named live image's view and runtime status from loamd.
    pub async fn status_image(&self, image: &str) -> Result<Value, LoamError> {
        let request = json!({"op": "image-status", "id": image});
        let response = tokio::time::timeout(self.timeout, self.request(&request))
            .await
            .map_err(|_| LoamError::Timeout)??;
        if !response.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        response
            .get("data")
            .cloned()
            .ok_or_else(|| LoamError::Shape("missing data".into()))
    }

    /// Evaluate one form in a named live image. Unlike `eval`, the image can be
    /// chosen per call so an authorized operator can REPL any live image, not
    /// only the gateway's configured default.
    pub async fn eval_image(
        &self,
        image: &str,
        source: &str,
        actor: Option<&str>,
        expected_generation: Option<u64>,
    ) -> Result<Value, LoamError> {
        let mut request = json!({"op": "image-eval", "id": image, "source": source});
        if let Some(actor) = actor {
            request["actor"] = json!(actor);
        }
        if let Some(generation) = expected_generation {
            request["expected_generation"] = json!(generation);
        }
        let response = tokio::time::timeout(self.timeout, self.request(&request))
            .await
            .map_err(|_| LoamError::Timeout)??;
        if !response.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                response
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("loamd returned an error")
                    .to_string(),
            ));
        }
        let data = response
            .get("data")
            .ok_or_else(|| LoamError::Shape("missing data".into()))?;
        if !data.get("ok").and_then(Value::as_bool).unwrap_or(false) {
            return Err(LoamError::Remote(
                data.get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("image runtime returned an error")
                    .to_string(),
            ));
        }
        Ok(data.get("result").cloned().unwrap_or(Value::Null))
    }

    pub fn image(&self) -> &str {
        &self.image
    }
}
