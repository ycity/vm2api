//! External Claude host gateway supervisor (`claude-gateway`, `runtime.type == "host"`).
//!
//! Symmetric with `codex_supervisor.rs` and `antigravity-gateway`: delegates isolated Claude Code
//! CLI lifecycle, proxy binding, credential sync, and per-account health checks to the standalone
//! `claude-gateway` service over loopback HTTP (`KIN_CLAUDE_HOST_URL` + `KIN_CLAUDE_HOST_TOKEN` /
//! `KIN_CLAUDE_HOST_TOKEN_FILE`), while keeping `vms/<id>.json` as the single vm2api control-plane
//! record on the「虚拟机」page.

use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;

const DEFAULT_CLAUDE_HOST_URL: &str = "http://127.0.0.1:8793";
const ADMIN_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Clone, Debug)]
pub struct ClaudeHostSupervisor {
    base_url: Option<String>,
    token: Option<String>,
    token_file: Option<String>,
    client: reqwest::Client,
}

impl Default for ClaudeHostSupervisor {
    fn default() -> Self {
        Self::from_env()
    }
}

impl ClaudeHostSupervisor {
    pub fn from_env() -> Self {
        let raw_url = std::env::var("KIN_CLAUDE_HOST_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .filter(|s| !s.is_empty());
        let token = std::env::var("KIN_CLAUDE_HOST_TOKEN")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let token_file = std::env::var("KIN_CLAUDE_HOST_TOKEN_FILE")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let base_url = raw_url.or_else(|| {
            (token.is_some() || token_file.is_some())
                .then(|| DEFAULT_CLAUDE_HOST_URL.to_owned())
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(ADMIN_TIMEOUT)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            base_url,
            token,
            token_file,
            client,
        }
    }

    fn resolve_token(&self) -> Option<String> {
        if let Some(ref t) = self.token {
            if !t.is_empty() {
                return Some(t.clone());
            }
        }
        if let Some(ref path) = self.token_file {
            if let Ok(raw) = std::fs::read_to_string(path) {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_owned());
                }
            }
        }
        None
    }

    pub fn is_configured(&self) -> bool {
        self.base_url.is_some() && self.resolve_token().is_some()
    }

    fn endpoint(&self, suffix: &str) -> Result<(String, String), String> {
        let base = self
            .base_url
            .as_deref()
            .ok_or_else(|| "claude-gateway host URL not configured (set KIN_CLAUDE_HOST_URL)".to_owned())?;
        let token = self
            .resolve_token()
            .ok_or_else(|| "claude-gateway host token not configured (set KIN_CLAUDE_HOST_TOKEN)".to_owned())?;
        Ok((format!("{base}{suffix}"), token))
    }

    fn resolve_proxy_url(vm: &Value) -> String {
        let Some(proxy) = vm.get("proxy").and_then(Value::as_object) else {
            return String::new();
        };
        if let Some(url) = proxy.get("url").and_then(Value::as_str) {
            let trimmed = url.trim();
            if !trimmed.is_empty() {
                return trimmed.to_owned();
            }
        }
        let scheme = proxy
            .get("scheme")
            .or_else(|| proxy.get("type"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("http");
        let host = proxy
            .get("host")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if host.is_empty() || host.eq_ignore_ascii_case("local") {
            return String::new();
        }
        let port = proxy
            .get("port")
            .and_then(|v| v.as_u64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(0);
        if port == 0 {
            return String::new();
        }
        let user = proxy
            .get("username")
            .or_else(|| proxy.get("user"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let pass = proxy
            .get("password")
            .or_else(|| proxy.get("pass"))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if !user.is_empty() {
            format!("{scheme}://{user}:{pass}@{host}:{port}")
        } else {
            format!("{scheme}://{host}:{port}")
        }
    }

    fn read_slot_credentials(slot_dir: &Path) -> Option<Value> {
        let claude_dir = slot_dir.join("cli-home").join(".claude");
        for name in ["credentials.json", ".credentials.json"] {
            let path = claude_dir.join(name);
            if let Ok(raw) = std::fs::read_to_string(&path) {
                if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                    if val.is_object() {
                        return Some(val);
                    }
                }
            }
        }
        None
    }

    pub async fn ensure_account(
        &self,
        vm: &Value,
        project_root: &Path,
        restart: bool,
    ) -> Result<Value, String> {
        let id = vm
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "missing slot id".to_owned())?;
        let path = if restart {
            format!("/internal/v1/accounts/{id}/reload")
        } else {
            format!("/internal/v1/accounts/{id}")
        };
        let (url, token) = self.endpoint(&path)?;
        let proxy_url = Self::resolve_proxy_url(vm);
        let allow_direct = proxy_url.is_empty();
        let max_workers = vm
            .pointer("/policy/maxConcurrency")
            .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)))
            .filter(|n| *n > 0)
            .unwrap_or(3)
            .min(32);
        let timezone = vm
            .get("timezone")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                vm.pointer("/proxy/geo/timezone")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("America/New_York");
        let slot_dir = project_root.join("vms").join(id);
        let credentials = Self::read_slot_credentials(&slot_dir);

        let mut payload = json!({
            "proxy_url": proxy_url,
            "allow_direct": allow_direct,
            "max_workers": max_workers,
            "timezone": timezone,
            "enabled": true,
            "restart": restart,
        });
        if let Some(creds) = credentials {
            payload["credentials"] = creds;
        }
        let req = if restart {
            self.client.post(&url)
        } else {
            self.client.put(&url)
        };
        let resp = req
            .header("x-api-key", token)
            .json(&payload)
            .send()
            .await
            .map_err(|e| format!("claude-gateway unreachable: {e}"))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .unwrap_or_else(|_| json!({ "ok": false, "error": "invalid json from claude-gateway" }));
        if !status.is_success() || body.get("ok") != Some(&Value::Bool(true)) {
            let msg = body
                .pointer("/error/message")
                .or_else(|| body.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("claude-gateway account ensure failed");
            return Err(format!("{msg} (HTTP {})", status.as_u16()));
        }
        Ok(body)
    }

    pub async fn stop_account(&self, id: &str) -> Result<(), String> {
        let (url, token) = self.endpoint(&format!("/internal/v1/accounts/{id}/stop"))?;
        let resp = self
            .client
            .post(&url)
            .header("x-api-key", token)
            .json(&json!({}))
            .send()
            .await
            .map_err(|e| format!("claude-gateway stop failed: {e}"))?;
        if resp.status().as_u16() == 404 || resp.status().is_success() {
            return Ok(());
        }
        let txt = resp.text().await.unwrap_or_default();
        Err(format!("claude-gateway stop failed: {txt}"))
    }

    pub async fn delete_account(&self, id: &str) -> Result<(), String> {
        let (url, token) = self.endpoint(&format!("/internal/v1/accounts/{id}"))?;
        let resp = self
            .client
            .delete(&url)
            .header("x-api-key", token)
            .send()
            .await
            .map_err(|e| format!("claude-gateway delete failed: {e}"))?;
        if resp.status().as_u16() == 404 || resp.status().is_success() {
            return Ok(());
        }
        let txt = resp.text().await.unwrap_or_default();
        Err(format!("claude-gateway delete failed: {txt}"))
    }

    pub async fn sync_credentials(&self, id: &str, slot_dir: &Path) -> Result<(), String> {
        let Some(creds) = Self::read_slot_credentials(slot_dir) else {
            return Ok(());
        };
        let (url, token) = self.endpoint(&format!("/internal/v1/accounts/{id}/credentials"))?;
        let resp = self
            .client
            .put(&url)
            .header("x-api-key", token)
            .json(&json!({ "credentials": creds }))
            .send()
            .await
            .map_err(|e| format!("claude-gateway credential sync failed: {e}"))?;
        if resp.status().is_success() {
            return Ok(());
        }
        let txt = resp.text().await.unwrap_or_default();
        Err(format!("claude-gateway credential sync failed: {txt}"))
    }

    pub async fn wipe_credentials(&self, id: &str) -> Result<(), String> {
        let (url, token) = self.endpoint(&format!("/internal/v1/accounts/{id}/credentials"))?;
        let resp = self
            .client
            .delete(&url)
            .header("x-api-key", token)
            .send()
            .await
            .map_err(|e| format!("claude-gateway credential wipe failed: {e}"))?;
        if resp.status().as_u16() == 404 || resp.status().is_success() {
            return Ok(());
        }
        let txt = resp.text().await.unwrap_or_default();
        Err(format!("claude-gateway credential wipe failed: {txt}"))
    }

    pub async fn account_health(&self, id: &str, timeout_ms: u64) -> Value {
        let Ok((url, token)) = self.endpoint(&format!("/internal/v1/accounts/{id}/health")) else {
            return json!({
                "ok": false,
                "status": 0,
                "code": "claude_host_unconfigured",
                "error": "KIN_CLAUDE_HOST_URL / KIN_CLAUDE_HOST_TOKEN not configured",
            });
        };
        let req = self
            .client
            .get(&url)
            .timeout(Duration::from_millis(timeout_ms.max(1000)))
            .header("x-api-key", token);
        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let mut body = resp
                    .json::<Value>()
                    .await
                    .unwrap_or_else(|_| json!({ "ok": false }));
                if let Some(m) = body.as_object_mut() {
                    m.insert("status".into(), json!(status));
                    if status == 200 && m.get("ok") == Some(&Value::Bool(true)) {
                        m.insert("engine".into(), json!("claude-host"));
                        m.insert("source".into(), json!("claude-host"));
                        m.insert("ready".into(), json!(true));
                        m.insert("healthy".into(), json!(true));
                    }
                }
                body
            }
            Err(e) => json!({
                "ok": false,
                "status": 0,
                "code": "claude_host_unreachable",
                "error": e.to_string(),
            }),
        }
    }
}
