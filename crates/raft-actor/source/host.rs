use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

pub type KvPair = (Vec<u8>, Vec<u8>);

#[derive(Debug, Clone, Deserialize)]
pub struct NodeInfo {
    pub self_did: String,
    #[serde(default)]
    pub listen_addrs: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActorEvent {
    Tick {
        now_ms: u64,
    },
    P2p {
        protocol: String,
        peer_id: String,
        from_did: String,
        payload_b64: String,
    },
    CollectionChanged {
        collection: String,
    },
    Call {
        call_id: String,
        caller_did: String,
        payload_b64: String,
    },
    Shutdown,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum KvWriteOp {
    Put {
        key_b64: String,
        value_b64: String,
    },
    Delete {
        key_b64: String,
    },
    DeletePrefix {
        prefix_b64: String,
    },
    DeleteRange {
        prefix_b64: String,
        start_b64: Option<String>,
        end_b64: Option<String>,
    },
}

impl KvWriteOp {
    pub fn put(key: &[u8], value: &[u8]) -> Self {
        Self::Put {
            key_b64: B64.encode(key),
            value_b64: B64.encode(value),
        }
    }

    pub fn delete_prefix(prefix: &[u8]) -> Self {
        Self::DeletePrefix {
            prefix_b64: B64.encode(prefix),
        }
    }

    pub fn delete_range(prefix: &[u8], start: Option<&[u8]>, end: Option<&[u8]>) -> Self {
        Self::DeleteRange {
            prefix_b64: B64.encode(prefix),
            start_b64: start.map(|s| B64.encode(s)),
            end_b64: end.map(|e| B64.encode(e)),
        }
    }
}

pub trait HostClient {
    fn raw_call(&mut self, req: &Value) -> Result<Value, String>;

    fn monotonic_ms(&self) -> u64 {
        0
    }

    fn wall_clock_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX).max(1))
    }

    fn node_info(&mut self) -> Result<NodeInfo, String> {
        let resp = self.raw_call(&json!({ "op": "node_info" }))?;
        ensure_ok(&resp)?;
        serde_json::from_value(resp).map_err(|e| format!("decode node_info: {e}"))
    }

    fn next_event(&mut self, timeout_ms: u64) -> Result<ActorEvent, String> {
        let resp = self.raw_call(&json!({ "op": "next_event", "timeout_ms": timeout_ms }))?;
        ensure_ok(&resp)?;
        let ev = resp
            .get("event")
            .cloned()
            .ok_or_else(|| "missing event field".to_owned())?;
        serde_json::from_value(ev).map_err(|e| format!("decode event: {e}"))
    }

    fn kv_scan(&mut self, prefix: &[u8], limit: Option<usize>) -> Result<Vec<KvPair>, String> {
        let resp = self.raw_call(&json!({
            "op": "kv_scan",
            "prefix_b64": B64.encode(prefix),
            "limit": limit,
        }))?;
        ensure_ok(&resp)?;
        let entries = resp
            .get("entries")
            .and_then(Value::as_array)
            .ok_or_else(|| "missing entries array".to_owned())?;
        let mut out = Vec::with_capacity(entries.len());
        for pair in entries {
            let arr = pair
                .as_array()
                .filter(|a| a.len() == 2)
                .ok_or_else(|| "malformed kv_scan pair".to_owned())?;
            let k = B64
                .decode(arr[0].as_str().unwrap_or(""))
                .map_err(|e| format!("decode kv key: {e}"))?;
            let v = B64
                .decode(arr[1].as_str().unwrap_or(""))
                .map_err(|e| format!("decode kv value: {e}"))?;
            out.push((k, v));
        }
        Ok(out)
    }

    fn kv_batch(&mut self, ops: Vec<KvWriteOp>) -> Result<(), String> {
        if ops.is_empty() {
            return Ok(());
        }
        let resp = self.raw_call(&json!({ "op": "kv_batch", "ops": ops }))?;
        ensure_ok(&resp)
    }

    fn p2p_send(
        &mut self,
        peer_addr: &str,
        protocol: &str,
        payload: &[u8],
        bulk: bool,
    ) -> Result<(), String> {
        let resp = self.raw_call(&json!({
            "op": "p2p_send",
            "peer_addr": peer_addr,
            "protocol": protocol,
            "payload_b64": B64.encode(payload),
            "bulk": bulk,
        }))?;
        ensure_ok(&resp)
    }

    fn doc_query(
        &mut self,
        collection: &str,
        fields: &[&str],
        filter: Option<Value>,
        limit: Option<u32>,
    ) -> Result<Vec<Value>, String> {
        let resp = self.raw_call(&json!({
            "op": "doc_query",
            "collection": collection,
            "fields": fields,
            "filter": filter,
            "limit": limit,
        }))?;
        ensure_ok(&resp)?;
        Ok(resp
            .get("rows")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    fn doc_create(
        &mut self,
        collection: &str,
        fields: Map<String, Value>,
    ) -> Result<Option<String>, String> {
        let resp = self.raw_call(&json!({
            "op": "doc_mutate",
            "action": "create",
            "collection": collection,
            "fields": fields,
        }))?;
        ensure_ok(&resp)?;
        let direct = resp.get("doc_id").and_then(Value::as_str);
        let create_key = format!("create_{collection}");
        let add_key = format!("add_{collection}");
        let gql_root = resp
            .get("data")
            .and_then(|d| d.get("data").or(Some(d)));
        let from_gql = gql_root
            .and_then(|d| d.get(&create_key).or_else(|| d.get(&add_key)))
            .and_then(|v| v.as_array().and_then(|a| a.first()).or(Some(v)))
            .and_then(|row| row.get("_docID"))
            .and_then(Value::as_str);
        Ok(direct.or(from_gql).map(str::to_owned))
    }

    fn doc_update(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: Map<String, Value>,
    ) -> Result<(), String> {
        let resp = self.raw_call(&json!({
            "op": "doc_mutate",
            "action": "update",
            "collection": collection,
            "doc_id": doc_id,
            "fields": fields,
        }))?;
        ensure_ok(&resp)
    }

    fn doc_delete(&mut self, collection: &str, doc_id: &str) -> Result<(), String> {
        let resp = self.raw_call(&json!({
            "op": "doc_mutate",
            "action": "delete",
            "collection": collection,
            "doc_id": doc_id,
            "fields": {},
        }))?;
        ensure_ok(&resp)
    }

    fn call_reply(
        &mut self,
        call_id: &str,
        ok: bool,
        payload: Option<&[u8]>,
        error: Option<&str>,
    ) -> Result<(), String> {
        let mut req = json!({
            "op": "call_reply",
            "call_id": call_id,
            "ok": ok,
        });
        if let Some(bytes) = payload {
            req["payload_b64"] = json!(B64.encode(bytes));
        }
        if let Some(err) = error {
            req["error"] = json!(err);
        }
        let resp = self.raw_call(&req)?;
        ensure_ok(&resp)
    }
}

fn ensure_ok(resp: &Value) -> Result<(), String> {
    if resp.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(())
    } else {
        Err(resp
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("host_call returned error")
            .to_owned())
    }
}

#[cfg(target_arch = "wasm32")]
mod ffi {
    #[link(wasm_import_module = "gents")]
    extern "C" {
        pub fn host_call(ptr: i32, len: i32) -> i32;
        pub fn read_result(ptr: i32, cap: i32) -> i32;
    }
}

#[cfg(target_arch = "wasm32")]
pub struct WasmHost {
    started: std::time::Instant,
}

#[cfg(target_arch = "wasm32")]
impl WasmHost {
    pub fn new() -> Self {
        Self {
            started: std::time::Instant::now(),
        }
    }
}

#[cfg(target_arch = "wasm32")]
impl HostClient for WasmHost {
    fn monotonic_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn raw_call(&mut self, req: &Value) -> Result<Value, String> {
        let bytes = serde_json::to_vec(req).map_err(|e| format!("encode host_call: {e}"))?;
        let len = unsafe { ffi::host_call(bytes.as_ptr() as i32, bytes.len() as i32) };
        if len < 0 {
            return Err(format!("gents::host_call failed with code {len}"));
        }
        let mut out = vec![0u8; len as usize];
        let copied = unsafe { ffi::read_result(out.as_mut_ptr() as i32, out.len() as i32) };
        if copied < 0 {
            return Err(format!("gents::read_result failed with code {copied}"));
        }
        out.truncate(copied as usize);
        serde_json::from_slice(&out).map_err(|e| format!("decode host_call response: {e}"))
    }
}
