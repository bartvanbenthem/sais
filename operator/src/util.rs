//! Small helpers shared by the controllers.

use std::collections::HashSet;

use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::api::ListParams;
use kube::{Api, Client};
use serde_json::Value;
use sha2::{Digest, Sha256};

use koprs::status::{KoprsCondition, make_condition, upsert_condition};

use crate::error::Result;

/// The CRDs installed in the cluster, by name (`<plural>.<group>`).
#[derive(Clone, Debug, Default)]
pub struct Crds(HashSet<String>);

impl Crds {
    pub async fn load(client: &Client) -> Result<Self> {
        let api: Api<CustomResourceDefinition> = Api::all(client.clone());
        let list = api.list_metadata(&ListParams::default()).await?;
        Ok(Self(list.items.into_iter().filter_map(|c| c.metadata.name).collect()))
    }

    pub fn has(&self, crd: &str) -> bool {
        self.0.contains(crd)
    }

    pub fn has_all(&self, crds: &[&str]) -> bool {
        crds.iter().all(|c| self.has(c))
    }

    pub fn missing<'a>(&self, crds: &[&'a str]) -> Vec<&'a str> {
        crds.iter().copied().filter(|c| !self.has(c)).collect()
    }

    #[cfg(test)]
    pub fn from_names(names: &[&str]) -> Self {
        Self(names.iter().map(|s| s.to_string()).collect())
    }
}

/// A random key or password: 32 to 64 characters of [A-Za-z0-9].
pub fn random_key(len: usize) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut out = String::with_capacity(len);
    let mut buf = [0u8; 64];
    while out.len() < len {
        getrandom::fill(&mut buf).expect("the OS has no entropy source");
        for b in buf {
            // 248 = 4 * 62: rejection sampling keeps every character equally likely.
            if b < 248 && out.len() < len {
                out.push(ALPHABET[(b % 62) as usize] as char);
            }
        }
    }
    out
}

pub fn sha256_hex(s: &str) -> String {
    hex::encode(Sha256::digest(s.as_bytes()))
}

/// Deep merge: objects merge key by key, anything else in `overlay` wins.
pub fn merge(base: &mut Value, overlay: &Value) {
    match (base, overlay) {
        (Value::Object(b), Value::Object(o)) => {
            for (k, v) in o {
                merge(b.entry(k.clone()).or_insert(Value::Null), v);
            }
        }
        (b, o) => *b = o.clone(),
    }
}

/// The condition of `type_` in a status's conditions is True.
pub fn condition_true(status: &Value, type_: &str) -> bool {
    status["conditions"]
        .as_array()
        .is_some_and(|cs| cs.iter().any(|c| c["type"] == type_ && c["status"] == "True"))
}

/// The message of the first condition that isn't True (other than `skip`).
pub fn first_problem(status: &Value, skip: &str) -> Option<String> {
    for condition in status["conditions"].as_array()? {
        if condition["status"] == "True" || condition["type"] == skip {
            continue;
        }
        let message = condition["message"].as_str().unwrap_or("");
        if !message.is_empty() {
            return Some(format!("{}: {message}", condition["type"].as_str().unwrap_or("")));
        }
    }
    None
}

/// Memory in MiB from a quantity (Mi, Gi, M, G or bytes).
pub fn mebibytes(q: &str) -> Option<i64> {
    let q = q.trim();
    let (num, mult): (&str, f64) = if let Some(n) = q.strip_suffix("Gi") {
        (n, 1024.0)
    } else if let Some(n) = q.strip_suffix("Mi") {
        (n, 1.0)
    } else if let Some(n) = q.strip_suffix("Ki") {
        (n, 1.0 / 1024.0)
    } else if let Some(n) = q.strip_suffix('G') {
        (n, 1e9 / 1048576.0)
    } else if let Some(n) = q.strip_suffix('M') {
        (n, 1e6 / 1048576.0)
    } else {
        (q, 1.0 / 1048576.0)
    };
    num.parse::<f64>().ok().map(|n| (n * mult) as i64)
}

/// CPU cores from a quantity ("500m", "2"), rounded up, at least 1.
pub fn cores_ceil(q: &str) -> i64 {
    let cores = match q.strip_suffix('m') {
        Some(m) => m.parse::<f64>().unwrap_or(1000.0) / 1000.0,
        None => q.parse::<f64>().unwrap_or(1.0),
    };
    (cores.ceil() as i64).max(1)
}

/// Set a condition in `conds`.
pub fn set_condition(conds: &mut Vec<KoprsCondition>, type_: &str, ok: bool, reason: &str, message: &str, generation: Option<i64>) {
    // Keep the transition time while the status doesn't change.
    if let Some(c) = conds.iter().find(|c| c.type_ == type_)
        && c.status == if ok { "True" } else { "False" }
        && c.reason == reason
        && c.message == message
    {
        let mut same = c.clone();
        same.observed_generation = generation;
        upsert_condition(conds, same);
        return;
    }
    upsert_condition(conds, make_condition(type_, if ok { "True" } else { "False" }, reason, message, generation));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keys_are_random_and_alphanumeric() {
        let a = random_key(40);
        assert_eq!(a.len(), 40);
        assert!(a.chars().all(|c| c.is_ascii_alphanumeric()));
        assert_ne!(a, random_key(40));
    }

    #[test]
    fn merges_deeply() {
        let mut a = json!({"a": {"b": 1, "c": 2}, "d": [1]});
        merge(&mut a, &json!({"a": {"c": 3}, "d": [2]}));
        assert_eq!(a, json!({"a": {"b": 1, "c": 3}, "d": [2]}));
    }

    #[test]
    fn quantities() {
        assert_eq!(mebibytes("1Gi"), Some(1024));
        assert_eq!(mebibytes("512Mi"), Some(512));
        assert_eq!(cores_ceil("500m"), 1);
        assert_eq!(cores_ceil("2.5"), 3);
    }

    #[test]
    fn conditions() {
        let s = json!({"conditions": [{"type": "Ready", "status": "False"}, {"type": "X", "status": "False", "message": "broken"}]});
        assert!(!condition_true(&s, "Ready"));
        assert_eq!(first_problem(&s, "Ready").as_deref(), Some("X: broken"));
    }
}
