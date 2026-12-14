//! The demo's data: the corpus and questions `prepare` writes, the documents
//! the MCP tools take and return, and the state of what `load` added.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value, json};

/// Where `prepare` writes and the other commands read, relative to demo/rag.
pub const DATA_DIR: &str = "data";
/// What `load` added: part key -> the server's document id.
const STATE_FILE: &str = "data/loaded.json";
/// Characters (code points) per document part. Search hits carry the first
/// 1500 characters of a part; `fetch` has all of it.
pub const CHUNK_SIZE: usize = 4000;
/// The `dataset` metadata of every part, which search filters on.
pub const DATASET: &str = "enterpriserag-bench";

/// A line of data/corpus.jsonl.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Doc {
    pub doc_id: String,
    pub source_type: String,
    pub title: String,
    pub content: String,
    /// doc_id, made unique (see [`corpus`]).
    #[serde(skip)]
    pub key: String,
}

/// A line of data/questions.jsonl.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Question {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, deserialize_with = "null_as_empty")]
    pub sources: Vec<String>,
    pub question: String,
    #[serde(default)]
    pub gold_answer: String,
    #[serde(default, deserialize_with = "null_as_empty")]
    pub expected_doc_ids: Vec<String>,
}

/// A document as the MCP server's tools take and return it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Document {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub source: String,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    #[serde(default, skip_serializing)]
    pub truncated: bool,
}

impl Document {
    /// The dataset's id of the document this is (a part of).
    pub fn doc_id(&self) -> &str {
        self.metadata
            .get("doc_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
    }
}

/// A part of a [`Doc`], as `add_document` gets it.
#[derive(Clone, Debug)]
pub struct Part {
    /// `<doc key>#<n>`: its key in the state.
    pub key: String,
    pub document: Document,
}

/// Older files write a missing list as `null`.
fn null_as_empty<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    let list: Option<Vec<String>> = Option::deserialize(deserializer)?;
    Ok(list.unwrap_or_default())
}

pub fn data_path(name: &str) -> PathBuf {
    Path::new(DATA_DIR).join(name)
}

/// Every line of data/`name` that is not blank, decoded.
pub fn read_jsonl<T: DeserializeOwned>(name: &str) -> Result<Vec<T>> {
    let path = data_path(name);
    let file = match std::fs::File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            bail!("no {}: run kb prepare first, in demo/rag", path.display())
        }
        Err(error) => return Err(error).with_context(|| path.display().to_string()),
    };
    let mut rows = Vec::new();
    for (index, line) in BufReader::new(file).lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let row = serde_json::from_str(&line)
            .with_context(|| format!("{}:{}", path.display(), index + 1))?;
        rows.push(row);
    }
    Ok(rows)
}

/// The documents, each with a key of its own: the dataset has a few
/// different documents under one doc_id.
pub fn corpus() -> Result<Vec<Doc>> {
    let mut docs: Vec<Doc> = read_jsonl("corpus.jsonl")?;
    assign_keys(&mut docs);
    Ok(docs)
}

/// Keys each doc by its doc_id, the second one with that id `<doc_id>~2`, ...
pub fn assign_keys(docs: &mut [Doc]) {
    let mut seen: HashMap<String, usize> = HashMap::new();
    for doc in docs {
        let count = seen.entry(doc.doc_id.clone()).or_default();
        *count += 1;
        doc.key = if *count > 1 {
            format!("{}~{}", doc.doc_id, count)
        } else {
            doc.doc_id.clone()
        };
    }
}

/// Splits `text` into parts of at most `size` characters, on paragraph
/// boundaries where it can, else anywhere. Characters are code points, so
/// the parts (and their keys in data/loaded.json) are those the earlier
/// Python and Go versions made.
pub fn chunks(text: &str, size: usize) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut current_chars = 0;
    for paragraph in text.split("\n\n") {
        for piece in pieces(paragraph, size) {
            let piece_chars = piece.chars().count();
            if current.is_empty() {
                current = piece;
                current_chars = piece_chars;
            } else if current_chars + 2 + piece_chars > size {
                parts.push(std::mem::replace(&mut current, piece));
                current_chars = piece_chars;
            } else {
                current.push_str("\n\n");
                current.push_str(&piece);
                current_chars += 2 + piece_chars;
            }
        }
    }
    if !current.trim().is_empty() {
        parts.push(current);
    }
    parts
}

/// `paragraph`, cut into pieces of `size` characters if it is longer.
fn pieces(paragraph: &str, size: usize) -> Vec<String> {
    let chars: Vec<char> = paragraph.chars().collect();
    if chars.len() <= size {
        return vec![paragraph.to_string()];
    }
    chars
        .chunks(size)
        .map(|piece| piece.iter().collect())
        .collect()
}

/// `doc` as the documents `add_document` gets, keyed `<key>#<n>`.
pub fn parts(doc: &Doc) -> Vec<Part> {
    let contents = chunks(&doc.content, CHUNK_SIZE);
    let count = contents.len();
    let mut parts = Vec::with_capacity(count);
    for (index, content) in contents.into_iter().enumerate() {
        let number = index + 1;
        let title = if count > 1 {
            format!("{} (part {number}/{count})", doc.title)
        } else {
            doc.title.clone()
        };
        let mut metadata = Map::new();
        metadata.insert("dataset".into(), json!(DATASET));
        metadata.insert("doc_id".into(), json!(doc.doc_id));
        metadata.insert("source_type".into(), json!(doc.source_type));
        metadata.insert("part".into(), json!(number));
        metadata.insert("parts".into(), json!(count));
        let document = Document {
            title,
            content,
            source: format!("redwood://{}/{}", doc.source_type, doc.doc_id),
            metadata,
            ..Document::default()
        };
        parts.push(Part {
            key: format!("{}#{number}", doc.key),
            document,
        });
    }
    parts
}

/// What `load` added: part key -> the server's document id. Sorted, so the
/// file reads the same as the earlier versions wrote it.
pub type State = BTreeMap<String, String>;

pub fn load_state() -> Result<State> {
    match std::fs::read(STATE_FILE) {
        Ok(bytes) => serde_json::from_slice(&bytes).with_context(|| STATE_FILE.to_string()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(State::new()),
        Err(error) => Err(error).with_context(|| STATE_FILE.to_string()),
    }
}

/// Writes the state, one entry a line, or removes the file when it is empty.
pub fn save_state(state: &State) -> Result<()> {
    if state.is_empty() {
        return match std::fs::remove_file(STATE_FILE) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        };
    }
    let mut bytes = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"");
    let mut serializer = serde_json::Serializer::with_formatter(&mut bytes, formatter);
    state.serialize(&mut serializer)?;
    bytes.push(b'\n');
    write_atomically(Path::new(STATE_FILE), &bytes)
}

/// Writes `bytes` to a temporary file next to `path`, then renames it, so a
/// crash leaves the old file or the new one, never half of one.
pub fn write_atomically(path: &Path, bytes: &[u8]) -> Result<()> {
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, bytes).with_context(|| temporary.display().to_string())?;
    std::fs::rename(&temporary, path).with_context(|| path.display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_fill_parts_on_paragraph_boundaries() {
        let cases: [(&str, &str, usize, &[&str]); 7] = [
            ("short", "a\n\nb", 10, &["a\n\nb"]),
            (
                "paragraphs that just fit",
                "aaaa\n\nbbbb",
                10,
                &["aaaa\n\nbbbb"],
            ),
            ("one over", "aaaa\n\nbbbbb", 10, &["aaaa", "bbbbb"]),
            (
                "a long paragraph is cut",
                "abcdefghij",
                4,
                &["abcd", "efgh", "ij"],
            ),
            ("code points, not bytes", "ééé\n\nééé", 8, &["ééé\n\nééé"]),
            ("empty", "", 10, &[]),
            ("only blank paragraphs", "\n\n\n\n", 10, &[]),
        ];
        for (name, text, size, want) in cases {
            let got = chunks(text, size);
            assert_eq!(got, want, "{name}");
            for chunk in &got {
                assert!(chunk.chars().count() <= size, "{name}: a chunk over {size}");
            }
        }
    }

    #[test]
    fn parts_are_keyed_titled_and_tagged() {
        let doc = Doc {
            doc_id: "dsid_1".into(),
            source_type: "jira".into(),
            title: "T".into(),
            content: format!("{}\n\nend", "x".repeat(CHUNK_SIZE)),
            key: "dsid_1~2".into(),
        };
        let parts = parts(&doc);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1].key, "dsid_1~2#2");
        assert_eq!(parts[1].document.title, "T (part 2/2)");
        assert_eq!(parts[1].document.source, "redwood://jira/dsid_1");
        assert_eq!(parts[0].document.doc_id(), "dsid_1");
        assert_eq!(parts[0].document.metadata["dataset"], DATASET);
        assert_eq!(parts[0].document.metadata["parts"], 2);
    }

    #[test]
    fn a_doc_id_seen_again_gets_a_key_of_its_own() {
        let mut docs = vec![
            Doc {
                doc_id: "a".into(),
                ..Doc::default()
            },
            Doc {
                doc_id: "b".into(),
                ..Doc::default()
            },
            Doc {
                doc_id: "a".into(),
                ..Doc::default()
            },
        ];
        assign_keys(&mut docs);
        let keys: Vec<&str> = docs.iter().map(|doc| doc.key.as_str()).collect();
        assert_eq!(keys, ["a", "b", "a~2"]);
    }

    #[test]
    fn questions_read_null_lists_as_empty() {
        let line = r#"{"id":"q","type":"info_not_found","sources":null,"question":"?","expected_doc_ids":null}"#;
        let question: Question = serde_json::from_str(line).unwrap();
        assert!(question.sources.is_empty() && question.expected_doc_ids.is_empty());
    }
}
