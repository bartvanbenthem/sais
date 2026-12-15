//! The commands that use the knowledge base: load, reset, eval, list, ask.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Result, bail};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use serde::Deserialize;
use serde_json::json;

use crate::data::{self, DATASET, Document, Part, Question, State};
use crate::gateway::Gateway;
use crate::mcp::McpClient;
use crate::parallel;

/// What the model is told, with and without the knowledge base.
const SYSTEM: &str = "You are an engineering assistant at Redwood Inference, an AI inference company. Answer the question concisely and specifically.";
const RAG_INSTRUCTIONS: &str = " Use only the company documents below and cite them as [n]. If they don't answer the question, say so instead of guessing.";
/// How often `load` reports progress and saves the state, in parts.
const SAVE_EVERY: usize = 50;
/// The longest query search takes, in characters; questions are shorter.
const MAX_QUERY_CHARS: usize = 4000;
/// The width `wrap` fills lines to.
const WRAP_WIDTH: usize = 100;
/// The indent of wrapped text.
const WRAP_INDENT: &str = "  ";

#[derive(Deserialize)]
struct Added {
    id: String,
    #[serde(default)]
    embedded: bool,
}

#[derive(Deserialize)]
struct Deleted {
    #[serde(default)]
    deleted: bool,
}

/// A part `load` added: its key and the server's answer.
struct AddedPart {
    key: String,
    added: Added,
}

/// A part in the state: its key and the server's document id.
struct LoadedPart {
    key: String,
    id: String,
}

/// A part `reset` deleted, and whether the server still had it.
struct DeletedPart {
    key: String,
    deleted: bool,
}

/// The 1-based rank of question `index`'s first source among the hits.
struct QuestionRank {
    index: usize,
    rank: Option<usize>,
}

#[derive(Deserialize)]
struct SearchResult {
    #[serde(default)]
    results: Vec<Document>,
    #[serde(default)]
    warning: String,
}

/// The parts of the corpus that are not in the state yet.
fn parts_to_add(state: &State) -> Result<Vec<Part>> {
    let mut todo = Vec::new();
    for doc in data::corpus()? {
        for part in data::parts(&doc) {
            if !state.contains_key(&part.key) {
                todo.push(part);
            }
        }
    }
    Ok(todo)
}

/// Adds the corpus to the knowledge base, part by part, skipping what an
/// earlier run added. The state is saved as it goes, and after an error.
pub async fn load(workers: usize) -> Result<()> {
    let kb = Arc::new(McpClient::from_env()?);
    let mut state = data::load_state()?;
    let todo = parts_to_add(&state)?;
    let total = todo.len();
    println!(
        "{} parts loaded before, {total} to add ({} in all)",
        state.len(),
        state.len() + total
    );

    let started = Instant::now();
    let mut done = 0;
    let mut unembedded = 0;
    let add = |part: Part| add_part(kb.clone(), part);
    let result = parallel::for_each(todo, workers, add, |AddedPart { key, added }| {
        state.insert(key, added.id);
        if !added.embedded {
            unembedded += 1;
        }
        done += 1;
        if done % SAVE_EVERY != 0 && done != total {
            return Ok(());
        }
        let rate = done as f64 / started.elapsed().as_secs_f64();
        println!("  {done}/{total}  {rate:.1}/s");
        data::save_state(&state)
    })
    .await;
    data::save_state(&state)?; // what was added, also after an error
    result?;
    if unembedded > 0 {
        println!(
            "{unembedded} parts stored without an embedding (the model was down or rate-limited): the server embeds them within minutes"
        );
    }
    println!("done");
    Ok(())
}

async fn add_part(kb: Arc<McpClient>, part: Part) -> Result<AddedPart> {
    let arguments = serde_json::to_value(part.document)?;
    let added = kb.call("add_document", arguments).await?;
    Ok(AddedPart {
        key: part.key,
        added,
    })
}

/// Deletes what `load` added. What could not be deleted stays in the state.
pub async fn reset(workers: usize) -> Result<()> {
    let kb = Arc::new(McpClient::from_env()?);
    let mut state = data::load_state()?;
    let mut loaded = Vec::with_capacity(state.len());
    for (key, id) in &state {
        loaded.push(LoadedPart {
            key: key.clone(),
            id: id.clone(),
        });
    }
    let total = loaded.len();
    let mut gone = 0;
    let delete = |part: LoadedPart| delete_part(kb.clone(), part);
    let result = parallel::for_each(loaded, workers, delete, |part: DeletedPart| {
        state.remove(&part.key);
        if part.deleted {
            gone += 1;
        }
        Ok(())
    })
    .await;
    let saved = data::save_state(&state);
    println!("deleted {gone} of {total} parts");
    result.and(saved)
}

async fn delete_part(kb: Arc<McpClient>, part: LoadedPart) -> Result<DeletedPart> {
    let result: Deleted = kb.call("delete_document", json!({ "id": part.id })).await?;
    Ok(DeletedPart {
        key: part.key,
        deleted: result.deleted,
    })
}

/// The top `k` parts of the demo's dataset for `query`.
async fn search(kb: Arc<McpClient>, query: String, k: usize) -> Result<Vec<Document>> {
    let query: String = query.chars().take(MAX_QUERY_CHARS).collect();
    let arguments = json!({ "query": query, "limit": k, "filter": { "dataset": DATASET } });
    let result: SearchResult = kb.call("search", arguments).await?;
    if !result.warning.is_empty() {
        eprintln!("search: {}", result.warning);
    }
    Ok(result.results)
}

/// The 1-based rank of the first hit from one of `expected`, if any.
fn first_rank(hits: &[Document], expected: &[String]) -> Option<usize> {
    for (index, hit) in hits.iter().enumerate() {
        if expected.iter().any(|doc_id| doc_id == hit.doc_id()) {
            return Some(index + 1);
        }
    }
    None
}

/// Measures retrieval: for each question with a source, is one of its
/// source documents among the top `k` hits, and how high?
pub async fn eval(k: usize, sample: usize, seed: u64, workers: usize) -> Result<()> {
    let kb = Arc::new(McpClient::from_env()?);
    let all: Vec<Question> = data::read_jsonl("questions.jsonl")?;
    let mut questions: Vec<Question> = all
        .into_iter()
        .filter(|question| !question.expected_doc_ids.is_empty())
        .collect();
    if sample > 0 && sample < questions.len() {
        questions.shuffle(&mut StdRng::seed_from_u64(seed));
        questions.truncate(sample);
    }

    let indexes: Vec<usize> = (0..questions.len()).collect();
    let rank = |index: usize| rank_question(kb.clone(), index, questions[index].clone(), k);
    let mut ranks = vec![None; questions.len()];
    parallel::for_each(indexes, workers, rank, |ranked: QuestionRank| {
        ranks[ranked.index] = ranked.rank;
        Ok(())
    })
    .await?;

    print!("{}", eval_report(&questions, &ranks, k));
    Ok(())
}

async fn rank_question(
    kb: Arc<McpClient>,
    index: usize,
    question: Question,
    k: usize,
) -> Result<QuestionRank> {
    let hits = search(kb, question.question, k).await?;
    let rank = first_rank(&hits, &question.expected_doc_ids);
    Ok(QuestionRank { index, rank })
}

/// Hits and questions of one question type.
#[derive(Default)]
struct Tally {
    hits: usize,
    all: usize,
}

/// The hit rate and mean reciprocal rank, in all and per question type
/// (most questions first).
fn eval_report(questions: &[Question], ranks: &[Option<usize>], k: usize) -> String {
    let mut by_type: HashMap<&str, Tally> = HashMap::new();
    let mut hits = 0;
    let mut reciprocal_ranks = 0.0;
    for (question, rank) in questions.iter().zip(ranks) {
        let tally = by_type.entry(&question.kind).or_default();
        tally.all += 1;
        if let Some(rank) = rank {
            hits += 1;
            tally.hits += 1;
            reciprocal_ranks += 1.0 / *rank as f64;
        }
    }
    let count = questions.len();
    let mut report = format!(
        "{count} questions: a source in the top {k} for {hits} ({:.0}%), MRR {:.2}\n",
        percent(hits, count),
        reciprocal_ranks / count as f64
    );
    let mut types: Vec<(&str, Tally)> = by_type.into_iter().collect();
    types.sort_by(|(a_name, a), (b_name, b)| b.all.cmp(&a.all).then(a_name.cmp(b_name)));
    for (name, tally) in types {
        let share = percent(tally.hits, tally.all);
        report += &format!(
            "  {name:<26} {:>3}/{:<3} {share:>3.0}%\n",
            tally.hits, tally.all
        );
    }
    report
}

fn percent(part: usize, all: usize) -> f64 {
    100.0 * part as f64 / all as f64
}

/// The questions, with their ids, of `kind` if given.
pub fn list(kind: Option<String>) -> Result<()> {
    let questions: Vec<Question> = data::read_jsonl("questions.jsonl")?;
    for question in questions {
        if kind.as_ref().is_none_or(|kind| *kind == question.kind) {
            println!(
                "{}  {:<24}  {}",
                question.id, question.kind, question.question
            );
        }
    }
    Ok(())
}

/// Asks `model` a question (an id of questions.jsonl, or the question)
/// without the knowledge base and with its top `k` parts, then shows the
/// gold answer.
pub async fn ask(asked: String, model: String, k: usize) -> Result<()> {
    let questions: Vec<Question> = data::read_jsonl("questions.jsonl")?;
    let question = questions
        .into_iter()
        .find(|question| question.id == asked)
        .unwrap_or_else(|| Question {
            question: asked,
            ..Question::default()
        });
    let gateway = Gateway::from_env()?;
    let kb = Arc::new(McpClient::from_env()?);
    // Search first: without hits the side-by-side shows nothing.
    let hits = search(kb.clone(), question.question.clone(), k).await?;
    require_hits(&hits)?;
    let hits = full_hits(kb, hits).await?;
    println!("\nQUESTION\n{}\n", wrap(&question.question));

    println!("WITHOUT SAIS: {model} alone");
    let alone = gateway
        .chat(model.clone(), SYSTEM.to_string(), question.question.clone())
        .await?;
    println!("{}\n", wrap(&alone));

    println!("WITH SAIS: {model} + company-docs (top {k})");
    let user = format!(
        "Company documents:\n\n{}Question: {}",
        context(&hits),
        question.question
    );
    let system = format!("{SYSTEM}{RAG_INSTRUCTIONS}");
    let answer = gateway.chat(model, system, user).await?;
    println!("{}", wrap(&answer));
    for (index, hit) in hits.iter().enumerate() {
        let is_source = question
            .expected_doc_ids
            .iter()
            .any(|doc_id| doc_id == hit.doc_id());
        let mark = if is_source {
            "  <- the answer's source"
        } else {
            ""
        };
        println!("  [{}] {}  ({}){mark}", index + 1, hit.title, hit.source);
    }
    if !question.gold_answer.is_empty() {
        let heading = format!("GOLD ANSWER ({}, {})", question.id, question.kind);
        println!("\n{heading}\n{}", wrap(&question.gold_answer));
    }
    println!();
    Ok(())
}

/// Fails when search found nothing. Hybrid search returns the nearest parts
/// for any question, so no hits means the demo's dataset isn't loaded; the
/// model would otherwise answer from no documents at all.
fn require_hits(hits: &[Document]) -> Result<()> {
    if hits.is_empty() {
        bail!(
            "company-docs has no documents of the demo's dataset: load them first \
             (cargo run -q -- load, with the loader key; see README.md, Load)"
        );
    }
    Ok(())
}

/// The hits, a truncated one (search returns the first 1500 characters of
/// a part) replaced by the whole part.
async fn full_hits(kb: Arc<McpClient>, hits: Vec<Document>) -> Result<Vec<Document>> {
    let mut full = Vec::with_capacity(hits.len());
    for hit in hits {
        if !hit.truncated {
            full.push(hit);
            continue;
        }
        full.push(kb.call("fetch", json!({ "id": hit.id })).await?);
    }
    Ok(full)
}

/// The hits as numbered documents for the model to cite.
fn context(hits: &[Document]) -> String {
    let mut context = String::new();
    for (index, hit) in hits.iter().enumerate() {
        context += &format!("[{}] {}\n{}\n\n", index + 1, hit.title, hit.content);
    }
    context
}

/// Fills each line of `text` to 100 columns, indented by two spaces.
pub fn wrap(text: &str) -> String {
    let mut lines = Vec::new();
    for line in text.split('\n') {
        let mut words = line.split_whitespace();
        let Some(first) = words.next() else {
            lines.push(String::new());
            continue;
        };
        let mut current = format!("{WRAP_INDENT}{first}");
        let mut current_chars = current.chars().count();
        for word in words {
            let word_chars = word.chars().count();
            if current_chars + 1 + word_chars > WRAP_WIDTH {
                lines.push(std::mem::replace(
                    &mut current,
                    format!("{WRAP_INDENT}{word}"),
                ));
                current_chars = WRAP_INDENT.len() + word_chars;
            } else {
                current.push(' ');
                current.push_str(word);
                current_chars += 1 + word_chars;
            }
        }
        lines.push(current);
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wrap_fills_indented_lines_and_keeps_paragraphs() {
        let wrapped = wrap(&format!("{}\n\nnext", "word ".repeat(30)));
        for line in wrapped.split('\n') {
            assert!(line.len() <= WRAP_WIDTH, "{line:?}");
            assert!(line.is_empty() || line.starts_with(WRAP_INDENT), "{line:?}");
        }
        assert!(wrapped.ends_with("\n\n  next"), "{wrapped:?}");
    }

    fn hit(doc_id: &str) -> Document {
        let mut hit = Document::default();
        hit.metadata.insert("doc_id".into(), json!(doc_id));
        hit
    }

    #[test]
    fn ask_requires_hits() {
        assert!(require_hits(&[]).is_err());
        assert!(require_hits(&[hit("dsid_a")]).is_ok());
    }

    #[test]
    fn the_rank_is_that_of_the_first_source() {
        let hits = [hit("a"), hit("b"), hit("c")];
        assert_eq!(first_rank(&hits, &["c".into(), "b".into()]), Some(2));
        assert_eq!(first_rank(&hits, &["d".into()]), None);
    }

    #[test]
    fn the_report_counts_hits_per_type() {
        let question = |kind: &str| Question {
            kind: kind.into(),
            ..Question::default()
        };
        let questions = [question("basic"), question("basic"), question("semantic")];
        let report = eval_report(&questions, &[Some(1), None, Some(2)], 8);
        let want = "3 questions: a source in the top 8 for 2 (67%), MRR 0.50\n\
                    \x20 basic                        1/2    50%\n\
                    \x20 semantic                     1/1   100%\n";
        assert_eq!(report, want);
    }
}
