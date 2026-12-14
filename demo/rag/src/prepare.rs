//! `kb prepare` builds the demo's company corpus from EnterpriseRAG-Bench
//! (<https://huggingface.co/datasets/onyx-dot-app/EnterpriseRAG-Bench>, MIT):
//! the internal knowledge of "Redwood Inference", an AI inference company
//! that doesn't exist. About 512k synthetic documents from Confluence,
//! GitHub, Jira, Linear, Slack, Gmail, ... and 500 questions with gold
//! answers. No foundation model has seen it, so a correct answer can only
//! come from retrieval.
//!
//! It takes the engineering part (Confluence, GitHub, Jira, Linear): every
//! question answered only by those sources, the documents those answers
//! come from, some unanswerable questions (info_not_found), and a seeded
//! sample of other engineering documents as distractors, so search has to
//! find the right ones.
//!
//! The documents file is 1.4 GB, so it is read over HTTP range requests:
//! the small columns of every row to choose, then the text columns once.
//! The reads block: run [`prepare`] off the async runtime.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, Field};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use sha2::{Digest, Sha256};

use crate::data::{self, DATA_DIR, Doc, Question};
use crate::remote::RemoteFile;

/// The dataset's parquet files.
const HF_DATA: &str =
    "https://huggingface.co/datasets/onyx-dot-app/EnterpriseRAG-Bench/resolve/main/data";
/// The source types of the engineering part.
const ENGINEERING: [&str; 4] = ["confluence", "github", "jira", "linear"];
/// The question type of questions the corpus can't answer.
const INFO_NOT_FOUND: &str = "info_not_found";
/// Rows per record batch read.
const BATCH_SIZE: usize = 8192;
/// How often pass 2 reports progress, in rows.
const PROGRESS_EVERY: usize = 100_000;

/// What to take from the dataset.
pub struct Options {
    pub distractors: usize,
    pub unanswerable: usize,
    pub seed: u64,
}

/// The columns of a documents row that choose it.
struct DocKey {
    doc_id: String,
    source_type: String,
}

pub fn prepare(options: Options) -> Result<()> {
    let started = Instant::now();
    let questions = choose_questions(read_questions()?, options.unanswerable, options.seed);
    let gold = gold_doc_ids(&questions);

    let documents = RemoteFile::open(format!("{HF_DATA}/documents/test.parquet"))?;
    let keys = read_doc_keys(documents.clone())?;
    let picked = choose_docs(&keys, &gold, options.distractors, options.seed);
    let megabytes = documents.fetched() as f64 / 1e6;
    println!(
        "  {} documents chosen, {megabytes:.0} MB read; reading their text ...",
        picked.len()
    );

    let docs = read_docs(documents.clone(), &picked)?;
    check_gold_found(&docs, &gold)?;
    std::fs::create_dir_all(DATA_DIR)?;
    write_jsonl("corpus.jsonl", &docs)?;
    write_jsonl("questions.jsonl", &questions)?;

    let characters: usize = docs.iter().map(|doc| doc.content.chars().count()).sum();
    println!(
        "{DATA_DIR}: {} documents ({} that answer a question, {} distractors, {:.1}M characters), {} questions; {:.0} MB downloaded in {}s",
        docs.len(),
        gold.len(),
        docs.len() - gold.len(),
        characters as f64 / 1e6,
        questions.len(),
        documents.fetched() as f64 / 1e6,
        started.elapsed().as_secs()
    );
    print!("{}", type_counts(&questions));
    Ok(())
}

/// A stable pseudo-random order for `seed`, which picks the distractors and
/// the unanswerable questions: by sha256 of `<value>/<seed>`, then value.
fn seeded_key(value: &str, seed: u64) -> ([u8; 32], String) {
    let hash = Sha256::digest(format!("{value}/{seed}"));
    (hash.into(), value.to_string())
}

/// Questions answered by engineering sources only, and `unanswerable`
/// questions the corpus can't answer (the agent should say so, not invent
/// an answer), sorted by id.
fn choose_questions(rows: Vec<Question>, unanswerable: usize, seed: u64) -> Vec<Question> {
    let mut chosen = Vec::new();
    let mut not_found = Vec::new();
    for question in rows {
        let engineering_only = !question.sources.is_empty()
            && question
                .sources
                .iter()
                .all(|source| ENGINEERING.contains(&source.as_str()));
        if engineering_only {
            chosen.push(question);
        } else if question.kind == INFO_NOT_FOUND {
            not_found.push(question);
        }
    }
    not_found.sort_by_cached_key(|question| seeded_key(&question.id, seed));
    not_found.truncate(unanswerable);
    chosen.extend(not_found);
    chosen.sort_by(|a, b| a.id.cmp(&b.id));
    chosen
}

/// The documents the questions' answers come from.
fn gold_doc_ids(questions: &[Question]) -> HashSet<String> {
    let mut gold = HashSet::new();
    for question in questions {
        gold.extend(question.expected_doc_ids.iter().cloned());
    }
    gold
}

/// The gold documents and a seeded sample of `distractors` other
/// engineering documents.
fn choose_docs(
    keys: &[DocKey],
    gold: &HashSet<String>,
    distractors: usize,
    seed: u64,
) -> HashSet<String> {
    let mut seen = HashSet::new();
    let mut others = Vec::new();
    for key in keys {
        let is_other =
            !gold.contains(&key.doc_id) && ENGINEERING.contains(&key.source_type.as_str());
        if is_other && seen.insert(key.doc_id.clone()) {
            others.push(key.doc_id.clone());
        }
    }
    others.sort_by_cached_key(|doc_id| seeded_key(doc_id, seed));
    others.truncate(distractors);
    let mut picked = gold.clone();
    picked.extend(others);
    picked
}

fn check_gold_found(docs: &[Doc], gold: &HashSet<String>) -> Result<()> {
    let found: HashSet<&str> = docs.iter().map(|doc| doc.doc_id.as_str()).collect();
    for doc_id in gold {
        if !found.contains(doc_id.as_str()) {
            bail!("expected document {doc_id} is not in the documents file");
        }
    }
    Ok(())
}

/// The questions file, 400 KB, read whole.
fn read_questions() -> Result<Vec<Question>> {
    let file = RemoteFile::open(format!("{HF_DATA}/questions/test.parquet"))?;
    let bytes = file.download()?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .context("questions")?
        .with_batch_size(BATCH_SIZE)
        .build()?;
    let mut questions = Vec::new();
    for batch in reader {
        questions.extend(questions_of(&batch?)?);
    }
    Ok(questions)
}

fn questions_of(batch: &RecordBatch) -> Result<Vec<Question>> {
    let ids = strings(batch, "question_id")?;
    let kinds = strings(batch, "question_type")?;
    let sources = string_lists(batch, "source_types")?;
    let texts = strings(batch, "question")?;
    let gold_answers = strings(batch, "gold_answer")?;
    let expected = string_lists(batch, "expected_doc_ids")?;
    let mut questions = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        questions.push(Question {
            id: ids[row].clone(),
            kind: kinds[row].clone(),
            sources: sources[row].clone(),
            question: texts[row].clone(),
            gold_answer: gold_answers[row].clone(),
            expected_doc_ids: expected[row].clone(),
        });
    }
    Ok(questions)
}

/// Pass 1: doc_id and source_type of every row.
fn read_doc_keys(file: RemoteFile) -> Result<Vec<DocKey>> {
    let size_gb = file.size() as f64 / 1e9;
    let columns = open_columns(file, &["doc_id", "source_type"])?;
    println!(
        "documents: {} rows, {size_gb:.1} GB; choosing ...",
        columns.rows
    );
    let mut keys = Vec::new();
    for batch in columns.batches {
        let batch = batch.context("documents")?;
        let doc_ids = strings(&batch, "doc_id")?;
        let source_types = strings(&batch, "source_type")?;
        for (doc_id, source_type) in doc_ids.into_iter().zip(source_types) {
            keys.push(DocKey {
                doc_id,
                source_type,
            });
        }
    }
    Ok(keys)
}

/// Pass 2: the text, in one sequential read of the columns (the chosen rows
/// are spread over nearly every page, so seeking would read more), keeping
/// every row of a chosen doc_id: some doc_ids have several documents.
/// Sorted by doc_id, rows of one doc_id in file order.
fn read_docs(file: RemoteFile, picked: &HashSet<String>) -> Result<Vec<Doc>> {
    let names = ["doc_id", "source_type", "title", "content"];
    let columns = open_columns(file.clone(), &names)?;
    let total = columns.rows;
    let mut docs = Vec::new();
    let mut read = 0;
    let mut next_report = PROGRESS_EVERY;
    for batch in columns.batches {
        let batch = batch.context("documents")?;
        docs.extend(picked_docs(&batch, picked)?);
        read += batch.num_rows();
        if read >= next_report {
            println!(
                "  {read}/{total} rows, {:.0} MB read",
                file.fetched() as f64 / 1e6
            );
            next_report += PROGRESS_EVERY;
        }
    }
    docs.sort_by(|a, b| a.doc_id.cmp(&b.doc_id)); // stable
    Ok(docs)
}

fn picked_docs(batch: &RecordBatch, picked: &HashSet<String>) -> Result<Vec<Doc>> {
    let doc_ids = strings(batch, "doc_id")?;
    let source_types = strings(batch, "source_type")?;
    let titles = strings(batch, "title")?;
    let contents = strings(batch, "content")?;
    let mut docs = Vec::new();
    for row in 0..batch.num_rows() {
        if !picked.contains(&doc_ids[row]) {
            continue;
        }
        docs.push(Doc {
            doc_id: doc_ids[row].clone(),
            source_type: source_types[row].clone(),
            title: titles[row].clone(),
            content: contents[row].clone(),
            key: String::new(),
        });
    }
    Ok(docs)
}

/// Some columns of a parquet file, read a record batch at a time.
struct Columns {
    rows: i64,
    batches: ParquetRecordBatchReader,
}

/// The record batches of `file`, only `columns`.
fn open_columns(file: RemoteFile, columns: &[&str]) -> Result<Columns> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).context("documents")?;
    let rows = builder.metadata().file_metadata().num_rows();
    let projection = ProjectionMask::columns(builder.parquet_schema(), columns.iter().copied());
    let batches = builder
        .with_projection(projection)
        .with_batch_size(BATCH_SIZE)
        .build()?;
    Ok(Columns { rows, batches })
}

/// A string column as Strings, a null as "".
fn strings(batch: &RecordBatch, name: &str) -> Result<Vec<String>> {
    let column = batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))?;
    let column =
        arrow_cast::cast(column, &DataType::Utf8).with_context(|| format!("column {name}"))?;
    let column = column.as_string::<i32>();
    let mut values = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        let value = if column.is_null(row) {
            ""
        } else {
            column.value(row)
        };
        values.push(value.to_string());
    }
    Ok(values)
}

/// A list-of-strings column, a null list as empty and null strings left out.
fn string_lists(batch: &RecordBatch, name: &str) -> Result<Vec<Vec<String>>> {
    let column = batch
        .column_by_name(name)
        .with_context(|| format!("no column {name}"))?;
    let list_type = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    let column = arrow_cast::cast(column, &list_type).with_context(|| format!("column {name}"))?;
    let column = column.as_list::<i32>();
    let mut lists = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        let mut list = Vec::new();
        if !column.is_null(row) {
            let values = column.value(row);
            let values = values.as_string::<i32>();
            for value in values.iter().flatten() {
                list.push(value.to_string());
            }
        }
        lists.push(list);
    }
    Ok(lists)
}

/// Writes `rows` to data/`name`, a JSON object a line.
fn write_jsonl<T: serde::Serialize>(name: &str, rows: &[T]) -> Result<()> {
    let mut bytes = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut bytes, row)?;
        bytes.push(b'\n');
    }
    data::write_atomically(&data::data_path(name), &bytes)
}

/// How many questions of each type, most first.
fn type_counts(questions: &[Question]) -> String {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for question in questions {
        *counts.entry(&question.kind).or_default() += 1;
    }
    let mut counts: Vec<(&str, usize)> = counts.into_iter().collect();
    counts.sort_by(|(a_name, a), (b_name, b)| b.cmp(a).then(a_name.cmp(b_name)));
    let mut report = String::new();
    for (name, count) in counts {
        report += &format!("  {name:<26} {count}\n");
    }
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    fn question(id: &str, kind: &str, sources: &[&str], expected: &[&str]) -> Question {
        Question {
            id: id.into(),
            kind: kind.into(),
            sources: sources.iter().map(|source| source.to_string()).collect(),
            expected_doc_ids: expected.iter().map(|doc_id| doc_id.to_string()).collect(),
            ..Question::default()
        }
    }

    #[test]
    fn engineering_questions_and_some_unanswerable_ones_are_chosen() {
        let rows = vec![
            question("q3", "basic", &["jira", "github"], &["d1"]),
            question("q1", "basic", &["slack"], &["d2"]),
            question("q2", "semantic", &["jira", "slack"], &["d3"]),
            question("q5", INFO_NOT_FOUND, &[], &[]),
            question("q4", INFO_NOT_FOUND, &[], &[]),
        ];
        let chosen = choose_questions(rows, 1, 42);
        let ids: Vec<&str> = chosen.iter().map(|question| question.id.as_str()).collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(ids[0], "q3");
        assert!(ids[1] == "q4" || ids[1] == "q5");
        assert_eq!(gold_doc_ids(&chosen), HashSet::from(["d1".to_string()]));
    }

    #[test]
    fn distractors_are_other_engineering_documents_once() {
        let key = |doc_id: &str, source_type: &str| DocKey {
            doc_id: doc_id.into(),
            source_type: source_type.into(),
        };
        let keys = [
            key("gold", "jira"),
            key("a", "jira"),
            key("a", "jira"),
            key("b", "slack"),
            key("c", "linear"),
        ];
        let gold = HashSet::from(["gold".to_string()]);
        let picked = choose_docs(&keys, &gold, 10, 42);
        assert_eq!(
            picked,
            HashSet::from(["gold".into(), "a".into(), "c".into()])
        );
        assert_eq!(choose_docs(&keys, &gold, 1, 42).len(), 2);
    }

    #[test]
    fn the_seeded_order_depends_on_the_seed_only() {
        let mut first = vec!["a".to_string(), "b".into(), "c".into(), "d".into()];
        let mut second = first.clone();
        first.sort_by_cached_key(|value| seeded_key(value, 7));
        second.reverse();
        second.sort_by_cached_key(|value| seeded_key(value, 7));
        assert_eq!(first, second);
    }
}
