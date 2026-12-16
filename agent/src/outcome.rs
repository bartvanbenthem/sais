//! What a run reports: JSON in the harness container's termination message,
//! which sais-operator copies into the AIAgentRun's status. Kubernetes keeps
//! at most 4096 bytes of it, so the summary is cut to fit and the JSON stays
//! whole.

use serde::{Deserialize, Serialize};

/// Where Kubernetes reads the termination message.
pub const TERMINATION_LOG: &str = "/dev/termination-log";
/// The most Kubernetes keeps of a termination message.
const MAX_MESSAGE_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Ending {
    /// The model finished the task (it answered without calling a tool).
    Completed,
    /// A limit ended the run (steps or tokens); what it did is published.
    LimitReached,
    /// An error ended the run.
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Outcome {
    pub ending: Ending,
    /// The model's summary, or what went wrong.
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    pub changed_files: usize,
    pub steps: u32,
    pub tokens: u64,
}

impl Outcome {
    /// The outcome as JSON of at most MAX_MESSAGE_BYTES: the longest start
    /// of the summary that fits (escaping makes the JSON longer than the text).
    pub fn to_message(&self) -> String {
        let whole = self.json_with_summary(self.summary.clone());
        if whole.len() <= MAX_MESSAGE_BYTES {
            return whole;
        }
        let boundaries: Vec<usize> = self.summary.char_indices().map(|(index, _)| index).collect();
        // The most characters of the summary that fit, by binary search.
        let (mut fits, mut too_many) = (0, boundaries.len());
        while too_many - fits > 1 {
            let middle = (fits + too_many) / 2;
            if self.cut_json(boundaries[middle]).len() <= MAX_MESSAGE_BYTES {
                fits = middle;
            } else {
                too_many = middle;
            }
        }
        self.cut_json(boundaries[fits])
    }

    /// The JSON with the summary cut at byte `end`.
    fn cut_json(&self, end: usize) -> String {
        self.json_with_summary(format!("{}...", &self.summary[..end]))
    }

    fn json_with_summary(&self, summary: String) -> String {
        let outcome = Outcome { summary, ..self.clone() };
        serde_json::to_string(&outcome).expect("an outcome serializes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(summary: String) -> Outcome {
        Outcome { ending: Ending::Completed, summary, branch: Some("sais/r".into()), commit: None, changed_files: 2, steps: 3, tokens: 4 }
    }

    #[test]
    fn fits_kubernetes_and_stays_json() {
        let message = outcome("é\"\n".repeat(3000)).to_message();
        assert!(message.len() <= MAX_MESSAGE_BYTES);
        let decoded: Outcome = serde_json::from_str(&message).unwrap();
        assert!(decoded.summary.ends_with("..."));
        assert_eq!(decoded.branch.as_deref(), Some("sais/r"));
    }

    #[test]
    fn keeps_a_short_summary_whole() {
        let message = outcome("done".into()).to_message();
        assert_eq!(serde_json::from_str::<Outcome>(&message).unwrap().summary, "done");
        assert!(message.contains("\"ending\":\"completed\""));
    }
}
