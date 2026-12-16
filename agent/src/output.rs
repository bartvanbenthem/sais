//! Bounded text for the model: a command's output, a file, a tool result.
//! The start and the end of long output are both useful (the command, and
//! the error at the end), so the middle is what goes.

/// Collects a stream of bytes, keeping at most `max` of them: the first half
/// and the last half.
pub struct Capped {
    max: usize,
    head: Vec<u8>,
    tail: Vec<u8>,
    dropped: usize,
}

impl Capped {
    pub fn new(max: usize) -> Self {
        Self { max, head: Vec::new(), tail: Vec::new(), dropped: 0 }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        let head_room = self.max / 2 - self.head.len().min(self.max / 2);
        let (to_head, rest) = bytes.split_at(head_room.min(bytes.len()));
        self.head.extend_from_slice(to_head);
        self.tail.extend_from_slice(rest);
        let tail_max = self.max - self.max / 2;
        if self.tail.len() > tail_max {
            let excess = self.tail.len() - tail_max;
            self.tail.drain(..excess);
            self.dropped += excess;
        }
    }

    /// The text, with a marker where bytes were dropped.
    pub fn finish(self) -> String {
        let head = String::from_utf8_lossy(&self.head);
        let tail = String::from_utf8_lossy(&self.tail);
        if self.dropped == 0 {
            return format!("{head}{tail}");
        }
        format!("{head}\n[... {} bytes left out ...]\n{tail}", self.dropped)
    }
}

/// `text` cut to at most about `max` bytes the same way.
pub fn cap(text: &str, max: usize) -> String {
    let mut capped = Capped::new(max);
    capped.push(text.as_bytes());
    capped.finish()
}

/// The first `max` bytes of `text` (at a character boundary), with "..." if cut.
pub fn truncate(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_short_output_whole() {
        assert_eq!(cap("hello", 100), "hello");
    }

    #[test]
    fn keeps_the_start_and_the_end() {
        let mut capped = Capped::new(10);
        for chunk in ["start", "-middle-middle-", "end!!"] {
            capped.push(chunk.as_bytes());
        }
        assert_eq!(capped.finish(), "start\n[... 15 bytes left out ...]\nend!!");
    }

    #[test]
    fn truncates_at_a_character_boundary() {
        assert_eq!(truncate("héllo", 2), "h...");
        assert_eq!(truncate("hi", 2), "hi");
    }
}
