//! Frame complete SSE data events for both held and released responses.
//! A blank line dispatches the joined data fields. EOF drops pending data.
//! Oversized fields are discarded without retaining an unbounded payload.

use crate::buffering::MAX_HELD_BYTES;

#[derive(Default)]
pub struct Decoder {
    line: Vec<u8>,
    data: Vec<u8>,
    saw_data: bool,
    error: bool,
    discard_line: bool,
    oversized: bool,
    after_cr: bool,
}

pub struct Event {
    pub data: Vec<u8>,
    pub error: bool,
    pub oversized: bool,
}

impl Decoder {
    #[cfg(test)]
    pub fn retained_bytes(&self) -> usize {
        self.line.len() + self.data.len()
    }

    pub fn accept(&mut self, byte: u8) -> Option<Event> {
        let skip = self.after_cr && byte == b'\n';
        self.after_cr = byte == b'\r';
        if skip {
            return None;
        }
        if matches!(byte, b'\r' | b'\n') {
            return self.finish_line();
        }
        if self.line.len() < MAX_HELD_BYTES {
            self.line.push(byte);
        } else {
            self.discard_line = true;
        }
        None
    }

    fn finish_line(&mut self) -> Option<Event> {
        if self.line.is_empty() {
            return self.dispatch();
        }
        if self.line.starts_with(b"data:") || self.line == b"data" {
            self.append_data();
        } else if let Some(name) = self.line.strip_prefix(b"event:") {
            self.error = !self.discard_line && name.strip_prefix(b" ").unwrap_or(name) == b"error";
        } else if self.line == b"event" {
            self.error = false;
        }
        self.line.clear();
        self.discard_line = false;
        None
    }

    fn append_data(&mut self) {
        let field = self.line.strip_prefix(b"data:").unwrap_or_default();
        let data = field.strip_prefix(b" ").unwrap_or(field);
        if self.saw_data && self.data.len() < MAX_HELD_BYTES {
            self.data.push(b'\n');
        }
        self.saw_data = true;
        if self.discard_line || self.data.len() + data.len() > MAX_HELD_BYTES {
            self.oversized = true;
        } else if !self.oversized {
            self.data.extend_from_slice(data);
        }
    }

    fn dispatch(&mut self) -> Option<Event> {
        let error = std::mem::take(&mut self.error);
        std::mem::take(&mut self.saw_data).then(|| Event {
            data: std::mem::take(&mut self.data),
            error,
            oversized: std::mem::take(&mut self.oversized),
        })
    }
}

#[cfg(test)]
mod tests {
    //! Exercise dispatch boundaries across all SSE line endings.
    use super::*;
    #[test]
    fn event_names_remove_only_one_space_and_reset() {
        for (fields, expected) in [
            ("event:error", true),
            ("event: error", true),
            ("event:  error", false),
            ("event:error ", false),
            ("event:error\nevent", false),
            ("event:error\nevent:", false),
        ] {
            let mut decoder = Decoder::default();
            let wire = format!("{fields}\ndata: {{}}\n\n");
            let event = wire.bytes().find_map(|b| decoder.accept(b)).unwrap();
            assert_eq!(event.error, expected, "{fields}");
        }
    }

    #[test]
    fn joins_fields_only_at_the_blank_line() {
        for newline in ["\r", "\r\n", "\n"] {
            let frame = format!("data: a{newline}data:b{newline}");
            let mut decoder = Decoder::default();
            assert!(frame.bytes().all(|b| decoder.accept(b).is_none()));
            let event = newline.bytes().find_map(|b| decoder.accept(b)).unwrap();
            assert_eq!(event.data, b"a\nb");
        }
    }
}
