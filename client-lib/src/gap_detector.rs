use std::collections::{BTreeSet, HashMap};

/// Tracks received frame sequences per sender and detects missing frames.
///
/// When a gap is detected, the caller should request retransmission of the
/// returned frame ids from the server.
pub struct GapDetector {
    state: HashMap<u32, SenderState>,
}

struct SenderState {
    /// The highest frame_id such that all frames [init..=highest_contiguous]
    /// have been received.
    highest_contiguous: u64,
    /// Out-of-order frames received beyond highest_contiguous.
    received: BTreeSet<u64>,
}

impl GapDetector {
    pub fn new() -> Self {
        Self { state: HashMap::new() }
    }

    /// Process an incoming frame from `sender_id`.
    ///
    /// Returns the list of missing frame_ids that should be requested via
    /// retransmission. Returns an empty vec if no gaps are detected.
    pub fn on_frame_received(&mut self, sender_id: u32, frame_id: u64) -> Vec<u64> {
        let s = self.state.entry(sender_id).or_insert_with(|| SenderState {
            // Initialise so the very first frame never triggers false gaps.
            highest_contiguous: frame_id.saturating_sub(1),
            received: BTreeSet::new(),
        });

        // Ignore duplicates and already-processed frames.
        if frame_id <= s.highest_contiguous {
            return vec![];
        }

        s.received.insert(frame_id);

        // Advance the contiguous frontier.
        while s.received.contains(&(s.highest_contiguous + 1)) {
            s.highest_contiguous += 1;
            s.received.remove(&s.highest_contiguous);
        }

        // Detect gaps between the frontier and the highest buffered frame.
        let missing = if let Some(&max) = s.received.iter().next_back() {
            if max > s.highest_contiguous + 1 {
                (s.highest_contiguous + 1..max)
                    .filter(|f| !s.received.contains(f))
                    .collect()
            } else {
                vec![]
            }
        } else {
            vec![]
        };

        // Bound memory: discard very old out-of-order entries.
        const MAX_BUFFERED: usize = 512;
        while s.received.len() > MAX_BUFFERED {
            if let Some(&oldest) = s.received.iter().next() {
                s.received.remove(&oldest);
            }
        }

        missing
    }

    /// Remove tracking state for a player that has disconnected.
    pub fn remove_sender(&mut self, sender_id: u32) {
        self.state.remove(&sender_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_gaps_sequential() {
        let mut gd = GapDetector::new();
        for i in 1..=10u64 {
            assert!(gd.on_frame_received(1, i).is_empty());
        }
    }

    #[test]
    fn gap_detected() {
        let mut gd = GapDetector::new();
        assert!(gd.on_frame_received(1, 1).is_empty());
        // Frame 2 is lost; frame 3 arrives → gap [2] detected.
        let missing = gd.on_frame_received(1, 3);
        assert_eq!(missing, vec![2]);
    }

    #[test]
    fn gap_filled_by_retransmit() {
        let mut gd = GapDetector::new();
        gd.on_frame_received(1, 1);
        gd.on_frame_received(1, 3); // gap at 2
        // Retransmitted frame 2 arrives.
        assert!(gd.on_frame_received(1, 2).is_empty());
        // Frame 4 arrives — no gaps.
        assert!(gd.on_frame_received(1, 4).is_empty());
    }

    #[test]
    fn first_frame_no_false_gap() {
        let mut gd = GapDetector::new();
        // First frame from a sender is frame 100, not 1. Should not trigger gaps.
        assert!(gd.on_frame_received(1, 100).is_empty());
    }
}
