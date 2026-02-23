use std::collections::BTreeMap;

/// How many frames to retain per player before evicting the oldest.
const MAX_FRAMES: usize = 512;

/// Stores raw UDP packet bytes keyed by frame_id for retransmission.
pub struct FrameBuffer {
    frames: BTreeMap<u64, Vec<u8>>,
}

impl FrameBuffer {
    pub fn new() -> Self {
        Self { frames: BTreeMap::new() }
    }

    /// Insert a frame. Evicts the oldest entry when the buffer is full.
    pub fn insert(&mut self, frame_id: u64, data: Vec<u8>) {
        self.frames.insert(frame_id, data);
        while self.frames.len() > MAX_FRAMES {
            let oldest = *self.frames.keys().next().unwrap();
            self.frames.remove(&oldest);
        }
    }

    /// Look up a stored frame by frame_id.
    pub fn get(&self, frame_id: u64) -> Option<&Vec<u8>> {
        self.frames.get(&frame_id)
    }
}
